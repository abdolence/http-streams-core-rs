//! JSON array and JSON Lines, both directions.

use crate::envelope::JsonPath;
use crate::error::StreamError;
use crate::format::{
    DecodeOptions, DefaultFormat, FrameParser, ItemEncoder, StreamFormat, StreamFormatDecode,
    StreamFormatEncode,
};
use crate::json_array_codec::JsonArrayCodec;
use crate::json_cursor::ArraySlot;
use crate::json_nl_codec::JsonNewLineCodec;
use bytes::{BufMut, Bytes, BytesMut};
use mime::Mime;
use serde::{Deserialize, Serialize};

const JSON_ARRAY_BEGIN: &[u8] = b"[";
const JSON_ARRAY_END: &[u8] = b"]";
const JSON_SEP: &[u8] = b",";
const JSON_NL_SEP: &[u8] = b"\n";

/// `application/json`, plus anything using the `+json` structured suffix.
const JSON_ARRAY_CONTENT_TYPE: &str = "application/json";

/// What this crate emits, plus the de-facto names the ecosystem uses for the same framing.
///
/// Deliberately **not** `application/json-seq`: RFC 7464 separates records with 0x1E rather
/// than a newline, so accepting it here would mis-decode.
const JSON_NL_CONTENT_TYPE: &str = "application/jsonstream";
const JSON_NL_ALIASES: &[&str] = &[
    "application/jsonstream",
    "application/x-ndjson",
    "application/ndjson",
    "application/jsonl",
    "application/x-jsonl",
];

/// A JSON array: `[item, item, …]`, as the whole body or at a path of object keys inside it.
///
/// Decoding reads the array at the format's path and checks the JSON around it without keeping
/// it; [`JsonArrayCodec`] has the details.
#[derive(Debug, Clone)]
pub struct JsonArrayStreamFormat<E = ()>
where
    E: Serialize,
{
    placement: ArrayPlacement<E>,
}

#[derive(Debug, Clone)]
enum ArrayPlacement<E> {
    Root,
    Path(JsonPath),
    /// `object` is serialised once per body, and the array is spliced into it at `path`.
    Envelope {
        object: E,
        path: JsonPath,
    },
}

impl JsonArrayStreamFormat {
    /// A bare array: the array is the whole body.
    pub fn new() -> JsonArrayStreamFormat<()> {
        JsonArrayStreamFormat {
            placement: ArrayPlacement::Root,
        }
    }

    /// An array at `path`, inside objects that hold nothing else when encoding.
    ///
    /// The path `["result", "items"]` encodes as `{"result":{"items":[…]}}`. Decoding accepts
    /// any other fields around the array and skips them;
    /// [`decode_json_array_with_envelope`](crate::decode_json_array_with_envelope) keeps them.
    pub fn at_path(path: impl Into<JsonPath>) -> JsonArrayStreamFormat<()> {
        JsonArrayStreamFormat {
            placement: ArrayPlacement::Path(path.into()),
        }
    }

    /// An array at `path` inside `envelope`.
    ///
    /// The envelope is serialised once per body, and the array is spliced into it:
    ///
    /// - when the envelope has a value at `path`, the array takes that value's place, so a
    ///   placeholder field such as `items: Option<Vec<T>>` left as `None` keeps its position;
    /// - otherwise the array is appended to the deepest object on `path` that the envelope has,
    ///   inside new objects for the keys that are missing.
    ///
    /// Every other field keeps the position the envelope's serialisation gave it. A value on
    /// the way to `path` that is not an object, `null` included, fails the body before any
    /// byte is written.
    ///
    /// Decoding reads the array at the same `path` and skips the envelope's own fields;
    /// [`decode_json_array_with_envelope`](crate::decode_json_array_with_envelope) returns them.
    pub fn with_envelope<E>(envelope: E, path: impl Into<JsonPath>) -> JsonArrayStreamFormat<E>
    where
        E: Serialize,
    {
        JsonArrayStreamFormat {
            placement: ArrayPlacement::Envelope {
                object: envelope,
                path: path.into(),
            },
        }
    }
}

impl<E> JsonArrayStreamFormat<E>
where
    E: Serialize,
{
    /// The path to the array, or `None` when the array is the whole body.
    ///
    /// ```
    /// use http_streams_core::{JsonArrayStreamFormat, JsonPath};
    ///
    /// let items = JsonPath::from("items");
    /// assert_eq!(JsonArrayStreamFormat::at_path("items").path(), Some(&items));
    /// assert_eq!(JsonArrayStreamFormat::new().path(), None);
    /// ```
    pub fn path(&self) -> Option<&JsonPath> {
        match &self.placement {
            ArrayPlacement::Root => None,
            ArrayPlacement::Path(path) | ArrayPlacement::Envelope { path, .. } => Some(path),
        }
    }
}

impl Default for JsonArrayStreamFormat<()> {
    fn default() -> Self {
        Self::new()
    }
}

impl DefaultFormat for JsonArrayStreamFormat<()> {
    fn default_format() -> Self {
        Self::default()
    }
}

impl<E> StreamFormat for JsonArrayStreamFormat<E>
where
    E: Serialize,
{
    fn format_name(&self) -> &'static str {
        "json_array"
    }

    fn default_content_type(&self) -> &'static str {
        JSON_ARRAY_CONTENT_TYPE
    }

    fn accepts_content_type(&self, content_type: &Mime) -> bool {
        content_type.essence_str() == JSON_ARRAY_CONTENT_TYPE
            || content_type.suffix() == Some(mime::JSON)
    }
}

/// Per-stream state for [`JsonArrayStreamFormat`].
///
/// The framing is computed up front, in [`encoder`], because serialising the envelope can
/// fail and the failure must be reported through the stream rather than panicking.
///
/// [`encoder`]: StreamFormatEncode::encoder
#[derive(Debug)]
pub struct JsonArrayEncoder {
    framing: Result<ArrayFraming, Option<StreamError>>,
}

impl JsonArrayEncoder {
    fn framing(&mut self) -> Result<&ArrayFraming, StreamError> {
        match &mut self.framing {
            Ok(framing) => Ok(framing),
            // Taken rather than cloned: `StreamError` is not `Clone`, and the encode run stops
            // at the first error anyway, so it can only be reported once.
            Err(err) => Err(err
                .take()
                .unwrap_or_else(|| StreamError::codec_message("Bad envelope"))),
        }
    }
}

/// The bytes around the array's elements.
#[derive(Debug)]
struct ArrayFraming {
    prologue: Vec<u8>,
    epilogue: Vec<u8>,
}

impl ArrayFraming {
    fn bare() -> Self {
        Self {
            prologue: JSON_ARRAY_BEGIN.to_vec(),
            epilogue: JSON_ARRAY_END.to_vec(),
        }
    }

    fn spliced(document: &[u8], path: &JsonPath) -> Result<Self, StreamError> {
        match ArraySlot::find(document, path)? {
            ArraySlot::Value(value) => Ok(Self {
                prologue: [&document[..value.start], JSON_ARRAY_BEGIN].concat(),
                epilogue: [JSON_ARRAY_END, &document[value.end..]].concat(),
            }),
            ArraySlot::Missing {
                level,
                object_end,
                has_members,
            } => {
                let mut prologue = document[..object_end].to_vec();
                let mut epilogue = JSON_ARRAY_END.to_vec();
                if has_members {
                    prologue.extend_from_slice(JSON_SEP);
                }
                for (index, key) in path.segments()[level..].iter().enumerate() {
                    if index > 0 {
                        prologue.push(b'{');
                        epilogue.push(b'}');
                    }
                    serde_json::to_writer(&mut prologue, key).map_err(StreamError::codec)?;
                    prologue.push(b':');
                }
                prologue.extend_from_slice(JSON_ARRAY_BEGIN);
                epilogue.extend_from_slice(&document[object_end..]);
                Ok(Self { prologue, epilogue })
            }
        }
    }
}

impl<T> ItemEncoder<T> for JsonArrayEncoder
where
    T: Serialize,
{
    fn prologue(&mut self, buf: &mut BytesMut) -> Result<(), StreamError> {
        buf.extend_from_slice(&self.framing()?.prologue);
        Ok(())
    }

    fn encode(&mut self, item: &T, index: u64, buf: &mut BytesMut) -> Result<(), StreamError> {
        if index != 0 {
            buf.extend_from_slice(JSON_SEP);
        }
        serde_json::to_writer(buf.writer(), item).map_err(StreamError::codec)
    }

    fn epilogue(&mut self, buf: &mut BytesMut) -> Result<(), StreamError> {
        buf.extend_from_slice(&self.framing()?.epilogue);
        Ok(())
    }
}

impl<T, E> StreamFormatEncode<T> for JsonArrayStreamFormat<E>
where
    T: Serialize,
    E: Serialize,
{
    type Encoder = JsonArrayEncoder;

    fn encoder(&self) -> Self::Encoder {
        let framing = match &self.placement {
            ArrayPlacement::Root => Ok(ArrayFraming::bare()),
            ArrayPlacement::Path(path) => ArrayFraming::spliced(b"{}", path),
            ArrayPlacement::Envelope { object, path } => serde_json::to_vec(object)
                .map_err(StreamError::codec)
                .and_then(|document| ArrayFraming::spliced(&document, path)),
        };
        JsonArrayEncoder {
            framing: framing.map_err(Some),
        }
    }
}

/// Deserialises one JSON array element or JSON Lines record.
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonParser;

impl<T> FrameParser<Bytes, T> for JsonParser
where
    T: for<'de> Deserialize<'de>,
{
    fn parse(&self, frame: Bytes) -> Result<T, StreamError> {
        serde_json::from_slice(&frame).map_err(StreamError::codec)
    }
}

impl<T, E> StreamFormatDecode<T> for JsonArrayStreamFormat<E>
where
    T: for<'de> Deserialize<'de>,
    E: Serialize,
{
    type Frame = Bytes;
    type Framer = JsonArrayCodec;
    type Parser = JsonParser;

    fn framer(&self, options: &DecodeOptions) -> Self::Framer {
        JsonArrayCodec::new(self.path().cloned(), options.max_obj_len)
    }

    fn parser(&self) -> Self::Parser {
        JsonParser
    }
}

/// JSON Lines: one JSON value per line, newline-terminated.
///
/// When decoding, a line that does not deserialise as the item type is yielded as an error
/// item, and decoding continues with the next line. A line longer than the length limit, or
/// one that is not valid UTF-8, ends the stream with an error instead: a
/// [`MaxLenReachedError`] or an [`InputOutputError`]. The text format differs, yielding an
/// invalid line as an error item.
///
/// [`MaxLenReachedError`]: crate::StreamErrorKind::MaxLenReachedError
/// [`InputOutputError`]: crate::StreamErrorKind::InputOutputError
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonNewLineStreamFormat;

impl JsonNewLineStreamFormat {
    /// A JSON Lines format.
    pub fn new() -> Self {
        Self
    }
}

impl DefaultFormat for JsonNewLineStreamFormat {
    fn default_format() -> Self {
        Self
    }
}

impl StreamFormat for JsonNewLineStreamFormat {
    fn format_name(&self) -> &'static str {
        "json_nl"
    }

    fn default_content_type(&self) -> &'static str {
        JSON_NL_CONTENT_TYPE
    }

    fn accepts_content_type(&self, content_type: &Mime) -> bool {
        JSON_NL_ALIASES.contains(&content_type.essence_str())
    }
}

/// Per-stream state for [`JsonNewLineStreamFormat`]. There is none: the framing is per-item.
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonNewLineEncoder;

impl<T> ItemEncoder<T> for JsonNewLineEncoder
where
    T: Serialize,
{
    fn encode(&mut self, item: &T, _index: u64, buf: &mut BytesMut) -> Result<(), StreamError> {
        serde_json::to_writer(buf.writer(), item).map_err(StreamError::codec)?;
        buf.extend_from_slice(JSON_NL_SEP);
        Ok(())
    }
}

impl<T> StreamFormatEncode<T> for JsonNewLineStreamFormat
where
    T: Serialize,
{
    type Encoder = JsonNewLineEncoder;

    fn encoder(&self) -> Self::Encoder {
        JsonNewLineEncoder
    }
}

impl<T> StreamFormatDecode<T> for JsonNewLineStreamFormat
where
    T: for<'de> Deserialize<'de>,
{
    type Frame = Bytes;
    type Framer = JsonNewLineCodec;
    type Parser = JsonParser;

    fn framer(&self, options: &DecodeOptions) -> Self::Framer {
        JsonNewLineCodec::new_with_max_length(options.max_obj_len)
    }

    fn parser(&self) -> Self::Parser {
        JsonParser
    }
}
