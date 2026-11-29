//! Raw bytes, optionally delimited, both directions.

use crate::bytes_frame_codec::{BytesFrameCodec, CutAt};
use crate::content_type::ContentType;
use crate::error::StreamError;
use crate::format::{
    DecodeOptions, DefaultFormat, IdentityParser, ItemEncoder, StreamFormat, StreamFormatDecode,
    StreamFormatEncode,
};
use bytes::{Bytes, BytesMut};
use std::fmt;

const BYTES_CONTENT_TYPE: &str = "application/octet-stream";

/// Raw bytes, optionally split into items on a delimiter.
///
/// # Encoding
///
/// With no delimiter, the default, each item's bytes are written with nothing between them.
/// [`with_delimiter`] writes the delimiter after every item (`a\nb\n`), and [`with_separator`]
/// writes it between items (`a\nb`). Items are written as they are, with no escaping: an item
/// that holds the delimiter is split in two when the body is decoded.
///
/// # Decoding
///
/// The decoder reads both shapes. It splits the body on the delimiter and strips it from each
/// frame, yields an empty item for two adjacent delimiters, and yields the bytes after the last
/// delimiter as the last item. In separator mode an empty last item is therefore lost:
/// `["a", ""]` is written as `a\n`, which decodes as `["a"]`.
///
/// [`DecodeOptions::max_obj_len`] limits the length of a frame, not counting its delimiter.
/// When no delimiter arrives within the limit, the bytes so far are yielded as one item and
/// decoding continues with the rest of the body; this is not an error. With no delimiter,
/// every item is exactly `max_obj_len` bytes except the last, so the default of `usize::MAX`
/// yields the whole body as one item, held in memory until the body ends. A limit of zero is
/// treated as one.
///
/// Items decode as [`Bytes`] split from the read buffer, without a copy.
///
/// [`with_delimiter`]: BytesStreamFormat::with_delimiter
/// [`with_separator`]: BytesStreamFormat::with_separator
#[derive(Debug, Clone, Default)]
pub struct BytesStreamFormat {
    delimiter: Option<Delimiter>,
}

/// A non-empty byte sequence and where it goes relative to the items.
#[derive(Debug, Clone)]
struct Delimiter {
    bytes: Bytes,
    mode: DelimiterMode,
}

#[derive(Debug, Clone, Copy)]
enum DelimiterMode {
    Terminator,
    Separator,
}

impl Delimiter {
    fn new(bytes: Bytes, mode: DelimiterMode) -> Result<Self, EmptyDelimiterError> {
        if bytes.is_empty() {
            return Err(EmptyDelimiterError);
        }
        Ok(Self { bytes, mode })
    }
}

impl BytesStreamFormat {
    /// Raw bytes with no delimiter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Writes `delimiter` after every item, and splits on it when decoding.
    pub fn with_delimiter(
        mut self,
        delimiter: impl Into<Bytes>,
    ) -> Result<Self, EmptyDelimiterError> {
        self.delimiter = Some(Delimiter::new(delimiter.into(), DelimiterMode::Terminator)?);
        Ok(self)
    }

    /// Writes `separator` between items, and splits on it when decoding.
    pub fn with_separator(
        mut self,
        separator: impl Into<Bytes>,
    ) -> Result<Self, EmptyDelimiterError> {
        self.delimiter = Some(Delimiter::new(separator.into(), DelimiterMode::Separator)?);
        Ok(self)
    }

    pub(crate) fn frame_codec(&self, options: &DecodeOptions, cut_at: CutAt) -> BytesFrameCodec {
        BytesFrameCodec::new(
            self.delimiter
                .as_ref()
                .map(|delimiter| &delimiter.bytes[..]),
            options.max_obj_len,
            cut_at,
        )
    }
}

impl DefaultFormat for BytesStreamFormat {
    fn default_format() -> Self {
        Self::default()
    }
}

impl StreamFormat for BytesStreamFormat {
    fn format_name(&self) -> &'static str {
        "bytes"
    }

    fn default_content_type(&self) -> &'static str {
        BYTES_CONTENT_TYPE
    }

    /// Any body is a sequence of bytes, whatever it is labelled.
    fn accepts_content_type(&self, _ct: &ContentType<'_>) -> bool {
        true
    }
}

/// Per-stream state for [`BytesStreamFormat`]: the delimiter, if there is one.
#[derive(Debug)]
pub struct BytesEncoder {
    delimiter: Option<Delimiter>,
}

impl<T> ItemEncoder<T> for BytesEncoder
where
    T: AsRef<[u8]>,
{
    fn encode(&mut self, item: &T, index: u64, buf: &mut BytesMut) -> Result<(), StreamError> {
        let item = item.as_ref();
        match &self.delimiter {
            None => buf.extend_from_slice(item),
            Some(Delimiter {
                bytes,
                mode: DelimiterMode::Terminator,
            }) => {
                buf.extend_from_slice(item);
                buf.extend_from_slice(bytes);
            }
            Some(Delimiter {
                bytes,
                mode: DelimiterMode::Separator,
            }) => {
                if index != 0 {
                    buf.extend_from_slice(bytes);
                }
                buf.extend_from_slice(item);
            }
        }
        Ok(())
    }
}

/// Encodes anything that is a byte slice, `Bytes` and `Vec<u8>` among them.
impl<T> StreamFormatEncode<T> for BytesStreamFormat
where
    T: AsRef<[u8]>,
{
    type Encoder = BytesEncoder;

    fn encoder(&self) -> Self::Encoder {
        BytesEncoder {
            delimiter: self.delimiter.clone(),
        }
    }
}

impl StreamFormatDecode<Bytes> for BytesStreamFormat {
    type Frame = Bytes;
    type Framer = BytesFrameCodec;
    type Parser = IdentityParser;

    fn framer(&self, options: &DecodeOptions) -> Self::Framer {
        self.frame_codec(options, CutAt::AnyByte)
    }

    fn parser(&self) -> Self::Parser {
        IdentityParser
    }
}

/// A delimiter or separator was empty. It must hold at least one byte.
#[derive(Debug)]
pub struct EmptyDelimiterError;

impl fmt::Display for EmptyDelimiterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the delimiter is empty; it must hold at least one byte")
    }
}

impl std::error::Error for EmptyDelimiterError {}
