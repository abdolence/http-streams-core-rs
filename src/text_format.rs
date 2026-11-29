//! UTF-8 text, optionally delimited, both directions.

use crate::bytes_format::{BytesEncoder, BytesStreamFormat};
use crate::bytes_frame_codec::{BytesFrameCodec, CutAt};
use crate::error::StreamError;
use crate::format::{
    DecodeOptions, DefaultFormat, FrameParser, StreamFormat, StreamFormatDecode, StreamFormatEncode,
};
use bytes::Bytes;
use mime::Mime;

const TEXT_CONTENT_TYPE: &str = "text/plain; charset=utf-8";

/// UTF-8 text, optionally split into items on a delimiter.
///
/// Framed as [`BytesStreamFormat`] is: see there for the delimiter, its two modes and the frame
/// length limit. With no delimiter, the default, items are written with nothing between them.
///
/// Only `text/plain` bodies with no `charset`, `utf-8` or `us-ascii` (a subset of UTF-8) are
/// accepted when negotiating a content type; any other charset would decode as garbage or fail
/// part-way through the body.
///
/// Two things differ from bytes:
///
/// - a frame cut at the length limit ends after the last whole character, so it may be up to
///   three bytes short of the limit, and the rest of the character opens the next frame. A
///   limit under four bytes is treated as four, so that no character is split;
/// - a frame that is not valid UTF-8 is yielded as a [`StreamErrorKind::CodecError`] item, and
///   decoding continues with the next frame.
///
/// [`StreamErrorKind::CodecError`]: crate::StreamErrorKind::CodecError
#[derive(Debug, Clone, Default)]
pub struct TextStreamFormat(BytesStreamFormat);

impl TextStreamFormat {
    /// Text with no delimiter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Writes `delimiter` after every item, and splits on it when decoding.
    ///
    /// The delimiter is text too, so in valid UTF-8 it can only ever match on a character
    /// boundary.
    pub fn with_delimiter(self, delimiter: impl AsRef<str>) -> Self {
        Self(self.0.with_delimiter(delimiter.as_ref()))
    }

    /// Writes `separator` between items, and splits on it when decoding.
    pub fn with_separator(self, separator: impl AsRef<str>) -> Self {
        Self(self.0.with_separator(separator.as_ref()))
    }
}

impl DefaultFormat for TextStreamFormat {
    fn default_format() -> Self {
        Self::default()
    }
}

impl StreamFormat for TextStreamFormat {
    fn format_name(&self) -> &'static str {
        "text"
    }

    fn default_content_type(&self) -> &'static str {
        TEXT_CONTENT_TYPE
    }

    fn accepts_content_type(&self, content_type: &Mime) -> bool {
        content_type.essence_str() == mime::TEXT_PLAIN.essence_str()
            && content_type
                .get_param(mime::CHARSET)
                .is_none_or(|charset| charset == mime::UTF_8 || charset == "us-ascii")
    }
}

impl StreamFormatEncode<String> for TextStreamFormat {
    type Encoder = BytesEncoder;

    fn encoder(&self) -> Self::Encoder {
        StreamFormatEncode::<String>::encoder(&self.0)
    }
}

/// Checks that one framed record is UTF-8 and makes it a `String`.
#[derive(Debug, Clone, Copy, Default)]
pub struct TextParser;

impl FrameParser<Bytes, String> for TextParser {
    fn parse(&self, frame: Bytes) -> Result<String, StreamError> {
        std::str::from_utf8(&frame)
            .map(str::to_owned)
            .map_err(StreamError::codec)
    }
}

impl StreamFormatDecode<String> for TextStreamFormat {
    type Frame = Bytes;
    type Framer = BytesFrameCodec;
    type Parser = TextParser;

    fn framer(&self, options: &DecodeOptions) -> Self::Framer {
        self.0.frame_codec(options, CutAt::CharBoundary)
    }

    fn parser(&self) -> Self::Parser {
        TextParser
    }
}
