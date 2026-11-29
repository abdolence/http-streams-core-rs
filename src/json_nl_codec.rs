//! Decoding JSON Lines.
//!
//! The easy direction: `serde_json` escapes newlines inside strings, so a raw `\n` can only
//! ever be a record separator and a line split is safe.

use crate::error::StreamError;
use bytes::{Bytes, BytesMut};
use tokio_util::codec::{AnyDelimiterCodec, AnyDelimiterCodecError, Decoder};

/// A [`Decoder`] that yields each line, without its `\n`, for [`JsonParser`](crate::JsonParser)
/// to deserialise.
///
/// Lines are split as bytes, never decoded as text: a line that is not UTF-8 is then a
/// deserialisation error in the parser, which the stream survives, rather than a framing error,
/// which ends it.
#[derive(Debug)]
pub struct JsonNewLineCodec {
    inner: AnyDelimiterCodec,
    max_length: usize,
}

impl JsonNewLineCodec {
    /// A codec that rejects any single line longer than `max_length` bytes.
    pub(crate) fn new_with_max_length(max_length: usize) -> Self {
        Self {
            inner: AnyDelimiterCodec::new_with_max_length(b"\n".to_vec(), Vec::new(), max_length),
            max_length,
        }
    }

    /// Framing failures are told apart from deserialisation failures, so that a line which blew
    /// the length limit reports as [`MaxLenReachedError`] rather than as a generic codec error.
    ///
    /// [`MaxLenReachedError`]: crate::StreamErrorKind::MaxLenReachedError
    fn frame_error(&self, err: AnyDelimiterCodecError) -> StreamError {
        match err {
            AnyDelimiterCodecError::MaxChunkLengthExceeded => StreamError::max_len_reached(
                format!("a line is longer than {} bytes", self.max_length),
            ),
            AnyDelimiterCodecError::Io(err) => StreamError::from(err),
        }
    }
}

impl Decoder for JsonNewLineCodec {
    type Item = Bytes;
    type Error = StreamError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        self.inner.decode(buf).map_err(|err| self.frame_error(err))
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        self.inner
            .decode_eof(buf)
            .map_err(|err| self.frame_error(err))
    }
}
