//! Decoding JSON Lines.
//!
//! The easy direction: `serde_json` escapes newlines inside strings, so a raw `\n` can only
//! ever be a record separator and a line split is safe.

use crate::error::StreamError;
use bytes::{Bytes, BytesMut};
use tokio_util::codec::{Decoder, LinesCodec, LinesCodecError};

/// A [`Decoder`] that yields each line, without its line ending, for
/// [`JsonParser`](crate::JsonParser) to deserialise.
#[derive(Debug)]
pub struct JsonNewLineCodec {
    inner: LinesCodec,
}

impl JsonNewLineCodec {
    /// A codec that rejects any single line longer than `max_length` bytes.
    pub(crate) fn new_with_max_length(max_length: usize) -> Self {
        Self {
            inner: LinesCodec::new_with_max_length(max_length),
        }
    }
}

/// Framing failures are told apart from deserialisation failures, so that a line which blew the
/// length limit reports as [`MaxLenReachedError`] rather than as a generic codec error.
///
/// [`MaxLenReachedError`]: StreamErrorKind::MaxLenReachedError
fn frame_error(err: LinesCodecError) -> StreamError {
    match err {
        LinesCodecError::MaxLineLengthExceeded => {
            StreamError::max_len_reached("Max line length reached")
        }
        LinesCodecError::Io(err) => StreamError::from(err),
    }
}

impl Decoder for JsonNewLineCodec {
    type Item = Bytes;
    type Error = StreamError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        let line = self.inner.decode(buf).map_err(frame_error)?;
        Ok(line.map(Bytes::from))
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        let line = self.inner.decode_eof(buf).map_err(frame_error)?;
        Ok(line.map(Bytes::from))
    }
}
