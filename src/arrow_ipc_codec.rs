//! Decoding an Arrow IPC stream.

use crate::error::{StreamError, StreamErrorKind};
use arrow::array::RecordBatch;
use arrow::ipc::reader::StreamDecoder;
use bytes::{Buf, BytesMut};

/// A [`Decoder`](tokio_util::codec::Decoder) that yields one [`RecordBatch`] per IPC message.
///
/// The schema is read from the stream, so nothing needs to be configured to decode one.
///
/// The length limit applies to a batch together with the schema and dictionary messages read
/// since the previous batch, which the decoder consumes without yielding anything.
///
/// Every error ends the stream: the decoder carries dictionary state across the whole stream,
/// so a message it could not read leaves it unable to interpret the ones after it.
///
/// A body that ends inside a message is a [`CodecError`]. One that ends between messages is
/// complete, with or without the end-of-stream marker.
///
/// [`CodecError`]: crate::StreamErrorKind::CodecError
#[derive(Debug)]
pub struct ArrowIpcCodec {
    max_length: usize,
    decoder: StreamDecoder,
    current_obj_len: usize,
}

impl ArrowIpcCodec {
    /// A codec that rejects any single batch longer than `max_length` bytes.
    pub(crate) fn new_with_max_length(max_length: usize) -> Self {
        ArrowIpcCodec {
            max_length,
            decoder: StreamDecoder::new(),
            current_obj_len: 0,
        }
    }
}

impl tokio_util::codec::Decoder for ArrowIpcCodec {
    type Item = RecordBatch;
    type Error = StreamError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        let buf_len = buf.len();
        if buf_len == 0 {
            return Ok(None);
        }

        let obj_bytes = buf.as_ref();
        let obj_bytes_len = obj_bytes.len();
        let mut buffer = arrow::buffer::Buffer::from(obj_bytes);
        let maybe_record = self.decoder.decode(&mut buffer).map_err(|e| {
            StreamError::new(
                StreamErrorKind::CodecError,
                Some(Box::new(e)),
                Some("Decode arrow IPC record error".into()),
            )
        })?;

        let consumed = obj_bytes_len - buffer.len();
        self.current_obj_len += consumed;
        if self.current_obj_len > self.max_length {
            return Err(StreamError::max_len_reached(format!(
                "a record batch is longer than {} bytes",
                self.max_length
            )));
        }
        if maybe_record.is_some() {
            self.current_obj_len = 0;
        }

        buf.advance(consumed);
        Ok(maybe_record)
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        match self.decode(buf)? {
            Some(batch) => Ok(Some(batch)),
            None => {
                self.decoder.finish().map_err(StreamError::codec)?;
                Ok(None)
            }
        }
    }
}
