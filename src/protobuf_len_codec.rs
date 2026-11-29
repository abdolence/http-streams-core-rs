//! Decoding LEB128 length-prefixed protobuf messages.

use crate::error::StreamError;
use bytes::{Buf, Bytes, BytesMut};

/// The longest a LEB128-encoded `u64` can be.
const MAX_VARINT_LEN: usize = 10;

/// A [`Decoder`](tokio_util::codec::Decoder) that yields the bytes of each length-prefixed
/// message, for [`ProtobufParser`](crate::ProtobufParser) to decode.
///
/// A body that ends inside a length prefix or a message is a [`CodecError`], not a shorter
/// stream.
///
/// [`CodecError`]: crate::StreamErrorKind::CodecError
#[derive(Clone, Debug)]
pub struct ProtobufLenPrefixCodec {
    max_length: usize,
    /// The length of the message currently being accumulated.
    ///
    /// `Option`, not a bare `usize` with zero meaning "none": a protobuf message all of whose
    /// fields hold their default values encodes to *zero bytes*, so `0` is a perfectly ordinary
    /// frame length and conflating it with "no length read yet" would make the codec try to
    /// parse the following frame's length prefix as that message's body.
    expected_len: Option<usize>,
}

impl ProtobufLenPrefixCodec {
    /// A codec that rejects any single message longer than `max_length` bytes.
    pub(crate) fn new_with_max_length(max_length: usize) -> Self {
        ProtobufLenPrefixCodec {
            max_length,
            expected_len: None,
        }
    }
}

impl tokio_util::codec::Decoder for ProtobufLenPrefixCodec {
    type Item = Bytes;
    type Error = StreamError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        // Loops rather than returning `Ok(None)` after reading a length prefix.
        //
        // `Ok(None)` means "I need more bytes", and `FramedRead` acts on it: during `decode_eof`
        // it ends the stream outright. A codec that consumed a length prefix and then said
        // "need more bytes" while a complete message sat in the buffer would silently drop that
        // message and every one after it. That happens whenever two or more whole frames are
        // buffered when the body ends. So `Ok(None)` is returned only when the buffer genuinely
        // cannot yield anything further.
        loop {
            // A pending length is acted on before the buffer is looked at, deliberately: a
            // zero-length frame is complete with an empty buffer, and returning "need more
            // bytes" for one would drop it.
            let Some(expected_len) = self.expected_len else {
                match read_varint(buf)? {
                    // Made progress: go round again, the body may already be buffered.
                    Some(len) => {
                        self.expected_len = Some(usize::try_from(len).map_err(|_| {
                            StreamError::max_len_reached("Max object length reached")
                        })?);
                        continue;
                    }
                    None => return Ok(None),
                }
            };

            if expected_len > self.max_length {
                return Err(StreamError::max_len_reached("Max object length reached"));
            }

            if buf.len() < expected_len {
                return Ok(None);
            }

            self.expected_len = None;
            return Ok(Some(buf.copy_to_bytes(expected_len)));
        }
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        match self.decode(buf)? {
            Some(frame) => Ok(Some(frame)),
            None if self.expected_len.is_some() || !buf.is_empty() => Err(
                StreamError::codec_message("The body ended inside a length-prefixed message"),
            ),
            None => Ok(None),
        }
    }
}

/// Reads a LEB128 varint from the front of `buf`, consuming it.
///
/// Returns `Ok(None)` when the buffer holds only part of one, leaving `buf` untouched so the
/// next call can retry with more bytes.
fn read_varint(buf: &mut BytesMut) -> Result<Option<u64>, StreamError> {
    // `decode_varint` fails on a varint cut short, so it only runs once the varint is
    // complete: a terminating byte has arrived, or ten bytes are present and no valid varint is
    // longer. The terminator can sit anywhere in the buffer, which may already hold the bytes
    // of the next frame.
    let is_complete = buf.len() >= MAX_VARINT_LEN || buf.iter().any(|byte| *byte < 0x80);
    if !is_complete {
        return Ok(None);
    }

    prost::encoding::decode_varint(buf)
        .map(Some)
        .map_err(StreamError::codec)
}
