//! Framing a body on a delimiter, or into fixed-size frames when there is none.
//!
//! Not `tokio_util`'s `AnyDelimiterCodec` or `LinesCodec`: both split on single bytes, so a
//! `\r\n` delimiter would yield an empty frame between its two bytes, and both treat a frame
//! over the limit as an error and discard it, where this framer cuts it and carries on.

use crate::error::StreamError;
use bytes::{Buf, Bytes, BytesMut};
use memchr::memmem::Finder;
use tokio_util::codec::Decoder;

/// Where a frame cut at the length limit may end.
#[derive(Debug, Clone, Copy)]
pub(crate) enum CutAt {
    AnyByte,
    /// After a whole UTF-8 character, so that each frame of a long line still decodes as text.
    #[cfg(feature = "text")]
    CharBoundary,
}

impl CutAt {
    /// The shortest limit that lets a cut make progress: one byte, or for whole characters the
    /// four bytes of the longest one.
    fn min_max_len(self) -> usize {
        match self {
            Self::AnyByte => 1,
            #[cfg(feature = "text")]
            Self::CharBoundary => 4,
        }
    }
}

/// A [`Decoder`] that yields one frame per delimited record, without its delimiter.
///
/// Framing never fails: a frame that reaches the length limit is cut there, and the bytes left
/// at the end of the body are the last frame.
#[derive(Debug)]
pub struct BytesFrameCodec {
    /// Never empty: an empty delimiter is no delimiter.
    delimiter: Option<Finder<'static>>,
    max_len: usize,
    cut_at: CutAt,
    /// How many bytes at the front of the buffer cannot start a delimiter, so that a frame
    /// arriving over many reads is searched once rather than once per read.
    searched: usize,
}

impl BytesFrameCodec {
    pub(crate) fn new(delimiter: Option<&[u8]>, max_len: usize, cut_at: CutAt) -> Self {
        Self {
            delimiter: delimiter.map(|delimiter| Finder::new(delimiter).into_owned()),
            max_len: max_len.max(cut_at.min_max_len()),
            cut_at,
            searched: 0,
        }
    }

    fn next_frame(&mut self, buf: &mut BytesMut, at_eof: bool) -> Option<Bytes> {
        let delimiter_len = self
            .delimiter
            .as_ref()
            .map_or(0, |delimiter| delimiter.needle().len());
        // A delimiter that starts right at the limit still ends a frame within it, so whether
        // the limit was reached is known only once that many bytes more have arrived.
        let reach = self.max_len.saturating_add(delimiter_len);

        if let Some(delimiter) = &self.delimiter {
            let window_end = buf.len().min(reach);
            let start = self.searched.min(window_end);
            if let Some(found) = delimiter.find(&buf[start..window_end]) {
                let frame = self.take(buf, start + found);
                buf.advance(delimiter_len);
                return Some(frame);
            }
            // The last few bytes may be the start of a delimiter whose end has not arrived.
            self.searched = window_end.saturating_sub(delimiter_len - 1);
        }

        if buf.len() >= reach || (at_eof && buf.len() > self.max_len) {
            let end = match self.cut_at {
                CutAt::AnyByte => self.max_len,
                #[cfg(feature = "text")]
                CutAt::CharBoundary => without_partial_char(&buf[..self.max_len]),
            };
            return Some(self.take(buf, end));
        }
        if at_eof && !buf.is_empty() {
            return Some(self.take(buf, buf.len()));
        }
        None
    }

    fn take(&mut self, buf: &mut BytesMut, len: usize) -> Bytes {
        self.searched = 0;
        buf.split_to(len).freeze()
    }
}

impl Decoder for BytesFrameCodec {
    type Item = Bytes;
    type Error = StreamError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        Ok(self.next_frame(buf, false))
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        Ok(self.next_frame(buf, true))
    }
}

/// The length of `frame` without a UTF-8 character that it ends partway through.
///
/// `frame` holds at least four bytes, so the cut never leaves it empty. Bytes that are not UTF-8
/// at all are kept whole for the parser to report.
#[cfg(feature = "text")]
fn without_partial_char(frame: &[u8]) -> usize {
    // A character is at most four bytes, so one cut short starts within the last three.
    let last_char_start = (frame.len() - 3..frame.len())
        .rev()
        .find(|&index| frame[index] & 0b1100_0000 != 0b1000_0000);
    match last_char_start {
        Some(start) => match std::str::from_utf8(&frame[start..]) {
            // No `error_len` means the input ended inside a character, rather than holding an
            // invalid one.
            Err(err) if err.error_len().is_none() => start,
            _ => frame.len(),
        },
        None => frame.len(),
    }
}
