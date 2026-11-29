//! Decoding a JSON array into its elements, incrementally, whether the array is the whole body
//! or sits at a path inside it.
//!
//! Elements of a JSON array are not self-delimiting: there is no marker that says "an element
//! ends here" without tracking nesting, quoting and escaping. So the body goes through a
//! tokenizer rather than a delimiter search, and only the bytes of the element in progress are
//! kept.

use crate::envelope::JsonPath;
use crate::error::{StreamError, StreamErrorKind};
use crate::json_path_cursor::{JsonPathCursor, PathEvent};
use bytes::{Buf, BytesMut};
use serde::Deserialize;
use std::marker::PhantomData;

/// A [`Decoder`](tokio_util::codec::Decoder) that yields the elements of a JSON array.
///
/// The body must be one JSON document. Whitespace may surround it, but bytes before it, a
/// trailing comma, anything after it, and a body that ends before the document does are all
/// errors, reported once the elements before the fault have been yielded.
///
/// With a path, the array must be at that path and the document around it is checked as it
/// arrives, then discarded rather than buffered, so `max_length` limits array elements only.
/// Strings outside the elements are checked the way serde_json checks a string it ignores:
/// escapes and control characters, but neither UTF-8 nor `\u` surrogate pairs. Nesting more
/// than 128 levels below the array is an error.
#[derive(Clone, Debug)]
pub struct JsonArrayCodec<T> {
    max_length: usize,
    cursor: JsonPathCursor,
    /// Bytes at the front of the buffer the cursor has stepped through.
    scanned: usize,
    /// Whether the buffer starts with an element that has not ended yet.
    in_element: bool,
    /// `fn() -> T` rather than `T`: a bare `PhantomData<T>` would make this codec `!Send`
    /// whenever `T` is, and the crates built on this one promise `Send` streams for item
    /// types that carry no such bound. The item type is produced, never held, so this is also
    /// the honest variance.
    _ph: PhantomData<fn() -> T>,
}

impl<T> JsonArrayCodec<T> {
    /// A codec for a body that is a bare array, rejecting any element longer than `max_length`
    /// bytes.
    pub fn new_with_max_length(max_length: usize) -> Self {
        Self::new(None, max_length)
    }

    /// A codec for the array at `path` inside the body, rejecting any element longer than
    /// `max_length` bytes.
    pub fn at_path_with_max_length(path: JsonPath, max_length: usize) -> Self {
        Self::new(Some(path), max_length)
    }

    pub(crate) fn new(path: Option<JsonPath>, max_length: usize) -> Self {
        Self {
            max_length,
            cursor: JsonPathCursor::new(path),
            scanned: 0,
            in_element: false,
            _ph: PhantomData,
        }
    }

    fn check_length(&self, element_len: usize) -> Result<(), StreamError> {
        if element_len > self.max_length {
            return Err(StreamError::new(
                StreamErrorKind::MaxLenReachedError,
                None,
                Some(format!(
                    "an array element is longer than {} bytes",
                    self.max_length
                )),
            ));
        }
        Ok(())
    }
}

impl<T> tokio_util::codec::Decoder for JsonArrayCodec<T>
where
    T: for<'de> Deserialize<'de>,
{
    /// Always `Ok(_)`: every failure, an element that does not deserialise as `T` included, is
    /// the decoder's error and ends the stream.
    type Item = Result<T, StreamError>;
    type Error = StreamError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        while let Some(event) = self.cursor.next_event(buf, &mut self.scanned)? {
            match event {
                PathEvent::ElementStart => {
                    buf.advance(self.scanned - 1);
                    self.scanned = 1;
                    self.in_element = true;
                }
                PathEvent::ElementEnd => {
                    let element = buf.split_to(self.scanned);
                    self.scanned = 0;
                    self.in_element = false;
                    self.check_length(element.len())?;
                    let item = serde_json::from_slice(&element).map_err(StreamError::codec)?;
                    return Ok(Some(Ok(item)));
                }
                PathEvent::TargetStart { is_array: false } => {
                    return Err(self.cursor.not_an_array_error())
                }
                PathEvent::KeyMissing { .. } => return Err(self.cursor.key_missing_error()),
                PathEvent::TargetStart { is_array: true } | PathEvent::TargetEnd => {}
            }
        }

        if self.in_element {
            self.check_length(self.scanned)?;
        } else {
            buf.advance(self.scanned);
            self.scanned = 0;
        }
        Ok(None)
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        let item = self.decode(buf)?;
        if item.is_none() && !self.cursor.is_complete() {
            return Err(self.cursor.unfinished_error());
        }
        Ok(item)
    }
}
