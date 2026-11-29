//! Decoding a JSON array into its elements, incrementally, whether the array is the whole body
//! or sits at a path inside it, and the envelope around it.
//!
//! Elements of a JSON array are not self-delimiting: there is no marker that says "an element
//! ends here" without tracking nesting, quoting and escaping. So the body goes through a
//! tokeniser rather than a delimiter search, and only the bytes of the element in progress are
//! kept, with the envelope when the caller wants it.

use crate::envelope::JsonPath;
use crate::error::StreamError;
use crate::format::DecodeOptions;
use crate::json_cursor::JsonCursor;
use bytes::{Bytes, BytesMut};
use futures::channel::oneshot;
use futures::{Stream, StreamExt};
use serde::Deserialize;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use tokio_util::codec::FramedRead;
use tokio_util::io::StreamReader;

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
///
/// An element that is valid JSON but does not deserialise as `T` is yielded as an error item,
/// and decoding continues with the next element. A syntax error ends the stream, because the
/// codec can no longer tell where the next element starts.
#[derive(Clone, Debug)]
pub struct JsonArrayCodec<T> {
    cursor: JsonCursor,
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

    pub(crate) fn new(path: Option<JsonPath>, max_length: usize) -> Self {
        Self {
            cursor: JsonCursor::new(path, max_length),
            _ph: PhantomData,
        }
    }

    fn keeping_envelope(path: JsonPath, max_length: usize) -> Self {
        Self {
            cursor: JsonCursor::keeping_envelope(path, max_length),
            _ph: PhantomData,
        }
    }
}

impl<T> tokio_util::codec::Decoder for JsonArrayCodec<T>
where
    T: for<'de> Deserialize<'de>,
{
    /// The inner `Err` is an element that does not deserialise as `T`, which the stream
    /// survives. The decoder's own error is framing, which ends the stream.
    type Item = Result<T, StreamError>;
    type Error = StreamError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        let element = self.cursor.next_element(buf)?;
        Ok(element.map(|element| serde_json::from_slice(&element).map_err(StreamError::codec)))
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, StreamError> {
        let item = self.decode(buf)?;
        if item.is_none() {
            self.cursor.finish()?;
        }
        Ok(item)
    }
}

/// Decodes the JSON array at `path` in a body, and the envelope around it as an `E`.
///
/// Returns the array's elements as a stream, and a future of the envelope: the body without
/// the array's member. The member's key and array are cut out with one comma next to them, so
/// `E` leaves that field out. Objects on the way to the array stay, empty if the array was all
/// they held.
///
/// The elements decode as they do for [`JsonArrayStreamFormat::at_path`], with the same errors.
/// The envelope is kept until the body ends, and the bytes kept for it are limited by
/// [`DecodeOptions::max_obj_len`], as each element is: past it, the stream ends with a
/// [`MaxLenReachedError`](crate::StreamErrorKind::MaxLenReachedError).
///
/// The future resolves once the stream has returned `None`, so await it after reading the
/// elements: awaited first, by the task that holds the stream, it never resolves. It fails:
///
/// - with one [`CodecError`](crate::StreamErrorKind::CodecError) when the stream ended with an
///   error or was dropped before its end; the stream's own error carries the cause;
/// - when the envelope does not deserialise as `E`, which leaves the stream untouched.
///
/// [`JsonArrayStreamFormat::at_path`]: crate::JsonArrayStreamFormat::at_path
///
/// ```
/// use bytes::Bytes;
/// use futures::{stream, TryStreamExt};
/// use http_streams_core::{decode_json_array_with_envelope, DecodeOptions};
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Page {
///     total: u32,
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), http_streams_core::StreamError> {
/// let body = stream::iter([Ok(Bytes::from_static(br#"{"total":2,"items":[1,2]}"#))]);
/// let (items, page) =
///     decode_json_array_with_envelope::<Page, u32, _>(body, "items", &DecodeOptions::new());
///
/// let items: Vec<u32> = items.try_collect().await?;
/// assert_eq!(items, [1, 2]);
/// assert_eq!(page.await?.total, 2);
/// # Ok(())
/// # }
/// ```
pub fn decode_json_array_with_envelope<'b, E, T, S>(
    body: S,
    path: impl Into<JsonPath>,
    options: &DecodeOptions,
) -> (
    impl Stream<Item = Result<T, StreamError>> + Send + 'b,
    impl Future<Output = Result<E, StreamError>> + Send + 'b,
)
where
    E: for<'de> Deserialize<'de> + 'b,
    T: for<'de> Deserialize<'de> + 'b,
    S: Stream<Item = Result<Bytes, std::io::Error>> + Send + 'b,
{
    let codec = JsonArrayCodec::keeping_envelope(path.into(), options.max_obj_len);
    let (sender, receiver) = oneshot::channel();
    let elements = EnvelopedElements {
        frames: FramedRead::with_capacity(
            StreamReader::new(Box::pin(body)),
            codec,
            options.buf_capacity,
        ),
        envelope: Some(sender),
    };
    let envelope = async move {
        let envelope = receiver.await.map_err(|oneshot::Canceled| {
            StreamError::codec_message("the array's elements ended before the end of the body")
        })?;
        serde_json::from_slice(&envelope).map_err(StreamError::codec)
    };
    (elements, envelope)
}

/// The array's elements, which hand the envelope on once the body has been read to its end.
///
/// The sender is dropped when the elements fail, so the envelope future resolves while the
/// caller still holds the stream.
struct EnvelopedElements<S, T> {
    frames: FramedRead<StreamReader<Pin<Box<S>>, Bytes>, JsonArrayCodec<T>>,
    envelope: Option<oneshot::Sender<Vec<u8>>>,
}

impl<S, T> Stream for EnvelopedElements<S, T>
where
    S: Stream<Item = Result<Bytes, std::io::Error>>,
    T: for<'de> Deserialize<'de>,
{
    type Item = Result<T, StreamError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let frame = ready!(self.frames.poll_next_unpin(cx));
        Poll::Ready(match frame {
            Some(Ok(element)) => Some(element),
            Some(Err(err)) => {
                self.envelope = None;
                Some(Err(err))
            }
            None => {
                if let Some(envelope) = self.frames.decoder_mut().cursor.take_envelope() {
                    if let Some(sender) = self.envelope.take() {
                        // Fails only when the caller has dropped the envelope future, and so
                        // does not want it.
                        let _ = sender.send(envelope);
                    }
                }
                None
            }
        })
    }
}
