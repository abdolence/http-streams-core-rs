#![cfg(feature = "bytes")]

//! Framing and round-trip tests for the bytes and text formats.
//!
//! Every decode runs at every chunk size, because the interesting failures are a delimiter or
//! a UTF-8 character split across two reads.

use bytes::Bytes;
use futures::StreamExt;
use http_streams_core::format::{DecodeOptions, StreamFormatDecode, StreamFormatEncode};
use http_streams_core::{
    decode_stream, encode_stream, BytesStreamFormat, ContentType, EmptyDelimiterError, StreamError,
    StreamErrorKind, StreamFormat,
};

async fn encode<T, F>(format: &F, items: Vec<T>) -> Vec<u8>
where
    F: StreamFormatEncode<T>,
    F::Encoder: Send + 'static,
    T: Send + 'static,
{
    let source = futures::stream::iter(items.into_iter().map(Ok::<_, StreamError>));
    let mut out = Vec::new();
    let mut stream = Box::pin(encode_stream(source, format.encoder()));
    while let Some(chunk) = stream.next().await {
        out.extend_from_slice(&chunk.expect("encoding must not fail"));
    }
    out
}

/// Decode `body` fed in chunks of exactly `chunk_size`.
///
/// No body yields more items than it has bytes. The bound turns a framer that stops making
/// progress, and so yields empty frames forever, into a failed assertion instead of a hang.
async fn decode_chunked<T, F>(
    format: &F,
    body: &[u8],
    chunk_size: usize,
    options: &DecodeOptions,
) -> Vec<Result<T, StreamError>>
where
    F: StreamFormatDecode<T>,
    F::Framer: 'static,
    F::Parser: 'static,
    T: Send + 'static,
{
    let chunks: Vec<Result<Bytes, std::io::Error>> = body
        .chunks(chunk_size)
        .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
        .collect();
    Box::pin(decode_stream(
        futures::stream::iter(chunks),
        format.framer(options),
        format.parser(),
        options,
    ))
    .take(body.len() + 1)
    .collect()
    .await
}

/// Decode `body` at every chunk size and assert that each one yields `expected`.
async fn assert_decodes_at_every_chunk_size<T, F>(
    format: &F,
    body: &[u8],
    options: &DecodeOptions,
    expected: &[T],
) where
    F: StreamFormatDecode<T>,
    F::Framer: 'static,
    F::Parser: 'static,
    T: Send + 'static + PartialEq + std::fmt::Debug,
{
    for chunk_size in 1..=body.len().max(1) {
        let decoded: Vec<T> = decode_chunked(format, body, chunk_size, options)
            .await
            .into_iter()
            .map(|result| result.expect("decoding must not fail"))
            .collect();
        assert_eq!(decoded, expected, "failed at chunk size {chunk_size}");
    }
}

fn byte_items(items: &[&'static str]) -> Vec<Bytes> {
    items.iter().map(|item| Bytes::from(*item)).collect()
}

mod bytes_format {
    use super::*;

    #[tokio::test]
    async fn terminator_follows_every_item() {
        let format = BytesStreamFormat::new().with_delimiter("\n").unwrap();
        let body = encode(&format, byte_items(&["one", "two"])).await;
        assert_eq!(body, b"one\ntwo\n");
    }

    #[tokio::test]
    async fn separator_goes_between_items() {
        let format = BytesStreamFormat::new().with_separator("\n").unwrap();
        let body = encode(&format, vec![b"one".to_vec(), b"two".to_vec()]).await;
        assert_eq!(body, b"one\ntwo");
    }

    #[tokio::test]
    async fn without_a_delimiter_items_are_written_back_to_back() {
        let body = encode(&BytesStreamFormat::new(), byte_items(&["one", "two"])).await;
        assert_eq!(body, b"onetwo");
    }

    /// Covers a `\r\n` split at every position, an empty item, and a lone `\r` inside an item,
    /// which is part of the delimiter's prefix but not a delimiter.
    #[tokio::test]
    async fn round_trips_a_multi_byte_delimiter_in_both_modes() {
        let items = byte_items(&["one", "", "car\rriage", "three"]);
        let terminated = BytesStreamFormat::new().with_delimiter("\r\n").unwrap();
        let separated = BytesStreamFormat::new().with_separator("\r\n").unwrap();

        for format in [terminated, separated] {
            let body = encode(&format, items.clone()).await;
            assert_decodes_at_every_chunk_size(&format, &body, &DecodeOptions::new(), &items).await;
        }
    }

    #[tokio::test]
    async fn decodes_empty_frames_and_an_unterminated_tail() {
        let format = BytesStreamFormat::new().with_delimiter("\n").unwrap();
        assert_decodes_at_every_chunk_size(
            &format,
            b"\na\n\nb",
            &DecodeOptions::new(),
            &byte_items(&["", "a", "", "b"]),
        )
        .await;
    }

    /// No escaping: the delimiter inside an item is written as is, so it splits on the way back.
    #[tokio::test]
    async fn an_item_holding_the_delimiter_splits_on_the_way_back() {
        let format = BytesStreamFormat::new().with_delimiter("\n").unwrap();
        let body = encode(&format, byte_items(&["a\nb"])).await;
        assert_eq!(body, b"a\nb\n");
        assert_decodes_at_every_chunk_size(
            &format,
            &body,
            &DecodeOptions::new(),
            &byte_items(&["a", "b"]),
        )
        .await;
    }

    /// A frame of exactly the limit still ends at its delimiter, with no empty frame after it.
    #[tokio::test]
    async fn emits_a_frame_at_the_limit_when_no_delimiter_arrives() {
        let format = BytesStreamFormat::new().with_delimiter("\r\n").unwrap();
        assert_decodes_at_every_chunk_size(
            &format,
            b"abcdefg\r\nabc\r\nabcd",
            &DecodeOptions::new().max_obj_len(3),
            &byte_items(&["abc", "def", "g", "abc", "abc", "d"]),
        )
        .await;
    }

    #[tokio::test]
    async fn without_a_delimiter_frames_are_fixed_size() {
        assert_decodes_at_every_chunk_size(
            &BytesStreamFormat::new(),
            b"abcdefgh",
            &DecodeOptions::new().max_obj_len(3),
            &byte_items(&["abc", "def", "gh"]),
        )
        .await;
    }

    #[tokio::test]
    async fn without_a_delimiter_or_a_limit_the_body_is_one_item() {
        let format = BytesStreamFormat::new();
        let options = DecodeOptions::new();
        assert_decodes_at_every_chunk_size(&format, b"a\nbc", &options, &byte_items(&["a\nbc"]))
            .await;
        assert_decodes_at_every_chunk_size::<Bytes, _>(&format, b"", &options, &[]).await;
    }

    #[tokio::test]
    async fn a_limit_of_zero_is_treated_as_one() {
        assert_decodes_at_every_chunk_size(
            &BytesStreamFormat::new(),
            b"ab",
            &DecodeOptions::new().max_obj_len(0),
            &byte_items(&["a", "b"]),
        )
        .await;
    }

    #[test]
    fn an_empty_delimiter_is_rejected() {
        assert!(matches!(
            BytesStreamFormat::new().with_delimiter(""),
            Err(EmptyDelimiterError)
        ));
        assert!(matches!(
            BytesStreamFormat::new().with_separator(Vec::new()),
            Err(EmptyDelimiterError)
        ));
    }

    #[test]
    fn content_type_negotiation() {
        let format = BytesStreamFormat::new();
        assert_eq!(format.default_content_type(), "application/octet-stream");
        assert!(format.accepts_content_type(&ContentType::parse("application/octet-stream")));
        assert!(format.accepts_content_type(&ContentType::parse("text/plain; charset=utf-8")));
        assert!(format.accepts_content_type(&ContentType::parse("")));
    }
}

#[cfg(feature = "text")]
mod text_format {
    use super::*;
    use http_streams_core::TextStreamFormat;

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| item.to_string()).collect()
    }

    /// The 0.3 encoder wrote each string's bytes with nothing between them.
    #[tokio::test]
    async fn new_encodes_as_0_3_did() {
        let body = encode(
            &TextStreamFormat::new(),
            strings(&["ab", "c", "日本", "語🎉"]),
        )
        .await;
        assert_eq!(body, "abc日本語🎉".as_bytes());
    }

    #[tokio::test]
    async fn round_trips_multi_byte_characters() {
        let items = strings(&["日本語", "", "emoji🎉", "plain"]);
        let format = TextStreamFormat::new().with_delimiter("\n").unwrap();
        let body = encode(&format, items.clone()).await;
        assert_decodes_at_every_chunk_size(&format, &body, &DecodeOptions::new(), &items).await;
    }

    /// `€` is three bytes. A cut at four bytes after `ab` would split it, so the frame ends
    /// before it and the character opens the next one.
    #[tokio::test]
    async fn a_frame_cut_at_the_limit_ends_on_a_whole_character() {
        let options = DecodeOptions::new().max_obj_len(4);
        let expected = strings(&["ab", "€c", "d"]);
        let delimited = TextStreamFormat::new().with_delimiter("\n").unwrap();

        assert_decodes_at_every_chunk_size(&delimited, "ab€cd\n".as_bytes(), &options, &expected)
            .await;
        assert_decodes_at_every_chunk_size(
            &TextStreamFormat::new(),
            "ab€cd".as_bytes(),
            &options,
            &expected,
        )
        .await;
    }

    #[tokio::test]
    async fn an_invalid_frame_is_an_error_item_and_the_next_one_still_decodes() {
        let format = TextStreamFormat::new().with_delimiter("\n").unwrap();
        let body = b"ok\n\xff\xfe\nnext\n";

        for chunk_size in 1..=body.len() {
            let results: Vec<Result<String, StreamError>> =
                decode_chunked(&format, body, chunk_size, &DecodeOptions::new()).await;
            assert_eq!(results.len(), 3, "failed at chunk size {chunk_size}");
            assert_eq!(results[0].as_ref().unwrap(), "ok");
            assert_eq!(
                results[1].as_ref().unwrap_err().kind(),
                StreamErrorKind::CodecError
            );
            assert_eq!(results[2].as_ref().unwrap(), "next");
        }
    }

    /// `é` is two bytes and the limit is one, so it cannot fit in any frame: each byte is an
    /// invalid frame of its own, and the text after it still decodes.
    #[tokio::test]
    async fn a_limit_below_one_character_still_makes_progress() {
        let body = "éa".as_bytes();
        let results: Vec<Result<String, StreamError>> = decode_chunked(
            &TextStreamFormat::new(),
            body,
            body.len(),
            &DecodeOptions::new().max_obj_len(1),
        )
        .await;
        let kinds: Vec<Result<&str, StreamErrorKind>> = results
            .iter()
            .map(|result| result.as_deref().map_err(StreamError::kind))
            .collect();
        assert_eq!(
            kinds,
            [
                Err(StreamErrorKind::CodecError),
                Err(StreamErrorKind::CodecError),
                Ok("a")
            ]
        );
    }

    #[test]
    fn content_type_negotiation() {
        let format = TextStreamFormat::new();
        assert_eq!(format.default_content_type(), "text/plain; charset=utf-8");
        assert!(format.accepts_content_type(&ContentType::parse("text/plain")));
        assert!(format.accepts_content_type(&ContentType::parse("TEXT/PLAIN; charset=utf-8")));
        assert!(!format.accepts_content_type(&ContentType::parse("application/octet-stream")));
        assert!(!format.accepts_content_type(&ContentType::parse("application/json")));
    }
}
