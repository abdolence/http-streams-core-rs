#![cfg(feature = "json")]

//! Byte-level framing and round-trip tests for the JSON formats.
//!
//! The expected byte strings here are the contract with `axum-streams`, whose published
//! encoder produced exactly these sequences before the extraction. They are written as
//! literals rather than compared against that crate because a dev-dependency on it would
//! become a dependency cycle once it depends on this crate. The direct comparison against the
//! published `axum-streams` output lives in `reqwest-streams`, which already dev-depends on it.

use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use http_streams_core::format::{DecodeOptions, StreamFormatDecode, StreamFormatEncode};
use http_streams_core::{
    decode_json_array_with_envelope, decode_stream, encode_stream, ItemEncoder,
    JsonArrayStreamFormat, JsonNewLineStreamFormat, JsonPath, StreamError, StreamErrorKind,
};
use serde::{Deserialize, Serialize};
use tokio_util::codec::Decoder;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Item {
    id: u32,
    name: String,
}

fn items() -> Vec<Item> {
    vec![
        Item {
            id: 1,
            name: "one".into(),
        },
        Item {
            id: 2,
            name: "two".into(),
        },
    ]
}

#[derive(Serialize)]
struct Meta {
    total: u32,
}

#[derive(Serialize)]
struct Empty {}

#[derive(Serialize)]
struct Page {
    number: u32,
}

#[derive(Serialize)]
struct PageResult {
    page: Page,
}

#[derive(Serialize)]
struct Report {
    total: u32,
    result: PageResult,
}

/// Field order is deliberately not alphabetical, so a splice that sorted keys would show.
#[derive(Serialize)]
struct Listing {
    total: u32,
    items: Option<Vec<Item>>,
    next: &'static str,
}

#[derive(Serialize)]
struct Response {
    status: &'static str,
    result: Listing,
    trace: Vec<u32>,
}

fn response() -> Response {
    Response {
        status: "ok",
        result: Listing {
            total: 2,
            items: None,
            next: "a]}b",
        },
        trace: vec![1],
    }
}

#[derive(Serialize)]
struct NoResult {
    result: Option<Page>,
}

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

/// Decode `bytes` fed in chunks of exactly `chunk_size`, so that framing is exercised across
/// buffer boundaries rather than only on whole-message reads.
async fn decode_chunked<T, F>(
    format: &F,
    bytes: &[u8],
    chunk_size: usize,
) -> Vec<Result<T, StreamError>>
where
    F: StreamFormatDecode<T>,
    F::Framer: 'static,
    F::Parser: 'static,
    T: Send + 'static,
{
    decode_chunked_with(format, bytes, chunk_size, &DecodeOptions::new()).await
}

async fn decode_chunked_with<T, F>(
    format: &F,
    bytes: &[u8],
    chunk_size: usize,
    options: &DecodeOptions,
) -> Vec<Result<T, StreamError>>
where
    F: StreamFormatDecode<T>,
    F::Framer: 'static,
    F::Parser: 'static,
    T: Send + 'static,
{
    let source = chunked(bytes, chunk_size);
    let framer = format.framer(options);
    let parser = format.parser();
    Box::pin(decode_stream(source, framer, parser, options))
        .collect()
        .await
}

/// The elements and the envelope of `bytes` fed in chunks of exactly `chunk_size`, read the way
/// a caller reads them: the elements to their end, then the envelope.
async fn decode_with_envelope_chunked<E, T>(
    path: impl Into<JsonPath>,
    bytes: &[u8],
    chunk_size: usize,
    options: &DecodeOptions,
) -> (Vec<Result<T, StreamError>>, Result<E, StreamError>)
where
    E: for<'de> Deserialize<'de> + 'static,
    T: for<'de> Deserialize<'de> + 'static,
{
    let (elements, envelope) =
        decode_json_array_with_envelope(chunked(bytes, chunk_size), path, options);
    let elements = Box::pin(elements).collect().await;
    (elements, envelope.await)
}

fn chunked(
    bytes: &[u8],
    chunk_size: usize,
) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    let chunks: Vec<Result<Bytes, std::io::Error>> = bytes
        .chunks(chunk_size)
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect();
    futures::stream::iter(chunks)
}

/// The items decoded before the stream ended, and the kind of the error that ended it, if any.
fn items_then_error<T>(results: Vec<Result<T, StreamError>>) -> (Vec<T>, Option<StreamErrorKind>) {
    let mut items = Vec::new();
    for result in results {
        match result {
            Ok(item) => items.push(item),
            Err(err) => return (items, Some(err.kind())),
        }
    }
    (items, None)
}

fn unwrap_all<T>(results: Vec<Result<T, StreamError>>) -> Vec<T> {
    results
        .into_iter()
        .map(|r| r.expect("decoding must not fail"))
        .collect()
}

#[tokio::test]
async fn json_array_framing_is_exact() {
    let bytes = encode(&JsonArrayStreamFormat::new(), items()).await;
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"[{"id":1,"name":"one"},{"id":2,"name":"two"}]"#
    );
}

#[tokio::test]
async fn json_array_of_nothing_is_still_an_array() {
    let bytes = encode(&JsonArrayStreamFormat::new(), Vec::<Item>::new()).await;
    assert_eq!(String::from_utf8(bytes).unwrap(), "[]");
}

#[tokio::test]
async fn json_array_envelope_framing_is_exact() {
    let format = JsonArrayStreamFormat::with_envelope(Meta { total: 2 }, "items");
    let bytes = encode(&format, items()).await;
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"{"total":2,"items":[{"id":1,"name":"one"},{"id":2,"name":"two"}]}"#
    );
}

/// An envelope with no fields of its own must not gain a leading comma.
#[tokio::test]
async fn json_array_empty_envelope_omits_the_separator() {
    let format = JsonArrayStreamFormat::with_envelope(Empty {}, "items");
    let bytes = encode(&format, items()).await;
    assert!(
        String::from_utf8(bytes)
            .unwrap()
            .starts_with(r#"{"items":["#),
        "an empty envelope must not emit a separator before the array field"
    );
}

#[tokio::test]
async fn json_nl_framing_is_exact() {
    let bytes = encode(&JsonNewLineStreamFormat::new(), items()).await;
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        "{\"id\":1,\"name\":\"one\"}\n{\"id\":2,\"name\":\"two\"}\n"
    );
}

/// The test that actually catches decoder bugs: every possible split point.
#[tokio::test]
async fn json_array_round_trips_at_every_chunk_boundary() {
    let format = JsonArrayStreamFormat::new();
    let bytes = encode(&format, items()).await;

    for chunk_size in 1..=bytes.len() {
        let decoded: Vec<Item> = unwrap_all(decode_chunked(&format, &bytes, chunk_size).await);
        assert_eq!(decoded, items(), "failed at chunk size {chunk_size}");
    }
}

#[tokio::test]
async fn json_nl_round_trips_at_every_chunk_boundary() {
    let format = JsonNewLineStreamFormat::new();
    let bytes = encode(&format, items()).await;

    for chunk_size in 1..=bytes.len() {
        let decoded: Vec<Item> = unwrap_all(decode_chunked(&format, &bytes, chunk_size).await);
        assert_eq!(decoded, items(), "failed at chunk size {chunk_size}");
    }
}

/// Multi-byte UTF-8 and escapes are where a byte-level scanner goes wrong.
#[tokio::test]
async fn json_array_handles_escapes_and_multibyte_at_every_boundary() {
    let tricky = vec![
        Item {
            id: 1,
            name: "quote\" and \\ backslash".into(),
        },
        Item {
            id: 2,
            name: "日本語とemoji🎉".into(),
        },
        Item {
            id: 3,
            name: "newline\nand\ttab".into(),
        },
    ];
    let format = JsonArrayStreamFormat::new();
    let bytes = encode(&format, tricky.clone()).await;

    for chunk_size in 1..=bytes.len() {
        let decoded: Vec<Item> = unwrap_all(decode_chunked(&format, &bytes, chunk_size).await);
        assert_eq!(decoded, tricky, "failed at chunk size {chunk_size}");
    }
}

#[tokio::test]
async fn json_array_decodes_primitives_and_nested_arrays() {
    let format = JsonArrayStreamFormat::new();

    let numbers = vec![1u32, 2, 3];
    let bytes = encode(&format, numbers.clone()).await;
    assert_eq!(String::from_utf8(bytes.clone()).unwrap(), "[1,2,3]");
    for chunk_size in 1..=bytes.len() {
        let decoded: Vec<u32> = unwrap_all(decode_chunked(&format, &bytes, chunk_size).await);
        assert_eq!(decoded, numbers, "failed at chunk size {chunk_size}");
    }

    let nested = vec![vec![1u32, 2], vec![3]];
    let bytes = encode(&format, nested.clone()).await;
    for chunk_size in 1..=bytes.len() {
        let decoded: Vec<Vec<u32>> = unwrap_all(decode_chunked(&format, &bytes, chunk_size).await);
        assert_eq!(decoded, nested, "failed at chunk size {chunk_size}");
    }
}

#[tokio::test]
async fn json_nl_survives_a_malformed_line() {
    let format = JsonNewLineStreamFormat::new();
    let body = b"{\"id\":1,\"name\":\"one\"}\nnot json\n{\"id\":2,\"name\":\"two\"}\n";
    let results: Vec<Result<Item, StreamError>> = decode_chunked(&format, body, body.len()).await;

    assert_eq!(results.len(), 3);
    assert!(results[0].is_ok());
    assert!(results[1].is_err());
    assert!(results[2].is_ok(), "a bad line must not end the stream");
}

/// A line that is not UTF-8 is as much a bad record as one that is not JSON: it is reported
/// as an item, and the lines after it still decode.
#[tokio::test]
async fn json_nl_survives_a_line_that_is_not_utf8() {
    let format = JsonNewLineStreamFormat::new();
    let body = b"1\n\xff\n2\n3\n";

    for chunk_size in 1..=body.len() {
        let results: Vec<Result<u32, StreamError>> =
            decode_chunked(&format, body, chunk_size).await;

        assert_eq!(results.len(), 4, "chunk size {chunk_size}");
        assert_eq!(*results[0].as_ref().unwrap(), 1);
        assert_eq!(
            results[1].as_ref().unwrap_err().kind(),
            StreamErrorKind::CodecError
        );
        assert_eq!(*results[2].as_ref().unwrap(), 2);
        assert_eq!(*results[3].as_ref().unwrap(), 3);
    }
}

#[tokio::test]
async fn content_type_negotiation() {
    use http_streams_core::StreamFormat;

    let array = JsonArrayStreamFormat::new();
    assert_eq!(array.default_content_type(), "application/json");
    assert!(array.accepts_content_type(&"application/json".parse().unwrap()));
    assert!(array.accepts_content_type(&"application/json; charset=utf-8".parse().unwrap()));
    assert!(array.accepts_content_type(&"APPLICATION/JSON".parse().unwrap()));
    assert!(array.accepts_content_type(&"application/cloudevents+json".parse().unwrap()));
    assert!(!array.accepts_content_type(&"text/json".parse().unwrap()));

    let nl = JsonNewLineStreamFormat::new();
    assert_eq!(nl.default_content_type(), "application/jsonstream");
    assert!(nl.accepts_content_type(&"application/jsonstream".parse().unwrap()));
    assert!(nl.accepts_content_type(&"application/x-ndjson".parse().unwrap()));
    // RFC 7464 uses 0x1E separators, not newlines: accepting it would mis-decode.
    assert!(!nl.accepts_content_type(&"application/json-seq".parse().unwrap()));
}

/// Like a JSON Lines record, an element that is valid JSON but not a `T` is an error item of its
/// own, and the elements after it still decode.
#[tokio::test]
async fn a_type_mismatch_in_an_element_is_an_error_item_and_decoding_continues() {
    let format = JsonArrayStreamFormat::new();
    let body = br#"[{"id":1,"name":"one"},{"id":"not a number"},{"id":3,"name":"three"}]"#;

    for chunk_size in 1..=body.len() {
        let results: Vec<Result<Item, StreamError>> =
            decode_chunked(&format, body, chunk_size).await;
        assert_eq!(results.len(), 3, "failed at chunk size {chunk_size}");
        assert_eq!(results[0].as_ref().unwrap().id, 1);
        assert_eq!(
            results[1].as_ref().unwrap_err().kind(),
            StreamErrorKind::CodecError
        );
        assert_eq!(results[2].as_ref().unwrap().id, 3);
    }
}

/// A syntax error is not an element at all: the tokeniser has lost track of the nesting, so
/// nothing after it can be framed and the stream ends.
#[tokio::test]
async fn a_syntax_error_in_an_element_ends_the_stream() {
    let format = JsonArrayStreamFormat::new();
    let body = br#"[{"id":1,"name":"one"},{"id":2,,"name":"two"},{"id":3,"name":"three"}]"#;

    for chunk_size in 1..=body.len() {
        let results: Vec<Result<Item, StreamError>> =
            decode_chunked(&format, body, chunk_size).await;
        assert_eq!(
            items_then_error(results),
            (vec![items().remove(0)], Some(StreamErrorKind::CodecError)),
            "failed at chunk size {chunk_size}"
        );
    }
}

/// A stray `}` at the top level is an error at every chunk boundary, never a panic or a
/// nesting count that wraps and corrupts the framing of the rest of the body.
#[tokio::test]
async fn a_stray_closing_brace_is_an_error_at_every_boundary() {
    let format = JsonArrayStreamFormat::new();
    let body = b"[1, }, 2]";

    for chunk_size in 1..=body.len() {
        let results: Vec<Result<u32, StreamError>> =
            decode_chunked(&format, body, chunk_size).await;
        assert!(
            results.iter().any(|r| r.is_err()),
            "failed at chunk size {chunk_size}"
        );
    }
}

/// Whitespace may surround the array; anything else, a trailing comma, or a body that stops
/// before the array closes is an error rather than a silently shorter stream.
#[tokio::test]
async fn a_bare_array_must_be_the_whole_body() {
    let format = JsonArrayStreamFormat::new();

    let padded = b" \n[1, 2]\r\n ";
    for chunk_size in 1..=padded.len() {
        let results = decode_chunked::<u32, _>(&format, padded, chunk_size).await;
        assert_eq!(
            items_then_error(results),
            (vec![1, 2], None),
            "failed at chunk size {chunk_size}"
        );
    }

    let malformed: [&[u8]; 5] = [b"x[1,2]", b"[1,2,]", b"[1,2] x", b"[1,2", b""];
    for body in malformed {
        for chunk_size in 1..=body.len().max(1) {
            let results = decode_chunked::<u32, _>(&format, body, chunk_size).await;
            assert_eq!(
                items_then_error(results).1,
                Some(StreamErrorKind::CodecError),
                "{} at chunk size {chunk_size}",
                String::from_utf8_lossy(body)
            );
        }
    }
}

#[tokio::test]
async fn a_nested_field_is_appended_to_its_parent_object() {
    let report = Report {
        total: 2,
        result: PageResult {
            page: Page { number: 1 },
        },
    };
    let format = JsonArrayStreamFormat::with_envelope(
        report,
        JsonPath::new(["result", "page", "items"]).unwrap(),
    );
    let bytes = encode(&format, items()).await;
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"{"total":2,"result":{"page":{"number":1,"items":[{"id":1,"name":"one"},{"id":2,"name":"two"}]}}}"#
    );
}

#[tokio::test]
async fn missing_objects_on_the_path_are_created() {
    let format = JsonArrayStreamFormat::with_envelope(
        Meta { total: 2 },
        JsonPath::new(["result", "page", "items"]).unwrap(),
    );
    let bytes = encode(&format, items()).await;
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"{"total":2,"result":{"page":{"items":[{"id":1,"name":"one"},{"id":2,"name":"two"}]}}}"#
    );
}

#[tokio::test]
async fn a_field_already_in_the_envelope_is_replaced_in_place() {
    let format = JsonArrayStreamFormat::with_envelope(
        response(),
        JsonPath::new(["result", "items"]).unwrap(),
    );
    let bytes = encode(&format, items()).await;
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"{"status":"ok","result":{"total":2,"items":[{"id":1,"name":"one"},{"id":2,"name":"two"}],"next":"a]}b"},"trace":[1]}"#
    );
}

#[tokio::test]
async fn at_path_encodes_only_the_objects_around_the_array() {
    let format = JsonArrayStreamFormat::at_path(JsonPath::new(["result", "items"]).unwrap());
    let bytes = encode(&format, items()).await;
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        r#"{"result":{"items":[{"id":1,"name":"one"},{"id":2,"name":"two"}]}}"#
    );
}

/// `null` is what an `Option` field serialises to when it is `None`, the likeliest way for a
/// path to run into something that is not an object.
#[tokio::test]
async fn a_non_object_on_the_path_fails_before_any_byte_is_written() {
    let format = JsonArrayStreamFormat::with_envelope(
        NoResult { result: None },
        JsonPath::new(["result", "items"]).unwrap(),
    );
    let mut encoder = StreamFormatEncode::<Item>::encoder(&format);
    let mut buf = BytesMut::new();

    let err = ItemEncoder::<Item>::prologue(&mut encoder, &mut buf).unwrap_err();
    assert_eq!(err.kind(), StreamErrorKind::CodecError);
    assert!(buf.is_empty());
}

#[tokio::test]
async fn a_nested_array_round_trips_at_every_chunk_boundary() {
    let format = JsonArrayStreamFormat::with_envelope(
        response(),
        JsonPath::new(["result", "items"]).unwrap(),
    );
    let bytes = encode(&format, items()).await;

    for chunk_size in 1..=bytes.len() {
        let decoded: Vec<Item> = unwrap_all(decode_chunked(&format, &bytes, chunk_size).await);
        assert_eq!(decoded, items(), "failed at chunk size {chunk_size}");
    }
}

#[tokio::test]
async fn max_obj_len_limits_array_elements_only() {
    let options = DecodeOptions::new().max_obj_len(64);
    let format = JsonArrayStreamFormat::at_path("items");

    let meta = "x".repeat(2 * 1024 * 1024);
    let body = format!(r#"{{"meta":"{meta}","items":[{{"id":1,"name":"one"}}]}}"#);
    let results = decode_chunked_with(&format, body.as_bytes(), 8 * 1024, &options).await;
    assert_eq!(items_then_error(results), (vec![items().remove(0)], None));

    let long_name = "x".repeat(64);
    let body = format!(r#"{{"items":[{{"id":1,"name":"{long_name}"}}]}}"#);
    let results = decode_chunked_with::<Item, _>(&format, body.as_bytes(), 8, &options).await;
    assert_eq!(
        items_then_error(results).1,
        Some(StreamErrorKind::MaxLenReachedError)
    );
}

#[test]
fn skipped_bytes_leave_the_buffer() {
    let format = JsonArrayStreamFormat::at_path("items");
    let mut codec =
        StreamFormatDecode::<Item>::framer(&format, &DecodeOptions::new().max_obj_len(64));
    let mut buf = BytesMut::from(format!(r#"{{"meta":{{"text":"{}"#, "x".repeat(4096)).as_str());

    assert!(codec.decode(&mut buf).unwrap().is_none());
    assert!(buf.is_empty());
}

#[tokio::test]
async fn a_body_without_an_array_at_the_path_is_an_error() {
    let format = JsonArrayStreamFormat::at_path(JsonPath::new(["result", "items"]).unwrap());
    let bodies = [
        r#"{"result":{"other":[1]}}"#,
        r#"{"result":{"other":"#,
        r#"{"result":{"items":{"id":1}}}"#,
        r#"{"result":null}"#,
        "[1]",
    ];
    for body in bodies {
        let results = decode_chunked::<u32, _>(&format, body.as_bytes(), body.len()).await;
        assert_eq!(
            items_then_error(results),
            (vec![], Some(StreamErrorKind::CodecError)),
            "{body}"
        );
    }
}

#[tokio::test]
async fn bad_json_after_the_array_is_reported_after_its_elements() {
    let format = JsonArrayStreamFormat::at_path("items");
    for body in [
        r#"{"items":[1,2]}x"#,
        r#"{"items":[1,2],"after":tru}"#,
        r#"{"items":[1,2]"#,
    ] {
        let results = decode_chunked::<u32, _>(&format, body.as_bytes(), body.len()).await;
        assert_eq!(
            items_then_error(results),
            (vec![1, 2], Some(StreamErrorKind::CodecError)),
            "{body}"
        );
    }
}

#[tokio::test]
async fn brackets_and_quotes_inside_skipped_strings_are_not_structure() {
    let format = JsonArrayStreamFormat::at_path("items");
    let body =
        br#"{"we[ird{":{"k\"}]":"v\\\"]}","n":[{"[":"{"}]},"items":["a\"]","b"],"tail":{"}":"]"}}"#;

    for chunk_size in 1..=body.len() {
        let decoded: Vec<String> = unwrap_all(decode_chunked(&format, body, chunk_size).await);
        assert_eq!(decoded, ["a\"]", "b"], "failed at chunk size {chunk_size}");
    }
}

/// serde_json refuses a lone surrogate in a string it deserialises but not in one it skips, so
/// a key that is valid JSON syntax can still fail to decode. It is simply not the path's key.
#[tokio::test]
async fn a_sibling_key_that_does_not_decode_is_skipped() {
    let format = JsonArrayStreamFormat::at_path("items");
    let body = br#"{"x\ud800":1,"items":[42]}"#;

    for chunk_size in 1..=body.len() {
        let results = decode_chunked::<u32, _>(&format, body, chunk_size).await;
        assert_eq!(
            items_then_error(results),
            (vec![42], None),
            "failed at chunk size {chunk_size}"
        );
    }
}

#[tokio::test]
async fn path_keys_match_escaped_keys_in_the_body() {
    let format = JsonArrayStreamFormat::at_path(JsonPath::new(["café", "a\"b"]).unwrap());
    let body = br#"{"caf\u00e9":{"a\"b":[1]}}"#;
    let results = decode_chunked::<u32, _>(&format, body, body.len()).await;
    assert_eq!(items_then_error(results), (vec![1], None));
}

/// The JSON of [`items`].
const ITEMS_JSON: &str = r#"[{"id":1,"name":"one"},{"id":2,"name":"two"}]"#;

/// What is left of the bodies below once their `items` array is cut out. Unknown fields are
/// refused, so a key left behind by the cut fails to deserialise.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Summary {
    total: u32,
    next: String,
}

fn summary() -> Summary {
    Summary {
        total: 2,
        next: "b".into(),
    }
}

/// [`Response`] without its items.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponseEnvelope {
    status: String,
    result: ListingEnvelope,
    trace: Vec<u32>,
}

/// [`Listing`] without its items.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListingEnvelope {
    total: u32,
    next: String,
}

#[tokio::test]
async fn the_envelope_is_the_body_without_the_arrays_member() {
    let bodies = [
        format!(r#"{{"total":2, "items" :{ITEMS_JSON} ,"next":"b"}}"#),
        format!(r#"{{ "items":{ITEMS_JSON} ,"total":2,"next":"b"}}"#),
        format!(r#"{{"total":2,"next":"b" , "items":{ITEMS_JSON} }}"#),
    ];
    for body in bodies {
        for chunk_size in 1..=body.len() {
            let (elements, envelope) = decode_with_envelope_chunked::<Summary, Item>(
                "items",
                body.as_bytes(),
                chunk_size,
                &DecodeOptions::new(),
            )
            .await;
            assert_eq!(
                (unwrap_all(elements), envelope.unwrap()),
                (items(), summary()),
                "{body} at chunk size {chunk_size}"
            );
        }
    }
}

#[tokio::test]
async fn an_envelope_round_trips_through_a_nested_path() {
    let path: JsonPath = ["result", "items"].into();
    let format = JsonArrayStreamFormat::with_envelope(response(), path.clone());
    let bytes = encode(&format, items()).await;
    let expected = ResponseEnvelope {
        status: "ok".into(),
        result: ListingEnvelope {
            total: 2,
            next: "a]}b".into(),
        },
        trace: vec![1],
    };

    for chunk_size in 1..=bytes.len() {
        let (elements, envelope) = decode_with_envelope_chunked::<ResponseEnvelope, Item>(
            path.clone(),
            &bytes,
            chunk_size,
            &DecodeOptions::new(),
        )
        .await;
        assert_eq!(unwrap_all(elements), items(), "chunk size {chunk_size}");
        assert_eq!(envelope.unwrap(), expected, "chunk size {chunk_size}");
    }
}

/// Objects on the way to the array stay in the envelope, empty if the array was all they held.
#[tokio::test]
async fn an_array_that_was_the_only_member_leaves_an_empty_object() {
    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Nothing {}

    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Wrapped {
        result: Nothing,
        total: u32,
    }

    let body = br#"{"items":[1,2]}"#;
    for chunk_size in 1..=body.len() {
        let (elements, envelope) = decode_with_envelope_chunked::<Nothing, u32>(
            "items",
            body,
            chunk_size,
            &DecodeOptions::new(),
        )
        .await;
        assert_eq!(
            (unwrap_all(elements), envelope.unwrap()),
            (vec![1, 2], Nothing {}),
            "failed at chunk size {chunk_size}"
        );
    }

    let body = br#"{"result":{"items":[1,2]},"total":2}"#;
    for chunk_size in 1..=body.len() {
        let (elements, envelope) = decode_with_envelope_chunked::<Wrapped, u32>(
            ["result", "items"],
            body,
            chunk_size,
            &DecodeOptions::new(),
        )
        .await;
        assert_eq!(
            (unwrap_all(elements), envelope.unwrap()),
            (
                vec![1, 2],
                Wrapped {
                    result: Nothing {},
                    total: 2
                }
            ),
            "failed at chunk size {chunk_size}"
        );
    }
}

#[tokio::test]
async fn an_element_that_does_not_deserialise_leaves_the_envelope_intact() {
    let body = br#"{"total":2,"items":[1,"x",3],"next":"b"}"#;
    for chunk_size in 1..=body.len() {
        let (elements, envelope) = decode_with_envelope_chunked::<Summary, u32>(
            "items",
            body,
            chunk_size,
            &DecodeOptions::new(),
        )
        .await;
        let kinds: Vec<_> = elements
            .iter()
            .map(|element| element.as_ref().map_err(StreamError::kind))
            .collect();
        assert_eq!(
            kinds,
            [Ok(&1), Err(StreamErrorKind::CodecError), Ok(&3)],
            "chunk size {chunk_size}"
        );
        assert_eq!(envelope.unwrap(), summary(), "chunk size {chunk_size}");
    }
}

#[tokio::test]
async fn the_envelope_counts_against_max_obj_len_like_an_element() {
    let options = DecodeOptions::new().max_obj_len(64);

    let next = "x".repeat(20);
    let fits = format!(r#"{{"total":2,"items":{ITEMS_JSON},"next":"{next}"}}"#);
    let (elements, envelope) =
        decode_with_envelope_chunked::<Summary, Item>("items", fits.as_bytes(), 8, &options).await;
    assert_eq!(
        (unwrap_all(elements), envelope.unwrap()),
        (items(), Summary { total: 2, next })
    );

    let next = "x".repeat(64);
    let too_long = format!(r#"{{"total":2,"next":"{next}","items":{ITEMS_JSON}}}"#);
    let (elements, envelope) =
        decode_with_envelope_chunked::<Summary, Item>("items", too_long.as_bytes(), 8, &options)
            .await;
    assert_eq!(
        items_then_error(elements),
        (vec![], Some(StreamErrorKind::MaxLenReachedError))
    );
    assert_eq!(envelope.unwrap_err().kind(), StreamErrorKind::CodecError);
}

/// The caller reads the stream's error and then the envelope while still holding the stream.
#[tokio::test]
async fn an_error_ending_the_stream_fails_the_envelope_without_dropping_it() {
    let body = format!(r#"{{"total":2,"items":{ITEMS_JSON}}}"#);
    let (elements, envelope) = decode_json_array_with_envelope::<Summary, Item, _>(
        chunked(body.as_bytes(), 8),
        "items",
        &DecodeOptions::new().max_obj_len(8),
    );
    let mut elements = Box::pin(elements);
    while elements.next().await.is_some_and(|element| element.is_ok()) {}

    assert_eq!(
        envelope.await.unwrap_err().kind(),
        StreamErrorKind::CodecError
    );
}

#[tokio::test]
async fn dropping_the_elements_before_their_end_fails_the_envelope() {
    let body = format!(r#"{{"total":2,"items":{ITEMS_JSON},"next":"b"}}"#);
    let (elements, envelope) = decode_json_array_with_envelope::<Summary, Item, _>(
        chunked(body.as_bytes(), 8),
        "items",
        &DecodeOptions::new(),
    );
    let mut elements = Box::pin(elements);

    assert_eq!(elements.next().await.unwrap().unwrap(), items().remove(0));
    drop(elements);
    assert_eq!(
        envelope.await.unwrap_err().kind(),
        StreamErrorKind::CodecError
    );
}

#[tokio::test]
async fn a_truncated_body_fails_the_elements_and_the_envelope() {
    let bodies: [(&str, Vec<u32>); 2] = [
        (r#"{"total":2,"items":[1,2"#, vec![1]),
        (r#"{"total":2,"items":[1,2],"next":"#, vec![1, 2]),
    ];
    for (body, decoded) in bodies {
        for chunk_size in 1..=body.len() {
            let (elements, envelope) = decode_with_envelope_chunked::<Summary, u32>(
                "items",
                body.as_bytes(),
                chunk_size,
                &DecodeOptions::new(),
            )
            .await;
            assert_eq!(
                items_then_error(elements),
                (decoded.clone(), Some(StreamErrorKind::CodecError)),
                "{body} at chunk size {chunk_size}"
            );
            assert_eq!(
                envelope.unwrap_err().kind(),
                StreamErrorKind::CodecError,
                "{body} at chunk size {chunk_size}"
            );
        }
    }
}
