#![cfg(feature = "arrow")]
use arrow::array::{ArrayRef, Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use futures::StreamExt;
use http_streams_core::format::{DecodeOptions, StreamFormatDecode, StreamFormatEncode};
use http_streams_core::{
    decode_stream, encode_stream, ArrowRecordBatchIpcStreamFormat, StreamError, StreamErrorKind,
};
use std::sync::Arc;

fn format() -> ArrowRecordBatchIpcStreamFormat {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    ArrowRecordBatchIpcStreamFormat::new(schema)
}

/// `count` batches of `rows` rows each.
fn batches(count: usize, rows: i32) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    (0..count)
        .map(|_| {
            let column: ArrayRef = Arc::new(Int32Array::from((0..rows).collect::<Vec<_>>()));
            RecordBatch::try_new(schema.clone(), vec![column]).unwrap()
        })
        .collect()
}

async fn encode(batches: Vec<RecordBatch>) -> Vec<u8> {
    let format = format();
    let source = futures::stream::iter(batches.into_iter().map(Ok::<_, StreamError>));
    let mut encoded = Vec::new();
    let mut stream = Box::pin(encode_stream(
        source,
        StreamFormatEncode::<RecordBatch>::encoder(&format),
    ));
    while let Some(chunk) = stream.next().await {
        encoded.extend_from_slice(&chunk.unwrap());
    }
    encoded
}

async fn decode(
    body: &[u8],
    chunk_size: usize,
    max_obj_len: usize,
) -> Vec<Result<RecordBatch, StreamError>> {
    let format = format();
    let chunks: Vec<Result<Bytes, std::io::Error>> = body
        .chunks(chunk_size)
        .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
        .collect();
    let options = DecodeOptions::new().max_obj_len(max_obj_len);
    Box::pin(decode_stream(
        futures::stream::iter(chunks),
        StreamFormatDecode::<RecordBatch>::framer(&format, &options),
        StreamFormatDecode::<RecordBatch>::parser(&format),
        &options,
    ))
    .collect()
    .await
}

/// The limit counts a batch's own bytes, not the buffer it arrived in: this body is 63 chunks,
/// so counting each call's whole buffer would sum to roughly 15 MB against a 600 KB limit.
#[tokio::test]
async fn a_large_batch_does_not_trip_a_far_larger_limit() {
    let body = encode(batches(1, 125_000)).await;

    let results = decode(&body, 8 * 1024, 600 * 1024).await;

    assert_eq!(results.len(), 1);
    assert!(results[0].is_ok());
}

/// Every batch is within the limit though the body as a whole is far over it: the count
/// restarts with each batch, in whatever sized pieces the body arrives.
#[tokio::test]
async fn batches_under_the_limit_are_not_counted_together() {
    let body = encode(batches(8, 10)).await;
    let max_obj_len = 600;
    assert!(
        body.len() > 2 * max_obj_len,
        "the body is {} bytes",
        body.len()
    );

    for chunk_size in [1, 7, 64, 1024, body.len()] {
        let results = decode(&body, chunk_size, max_obj_len).await;

        assert_eq!(results.len(), 8, "chunk size {chunk_size}");
        assert!(results.iter().all(Result::is_ok), "chunk size {chunk_size}");
    }
}

/// A batch over the limit is rejected however the body is cut, including when it arrives in
/// one piece and the call that completes the batch is the only one that sees its bytes.
#[tokio::test]
async fn a_batch_over_the_limit_is_rejected_at_every_chunk_size() {
    let body = encode(batches(1, 1000)).await;
    let max_obj_len = 64;

    for chunk_size in [1, 7, 64, 1024, body.len()] {
        let results = decode(&body, chunk_size, max_obj_len).await;

        let last = results.last().expect("the stream ends with an error");
        assert_eq!(
            last.as_ref().unwrap_err().kind(),
            StreamErrorKind::MaxLenReachedError,
            "chunk size {chunk_size}"
        );
        assert!(
            results.iter().all(Result::is_err),
            "no batch decodes at chunk size {chunk_size}"
        );
    }
}
