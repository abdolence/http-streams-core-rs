#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

//! Framework-neutral building blocks for streaming HTTP bodies as sequences of items.
//!
//! This crate holds the parts that are the same whichever HTTP library is in use: the wire
//! formats (encoding *and* decoding), the error type, and the progress/observability state
//! machine. It knows nothing about any specific client or server.
//!
//! You are unlikely to depend on it directly. It backs:
//!
//! - [axum-streams](https://github.com/abdolence/axum-streams-rs): server side
//! - [reqwest-streams](https://github.com/abdolence/reqwest-streams-rs): client side
//!
//! Both re-export the types they expose, so downstream code names them through those crates
//! rather than here.
//!
//! # Why this crate exists
//!
//! It was extracted from those two, which had grown up as a pair: one encoding response bodies
//! on the server, the other decoding them on the client. Adding streaming *request* bodies
//! meant each needed what the other already had, and the two had by then also grown
//! near-identical progress and error handling independently. The shared parts moved here so a
//! body encoded by one is decoded by the same code in the other.
//!
//! # Features
//!
//! **Note:** the `default` features do not include any formats.
//!
//! - `json`: JSON array, as the whole body or at a path of object keys inside it, and JSON Lines
//!   (JSONL)
//! - `csv`: CSV
//! - `protobuf`: length-prefixed Protobuf
//! - `arrow`: Apache Arrow IPC
//! - `bytes`: raw bytes, optionally delimited
//! - `text`: UTF-8 text, optionally delimited; enables `bytes`
//! - `tracing`: report progress and errors through [tracing]
//!
//! Every format both encodes and decodes.
//!
//! # Bytes and text
//!
//! `BytesStreamFormat` and `TextStreamFormat` split a body into items on an optional delimiter.
//! Items are not escaped, so an item that holds the delimiter, or ends in part of a delimiter
//! that overlaps itself, decodes as more than one. The rustdoc of `BytesStreamFormat` has the
//! rest.
//!
//! [tracing]: https://docs.rs/tracing

#[macro_use]
mod macros;

pub mod buffer;
pub mod error;
pub mod format;
pub mod progress;
pub mod stream;

cfg_arrow! {
    pub use arrow_format::{ArrowIpcEncoder, ArrowRecordBatchIpcStreamFormat};
    pub use arrow_ipc_codec::ArrowIpcCodec;
    mod arrow_format;
    mod arrow_ipc_codec;
}

cfg_protobuf! {
    pub use protobuf_format::{ProtobufEncoder, ProtobufParser, ProtobufStreamFormat};
    pub use protobuf_len_codec::ProtobufLenPrefixCodec;
    mod protobuf_format;
    mod protobuf_len_codec;
}

cfg_bytes! {
    pub use bytes_format::{BytesEncoder, BytesStreamFormat};
    pub use bytes_frame_codec::BytesFrameCodec;
    mod bytes_format;
    mod bytes_frame_codec;
}

cfg_text! {
    pub use text_format::{TextParser, TextStreamFormat};
    mod text_format;
}

cfg_csv! {
    pub use csv_format::{CsvEncoder, CsvParser, CsvStreamFormat};
    pub use csv_record_codec::{CsvFrameConfig, CsvRecordCodec};
    /// Re-exported so callers can configure [`CsvStreamFormat`] without depending on `csv`.
    pub use csv::{QuoteStyle, Terminator};
    mod csv_format;
    mod csv_record_codec;
}

cfg_json! {
    pub use json_formats::{
        JsonArrayEncoder, JsonArrayStreamFormat, JsonNewLineEncoder, JsonNewLineStreamFormat,
        JsonParser,
    };
    pub use json_array_codec::{decode_json_array_with_envelope, JsonArrayCodec};
    pub use json_nl_codec::JsonNewLineCodec;
    pub use envelope::{EmptyJsonPathError, JsonPath};
    pub mod envelope;
    mod json_array_codec;
    mod json_cursor;
    mod json_formats;
    mod json_nl_codec;
}

pub use buffer::{buffer_bytes, buffer_ready_items};
pub use error::{StreamError, StreamErrorKind};
pub use format::{
    DecodeOptions, DefaultFormat, FrameParser, IdentityParser, ItemEncoder, StreamFormat,
    StreamFormatDecode, StreamFormatEncode, DEFAULT_BUF_CAPACITY,
};
/// Re-exported so that formats and their callers name the `mime` version
/// [`StreamFormat::accepts_content_type`] takes.
pub use mime;
pub use progress::{
    count_bytes, count_items, instrument, Counting, Direction, ErrorInfo, Progress, ProgressItem,
    ProgressOptions, Side, StreamContext, StreamErrorHandler, StreamOutcome, StreamProgress,
    StreamProgressHandler, DEFAULT_PROGRESS_INTERVAL,
};
pub use stream::{decode_stream, encode_stream};

/// Alias for the [`Result`] type produced by streaming a body in either direction.
pub type StreamResult<T> = std::result::Result<T, StreamError>;
