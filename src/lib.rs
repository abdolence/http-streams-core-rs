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
//! `BytesStreamFormat` and `TextStreamFormat` frame their items with an optional delimiter. Text
//! is the same framing over `String` items, with a UTF-8 check on the way in. Neither has a
//! delimiter by default, so items are written back to back.
//!
//! - `with_delimiter` writes the delimiter after every item: `a\nb\n`.
//! - `with_separator` writes it between items: `a\nb`.
//!
//! The decoder reads either shape. It splits the body on the delimiter, strips it, and yields
//! the bytes after the last one as the last item. Items are not escaped, so an item that holds
//! the delimiter decodes as two.
//!
//! [`DecodeOptions::max_obj_len`] limits the length of each frame. When no delimiter arrives
//! within it, the bytes so far are yielded as one item and decoding continues; this is not an
//! error. A text frame cut this way ends on the last whole character. With no delimiter, every
//! frame is exactly `max_obj_len` bytes except the last, so with the default limit the whole
//! body is one item.
//!
//! [tracing]: https://docs.rs/tracing
//! [`DecodeOptions::max_obj_len`]: format::DecodeOptions::max_obj_len

#[macro_use]
mod macros;

pub mod buffer;
pub mod content_type;
pub mod envelope;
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
    pub use protobuf_format::{ProtobufEncoder, ProtobufStreamFormat};
    pub use protobuf_len_codec::ProtobufLenPrefixCodec;
    mod protobuf_format;
    mod protobuf_len_codec;
}

cfg_bytes! {
    pub use bytes_format::{BytesEncoder, BytesStreamFormat, EmptyDelimiterError};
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
    };
    pub use json_array_codec::JsonArrayCodec;
    pub use json_nl_codec::JsonNewLineCodec;
    mod json_array_codec;
    mod json_formats;
    mod json_nl_codec;
    mod json_path_cursor;
}

pub use buffer::{buffer_bytes, buffer_ready_items};
pub use content_type::ContentType;
pub use envelope::{EmptyJsonPathError, JsonPath, StreamFormatEnvelope};
pub use error::{StreamError, StreamErrorKind};
pub use format::{
    DecodeOptions, DefaultFormat, FrameParser, IdentityParser, ItemEncoder, StreamFormat,
    StreamFormatDecode, StreamFormatEncode, DEFAULT_BUF_CAPACITY,
};
pub use progress::{
    count_bytes, count_items, instrument, Counting, Direction, ErrorInfo, Progress, ProgressItem,
    ProgressOptions, Side, StreamContext, StreamErrorHandler, StreamOutcome, StreamProgress,
    StreamProgressHandler, DEFAULT_PROGRESS_INTERVAL,
};
pub use stream::{decode_stream, encode_stream};

/// Alias for the [`Result`] type produced by streaming a body in either direction.
pub type StreamResult<T> = std::result::Result<T, StreamError>;
