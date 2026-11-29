//! Placing a streamed JSON array inside a surrounding JSON document.

use std::fmt;

/// A path of object keys from the root of a JSON document to the streamed array.
///
/// `JsonPath::new(["result", "page", "items"])` names the array in
/// `{"result":{"page":{"items":[…]}}}`. Keys are literal: a `.`, `[` or `"` in a key is part of
/// that key, never a separator or an escape.
///
/// A single key converts from a string, so `"items".into()` names a top-level field.
///
/// ```
/// use http_streams_core::JsonPath;
///
/// let nested = JsonPath::new(["result", "page", "items"])?;
/// let top_level: JsonPath = "items".into();
/// # Ok::<(), http_streams_core::EmptyJsonPathError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct JsonPath {
    segments: Vec<String>,
}

impl JsonPath {
    /// A path through the given keys, outermost first.
    ///
    /// Fails if there are no keys: an array at the root of the document needs no path.
    pub fn new<I>(keys: I) -> Result<Self, EmptyJsonPathError>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        let segments: Vec<String> = keys.into_iter().map(Into::into).collect();
        if segments.is_empty() {
            return Err(EmptyJsonPathError);
        }
        Ok(Self { segments })
    }

    #[cfg(feature = "json")]
    pub(crate) fn segments(&self) -> &[String] {
        &self.segments
    }
}

impl From<&str> for JsonPath {
    fn from(key: &str) -> Self {
        Self {
            segments: vec![key.to_string()],
        }
    }
}

impl From<String> for JsonPath {
    fn from(key: String) -> Self {
        Self {
            segments: vec![key],
        }
    }
}

/// The keys joined by `.`, for messages. Ambiguous when a key itself contains a `.`.
impl fmt::Display for JsonPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.segments.join("."))
    }
}

/// [`JsonPath::new`] was given no keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmptyJsonPathError;

impl fmt::Display for EmptyJsonPathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON path needs at least one key")
    }
}

impl std::error::Error for EmptyJsonPathError {}

/// An object to wrap a streamed JSON array in.
///
/// The array is emitted at `path` inside `object`, so
/// `StreamFormatEnvelope { object: Meta { total: 3 }, path: "items".into() }` produces
/// `{"total":3,"items":[…]}`. See `JsonArrayStreamFormat::with_envelope` for where the array
/// goes when `object` already has a value at `path`, or lacks the objects on the way to it.
#[derive(Debug, Clone)]
pub struct StreamFormatEnvelope<E> {
    /// The object to wrap the array in.
    pub object: E,
    /// Where in `object` the array is emitted.
    pub path: JsonPath,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_path_is_rejected() {
        assert_eq!(JsonPath::new(Vec::<String>::new()), Err(EmptyJsonPathError));
    }
}
