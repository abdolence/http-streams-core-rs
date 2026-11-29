//! Placing a streamed JSON array inside a surrounding JSON document.

use std::fmt;

/// A path of object keys from the root of a JSON document to the streamed array.
///
/// `["result", "page", "items"]` names the array in `{"result":{"page":{"items":[…]}}}`. Keys
/// are literal: a `.`, `[` or `"` in a key is part of that key, never a separator or an escape.
///
/// An array of keys, or a single key as a string, converts into a path. An empty array does not
/// compile. Keys known only at run time go through [`JsonPath::new`], which can fail.
///
/// ```
/// use http_streams_core::JsonPath;
///
/// let nested: JsonPath = ["result", "page", "items"].into();
/// let top_level: JsonPath = "items".into();
/// let from_runtime_keys = JsonPath::new(vec!["result".to_string(), "items".to_string()])?;
/// # Ok::<(), http_streams_core::EmptyJsonPathError>(())
/// ```
///
/// ```compile_fail
/// use http_streams_core::JsonPath;
///
/// let _: JsonPath = [""; 0].into();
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

impl<const N: usize> From<[&str; N]> for JsonPath {
    fn from(keys: [&str; N]) -> Self {
        const { assert!(N > 0, "a JSON path needs at least one key") };
        Self {
            segments: keys.into_iter().map(str::to_string).collect(),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_array_literal_is_the_same_path_as_new() {
        let literal: JsonPath = ["result", "page", "items"].into();
        assert_eq!(Ok(literal), JsonPath::new(["result", "page", "items"]));
    }

    #[test]
    fn an_empty_path_is_rejected() {
        assert_eq!(JsonPath::new(Vec::<String>::new()), Err(EmptyJsonPathError));
    }
}
