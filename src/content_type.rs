//! A deliberately tiny media-type parser.
//!
//! Only what content-type negotiation for streamed bodies actually needs: the essence
//! (`type/subtype`) compared case-insensitively, the `charset` parameter, and awareness of
//! the structured-suffix convention (`application/cloudevents+json`). Other parameters are
//! ignored. Not the `mime` crate: neither dependent crate pulls it in today, and this is a
//! few dozen lines.

/// A parsed `Content-Type` header value, borrowed from the header it came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContentType<'a> {
    essence: &'a str,
    parameters: &'a str,
}

impl<'a> ContentType<'a> {
    /// Parse a raw header value, keeping its parameters (`; charset=utf-8` and friends) for
    /// [`charset`](Self::charset).
    ///
    /// Never fails: a value this cannot make sense of simply matches nothing.
    pub fn parse(raw: &'a str) -> Self {
        let (essence, parameters) = raw.split_once(';').unwrap_or((raw, ""));
        Self {
            essence: essence.trim(),
            parameters,
        }
    }

    /// The `type/subtype`, with parameters and surrounding whitespace removed.
    pub fn essence(&self) -> &'a str {
        self.essence
    }

    /// The value of the `charset` parameter, unquoted, exactly as the header spelled it.
    ///
    /// The parameter name is matched ignoring ASCII case and whitespace around `;` and `=` is
    /// ignored. When the parameter repeats, the first one wins. `None` when there is none.
    pub fn charset(&self) -> Option<&'a str> {
        let mut rest = self.parameters;
        while !rest.is_empty() {
            let (parameter, remainder) = split_parameter(rest);
            rest = remainder;
            if let Some((name, value)) = parameter.split_once('=') {
                if name.trim().eq_ignore_ascii_case("charset") {
                    let value = value.trim();
                    return Some(
                        value
                            .strip_prefix('"')
                            .and_then(|quoted| quoted.strip_suffix('"'))
                            .unwrap_or(value),
                    );
                }
            }
        }
        None
    }

    /// Whether the essence equals `other`, ignoring ASCII case.
    ///
    /// RFC 9110 makes type and subtype case-insensitive, so `APPLICATION/JSON` matches.
    pub fn matches(&self, other: &str) -> bool {
        self.essence.eq_ignore_ascii_case(other)
    }

    /// Whether the essence equals any of `candidates`, ignoring ASCII case.
    pub fn matches_any(&self, candidates: &[&str]) -> bool {
        candidates.iter().any(|c| self.matches(c))
    }

    /// The part after `/`, e.g. `cloudevents+json` for `application/cloudevents+json`.
    pub fn subtype(&self) -> &'a str {
        match self.essence.split_once('/') {
            Some((_, sub)) => sub,
            None => "",
        }
    }

    /// Whether the subtype carries the structured suffix `+<suffix>`.
    ///
    /// `application/cloudevents+json` has the `json` suffix; `application/json` does not.
    pub fn has_suffix(&self, suffix: &str) -> bool {
        match self.subtype().rsplit_once('+') {
            Some((_, s)) => s.eq_ignore_ascii_case(suffix),
            None => false,
        }
    }
}

/// Splits off the first parameter at a `;` that is not inside a quoted string, so that
/// `note="a;charset=utf-16"` is one parameter, not two.
fn split_parameter(parameters: &str) -> (&str, &str) {
    let mut in_quotes = false;
    let mut escaped = false;
    for (index, character) in parameters.char_indices() {
        match character {
            _ if escaped => escaped = false,
            '\\' if in_quotes => escaped = true,
            '"' => in_quotes = !in_quotes,
            ';' if !in_quotes => return (&parameters[..index], &parameters[index + 1..]),
            _ => {}
        }
    }
    (parameters, "")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_parameters_and_whitespace() {
        assert_eq!(
            ContentType::parse("application/json").essence(),
            "application/json"
        );
        assert_eq!(
            ContentType::parse("application/json; charset=utf-8").essence(),
            "application/json"
        );
        assert_eq!(
            ContentType::parse("application/json;charset=utf-8").essence(),
            "application/json"
        );
        assert_eq!(ContentType::parse("  text/csv  ").essence(), "text/csv");
    }

    #[test]
    fn matching_ignores_case() {
        assert!(ContentType::parse("APPLICATION/JSON").matches("application/json"));
        assert!(ContentType::parse("application/json").matches("Application/Json"));
        assert!(!ContentType::parse("text/json").matches("application/json"));
    }

    #[test]
    fn matches_any_of_a_set() {
        let ct = ContentType::parse("application/x-ndjson");
        assert!(ct.matches_any(&["application/jsonstream", "application/x-ndjson"]));
        assert!(!ct.matches_any(&["application/json", "text/csv"]));
    }

    #[test]
    fn structured_suffix() {
        assert!(ContentType::parse("application/cloudevents+json").has_suffix("json"));
        assert!(ContentType::parse("application/vnd.foo+JSON").has_suffix("json"));
        assert!(!ContentType::parse("application/json").has_suffix("json"));
        assert!(!ContentType::parse("text/csv").has_suffix("json"));
    }

    #[test]
    fn charset_is_read_from_the_parameters() {
        for (raw, expected) in [
            ("text/plain", None),
            ("text/plain;", None),
            ("text/plain; format=flowed", None),
            ("text/plain; charset=utf-8", Some("utf-8")),
            ("text/plain;charset=UTF-8", Some("UTF-8")),
            ("text/plain ; CharSet = utf-16le ", Some("utf-16le")),
            ("text/plain; charset=\"utf-8\"", Some("utf-8")),
            (
                "text/plain; format=flowed; charset=iso-8859-1",
                Some("iso-8859-1"),
            ),
            (
                "text/plain; note=\"a;charset=utf-16\"; charset=utf-8",
                Some("utf-8"),
            ),
            ("text/plain; charset=utf-8; charset=utf-16", Some("utf-8")),
            ("text/plain; charset=", Some("")),
        ] {
            assert_eq!(ContentType::parse(raw).charset(), expected, "{raw}");
        }
    }

    #[test]
    fn nonsense_matches_nothing() {
        let ct = ContentType::parse("");
        assert_eq!(ct.essence(), "");
        assert_eq!(ct.subtype(), "");
        assert!(!ct.matches("application/json"));
        assert!(!ct.has_suffix("json"));
        assert_eq!(ct.charset(), None);
    }
}
