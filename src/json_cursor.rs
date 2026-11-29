//! Following a [`JsonPath`] through a JSON document that arrives a few bytes at a time.
//!
//! One tokeniser checks every byte of the document, whether it belongs to the streamed array or
//! to a value around it that is skipped, so both are held to the same grammar. The decoder runs
//! the cursor over the body a buffer at a time; the encoder asks it where the array goes in the
//! serialised envelope.

use crate::envelope::JsonPath;
use crate::error::StreamError;
use bytes::{Buf, BytesMut};
use std::ops::Range;

/// How much deeper than the array the document may nest.
///
/// A skipped value is not buffered, but each level it opens costs the tokeniser a byte of state,
/// so without a bound a body of `[[[[…` would grow that state as fast as an unlimited buffer.
const MAX_NESTING_BELOW_ARRAY: usize = 128;

/// `\u0041` spells one byte of a key in six, the longest any escape takes. A key whose raw
/// bytes exceed six per byte of a path key, plus its quotes, cannot be equal to it.
const MAX_ESCAPED_BYTES_PER_KEY_BYTE: usize = 6;

/// Where the array goes in a serialised envelope.
pub enum ArraySlot {
    /// The envelope has a value at the path, at these bytes, and the array takes its place.
    Value(Range<usize>),
    /// The object the first `level` keys of the path lead to has no next key. Its `}` is at
    /// `object_end`, and the rest of the path goes just before it.
    Missing {
        level: usize,
        object_end: usize,
        has_members: bool,
    },
}

impl ArraySlot {
    /// The slot for the array at `path` in `document`, which must be a whole JSON value.
    pub fn find(document: &[u8], path: &JsonPath) -> Result<Self, StreamError> {
        let mut cursor = JsonCursor::new(Some(path.clone()), usize::MAX);
        let mut value_start = 0;
        while let Some(event) = cursor.next_event(document)? {
            match event {
                PathEvent::TargetStart { .. } => value_start = cursor.scanned - 1,
                PathEvent::TargetEnd => return Ok(Self::Value(value_start..cursor.scanned)),
                PathEvent::KeyMissing { level, has_members } => {
                    return Ok(Self::Missing {
                        level,
                        object_end: cursor.scanned - 1,
                        has_members,
                    })
                }
                PathEvent::ElementStart | PathEvent::ElementEnd => {}
            }
        }
        Err(cursor.unfinished_error())
    }
}

/// What the cursor found, reported right after the byte that showed it.
enum PathEvent {
    /// The value at the path has started with the byte just consumed.
    TargetStart { is_array: bool },
    /// The value at the path has ended with the bytes consumed so far.
    TargetEnd,
    /// A value directly inside the one at the path has started with the byte just consumed.
    ElementStart,
    /// That value has ended with the bytes consumed so far.
    ElementEnd,
    /// The object the first `level` keys of the path lead to closed, with the `}` just consumed,
    /// without holding the next key.
    KeyMissing { level: usize, has_members: bool },
}

#[derive(Debug, Clone, Copy)]
enum Phase {
    /// The next value at `level` is the one the first `level` keys of the path lead to.
    Expecting {
        level: usize,
    },
    /// Inside the object the first `level` keys lead to, looking for the key at `level`.
    Seeking {
        level: usize,
        has_members: bool,
    },
    /// Inside the value at the path, between its elements.
    InTarget,
    InElement,
    AfterTarget,
}

/// Splits the elements of a JSON array off the front of a growing buffer, checking the rest of
/// the document as it passes.
///
/// The cursor owns everything it needs between calls, so a caller feeds it whatever bytes have
/// arrived, however they are chunked, and gets the same elements and the same errors.
#[derive(Debug, Clone)]
pub struct JsonCursor {
    tokenizer: Tokenizer,
    path: Option<JsonPath>,
    phase: Phase,
    /// The raw bytes, quotes included, of a key that may be the next one on the path.
    key: Option<Vec<u8>>,
    /// Bytes at the front of the buffer that have been stepped through.
    scanned: usize,
    /// The longest element allowed, in bytes, and the longest envelope.
    max_length: usize,
    /// The document outside the array, when the caller wants it.
    envelope: Option<Envelope>,
}

/// The document without the array's member, which is the array's key, the array, and one comma
/// next to them.
#[derive(Debug, Clone, Default)]
struct Envelope {
    bytes: Vec<u8>,
    /// Where the array's member starts in `bytes`, with the separator before it, should the next
    /// key of the object holding the array be the array's: just past the object's `{` or the
    /// value of its last member.
    member_start: usize,
    /// The array's member was the first in its object, so the comma after it goes instead.
    skip_comma: bool,
}

impl Envelope {
    fn push(&mut self, byte: u8, max_length: usize) -> Result<(), StreamError> {
        if self.skip_comma && !byte.is_ascii_whitespace() {
            self.skip_comma = false;
            if byte == b',' {
                return Ok(());
            }
        }
        if self.bytes.len() == max_length {
            return Err(StreamError::max_len_reached(format!(
                "the JSON around the array is longer than {max_length} bytes"
            )));
        }
        self.bytes.push(byte);
        Ok(())
    }

    fn mark_member_start(&mut self) {
        self.member_start = self.bytes.len();
    }

    fn cut_member(&mut self, is_first: bool) {
        self.bytes.truncate(self.member_start);
        self.skip_comma = is_first;
    }
}

impl JsonCursor {
    /// A cursor for the array at `path`, or for the root value when there is no path, that
    /// refuses an element longer than `max_length` bytes.
    pub fn new(path: Option<JsonPath>, max_length: usize) -> Self {
        let array_level = path.as_ref().map_or(0, |path| path.segments().len());
        Self {
            tokenizer: Tokenizer::new(array_level + 1 + MAX_NESTING_BELOW_ARRAY),
            path,
            phase: Phase::Expecting { level: 0 },
            key: None,
            scanned: 0,
            max_length,
            envelope: None,
        }
    }

    /// A cursor like [`new`](Self::new) that also keeps the document outside the array, without
    /// the array's member, and refuses it too past `max_length` bytes.
    pub fn keeping_envelope(path: JsonPath, max_length: usize) -> Self {
        Self {
            envelope: Some(Envelope::default()),
            ..Self::new(Some(path), max_length)
        }
    }

    /// Splits the next whole element of the array off the front of `buf`.
    ///
    /// The bytes before it are checked and dropped from `buf`. When `buf` ends inside an
    /// element, that element's bytes so far stay in `buf` for the next call, and nothing else
    /// does.
    pub fn next_element(&mut self, buf: &mut BytesMut) -> Result<Option<BytesMut>, StreamError> {
        while let Some(event) = self.next_event(buf)? {
            match event {
                PathEvent::ElementStart => {
                    buf.advance(self.scanned - 1);
                    self.scanned = 1;
                }
                PathEvent::ElementEnd => {
                    let element = buf.split_to(self.scanned);
                    self.scanned = 0;
                    self.check_element_length(element.len())?;
                    return Ok(Some(element));
                }
                PathEvent::TargetStart { is_array: false } => return Err(self.not_an_array_error()),
                PathEvent::KeyMissing { .. } => return Err(self.key_missing_error()),
                PathEvent::TargetStart { is_array: true } | PathEvent::TargetEnd => {}
            }
        }

        if matches!(self.phase, Phase::InElement) {
            self.check_element_length(self.scanned)?;
        } else {
            buf.advance(self.scanned);
            self.scanned = 0;
        }
        Ok(None)
    }

    /// Fails unless the document is complete, for when the body has ended.
    pub fn finish(&self) -> Result<(), StreamError> {
        if self.tokenizer.is_complete() {
            Ok(())
        } else {
            Err(self.unfinished_error())
        }
    }

    /// The envelope kept so far, if this cursor keeps one. It is whole once [`finish`] succeeds.
    ///
    /// [`finish`]: Self::finish
    pub fn take_envelope(&mut self) -> Option<Vec<u8>> {
        self.envelope.take().map(|envelope| envelope.bytes)
    }

    /// Steps through `input` from the cursor's place, stopping right after the first event or at
    /// the end of `input`.
    ///
    /// After an end event the cursor is just past the value's last byte, and after a start event
    /// just past its first.
    fn next_event(&mut self, input: &[u8]) -> Result<Option<PathEvent>, StreamError> {
        while let Some(&byte) = input.get(self.scanned) {
            let token = self.tokenizer.step(byte)?;
            if !matches!(token, Token::NumberEnd { .. }) {
                self.scanned += 1;
                self.keep(byte)?;
            }
            if let Some(event) = self.follow(token, byte)? {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }

    /// Adds a byte just consumed to the envelope, unless it belongs to the array's member.
    fn keep(&mut self, byte: u8) -> Result<(), StreamError> {
        let array_level = self.segments().len();
        let is_outside_member = match self.phase {
            Phase::Expecting { level } => level < array_level,
            Phase::Seeking { .. } | Phase::AfterTarget => true,
            Phase::InTarget | Phase::InElement => false,
        };
        match &mut self.envelope {
            Some(envelope) if is_outside_member => envelope.push(byte, self.max_length),
            _ => Ok(()),
        }
    }

    /// The envelope, while the cursor is inside the object that holds the array's key.
    fn envelope_at(&mut self, level: usize) -> Option<&mut Envelope> {
        let holds_array_key = level + 1 == self.segments().len();
        self.envelope.as_mut().filter(|_| holds_array_key)
    }

    fn check_element_length(&self, element_len: usize) -> Result<(), StreamError> {
        if element_len > self.max_length {
            return Err(StreamError::max_len_reached(format!(
                "an array element is longer than {} bytes",
                self.max_length
            )));
        }
        Ok(())
    }

    fn not_an_array_error(&self) -> StreamError {
        StreamError::codec_message(format!("{} is not an array", self.target_name()))
    }

    fn key_missing_error(&self) -> StreamError {
        StreamError::codec_message(format!("the JSON document has no {}", self.target_name()))
    }

    fn unfinished_error(&self) -> StreamError {
        let target = self.target_name();
        StreamError::codec_message(match self.phase {
            Phase::Expecting { .. } | Phase::Seeking { .. } => {
                format!("the JSON document ended before {target}")
            }
            Phase::InTarget | Phase::InElement => {
                format!("the JSON document ended inside {target}")
            }
            Phase::AfterTarget => {
                format!("the JSON document ended after {target}, before its own end")
            }
        })
    }

    fn target_name(&self) -> String {
        match &self.path {
            Some(path) => format!("`{path}`"),
            None => "the root value".to_string(),
        }
    }

    fn segments(&self) -> &[String] {
        self.path.as_ref().map_or(&[], JsonPath::segments)
    }

    fn follow(&mut self, token: Token, byte: u8) -> Result<Option<PathEvent>, StreamError> {
        let array_level = self.segments().len();
        let event = match (self.phase, token) {
            (Phase::Expecting { level }, Token::ValueStart { .. }) => {
                if level == array_level {
                    self.phase = Phase::InTarget;
                    Some(PathEvent::TargetStart {
                        is_array: byte == b'[',
                    })
                } else if byte == b'{' {
                    self.phase = Phase::Seeking {
                        level,
                        has_members: false,
                    };
                    if let Some(envelope) = self.envelope_at(level) {
                        envelope.mark_member_start();
                    }
                    None
                } else {
                    return Err(StreamError::codec_message(format!(
                        "{} cannot be reached: a value on the way to it is not an object",
                        self.target_name()
                    )));
                }
            }
            (Phase::Seeking { level, .. }, Token::KeyStart { level: at }) if at == level + 1 => {
                self.key = Some(vec![byte]);
                None
            }
            (Phase::Seeking { level, .. }, Token::Inner) => {
                if let Some(mut raw) = self.key.take() {
                    raw.push(byte);
                    if raw.len()
                        <= MAX_ESCAPED_BYTES_PER_KEY_BYTE * self.segments()[level].len() + 2
                    {
                        self.key = Some(raw);
                    }
                }
                None
            }
            (Phase::Seeking { level, has_members }, Token::KeyEnd) => {
                if let Some(mut raw) = self.key.take() {
                    raw.push(byte);
                    // A lone surrogate passes the tokeniser but not serde_json: such a key is
                    // not the path's.
                    let is_path_key = serde_json::from_slice::<String>(&raw)
                        .is_ok_and(|key| key == self.segments()[level]);
                    if is_path_key {
                        self.phase = Phase::Expecting { level: level + 1 };
                        if let Some(envelope) = self.envelope_at(level) {
                            envelope.cut_member(!has_members);
                        }
                    }
                }
                None
            }
            (
                Phase::Seeking { level, .. },
                Token::ValueEnd { level: at } | Token::NumberEnd { level: at },
            ) if at == level + 1 => {
                self.phase = Phase::Seeking {
                    level,
                    has_members: true,
                };
                if let Some(envelope) = self.envelope_at(level) {
                    envelope.mark_member_start();
                }
                None
            }
            (Phase::Seeking { level, has_members }, Token::ValueEnd { level: at })
                if at == level =>
            {
                Some(PathEvent::KeyMissing { level, has_members })
            }
            (Phase::InTarget, Token::ValueStart { level }) if level == array_level + 1 => {
                self.phase = Phase::InElement;
                Some(PathEvent::ElementStart)
            }
            (Phase::InElement, Token::ValueEnd { level } | Token::NumberEnd { level })
                if level == array_level + 1 =>
            {
                self.phase = Phase::InTarget;
                Some(PathEvent::ElementEnd)
            }
            (Phase::InTarget, Token::ValueEnd { level } | Token::NumberEnd { level })
                if level == array_level =>
            {
                self.phase = Phase::AfterTarget;
                Some(PathEvent::TargetEnd)
            }
            _ => None,
        };
        Ok(event)
    }
}

/// What a byte meant to the structure of the document.
#[derive(Debug, Clone, Copy)]
enum Token {
    /// Whitespace, punctuation, or a byte inside a string, number or literal.
    Inner,
    /// The first byte of a value nested in `level` containers.
    ValueStart { level: usize },
    /// The last byte of the value nested in `level` containers.
    ValueEnd { level: usize },
    /// The number nested in `level` containers ended before this byte, which is not consumed and
    /// has to be stepped again.
    NumberEnd { level: usize },
    /// The opening quote of a key of the object nested in `level - 1` containers.
    KeyStart { level: usize },
    /// The closing quote of a key.
    KeyEnd,
}

#[derive(Debug, Clone, Copy)]
enum Container {
    Object,
    Array,
}

/// What may come next, outside any string, number or literal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    Value,
    ValueOrArrayEnd,
    KeyOrObjectEnd,
    Key,
    Colon,
    CommaOrEnd,
    /// The root value is complete: only whitespace may follow.
    Nothing,
}

/// A string, number or literal that has started and not yet ended.
#[derive(Debug, Clone, Copy)]
enum Partial {
    String {
        is_key: bool,
        state: StringState,
    },
    Number(NumberState),
    /// The bytes of `true`, `false` or `null` still to come.
    Literal(&'static [u8]),
}

#[derive(Debug, Clone, Copy)]
enum StringState {
    Plain,
    AfterBackslash,
    Hex { remaining: u8 },
}

/// Positions in the JSON number grammar, `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`.
#[derive(Debug, Clone, Copy)]
enum NumberState {
    Minus,
    Zero,
    Integer,
    Point,
    Fraction,
    Exponent,
    ExponentSign,
    ExponentDigits,
}

impl NumberState {
    fn start(byte: u8) -> Option<Self> {
        match byte {
            b'-' => Some(Self::Minus),
            b'0' => Some(Self::Zero),
            b'1'..=b'9' => Some(Self::Integer),
            _ => None,
        }
    }

    fn next(self, byte: u8) -> Option<Self> {
        match (self, byte) {
            (Self::Minus, b'0') => Some(Self::Zero),
            (Self::Minus | Self::Integer, b'0'..=b'9') => Some(Self::Integer),
            (Self::Zero | Self::Integer, b'.') => Some(Self::Point),
            (Self::Point | Self::Fraction, b'0'..=b'9') => Some(Self::Fraction),
            (Self::Zero | Self::Integer | Self::Fraction, b'e' | b'E') => Some(Self::Exponent),
            (Self::Exponent, b'+' | b'-') => Some(Self::ExponentSign),
            (Self::Exponent | Self::ExponentSign | Self::ExponentDigits, b'0'..=b'9') => {
                Some(Self::ExponentDigits)
            }
            _ => None,
        }
    }

    fn is_complete(self) -> bool {
        matches!(
            self,
            Self::Zero | Self::Integer | Self::Fraction | Self::ExponentDigits
        )
    }
}

/// Checks the grammar one byte at a time. [`JsonArrayCodec`](crate::JsonArrayCodec) says what
/// it accepts.
#[derive(Debug, Clone)]
struct Tokenizer {
    containers: Vec<Container>,
    max_depth: usize,
    expect: Expect,
    partial: Option<Partial>,
    /// Bytes consumed so far, for error messages.
    offset: u64,
}

impl Tokenizer {
    fn new(max_depth: usize) -> Self {
        Self {
            containers: Vec::new(),
            max_depth,
            expect: Expect::Value,
            partial: None,
            offset: 0,
        }
    }

    fn is_complete(&self) -> bool {
        self.expect == Expect::Nothing
    }

    fn step(&mut self, byte: u8) -> Result<Token, StreamError> {
        let token = match self.partial {
            Some(Partial::String { is_key, state }) => self.string_byte(is_key, state, byte)?,
            Some(Partial::Number(state)) => match state.next(byte) {
                Some(next) => {
                    self.partial = Some(Partial::Number(next));
                    Token::Inner
                }
                None if state.is_complete() => {
                    self.partial = None;
                    return Ok(Token::NumberEnd {
                        level: self.end_value(),
                    });
                }
                None => return Err(self.unexpected(byte)),
            },
            Some(Partial::Literal(rest)) => match rest.split_first() {
                Some((&expected, [])) if byte == expected => {
                    self.partial = None;
                    Token::ValueEnd {
                        level: self.end_value(),
                    }
                }
                Some((&expected, rest)) if byte == expected => {
                    self.partial = Some(Partial::Literal(rest));
                    Token::Inner
                }
                _ => return Err(self.unexpected(byte)),
            },
            None => self.structural(byte)?,
        };
        self.offset += 1;
        Ok(token)
    }

    fn string_byte(
        &mut self,
        is_key: bool,
        state: StringState,
        byte: u8,
    ) -> Result<Token, StreamError> {
        let next = match (state, byte) {
            (StringState::Plain, b'"') => {
                self.partial = None;
                return Ok(if is_key {
                    self.expect = Expect::Colon;
                    Token::KeyEnd
                } else {
                    Token::ValueEnd {
                        level: self.end_value(),
                    }
                });
            }
            (StringState::Plain, b'\\') => StringState::AfterBackslash,
            (StringState::Plain, 0x00..=0x1f) => return Err(self.unexpected(byte)),
            (StringState::Plain, _) => StringState::Plain,
            (
                StringState::AfterBackslash,
                b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't',
            ) => StringState::Plain,
            (StringState::AfterBackslash, b'u') => StringState::Hex { remaining: 4 },
            (StringState::Hex { remaining: 1 }, _) if byte.is_ascii_hexdigit() => {
                StringState::Plain
            }
            (StringState::Hex { remaining }, _) if byte.is_ascii_hexdigit() => StringState::Hex {
                remaining: remaining - 1,
            },
            _ => return Err(self.unexpected(byte)),
        };
        self.partial = Some(Partial::String {
            is_key,
            state: next,
        });
        Ok(Token::Inner)
    }

    fn structural(&mut self, byte: u8) -> Result<Token, StreamError> {
        if matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
            return Ok(Token::Inner);
        }
        match (self.expect, byte, self.containers.last()) {
            (Expect::ValueOrArrayEnd | Expect::CommaOrEnd, b']', Some(Container::Array))
            | (Expect::KeyOrObjectEnd | Expect::CommaOrEnd, b'}', Some(Container::Object)) => {
                self.containers.pop();
                Ok(Token::ValueEnd {
                    level: self.end_value(),
                })
            }
            (Expect::Value | Expect::ValueOrArrayEnd, _, _) => self.start_value(byte),
            (Expect::KeyOrObjectEnd | Expect::Key, b'"', _) => {
                self.partial = Some(Partial::String {
                    is_key: true,
                    state: StringState::Plain,
                });
                Ok(Token::KeyStart {
                    level: self.containers.len(),
                })
            }
            (Expect::Colon, b':', _) => {
                self.expect = Expect::Value;
                Ok(Token::Inner)
            }
            (Expect::CommaOrEnd, b',', Some(Container::Object)) => {
                self.expect = Expect::Key;
                Ok(Token::Inner)
            }
            (Expect::CommaOrEnd, b',', Some(Container::Array)) => {
                self.expect = Expect::Value;
                Ok(Token::Inner)
            }
            _ => Err(self.unexpected(byte)),
        }
    }

    fn start_value(&mut self, byte: u8) -> Result<Token, StreamError> {
        let level = self.containers.len();
        match byte {
            b'{' => self.open(Container::Object, Expect::KeyOrObjectEnd)?,
            b'[' => self.open(Container::Array, Expect::ValueOrArrayEnd)?,
            b'"' => {
                self.partial = Some(Partial::String {
                    is_key: false,
                    state: StringState::Plain,
                })
            }
            b't' => self.partial = Some(Partial::Literal(b"rue")),
            b'f' => self.partial = Some(Partial::Literal(b"alse")),
            b'n' => self.partial = Some(Partial::Literal(b"ull")),
            _ => match NumberState::start(byte) {
                Some(state) => self.partial = Some(Partial::Number(state)),
                None => return Err(self.unexpected(byte)),
            },
        }
        Ok(Token::ValueStart { level })
    }

    fn open(&mut self, container: Container, expect: Expect) -> Result<(), StreamError> {
        if self.containers.len() == self.max_depth {
            return Err(StreamError::codec_message(format!(
                "JSON nested deeper than {} levels at byte {}",
                self.max_depth, self.offset
            )));
        }
        self.containers.push(container);
        self.expect = expect;
        Ok(())
    }

    fn end_value(&mut self) -> usize {
        self.expect = if self.containers.is_empty() {
            Expect::Nothing
        } else {
            Expect::CommaOrEnd
        };
        self.containers.len()
    }

    fn unexpected(&self, byte: u8) -> StreamError {
        StreamError::codec_message(format!(
            "unexpected `{}` at byte {} of the JSON document",
            byte.escape_ascii(),
            self.offset
        ))
    }
}
