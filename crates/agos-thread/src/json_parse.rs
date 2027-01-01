//! Minimal pure-std JSON parser for model tool-call argument deltas.
//!
//! Spec: docs/architecture/threads.md

use agos_domain::JsonValue;
use std::collections::BTreeMap;

struct Parser<'a> {
    bytes: &'a [u8],
    index: usize,
}

impl<'a> Parser<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            bytes: text.as_bytes(),
            index: 0,
        }
    }

    fn skip_ws(&mut self) {
        while let Some(byte) = self.bytes.get(self.index) {
            if matches!(byte, b' ' | b'\n' | b'\r' | b'\t') {
                self.index += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.index).copied()
    }

    fn parse_value(&mut self) -> Option<JsonValue> {
        self.skip_ws();
        match self.peek()? {
            b'n' => self.expect_literal(b"null").map(|_| JsonValue::Null),
            b't' => self.expect_literal(b"true").map(|_| JsonValue::Bool(true)),
            b'f' => self
                .expect_literal(b"false")
                .map(|_| JsonValue::Bool(false)),
            b'"' => self.parse_string().map(JsonValue::String),
            b'[' => self.parse_array(),
            b'{' => self.parse_object(),
            b'-' | b'0'..=b'9' => self.parse_number(),
            _ => None,
        }
    }

    fn expect_literal(&mut self, literal: &[u8]) -> Option<()> {
        if self.bytes.get(self.index..self.index + literal.len()) == Some(literal) {
            self.index += literal.len();
            Some(())
        } else {
            None
        }
    }

    fn parse_string(&mut self) -> Option<String> {
        if self.peek()? != b'"' {
            return None;
        }
        self.index += 1;
        let mut out = String::new();
        loop {
            let byte = self.peek()?;
            self.index += 1;
            match byte {
                b'"' => return Some(out),
                b'\\' => {
                    let escaped = self.peek()?;
                    self.index += 1;
                    match escaped {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let hex = self.bytes.get(self.index..self.index + 4)?;
                            let hex = std::str::from_utf8(hex).ok()?;
                            let code = u16::from_str_radix(hex, 16).ok()?;
                            self.index += 4;
                            if (0xd800..=0xdbff).contains(&code) {
                                // Surrogate pair escape.
                                if self.bytes.get(self.index..self.index + 2) != Some(b"\\u") {
                                    return None;
                                }
                                self.index += 2;
                                let low_hex = self.bytes.get(self.index..self.index + 4)?;
                                let low_hex = std::str::from_utf8(low_hex).ok()?;
                                let low = u16::from_str_radix(low_hex, 16).ok()?;
                                self.index += 4;
                                if !(0xdc00..=0xdfff).contains(&low) {
                                    return None;
                                }
                                let scalar = 0x10000
                                    + ((u32::from(code) - 0xd800) << 10)
                                    + (u32::from(low) - 0xdc00);
                                out.push(char::from_u32(scalar)?);
                            } else {
                                out.push(char::from_u32(u32::from(code))?);
                            }
                        }
                        _ => return None,
                    }
                }
                _ => {
                    let start = self.index - 1;
                    while let Some(next) = self.peek() {
                        if next == b'"' || next == b'\\' || next < 0x20 {
                            break;
                        }
                        self.index += 1;
                    }
                    let fragment = std::str::from_utf8(&self.bytes[start..self.index]).ok()?;
                    out.push_str(fragment);
                }
            }
        }
    }

    fn parse_number(&mut self) -> Option<JsonValue> {
        let start = self.index;
        if self.peek() == Some(b'-') {
            self.index += 1;
        }
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.index += 1;
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.index += 1;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.index += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.index += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.index += 1;
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.index += 1;
            }
        }
        let text = std::str::from_utf8(&self.bytes[start..self.index]).ok()?;
        if is_float {
            text.parse::<f64>().ok().map(JsonValue::Float)
        } else if let Ok(value) = text.parse::<i64>() {
            Some(JsonValue::Integer(value))
        } else {
            text.parse::<u64>().ok().map(JsonValue::Unsigned)
        }
    }

    fn parse_array(&mut self) -> Option<JsonValue> {
        self.index += 1;
        let mut values = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.index += 1;
            return Some(JsonValue::Array(values));
        }
        loop {
            values.push(self.parse_value()?);
            self.skip_ws();
            match self.peek()? {
                b',' => {
                    self.index += 1;
                }
                b']' => {
                    self.index += 1;
                    return Some(JsonValue::Array(values));
                }
                _ => return None,
            }
        }
    }

    fn parse_object(&mut self) -> Option<JsonValue> {
        self.index += 1;
        let mut entries = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.index += 1;
            return Some(JsonValue::Object(entries));
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek()? != b':' {
                return None;
            }
            self.index += 1;
            let value = self.parse_value()?;
            entries.insert(key, value);
            self.skip_ws();
            match self.peek()? {
                b',' => {
                    self.index += 1;
                }
                b'}' => {
                    self.index += 1;
                    return Some(JsonValue::Object(entries));
                }
                _ => return None,
            }
        }
    }
}

/// Parse a tool-call argument JSON string into a domain JSON value.
pub(crate) fn parse_json_text(text: &str) -> Option<JsonValue> {
    let mut parser = Parser::new(text);
    let value = parser.parse_value()?;
    parser.skip_ws();
    if parser.index == parser.bytes.len() {
        Some(value)
    } else {
        None
    }
}

/// Parse tool-call arguments, falling back to a JSON string for non-JSON input.
pub(crate) fn parse_tool_input(text: &str) -> JsonValue {
    if let Some(value) = parse_json_text(text) {
        return value;
    }
    if text.trim().is_empty() {
        JsonValue::Object(BTreeMap::new())
    } else {
        JsonValue::String(text.to_owned())
    }
}
