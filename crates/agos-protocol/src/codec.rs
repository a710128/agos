//! Pure NDJSON framing and line codec for JSON-RPC envelopes.
//!
//! Spec: docs/architecture/protocol.md

use crate::envelope::JsonRpcMessage;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fmt;

/// Maximum NDJSON line length in bytes, excluding the terminating LF.
///
/// The v0 protocol limits one line (content before the newline) to 1 MiB.
pub const MAX_LINE_BYTES: usize = 1024 * 1024;

/// Errors produced by the NDJSON codec and framer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecError {
    /// A line exceeds the 1 MiB limit.
    LineTooLong {
        /// Observed line length in bytes, excluding LF.
        len: usize,
    },
    /// The line is not valid UTF-8.
    InvalidUtf8,
    /// A single line payload contained an embedded LF.
    EmbeddedNewline,
    /// A carriage return was found; v0 NDJSON lines use LF terminators only.
    CrlfNotSupported,
    /// A top-level JSON array (JSON-RPC batch) was rejected.
    BatchNotSupported,
    /// JSON serialization or parsing failed.
    Json(String),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LineTooLong { len } => {
                write!(
                    f,
                    "NDJSON line of {len} bytes exceeds limit of {MAX_LINE_BYTES}"
                )
            }
            Self::InvalidUtf8 => f.write_str("NDJSON line is not valid UTF-8"),
            Self::EmbeddedNewline => f.write_str("NDJSON line contains an embedded newline"),
            Self::CrlfNotSupported => {
                f.write_str("CRLF/CR line endings are not supported; NDJSON lines must end with LF")
            }
            Self::BatchNotSupported => f.write_str("JSON-RPC batch arrays are not supported"),
            Self::Json(message) => write!(f, "JSON codec error: {message}"),
        }
    }
}

impl std::error::Error for CodecError {}

impl From<serde_json::Error> for CodecError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error.to_string())
    }
}

/// Encode a JSON value as one compact NDJSON line, including the terminating LF.
pub fn encode_line<T: Serialize>(value: &T) -> Result<Vec<u8>, CodecError> {
    let mut encoded = serde_json::to_vec(value)?;
    if encoded.len() > MAX_LINE_BYTES {
        return Err(CodecError::LineTooLong { len: encoded.len() });
    }
    if encoded.first() == Some(&b'[') {
        return Err(CodecError::BatchNotSupported);
    }
    encoded.push(b'\n');
    Ok(encoded)
}

/// Decode one NDJSON line (without its terminating LF) into a typed value.
pub fn decode_line<T: DeserializeOwned>(line: &[u8]) -> Result<T, CodecError> {
    if line.len() > MAX_LINE_BYTES {
        return Err(CodecError::LineTooLong { len: line.len() });
    }
    if line.contains(&b'\n') {
        return Err(CodecError::EmbeddedNewline);
    }
    if line.contains(&b'\r') {
        return Err(CodecError::CrlfNotSupported);
    }
    let text = std::str::from_utf8(line).map_err(|_| CodecError::InvalidUtf8)?;
    let value: serde_json::Value = serde_json::from_str(text)?;
    if value.is_array() {
        return Err(CodecError::BatchNotSupported);
    }
    Ok(serde_json::from_value(value)?)
}

/// Decode one NDJSON line into a classified JSON-RPC envelope.
pub fn decode_message(line: &[u8]) -> Result<JsonRpcMessage, CodecError> {
    decode_line(line)
}

/// Result of feeding one byte chunk into a [`LineFramer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameBatch {
    /// Complete lines encountered before any error, excluding LF terminators.
    pub lines: Vec<Vec<u8>>,
    /// Framing error encountered after `lines`, if any.
    pub error: Option<CodecError>,
}

/// Incremental NDJSON line framer for streaming byte chunks.
///
/// v0 NDJSON lines are UTF-8 and terminated by LF only; CR/CRLF is rejected.
/// Lines are returned without their terminating LF. Processing stops at the
/// first framing error for the current chunk: lines completed earlier in the
/// same chunk are still returned in [`FrameBatch::lines`], and the partial
/// buffer is cleared. Callers should treat framing errors as terminal.
#[derive(Debug, Default)]
pub struct LineFramer {
    buffer: Vec<u8>,
}

impl LineFramer {
    /// Construct an empty framer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed bytes and return complete lines plus any framing error.
    ///
    /// Lines are processed sequentially within the chunk so lines completed
    /// before an oversized or CRLF line are never dropped.
    pub fn push(&mut self, chunk: &[u8]) -> FrameBatch {
        let mut lines = Vec::new();
        let mut start = 0;
        for (index, byte) in chunk.iter().enumerate() {
            match *byte {
                b'\r' => {
                    self.buffer.clear();
                    return FrameBatch {
                        lines,
                        error: Some(CodecError::CrlfNotSupported),
                    };
                }
                b'\n' => {
                    let segment = &chunk[start..index];
                    let total = self.buffer.len() + segment.len();
                    if total > MAX_LINE_BYTES {
                        self.buffer.clear();
                        return FrameBatch {
                            lines,
                            error: Some(CodecError::LineTooLong { len: total }),
                        };
                    }
                    if self.buffer.is_empty() {
                        lines.push(segment.to_vec());
                    } else {
                        self.buffer.extend_from_slice(segment);
                        lines.push(std::mem::take(&mut self.buffer));
                    }
                    start = index + 1;
                }
                _ => {}
            }
        }

        let remaining = &chunk[start..];
        let total = self.buffer.len() + remaining.len();
        if total > MAX_LINE_BYTES {
            self.buffer.clear();
            return FrameBatch {
                lines,
                error: Some(CodecError::LineTooLong { len: total }),
            };
        }
        self.buffer.extend_from_slice(remaining);
        FrameBatch { lines, error: None }
    }

    /// Borrow the incomplete line currently buffered.
    pub fn buffered(&self) -> &[u8] {
        &self.buffer
    }
}
