//! Logical memory categories, paths, dates, and reference validation.
//!
//! Spec: docs/architecture/memory-store.md
//!
//! Only logical relative paths are exposed through the public API and tool
//! results. Logical paths are parsed into a closed whitelist and physical
//! paths are constructed exclusively from validated components.

use std::fmt;

use crate::memory::error::MemoryError;

/// Maximum shard name length in ASCII bytes.
pub const MAX_SHARD_NAME_LEN: usize = 64;

/// Maximum length of a logical path string in bytes.
pub const MAX_LOGICAL_PATH_LEN: usize = 256;

/// Active memory category (`RULES`/`HOWTO`/`FACTS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryCategory {
    /// RULES (`rules` store, `R-` IDs).
    Rules,
    /// HOWTO (`knowledge` store, `K-` IDs).
    Knowledge,
    /// FACTS (`facts` store, `F-` IDs).
    Facts,
}

impl MemoryCategory {
    /// All categories in deterministic file/search order.
    pub const ALL: [Self; 3] = [Self::Rules, Self::Knowledge, Self::Facts];

    /// Entry identifier prefix.
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::Rules => "R",
            Self::Knowledge => "K",
            Self::Facts => "F",
        }
    }

    /// Store directory/file stem.
    pub const fn store_name(self) -> &'static str {
        match self {
            Self::Rules => "rules",
            Self::Knowledge => "knowledge",
            Self::Facts => "facts",
        }
    }

    /// Default flat file logical path.
    pub fn flat_path(self) -> MemoryPath {
        MemoryPath::Flat(self)
    }

    /// Parse a store name (`rules`/`knowledge`/`facts`).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "rules" => Some(Self::Rules),
            "knowledge" => Some(Self::Knowledge),
            "facts" => Some(Self::Facts),
            _ => None,
        }
    }
}

/// Closed whitelist of logical memory file paths.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryPath {
    /// Flat store file `rules.md`/`facts.md`/`knowledge.md`.
    Flat(MemoryCategory),
    /// Shard file `rules/<name>.md` etc. for future tidy splitting.
    Shard {
        /// Owning memory category.
        category: MemoryCategory,
        /// Validated shard name without extension.
        name: String,
    },
    /// Daily journal file `journal/YYYY-MM-DD.jsonl`.
    Journal {
        /// Validated calendar date.
        date: String,
    },
}

impl MemoryPath {
    /// Parse a logical relative path from the whitelist.
    pub fn parse(value: &str) -> Result<Self, MemoryError> {
        if value.is_empty()
            || value.len() > MAX_LOGICAL_PATH_LEN
            || value.starts_with('/')
            || value.contains('\\')
            || value.contains('\0')
            || value.chars().any(|ch| ch.is_control())
        {
            return Err(MemoryError::InvalidPath("unsafe logical path".to_owned()));
        }
        let segments: Vec<&str> = value.split('/').collect();
        if segments
            .iter()
            .any(|segment| segment.is_empty() || *segment == "." || *segment == "..")
        {
            return Err(MemoryError::InvalidPath(
                "path traversal is not allowed".to_owned(),
            ));
        }
        match segments.as_slice() {
            [file] => {
                let stem = file
                    .strip_suffix(".md")
                    .ok_or_else(|| MemoryError::InvalidPath("unknown logical file".to_owned()))?;
                let category = MemoryCategory::parse(stem)
                    .ok_or_else(|| MemoryError::InvalidPath("unknown store file".to_owned()))?;
                Ok(Self::Flat(category))
            }
            ["journal", file] => {
                let date = file.strip_suffix(".jsonl").ok_or_else(|| {
                    MemoryError::InvalidPath("journal files must end in .jsonl".to_owned())
                })?;
                if !is_valid_date(date) {
                    return Err(MemoryError::InvalidPath("invalid journal date".to_owned()));
                }
                Ok(Self::Journal {
                    date: date.to_owned(),
                })
            }
            [store, file] => {
                let category = MemoryCategory::parse(store)
                    .ok_or_else(|| MemoryError::InvalidPath("unknown shard store".to_owned()))?;
                let name = file.strip_suffix(".md").ok_or_else(|| {
                    MemoryError::InvalidPath("shard files must end in .md".to_owned())
                })?;
                validate_shard_name(name)?;
                Ok(Self::Shard {
                    category,
                    name: name.to_owned(),
                })
            }
            _ => Err(MemoryError::InvalidPath(
                "unsupported logical path depth".to_owned(),
            )),
        }
    }

    /// Canonical logical path string (never a physical disk path).
    pub fn to_logical_string(&self) -> String {
        match self {
            Self::Flat(category) => format!("{}.md", category.store_name()),
            Self::Shard { category, name } => format!("{}/{name}.md", category.store_name()),
            Self::Journal { date } => format!("journal/{date}.jsonl"),
        }
    }

    /// Owning memory category for entry files.
    pub fn category(&self) -> Option<MemoryCategory> {
        match self {
            Self::Flat(category) | Self::Shard { category, .. } => Some(*category),
            Self::Journal { .. } => None,
        }
    }

    /// Whether this is an entry file (flat or shard).
    pub fn is_entry_file(&self) -> bool {
        self.category().is_some()
    }

    /// Whether this is a journal file.
    pub fn is_journal(&self) -> bool {
        matches!(self, Self::Journal { .. })
    }
}

impl fmt::Display for MemoryPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_logical_string())
    }
}

/// Validate a shard name: ASCII alphanumeric, `-`, `_`, length 1..=64.
pub fn validate_shard_name(name: &str) -> Result<(), MemoryError> {
    if name.is_empty() || name.len() > MAX_SHARD_NAME_LEN {
        return Err(MemoryError::InvalidPath(
            "shard name length out of range".to_owned(),
        ));
    }
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(MemoryError::InvalidPath(
            "shard name contains disallowed characters".to_owned(),
        ));
    }
    Ok(())
}

/// Validate a calendar date in exact `YYYY-MM-DD` form.
pub fn is_valid_date(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    if !bytes[..4].iter().all(u8::is_ascii_digit)
        || !bytes[5..7].iter().all(u8::is_ascii_digit)
        || !bytes[8..].iter().all(u8::is_ascii_digit)
    {
        return false;
    }
    let year = digits(&bytes[..4]);
    let month = digits(&bytes[5..7]);
    let day = digits(&bytes[8..]);
    if year == 0 || !(1..=12).contains(&month) || day == 0 {
        return false;
    }
    day <= days_in_month(year, month)
}

fn digits(bytes: &[u8]) -> u32 {
    bytes
        .iter()
        .fold(0_u32, |acc, byte| acc * 10 + u32::from(byte - b'0'))
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

fn is_leap_year(year: u32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// Parse a logical file reference (for example `rules.md#R-0001`) into its
/// path and entry ID string.
pub(crate) fn split_logical_entry_ref(
    reference: &str,
) -> Result<(Option<MemoryPath>, &str), MemoryError> {
    if let Some((path_part, id_part)) = reference.split_once('#') {
        let path = if let Some(store) = MemoryCategory::parse(path_part) {
            MemoryPath::Flat(store)
        } else {
            MemoryPath::parse(path_part)?
        };
        if !path.is_entry_file() || id_part.is_empty() {
            return Err(MemoryError::InvalidPath(
                "entry reference must name an entry file and id".to_owned(),
            ));
        }
        return Ok((Some(path), id_part));
    }
    Ok((None, reference))
}
