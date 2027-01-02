//! Plugin registration wire types shared by events, storage, kernel, and plugin API.
//!
//! Spec: docs/architecture/plugins.md, docs/architecture/persistence.md

use crate::json::JsonValue;
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;
use std::str::FromStr;

/// Stable identifier for one compiled plugin (lowercase ASCII token, length 2..=32).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct PluginId(String);

impl<'de> Deserialize<'de> for PluginId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        PluginId::new(raw).map_err(serde::de::Error::custom)
    }
}

/// Error returned when parsing or validating a plugin identifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginIdError {
    message: String,
}

impl fmt::Display for PluginIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PluginIdError {}

impl PluginId {
    /// Parse and validate a plugin identifier.
    pub fn new(value: impl Into<String>) -> Result<Self, PluginIdError> {
        let value = value.into();
        let bytes = value.as_bytes();
        if !(2..=32).contains(&bytes.len()) {
            return Err(PluginIdError {
                message: "plugin id length must be within 2..=32".to_owned(),
            });
        }
        if !bytes[0].is_ascii_lowercase() {
            return Err(PluginIdError {
                message: "plugin id must start with a lowercase ascii letter".to_owned(),
            });
        }
        if !bytes[1..].iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        }) {
            return Err(PluginIdError {
                message: "plugin id may only contain lowercase ascii letters, digits, '_' or '-'"
                    .to_owned(),
            });
        }
        if value == "core" {
            return Err(PluginIdError {
                message: "plugin id 'core' is reserved".to_owned(),
            });
        }
        Ok(Self(value))
    }

    /// Construct the reserved core token used only in wire/owner records.
    pub fn core() -> Self {
        Self("core".to_owned())
    }

    /// Borrow the identifier as a string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PluginId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for PluginId {
    type Err = PluginIdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value.to_owned())
    }
}

/// Semantic version of one compiled plugin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PluginVersion {
    /// Major version.
    pub major: u16,
    /// Minor version.
    pub minor: u16,
    /// Patch version.
    pub patch: u16,
}

impl PluginVersion {
    /// Construct a plugin version.
    pub const fn new(major: u16, minor: u16, patch: u16) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }
}

impl fmt::Display for PluginVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

impl FromStr for PluginVersion {
    type Err = PluginIdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut parts = value.split('.');
        let major = parts.next();
        let minor = parts.next();
        let patch = parts.next();
        let (Some(major), Some(minor), Some(patch), None) = (major, minor, patch, parts.next())
        else {
            return Err(PluginIdError {
                message: format!("invalid plugin version {value:?}; expected major.minor.patch"),
            });
        };
        let parse = |part: &str| -> Result<u16, PluginIdError> {
            part.parse::<u16>().map_err(|_| PluginIdError {
                message: format!("invalid plugin version component {part:?}"),
            })
        };
        Ok(Self::new(parse(major)?, parse(minor)?, parse(patch)?))
    }
}

/// Ordered Bot plugin registration record persisted in Bot events and projections.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BotPluginRegistration {
    /// Registered plugin identifier.
    pub plugin_id: PluginId,
    /// Registered plugin version.
    pub version: PluginVersion,
    /// Validated plugin configuration (contains no secrets).
    #[serde(default)]
    pub config: JsonValue,
}

impl BotPluginRegistration {
    /// Construct one registration record.
    pub fn new(plugin_id: PluginId, version: PluginVersion, config: JsonValue) -> Self {
        Self {
            plugin_id,
            version,
            config,
        }
    }

    /// Validate identifier, version and config shape for durable storage.
    pub fn validate(&self) -> Result<(), String> {
        PluginId::new(self.plugin_id.as_str()).map_err(|error| error.to_string())?;
        validate_plugin_config(&self.config)
    }
}

/// Validate a plugin config value and reject secret-like keys.
pub fn validate_plugin_config(config: &JsonValue) -> Result<(), String> {
    fn visit(value: &JsonValue, path: &str) -> Result<(), String> {
        match value {
            JsonValue::Null
            | JsonValue::Bool(_)
            | JsonValue::Integer(_)
            | JsonValue::Unsigned(_) => Ok(()),
            JsonValue::Float(_) => Err(format!("plugin config {path} must not contain floats")),
            JsonValue::String(_) => Ok(()),
            JsonValue::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    visit(item, &format!("{path}[{index}]"))?;
                }
                Ok(())
            }
            JsonValue::Object(map) => {
                for (key, item) in map {
                    let lower = key.to_ascii_lowercase();
                    if lower.contains("secret")
                        || lower.contains("api_key")
                        || lower.contains("password")
                        || lower.contains("token")
                    {
                        return Err(format!(
                            "plugin config key {path}.{key} must not contain secrets"
                        ));
                    }
                    visit(item, &format!("{path}.{key}"))?;
                }
                Ok(())
            }
        }
    }
    visit(config, "config")
}
