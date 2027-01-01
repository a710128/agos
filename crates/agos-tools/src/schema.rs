//! Minimal deterministic JSON-schema validation for tool arguments.
//!
//! Spec: docs/architecture/tools.md

use crate::error;
use agos_domain::JsonValue;
use agos_thread::ToolError;
use std::collections::BTreeMap;

fn error(code: &str, message: String) -> ToolError {
    ToolError::new(message).with_code(code)
}

fn type_matches(expected: &str, value: &JsonValue) -> bool {
    match expected {
        "null" => matches!(value, JsonValue::Null),
        "boolean" => matches!(value, JsonValue::Bool(_)),
        "string" => matches!(value, JsonValue::String(_)),
        "integer" => matches!(value, JsonValue::Integer(_) | JsonValue::Unsigned(_)),
        "number" => matches!(
            value,
            JsonValue::Integer(_) | JsonValue::Unsigned(_) | JsonValue::Float(_)
        ),
        "array" => matches!(value, JsonValue::Array(_)),
        "object" => matches!(value, JsonValue::Object(_)),
        _ => true,
    }
}

fn value_kind(value: &JsonValue) -> &'static str {
    match value {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::String(_) => "string",
        JsonValue::Integer(_) | JsonValue::Unsigned(_) => "integer",
        JsonValue::Float(_) => "number",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

fn number_value(value: &JsonValue) -> Option<f64> {
    match value {
        JsonValue::Integer(number) => Some(*number as f64),
        JsonValue::Unsigned(number) => Some(*number as f64),
        JsonValue::Float(number) => Some(*number),
        _ => None,
    }
}

fn check_type(path: &str, expected: &JsonValue, value: &JsonValue) -> Result<(), ToolError> {
    let types: Vec<&str> = match expected {
        JsonValue::String(kind) => vec![kind.as_str()],
        JsonValue::Array(items) => items
            .iter()
            .filter_map(|item| match item {
                JsonValue::String(kind) => Some(kind.as_str()),
                _ => None,
            })
            .collect(),
        _ => return Ok(()),
    };
    if types.is_empty() || types.iter().any(|kind| type_matches(kind, value)) {
        return Ok(());
    }
    Err(error(
        error::INVALID_ARGUMENT_TYPE,
        format!(
            "{path}: expected type {}, got {}",
            types.join("|"),
            value_kind(value)
        ),
    ))
}

fn validate_object(
    path: &str,
    schema: &BTreeMap<String, JsonValue>,
    map: &BTreeMap<String, JsonValue>,
) -> Result<(), ToolError> {
    if let Some(JsonValue::Array(required)) = schema.get("required") {
        for entry in required {
            if let JsonValue::String(name) = entry
                && !map.contains_key(name)
            {
                let field = if path == "$" {
                    name.clone()
                } else {
                    format!("{path}.{name}")
                };
                return Err(error(
                    error::MISSING_ARGUMENT,
                    format!("{field}: required argument is missing"),
                ));
            }
        }
    }
    let properties = match schema.get("properties") {
        Some(JsonValue::Object(properties)) => Some(properties),
        _ => None,
    };
    for (name, value) in map {
        let field = if path == "$" {
            name.clone()
        } else {
            format!("{path}.{name}")
        };
        match properties.and_then(|properties| properties.get(name)) {
            Some(property_schema) => validate_value(&field, property_schema, value)?,
            None => match schema.get("additionalProperties") {
                Some(JsonValue::Bool(true)) => {}
                Some(JsonValue::Object(extra_schema)) => {
                    let value_schema = JsonValue::Object(extra_schema.clone());
                    validate_value(&field, &value_schema, value)?;
                }
                Some(JsonValue::Bool(false)) | None
                    if properties.is_some() || schema.contains_key("additionalProperties") =>
                {
                    return Err(error(
                        error::UNKNOWN_ARGUMENT,
                        format!("{field}: unknown argument"),
                    ));
                }
                _ => {}
            },
        }
    }
    Ok(())
}

fn validate_value(path: &str, schema: &JsonValue, value: &JsonValue) -> Result<(), ToolError> {
    let JsonValue::Object(schema_map) = schema else {
        // Null (permissive) or boolean schemas impose no constraints.
        return Ok(());
    };
    if let Some(expected) = schema_map.get("type") {
        check_type(path, expected, value)?;
    }
    if let Some(JsonValue::Array(allowed)) = schema_map.get("enum")
        && !allowed.iter().any(|candidate| candidate == value)
    {
        return Err(error(
            error::INVALID_ARGUMENT_TYPE,
            format!("{path}: value is not in the allowed enum"),
        ));
    }
    if let Some(minimum) = schema_map.get("minimum").and_then(number_value)
        && let Some(actual) = number_value(value)
        && actual < minimum
    {
        return Err(error(
            error::INVALID_ARGUMENT_TYPE,
            format!("{path}: value {actual} is below minimum {minimum}"),
        ));
    }
    if let Some(maximum) = schema_map.get("maximum").and_then(number_value)
        && let Some(actual) = number_value(value)
        && actual > maximum
    {
        return Err(error(
            error::INVALID_ARGUMENT_TYPE,
            format!("{path}: value {actual} is above maximum {maximum}"),
        ));
    }
    match value {
        JsonValue::Object(map) => validate_object(path, schema_map, map)?,
        JsonValue::Array(items) => {
            if let Some(item_schema) = schema_map.get("items") {
                for (index, item) in items.iter().enumerate() {
                    validate_value(&format!("{path}[{index}]"), item_schema, item)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Validate tool arguments against the declared schema subset.
///
/// Supported keywords: `type` (string or array), `required`, `properties`,
/// `additionalProperties` (strict default false when object keywords are
/// present), `items`, `enum`, `minimum`, and `maximum`. A `Null` schema
/// accepts any input for legacy/permissive tools.
pub fn validate_arguments(schema: &JsonValue, input: &JsonValue) -> Result<(), ToolError> {
    validate_value("$", schema, input)
}
