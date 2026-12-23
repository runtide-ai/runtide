// SPDX-License-Identifier: Apache-2.0

//! Normalization of provider catalogs into pinned Anthropic `ModelInfo` shapes.

use serde_json::{Map, Value};

use super::upstream::invalid_list;
use super::{ModelListQuery, ModelsError};
use crate::profile::validate_model_id;

/// Epoch sentinel used when a provider does not report a valid release timestamp.
pub(crate) const EPOCH_SENTINEL: &str = "1970-01-01T00:00:00Z";

/// A provider-neutral normalized model record cached and rendered per request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NormalizedModel {
    pub(crate) id: String,
    pub(crate) display_name: String,
    pub(crate) created_at: String,
}

impl NormalizedModel {
    pub(crate) fn to_json(&self, beta: bool) -> Value {
        let mut map = Map::new();
        map.insert("id".to_owned(), Value::String(self.id.clone()));
        map.insert("type".to_owned(), Value::String("model".to_owned()));
        map.insert(
            "display_name".to_owned(),
            Value::String(self.display_name.clone()),
        );
        map.insert(
            "created_at".to_owned(),
            Value::String(self.created_at.clone()),
        );
        map.insert("max_input_tokens".to_owned(), Value::Null);
        map.insert("max_tokens".to_owned(), Value::Null);
        map.insert("capabilities".to_owned(), Value::Null);
        if beta {
            map.insert("allowed_fallback_models".to_owned(), Value::Null);
        }
        Value::Object(map)
    }
}

/// Builds a normalized catalog from operator-declared model ids.
pub(crate) fn explicit_catalog(models: &[String]) -> Result<Vec<NormalizedModel>, ModelsError> {
    let mut entries = Vec::with_capacity(models.len());
    for id in models {
        validate_model_id(id).map_err(|_| invalid_list())?;
        entries.push(NormalizedModel {
            id: id.clone(),
            display_name: id.clone(),
            created_at: EPOCH_SENTINEL.to_owned(),
        });
    }
    Ok(sorted_deduped(entries))
}

/// Parses an OpenAI-compatible model list response into a normalized catalog.
pub(crate) fn parse_openai_catalog(value: &Value) -> Result<Vec<NormalizedModel>, ModelsError> {
    let object = value.as_object().ok_or_else(invalid_list)?;
    // When a response carries both shapes, `data` takes precedence over `models`.
    if let Some(data) = object.get("data") {
        let items = data.as_array().ok_or_else(invalid_list)?;
        let mut entries = Vec::with_capacity(items.len());
        for item in items {
            entries.push(parse_model_entry(item)?);
        }
        return Ok(sorted_deduped(entries));
    }
    match object.get("models") {
        Some(Value::Array(items)) => {
            let mut entries = Vec::with_capacity(items.len());
            for item in items {
                entries.push(parse_model_entry(item)?);
            }
            Ok(sorted_deduped(entries))
        }
        Some(Value::Object(map)) => {
            let mut entries = Vec::with_capacity(map.len());
            for (id, raw) in map {
                validate_model_id(id).map_err(|_| invalid_list())?;
                match raw {
                    Value::Object(fields) => entries.push(model_from_fields(id, fields)),
                    Value::String(name) => entries.push(NormalizedModel {
                        id: id.clone(),
                        display_name: non_empty_name(name).unwrap_or_else(|| id.clone()),
                        created_at: EPOCH_SENTINEL.to_owned(),
                    }),
                    Value::Null => entries.push(NormalizedModel {
                        id: id.clone(),
                        display_name: id.clone(),
                        created_at: EPOCH_SENTINEL.to_owned(),
                    }),
                    _ => return Err(invalid_list()),
                }
            }
            Ok(sorted_deduped(entries))
        }
        _ => Err(invalid_list()),
    }
}

fn parse_model_entry(value: &Value) -> Result<NormalizedModel, ModelsError> {
    let fields = value.as_object().ok_or_else(invalid_list)?;
    let id = fields
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(invalid_list)?;
    validate_model_id(id).map_err(|_| invalid_list())?;
    Ok(model_from_fields(id, fields))
}

fn model_from_fields(id: &str, fields: &Map<String, Value>) -> NormalizedModel {
    let display_name = fields
        .get("display_name")
        .and_then(Value::as_str)
        .and_then(non_empty_name)
        .or_else(|| {
            fields
                .get("name")
                .and_then(Value::as_str)
                .and_then(non_empty_name)
        })
        .unwrap_or_else(|| id.to_owned());
    let created_at = ["created_at", "created"]
        .iter()
        .find_map(|key| {
            fields
                .get(*key)
                .and_then(Value::as_str)
                .filter(|value| is_rfc3339(value))
        })
        .unwrap_or(EPOCH_SENTINEL)
        .to_owned();
    NormalizedModel {
        id: id.to_owned(),
        display_name,
        created_at,
    }
}

fn non_empty_name(name: &str) -> Option<String> {
    (!name.trim().is_empty()).then(|| name.to_owned())
}

fn sorted_deduped(mut models: Vec<NormalizedModel>) -> Vec<NormalizedModel> {
    models.sort_by(|left, right| left.id.cmp(&right.id));
    models.dedup_by(|later, earlier| later.id == earlier.id);
    models
}

/// Renders one normalized page using pinned list envelope fields.
pub(crate) fn list_page(
    models: &[NormalizedModel],
    query: &ModelListQuery,
) -> Result<Value, ModelsError> {
    let limit = usize::try_from(query.limit).unwrap_or(usize::MAX);
    let (start, end, has_more) = page_bounds(models, query, limit)?;
    let page = models.get(start..end).unwrap_or_default();
    let data = page
        .iter()
        .map(|model| model.to_json(query.beta))
        .collect::<Vec<_>>();
    let first_id = page
        .first()
        .map_or(Value::Null, |model| Value::String(model.id.clone()));
    let last_id = page
        .last()
        .map_or(Value::Null, |model| Value::String(model.id.clone()));
    let mut object = Map::new();
    object.insert("data".to_owned(), Value::Array(data));
    object.insert("first_id".to_owned(), first_id);
    object.insert("last_id".to_owned(), last_id);
    object.insert("has_more".to_owned(), Value::Bool(has_more));
    Ok(Value::Object(object))
}

fn page_bounds(
    models: &[NormalizedModel],
    query: &ModelListQuery,
    limit: usize,
) -> Result<(usize, usize, bool), ModelsError> {
    let len = models.len();
    if let Some(before_id) = query.before_id.as_deref() {
        let cursor = models
            .iter()
            .position(|model| model.id == before_id)
            .ok_or_else(|| ModelsError::InvalidRequest("before_id cursor not found".to_owned()))?;
        let start = cursor.saturating_sub(limit);
        return Ok((start, cursor, start > 0));
    }
    if let Some(after_id) = query.after_id.as_deref() {
        let cursor = models
            .iter()
            .position(|model| model.id == after_id)
            .ok_or_else(|| ModelsError::InvalidRequest("after_id cursor not found".to_owned()))?;
        let start = cursor + 1;
        let end = start.saturating_add(limit).min(len);
        return Ok((start, end, end < len));
    }
    let end = limit.min(len);
    Ok((0, end, end < len))
}

/// Finds one normalized model and renders it for the requested beta flag.
pub(crate) fn find_model(models: &[NormalizedModel], model_id: &str, beta: bool) -> Option<Value> {
    models
        .iter()
        .find(|model| model.id == model_id)
        .map(|model| model.to_json(beta))
}

fn is_rfc3339(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return false;
    }
    let Some(year) = digits(bytes, 0, 4) else {
        return false;
    };
    let Some(month) = digits(bytes, 5, 2) else {
        return false;
    };
    let Some(day) = digits(bytes, 8, 2) else {
        return false;
    };
    let Some(hour) = digits(bytes, 11, 2) else {
        return false;
    };
    let Some(minute) = digits(bytes, 14, 2) else {
        return false;
    };
    let Some(second) = digits(bytes, 17, 2) else {
        return false;
    };
    if !(1..=12).contains(&month)
        || day == 0
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return false;
    }
    let mut index = 19;
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == start {
            return false;
        }
    }
    match bytes.get(index) {
        Some(b'Z' | b'z') => index + 1 == bytes.len(),
        Some(b'+' | b'-') => {
            if bytes.len() != index + 6 || bytes[index + 3] != b':' {
                return false;
            }
            let Some(offset_hour) = digits(bytes, index + 1, 2) else {
                return false;
            };
            let Some(offset_minute) = digits(bytes, index + 4, 2) else {
                return false;
            };
            offset_hour <= 23 && offset_minute <= 59
        }
        _ => false,
    }
}

fn digits(bytes: &[u8], start: usize, len: usize) -> Option<u32> {
    let slice = bytes.get(start..start + len)?;
    if !slice.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut value = 0u32;
    for digit in slice {
        value = value * 10 + u32::from(digit - b'0');
    }
    Some(value)
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
            29
        }
        2 => 28,
        _ => 0,
    }
}
