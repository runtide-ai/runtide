// SPDX-License-Identifier: Apache-2.0

//! Deterministic in-memory MCP catalog search for the internal meta-tool.

use std::collections::{BTreeMap, HashMap};

use serde_json::{Value, json};

use super::super::{McpToolBinding, ToolCatalog};
use super::{
    MCP_SEARCH_DEFAULT_LIMIT, MCP_SEARCH_MAX_LIMIT, MCP_SEARCH_MAX_QUERY_CHARS,
    MCP_SEARCH_RESULT_MAX_BYTES,
};
use crate::model::ToolDefinition;

struct SearchInput {
    query: String,
    server: Option<String>,
    limit: usize,
    offset: usize,
}

struct SearchDoc<'a> {
    name: &'a str,
    definition: &'a ToolDefinition,
    binding: &'a McpToolBinding,
    tf: BTreeMap<String, f64>,
    length: f64,
    lower_name: String,
    lower_server: String,
    lower_tool: String,
    lower_description: String,
}

struct ScoredHit<'a> {
    doc: &'a SearchDoc<'a>,
    score: f64,
}

/// Searches the enabled in-memory MCP catalog and returns compact JSON text
/// bounded to [`MCP_SEARCH_RESULT_MAX_BYTES`].
///
/// Matching is deterministic keyword/BM25-style scoring over the model-facing
/// name, server name, raw tool name, and sanitized description. The result
/// never silently drops a ranked hit: hits whose schema cannot fit are returned
/// with `oversized: true` and listed in `oversized`; page hits that cannot fit
/// at all are listed in `omitted`.
pub fn search_mcp_tools(catalog: &ToolCatalog, input: &Value) -> Result<String, String> {
    let input = parse_search_input(input)?;
    let query_terms = tokenize(&input.query);
    let lower_query = input.query.to_lowercase();
    let mut docs = Vec::new();
    for (name, definition) in &catalog.mcp_definitions {
        let Some(binding) = catalog.mcp.get(name) else {
            continue;
        };
        if input
            .server
            .as_ref()
            .is_some_and(|server| &binding.server_name != server)
        {
            continue;
        }
        docs.push(SearchDoc::new(name, definition, binding));
    }
    docs.sort_by(|left, right| left.name.cmp(right.name));
    let total = docs.len();
    let avgdl = if total == 0 {
        1.0
    } else {
        docs.iter().map(|doc| doc.length).sum::<f64>() / total as f64
    };
    let mut df = HashMap::new();
    for term in &query_terms {
        let count = docs.iter().filter(|doc| doc.tf.contains_key(term)).count();
        df.insert(term.clone(), count);
    }
    let mut hits = Vec::new();
    for doc in &docs {
        let score = score_doc(doc, &query_terms, &df, total, avgdl, &lower_query);
        if score > 0.0 {
            hits.push(ScoredHit { doc, score });
        }
    }
    hits.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.doc.name.cmp(right.doc.name))
    });
    let total_hits = hits.len();
    let window_end = input.offset.saturating_add(input.limit).min(total_hits);
    let window = if input.offset < total_hits {
        &hits[input.offset..window_end]
    } else {
        &[]
    };
    let mut results = Vec::new();
    let mut omitted = Vec::new();
    let mut oversized = Vec::new();
    let mut processed = 0usize;
    for hit in window {
        let name = hit.doc.name.to_owned();
        let mut full_results = results.clone();
        full_results.push(hit_value(hit.doc, true));
        let candidate = build_search_response(
            &input,
            total_hits,
            processed + 1,
            &full_results,
            &omitted,
            &oversized,
        );
        if serialized_len(&candidate)? <= MCP_SEARCH_RESULT_MAX_BYTES {
            results = full_results;
            processed += 1;
            continue;
        }
        let mut stub_results = results.clone();
        stub_results.push(hit_value(hit.doc, false));
        let mut stub_oversized = oversized.clone();
        add_unique(&mut stub_oversized, &name);
        let candidate = build_search_response(
            &input,
            total_hits,
            processed + 1,
            &stub_results,
            &omitted,
            &stub_oversized,
        );
        if serialized_len(&candidate)? <= MCP_SEARCH_RESULT_MAX_BYTES {
            results = stub_results;
            oversized = stub_oversized;
            processed += 1;
            continue;
        }
        add_unique(&mut omitted, &name);
        processed += 1;
        break;
    }
    let mut response = build_search_response(
        &input, total_hits, processed, &results, &omitted, &oversized,
    );
    while serialized_len(&response)? > MCP_SEARCH_RESULT_MAX_BYTES {
        let Some(last) = results.pop() else {
            return Err("search_mcp_tools result exceeds the maximum result size".to_owned());
        };
        let Some(name) = last.get("name").and_then(Value::as_str).map(str::to_owned) else {
            return Err("search_mcp_tools result entry is malformed".to_owned());
        };
        let was_full = last.get("oversized").and_then(Value::as_bool) == Some(false);
        if was_full {
            let mut stub = last;
            if let Some(object) = stub.as_object_mut() {
                object.insert("input_schema".to_owned(), Value::Null);
                object.insert("oversized".to_owned(), Value::Bool(true));
            }
            add_unique(&mut oversized, &name);
            results.push(stub);
            response = build_search_response(
                &input, total_hits, processed, &results, &omitted, &oversized,
            );
            if serialized_len(&response)? <= MCP_SEARCH_RESULT_MAX_BYTES {
                break;
            }
            results.pop();
        }
        add_unique(&mut omitted, &name);
        response = build_search_response(
            &input, total_hits, processed, &results, &omitted, &oversized,
        );
    }
    serde_json::to_string(&response)
        .map_err(|_| "search_mcp_tools result could not be serialized".to_owned())
}

fn parse_search_input(input: &Value) -> Result<SearchInput, String> {
    let object = input
        .as_object()
        .ok_or_else(|| "search_mcp_tools input must be a JSON object".to_owned())?;
    for key in object.keys() {
        if !matches!(key.as_str(), "query" | "server" | "limit" | "offset") {
            return Err(format!("unknown search_mcp_tools argument {key:?}"));
        }
    }
    let query = object
        .get("query")
        .and_then(Value::as_str)
        .ok_or_else(|| "query must be a string".to_owned())?
        .trim()
        .to_owned();
    if query.is_empty() {
        return Err("query must not be empty".to_owned());
    }
    if query.chars().count() > MCP_SEARCH_MAX_QUERY_CHARS {
        return Err(format!(
            "query must be at most {MCP_SEARCH_MAX_QUERY_CHARS} characters"
        ));
    }
    let server = match object.get("server") {
        None => None,
        Some(Value::String(server)) if !server.trim().is_empty() => Some(server.trim().to_owned()),
        Some(_) => return Err("server must be a non-empty string".to_owned()),
    };
    let limit = match object.get("limit") {
        None => MCP_SEARCH_DEFAULT_LIMIT,
        Some(value) => {
            let raw = value
                .as_u64()
                .ok_or_else(|| "limit must be an integer".to_owned())?;
            let limit = usize::try_from(raw).map_err(|_| "limit is out of range".to_owned())?;
            if !(1..=MCP_SEARCH_MAX_LIMIT).contains(&limit) {
                return Err(format!(
                    "limit must be between 1 and {MCP_SEARCH_MAX_LIMIT}"
                ));
            }
            limit
        }
    };
    let offset = match object.get("offset") {
        None => 0,
        Some(value) => {
            let raw = value
                .as_u64()
                .ok_or_else(|| "offset must be an integer".to_owned())?;
            usize::try_from(raw).map_err(|_| "offset is out of range".to_owned())?
        }
    };
    Ok(SearchInput {
        query,
        server,
        limit,
        offset,
    })
}

impl<'a> SearchDoc<'a> {
    fn new(name: &'a str, definition: &'a ToolDefinition, binding: &'a McpToolBinding) -> Self {
        let mut tf = BTreeMap::new();
        let mut length = 0.0;
        add_field_tokens(&mut tf, &mut length, name, 4.0);
        add_field_tokens(&mut tf, &mut length, &binding.tool_name, 3.0);
        add_field_tokens(&mut tf, &mut length, &binding.server_name, 2.0);
        add_field_tokens(&mut tf, &mut length, &definition.description, 1.0);
        Self {
            name,
            definition,
            binding,
            tf,
            length,
            lower_name: name.to_lowercase(),
            lower_server: binding.server_name.to_lowercase(),
            lower_tool: binding.tool_name.to_lowercase(),
            lower_description: definition.description.to_lowercase(),
        }
    }
}

fn add_field_tokens(tf: &mut BTreeMap<String, f64>, length: &mut f64, text: &str, weight: f64) {
    for token in tokenize(text) {
        *tf.entry(token).or_insert(0.0) += weight;
        *length += weight;
    }
}

fn tokenize(text: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        if ch.is_alphanumeric() {
            current.extend(ch.to_lowercase());
        } else if !current.is_empty() {
            tokens.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

fn score_doc(
    doc: &SearchDoc<'_>,
    query_terms: &[String],
    df: &HashMap<String, usize>,
    total_docs: usize,
    avgdl: f64,
    lower_query: &str,
) -> f64 {
    const K1: f64 = 1.2;
    const B: f64 = 0.75;
    let mut score = 0.0;
    let n = total_docs as f64;
    for term in query_terms {
        let tf = doc.tf.get(term).copied().unwrap_or(0.0);
        if tf == 0.0 {
            continue;
        }
        let term_df = df.get(term).copied().unwrap_or(0) as f64;
        let idf = (1.0 + (n - term_df + 0.5) / (term_df + 0.5)).ln();
        let norm = K1 * (1.0 - B + B * doc.length / avgdl.max(1.0));
        score += idf * (tf * (K1 + 1.0)) / (tf + norm);
    }
    if !lower_query.is_empty() {
        if doc.lower_name == lower_query {
            score += 10.0;
        } else if doc.lower_name.contains(lower_query) {
            score += 4.0;
        }
        if doc.lower_server.contains(lower_query) || doc.lower_tool.contains(lower_query) {
            score += 2.0;
        }
        if doc.lower_description.contains(lower_query) {
            score += 1.0;
        }
    }
    score
}

fn hit_value(doc: &SearchDoc<'_>, full: bool) -> Value {
    json!({
        "name": doc.name,
        "server_name": doc.binding.server_name,
        "tool_name": doc.binding.tool_name,
        "description": doc.definition.description,
        "input_schema": if full { doc.definition.input_schema.clone() } else { Value::Null },
        "oversized": !full,
    })
}

fn build_search_response(
    input: &SearchInput,
    total: usize,
    processed: usize,
    results: &[Value],
    omitted: &[String],
    oversized: &[String],
) -> Value {
    let next = input.offset.saturating_add(processed);
    json!({
        "query": input.query,
        "offset": input.offset,
        "total": total,
        "returned": results.len(),
        "results": results,
        "next_offset": if next < total { Some(next) } else { None },
        "omitted": omitted,
        "oversized": oversized,
    })
}

fn serialized_len(value: &Value) -> Result<usize, String> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| "search_mcp_tools result could not be serialized".to_owned())
}

fn add_unique(list: &mut Vec<String>, name: &str) {
    if !list.iter().any(|existing| existing == name) {
        list.push(name.to_owned());
    }
}
