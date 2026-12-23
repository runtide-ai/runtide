// SPDX-License-Identifier: Apache-2.0

use opencode_ai::Usage as OcUsage;

use super::super::from_oc_usage;

#[test]
fn from_oc_usage_normalizes_inclusive_input_and_cache_breakdowns() {
    let preferred = from_oc_usage(OcUsage {
        input_tokens: Some(22),
        non_cached_input_tokens: Some(10),
        output_tokens: Some(3),
        cache_read_input_tokens: Some(5),
        cache_write_input_tokens: Some(7),
        ..OcUsage::default()
    });
    assert_eq!(preferred.input_tokens, Some(10));
    assert_eq!(preferred.output_tokens, Some(3));
    assert_eq!(preferred.cache_read_input_tokens, Some(5));
    assert_eq!(preferred.cache_write_input_tokens, Some(7));

    let fallback = from_oc_usage(OcUsage {
        input_tokens: Some(22),
        output_tokens: Some(3),
        cache_read_input_tokens: Some(5),
        cache_write_input_tokens: Some(7),
        ..OcUsage::default()
    });
    assert_eq!(fallback.input_tokens, Some(10));

    let all_cached = from_oc_usage(OcUsage {
        input_tokens: Some(12),
        cache_read_input_tokens: Some(5),
        cache_write_input_tokens: Some(7),
        ..OcUsage::default()
    });
    assert_eq!(all_cached.input_tokens, Some(0));

    let malformed = from_oc_usage(OcUsage {
        input_tokens: Some(3),
        cache_read_input_tokens: Some(5),
        cache_write_input_tokens: Some(7),
        ..OcUsage::default()
    });
    assert_eq!(malformed.input_tokens, Some(0));
}
