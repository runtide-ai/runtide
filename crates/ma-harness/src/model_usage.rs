// SPDX-License-Identifier: Apache-2.0

//! Provider/ACP usage normalization helpers for [`ModelUsage`].

use crate::model::ModelUsage;

impl ModelUsage {
    /// Builds normalized usage from a provider or ACP report whose input total
    /// includes cached read/write tokens.
    ///
    /// Prefers an explicit non-cached count when supplied; otherwise subtracts
    /// the cache read/write counts from the inclusive input total (saturating at
    /// zero).
    #[must_use]
    pub fn from_inclusive_input(
        input_tokens: Option<u64>,
        non_cached_input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        cache_read_input_tokens: Option<u64>,
        cache_write_input_tokens: Option<u64>,
    ) -> Self {
        let input_tokens = non_cached_input_tokens.or_else(|| {
            input_tokens.map(|total| {
                total
                    .saturating_sub(cache_read_input_tokens.unwrap_or(0))
                    .saturating_sub(cache_write_input_tokens.unwrap_or(0))
            })
        });
        Self {
            input_tokens,
            output_tokens,
            cache_read_input_tokens,
            cache_write_input_tokens,
        }
    }
}
