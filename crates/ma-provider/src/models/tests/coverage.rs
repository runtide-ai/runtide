// SPDX-License-Identifier: Apache-2.0

//! Additional catalog cache boundary tests for the coverage ratchet.

use std::time::{Duration, Instant};

use crate::models::cache::CatalogCache;
use crate::models::normalize::NormalizedModel;

fn model(id: &str) -> Vec<NormalizedModel> {
    vec![NormalizedModel {
        id: id.to_owned(),
        display_name: id.to_owned(),
        created_at: "1970-01-01T00:00:00Z".to_owned(),
    }]
}

#[test]
fn catalog_cache_evicts_oldest_entry_at_capacity() {
    let mut cache = CatalogCache::new();
    let base = Instant::now();
    for index in 0..=64u64 {
        cache.insert(
            &format!("provider-{index}"),
            model(&format!("model-{index}")),
            None,
            None,
            base + Duration::from_secs(index),
        );
    }
    assert!(cache.last_good("provider-0").is_none());
    assert!(cache.last_good("provider-64").is_some());
}

#[test]
fn catalog_cache_touch_refreshes_entry_and_clears_unsupported_marker() {
    let mut cache = CatalogCache::new();
    let now = Instant::now();
    cache.insert(
        "provider",
        model("model"),
        Some("etag".to_owned()),
        None,
        now,
    );
    cache.mark_unsupported("provider", now);
    cache.touch("provider", None, None, now + Duration::from_secs(200));
    assert!(
        cache
            .get("provider", now + Duration::from_secs(400))
            .is_some()
    );
    assert!(!cache.is_unsupported("provider", now));
}
