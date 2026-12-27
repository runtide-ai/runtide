// SPDX-License-Identifier: Apache-2.0

//! Unit tests for token parsing, micro-USD cost rounding, input validation, and
//! monthly budget comparison.

use serde_json::json;

use super::{
    ModelPriceUpsert, ModelRates, TokenBudgetStatus, TokenUsage, WorkspaceLimitsUpdate,
    compute_cost_micros, validate_limits, validate_model_price,
};

#[test]
fn parses_flat_and_nested_cache_creation_usage() {
    let flat = TokenUsage::from_json(&json!({
        "input_tokens": 10,
        "output_tokens": 4,
        "cache_read_input_tokens": 2,
        "cache_creation_input_tokens": 3
    }));
    assert_eq!(
        flat,
        TokenUsage {
            input_tokens: 10,
            output_tokens: 4,
            cache_read_input_tokens: 2,
            cache_creation_input_tokens: 3,
        }
    );
    assert_eq!(flat.total(), 19);

    let nested = TokenUsage::from_json(&json!({
        "input_tokens": 1,
        "output_tokens": 2,
        "cache_read_input_tokens": 3,
        "cache_creation": {
            "ephemeral_5m_input_tokens": 4,
            "ephemeral_1h_input_tokens": 5
        }
    }));
    assert_eq!(nested.cache_creation_input_tokens, 9);

    let negative = TokenUsage::from_json(&json!({ "input_tokens": -5 }));
    assert_eq!(negative, TokenUsage::default());
}

#[test]
fn computes_integer_micros_cost_with_rounding_half_up() {
    let usage = TokenUsage {
        input_tokens: 1000,
        output_tokens: 500,
        cache_read_input_tokens: 200,
        cache_creation_input_tokens: 100,
    };
    let rates = ModelRates {
        input_micros_per_million: 1_000_000,
        output_micros_per_million: 2_000_000,
        cache_read_micros_per_million: 100_000,
        cache_creation_micros_per_million: 1_250_000,
    };
    // 1000*1 + 500*2 + 200*0.1 + 100*1.25 = 2145 micros.
    assert_eq!(compute_cost_micros(usage, Some(rates)), 2145);
    assert_eq!(compute_cost_micros(usage, None), 0);

    let half = TokenUsage {
        input_tokens: 1,
        ..Default::default()
    };
    let half_rate = ModelRates {
        input_micros_per_million: 500_000,
        ..Default::default()
    };
    assert_eq!(compute_cost_micros(half, Some(half_rate)), 1);
    assert_eq!(compute_cost_micros(half, Some(ModelRates::default())), 0);
}

#[test]
fn validates_limits_and_price_inputs() {
    assert!(validate_limits(&WorkspaceLimitsUpdate::default()).is_ok());
    assert!(
        validate_limits(&WorkspaceLimitsUpdate {
            requests_per_minute: Some(-1),
            ..Default::default()
        })
        .is_err()
    );
    let mut price = ModelPriceUpsert {
        provider_id: "p".to_owned(),
        model: "m".to_owned(),
        input_micros_per_million: 1,
        output_micros_per_million: 0,
        cache_read_micros_per_million: 0,
        cache_creation_micros_per_million: 0,
    };
    assert!(validate_model_price(&price).is_ok());
    price.model.clear();
    assert!(validate_model_price(&price).is_err());
}

#[test]
fn budget_exceeded_compares_against_configured_budget() {
    assert!(
        !TokenBudgetStatus {
            monthly_token_budget: None,
            tokens_used: 100,
        }
        .exceeded()
    );
    assert!(
        TokenBudgetStatus {
            monthly_token_budget: Some(100),
            tokens_used: 100,
        }
        .exceeded()
    );
    assert!(
        !TokenBudgetStatus {
            monthly_token_budget: Some(101),
            tokens_used: 100,
        }
        .exceeded()
    );
}
