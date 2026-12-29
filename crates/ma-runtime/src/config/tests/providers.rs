// SPDX-License-Identifier: Apache-2.0
//! Multi-provider profile configuration tests (ADR 0057).

use secrecy::ExposeSecret;

use ma_provider::ProviderProtocol;

use super::super::load::build_loaded_config;
use super::super::*;
use super::env_consts::*;
use super::lookup;

fn base_pairs<'a>(extra: &'a [(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut pairs = vec![(ENV_DATABASE_URL, "postgres://db/runtide")];
    pairs.extend_from_slice(extra);
    pairs
}

fn config(extra: &[(&str, &str)]) -> Config {
    Config::from_source(lookup(&base_pairs(extra))).expect("config")
}

fn config_error(extra: &[(&str, &str)]) -> ConfigError {
    Config::from_source(lookup(&base_pairs(extra))).expect_err("config must fail")
}

#[test]
fn legacy_provider_variables_build_one_anthropic_profile() {
    let config = config(&[
        (ENV_MA_ANTHROPIC_API_KEY, "sk-ant-legacy-secret"),
        (ENV_MA_ANTHROPIC_BASE_URL, "https://gateway.example.test"),
    ]);
    assert_eq!(config.providers.default_provider, "anthropic");
    assert!(!config.providers.profiles_explicit);
    assert_eq!(config.providers.profiles.len(), 1);
    let profile = &config.providers.profiles[0];
    assert_eq!(profile.id, "anthropic");
    assert_eq!(profile.protocol, ProviderProtocol::Anthropic);
    assert_eq!(profile.base_url, "https://gateway.example.test");
    assert_eq!(
        profile.api_key.as_ref().map(|key| key.expose_secret()),
        Some("sk-ant-legacy-secret")
    );
    assert!(profile.list_models);
    assert!(profile.models.is_empty());

    let provider = config.provider_config();
    assert_eq!(provider.default_provider, "anthropic");
    assert_eq!(provider.providers.len(), 1);
    assert_eq!(
        provider.providers[0].base_url,
        "https://gateway.example.test"
    );
}

#[test]
fn legacy_alias_fallback_and_anonymous_profile() {
    let config = config(&[(ENV_ANTHROPIC_API_KEY, "sk-ant-alias")]);
    assert_eq!(
        config.providers.profiles[0]
            .api_key
            .as_ref()
            .map(|key| key.expose_secret()),
        Some("sk-ant-alias")
    );
    assert_eq!(
        config.providers.profiles[0].base_url,
        DEFAULT_ANTHROPIC_BASE_URL
    );
    let anonymous = config_no_key();
    assert!(anonymous.providers.profiles[0].api_key.is_none());
}

fn config_no_key() -> Config {
    config(&[])
}

#[test]
fn legacy_default_provider_must_exist() {
    let error = config_error(&[(ENV_MODEL_PROVIDER, "openai")]);
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDER),
        "{error:?}"
    );
    assert!(!error.to_string().contains("sk-"));
}

#[test]
fn parses_multiple_profiles_with_defaults_and_explicit_fields() {
    let json = r#"[
        {
            "id": "anthropic",
            "protocol": "anthropic",
            "api_key_env": "TEST_ANTHROPIC_KEY"
        },
        {
            "id": "openai",
            "protocol": "openai-compatible",
            "api_key": "openai-secret",
            "base_url": "https://gateway.example.test/v1",
            "list_models": false,
            "models": ["gpt-5", "gpt-4.1", "gpt-5"]
        },
        {
            "id": "local",
            "protocol": "openai",
            "base_url": "http://127.0.0.1:18080"
        }
    ]"#;
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_DEPLOYMENT_PROFILE, "development"),
        (ENV_MODEL_PROVIDER, "openai"),
        (ENV_MODEL_PROVIDERS_JSON, json),
        ("TEST_ANTHROPIC_KEY", "anthropic-profile-secret"),
    ]))
    .expect("profiles");
    assert!(config.providers.profiles_explicit);
    assert_eq!(config.providers.default_provider, "openai");
    assert_eq!(config.providers.profiles.len(), 3);

    let anthropic = &config.providers.profiles[0];
    assert_eq!(anthropic.protocol, ProviderProtocol::Anthropic);
    assert_eq!(anthropic.base_url, DEFAULT_ANTHROPIC_BASE_URL);
    assert_eq!(
        anthropic.api_key.as_ref().map(|key| key.expose_secret()),
        Some("anthropic-profile-secret")
    );
    assert!(anthropic.list_models);

    let openai = &config.providers.profiles[1];
    assert_eq!(openai.protocol, ProviderProtocol::OpenAiCompatible);
    assert_eq!(openai.base_url, "https://gateway.example.test/v1");
    assert_eq!(
        openai.api_key.as_ref().map(|key| key.expose_secret()),
        Some("openai-secret")
    );
    assert!(!openai.list_models);
    assert_eq!(openai.models, vec!["gpt-5", "gpt-4.1"]);

    let local = &config.providers.profiles[2];
    assert_eq!(local.protocol, ProviderProtocol::OpenAiCompatible);
    assert_eq!(local.base_url, "http://127.0.0.1:18080");
    assert!(local.api_key.is_none());
    assert!(local.list_models);

    let provider = config.provider_config();
    assert_eq!(provider.default_provider, "openai");
    assert_eq!(provider.providers.len(), 3);

    let debug = format!("{config:?}");
    assert!(!debug.contains("openai-secret"), "{debug}");
    assert!(!debug.contains("anthropic-profile-secret"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
}

#[test]
fn explicit_default_provider_must_exist() {
    let json = r#"[{"id":"anthropic","protocol":"anthropic"}]"#;
    let error = config_error(&[
        (ENV_MODEL_PROVIDERS_JSON, json),
        (ENV_MODEL_PROVIDER, "openai"),
    ]);
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
        "{error:?}"
    );
}

#[test]
fn rejects_duplicate_provider_ids() {
    let json = r#"[
        {"id":"anthropic","protocol":"anthropic"},
        {"id":"anthropic","protocol":"openai-compatible"}
    ]"#;
    let error = config_error(&[(ENV_MODEL_PROVIDERS_JSON, json)]);
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
        "{error:?}"
    );
    assert!(error.to_string().contains("duplicate"), "{error}");
}

#[test]
fn rejects_invalid_provider_ids_and_unknown_fields() {
    for json in [
        r#"[{"id":"","protocol":"anthropic"}]"#,
        r#"[{"id":".","protocol":"anthropic"}]"#,
        r#"[{"id":"..","protocol":"anthropic"}]"#,
        r#"[{"id":"bad/id","protocol":"anthropic"}]"#,
        r#"[{"id":"bad id","protocol":"anthropic"}]"#,
        r#"[{"id":"ok","protocol":"openai_compatible"}]"#,
        r#"[{"id":"ok","protocol":"unknown"}]"#,
        r#"[{"id":"ok","protocol":"anthropic","extra":1}]"#,
        r#"{"id":"ok","protocol":"anthropic"}"#,
        r#"not json"#,
    ] {
        let error = config_error(&[(ENV_MODEL_PROVIDERS_JSON, json)]);
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
            "{json}: {error:?}"
        );
    }
}

#[test]
fn rejects_invalid_profile_base_urls() {
    for (profile, deployment) in [
        (
            r#"{"id":"a","protocol":"anthropic","base_url":"ftp://gateway.example.test"}"#,
            "development",
        ),
        (
            r#"{"id":"a","protocol":"anthropic","base_url":"https://user:pass@gateway.example.test"}"#,
            "development",
        ),
        (
            r#"{"id":"a","protocol":"anthropic","base_url":"https://gateway.example.test?key=1"}"#,
            "development",
        ),
        (
            r#"{"id":"a","protocol":"anthropic","base_url":"https://gateway.example.test#x"}"#,
            "development",
        ),
        (
            r#"{"id":"a","protocol":"anthropic","base_url":"http://gateway.example.test"}"#,
            "development",
        ),
        (
            r#"{"id":"a","protocol":"anthropic","base_url":"http://127.0.0.1:8080"}"#,
            "production",
        ),
        (
            r#"{"id":"a","protocol":"openai-compatible","base_url":"   "}"#,
            "development",
        ),
    ] {
        let json = format!("[{profile}]");
        let error = Config::from_source(lookup(&base_pairs(&[
            (ENV_DEPLOYMENT_PROFILE, deployment),
            (ENV_MODEL_PROVIDERS_JSON, json.as_str()),
        ])))
        .expect_err("invalid base url");
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
            "{profile}: {error:?}"
        );
        assert!(!error.to_string().contains("user:pass"), "{error}");
    }
    let production = config(&[
        (ENV_DEPLOYMENT_PROFILE, "production"),
        (
            ENV_MODEL_PROVIDERS_JSON,
            r#"[{"id":"anthropic","protocol":"anthropic","base_url":"https://api.anthropic.com"}]"#,
        ),
    ]);
    assert_eq!(
        production.providers.profiles[0].base_url,
        "https://api.anthropic.com"
    );
}

#[test]
fn validates_api_key_source_rules() {
    for profile in [
        r#"{"id":"a","protocol":"anthropic","api_key":"x","api_key_env":"KEY"}"#,
        r#"{"id":"a","protocol":"anthropic","api_key":""}"#,
        r#"{"id":"a","protocol":"anthropic","api_key_env":""}"#,
        r#"{"id":"a","protocol":"anthropic","api_key_env":"MISSING_KEY"}"#,
        r#"{"id":"a","protocol":"anthropic","api_key_env":"EMPTY_KEY"}"#,
    ] {
        let json = format!("[{profile}]");
        let error = Config::from_source(lookup(&base_pairs(&[
            (ENV_MODEL_PROVIDERS_JSON, json.as_str()),
            ("EMPTY_KEY", "   "),
        ])))
        .expect_err("invalid key source");
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
            "{profile}: {error:?}"
        );
        assert!(!error.to_string().contains("MISSING_KEY_VALUE"));
    }
}

#[test]
fn validates_explicit_model_lists() {
    let json = r#"[
        {"id":"anthropic","protocol":"anthropic","list_models":false},
        {"id":"openai","protocol":"openai-compatible","models":["gpt-5","gpt-4.1","gpt-5"]}
    ]"#;
    let error = config_error(&[
        (ENV_MODEL_PROVIDER, "gateway"),
        (ENV_MODEL_PROVIDERS_JSON, json),
    ]);
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
        "{error:?}"
    );
    assert!(error.to_string().contains("list_models"), "{error}");

    for model in ["", " ", "org/model", "model\n"] {
        let json = format!(r#"[{{"id":"anthropic","protocol":"anthropic","models":["{model}"]}}]"#);
        let error = config_error(&[(ENV_MODEL_PROVIDERS_JSON, json.as_str())]);
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
            "{model:?}: {error:?}"
        );
    }
}

#[test]
fn config_report_documents_provider_profiles_without_leaking_keys() {
    let json = r#"[{"id":"anthropic","protocol":"anthropic","api_key":"profile-report-secret"}]"#;
    let loaded = build_loaded_config(
        None,
        ValueSource::Default,
        lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (ENV_MODEL_PROVIDERS_JSON, json),
        ]),
    )
    .expect("loaded");
    let report = render_config_report(&loaded, None, false);
    assert!(report.contains("model_providers_json = "), "{report}");
    assert!(!report.contains("profile-report-secret"), "{report}");
    assert!(report.contains("<redacted>"), "{report}");
}

#[test]
fn parses_catalog_block_inherits_profile_defaults_and_keeps_inference_protocol() {
    let json = r#"[
        {
            "id": "gateway",
            "protocol": "anthropic",
            "base_url": "https://inference.example.test/anthropic",
            "api_key_env": "PROFILE_KEY",
            "models": ["fallback-b", "fallback-a"],
            "catalog": {
                "protocol": "openai-compatible"
            }
        },
        {
            "id": "local",
            "protocol": "openai-compatible",
            "base_url": "https://profile.example.test/v1",
            "api_key": "profile-secret",
            "list_models": false,
            "catalog": {
                "protocol": "openai-compatible",
                "base_url": "https://catalog.example.test/v1",
                "api_key_env": "CATALOG_KEY",
                "list_models": true,
                "path": "/custom/models"
            }
        }
    ]"#;
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_MODEL_PROVIDER, "gateway"),
        (ENV_MODEL_PROVIDERS_JSON, json),
        ("PROFILE_KEY", "profile-key-value"),
        ("CATALOG_KEY", "catalog-key-value"),
    ]))
    .expect("catalog profiles");
    assert_eq!(config.providers.profiles.len(), 2);

    let gateway = &config.providers.profiles[0];
    assert_eq!(gateway.protocol, ProviderProtocol::Anthropic);
    assert_eq!(gateway.base_url, "https://inference.example.test/anthropic");
    assert_eq!(gateway.models, vec!["fallback-b", "fallback-a"]);
    let catalog = gateway.catalog.as_ref().expect("catalog");
    assert_eq!(catalog.protocol, ProviderProtocol::OpenAiCompatible);
    assert_eq!(catalog.base_url, gateway.base_url);
    assert_eq!(
        catalog.api_key.as_ref().map(|key| key.expose_secret()),
        Some("profile-key-value")
    );
    assert!(catalog.list_models);
    assert!(catalog.path.is_none());
    assert_eq!(
        gateway.catalog_api_key().map(|key| key.expose_secret()),
        Some("profile-key-value")
    );
    assert_eq!(
        gateway.catalog_base_url(),
        "https://inference.example.test/anthropic"
    );

    let local = &config.providers.profiles[1];
    assert_eq!(local.protocol, ProviderProtocol::OpenAiCompatible);
    assert!(!local.list_models);
    assert!(local.models.is_empty());
    let catalog = local.catalog.as_ref().expect("catalog");
    assert_eq!(catalog.protocol, ProviderProtocol::OpenAiCompatible);
    assert_eq!(catalog.base_url, "https://catalog.example.test/v1");
    assert_eq!(
        catalog.api_key.as_ref().map(|key| key.expose_secret()),
        Some("catalog-key-value")
    );
    assert!(catalog.list_models);
    assert_eq!(catalog.path.as_deref(), Some("/custom/models"));
    local.validate().expect("catalog profile validates");

    let debug = format!("{config:?}");
    assert!(!debug.contains("profile-key-value"), "{debug}");
    assert!(!debug.contains("catalog-key-value"), "{debug}");
    assert!(!debug.contains("profile-secret"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
}

#[test]
fn catalog_key_inheritance_requires_matching_origin_and_normalizes_default_ports() {
    let same_origin = r#"[
        {
            "id": "gateway",
            "protocol": "anthropic",
            "base_url": "https://Gateway.Example.Test/anthropic",
            "api_key_env": "PROFILE_KEY",
            "catalog": {
                "protocol": "openai-compatible",
                "base_url": "https://gateway.example.test:443/v1"
            }
        }
    ]"#;
    let same_origin_config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_MODEL_PROVIDER, "gateway"),
        (ENV_MODEL_PROVIDERS_JSON, same_origin),
        ("PROFILE_KEY", "profile-key-value"),
    ]))
    .expect("same-origin catalog inherits profile key");
    let gateway = &same_origin_config.providers.profiles[0];
    assert_eq!(
        gateway.catalog_api_key().map(|key| key.expose_secret()),
        Some("profile-key-value")
    );

    let cross_origin = r#"[
        {
            "id": "gateway",
            "protocol": "anthropic",
            "base_url": "https://inference.example.test",
            "api_key": "profile-secret-value",
            "catalog": {
                "protocol": "openai-compatible",
                "base_url": "https://catalog.example.test/v1"
            }
        }
    ]"#;
    let error = config_error(&[
        (ENV_MODEL_PROVIDER, "gateway"),
        (ENV_MODEL_PROVIDERS_JSON, cross_origin),
    ]);
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
        "{error:?}"
    );
    let message = error.to_string();
    assert!(message.contains("catalog.api_key"), "{message}");
    assert!(message.contains("catalog.api_key_env"), "{message}");
    assert!(message.contains("catalog origin differs"), "{message}");
    assert!(!message.contains("profile-secret-value"), "{message}");

    let port_mismatch = r#"[
        {
            "id": "gateway",
            "protocol": "anthropic",
            "base_url": "https://inference.example.test",
            "api_key": "profile-secret-value",
            "catalog": {
                "protocol": "openai-compatible",
                "base_url": "https://inference.example.test:8443/v1"
            }
        }
    ]"#;
    assert!(
        Config::from_source(lookup(&base_pairs(&[
            (ENV_MODEL_PROVIDER, "gateway"),
            (ENV_MODEL_PROVIDERS_JSON, port_mismatch),
        ])))
        .is_err(),
        "different effective port is a different origin"
    );

    let explicit = r#"[
        {
            "id": "gateway",
            "protocol": "anthropic",
            "base_url": "https://inference.example.test",
            "api_key": "profile-secret-value",
            "catalog": {
                "protocol": "openai-compatible",
                "base_url": "https://catalog.example.test/v1",
                "api_key": "catalog-secret-value"
            }
        }
    ]"#;
    let explicit_config = config(&[
        (ENV_MODEL_PROVIDER, "gateway"),
        (ENV_MODEL_PROVIDERS_JSON, explicit),
    ]);
    assert_eq!(
        explicit_config.providers.profiles[0]
            .catalog_api_key()
            .map(|key| key.expose_secret()),
        Some("catalog-secret-value")
    );

    let anonymous = r#"[
        {
            "id": "gateway",
            "protocol": "anthropic",
            "base_url": "https://inference.example.test",
            "catalog": {
                "protocol": "openai-compatible",
                "base_url": "https://catalog.example.test/v1"
            }
        }
    ]"#;
    let anonymous_config = config(&[
        (ENV_MODEL_PROVIDER, "gateway"),
        (ENV_MODEL_PROVIDERS_JSON, anonymous),
    ]);
    assert!(
        anonymous_config.providers.profiles[0]
            .catalog_api_key()
            .is_none(),
        "anonymous profiles never synthesize a catalog key"
    );
}

#[test]
fn catalog_list_models_false_inherits_profile_flag_and_requires_models() {
    let json = r#"[
        {
            "id": "gateway",
            "protocol": "anthropic",
            "list_models": false,
            "models": ["model-a"],
            "catalog": {"protocol": "openai-compatible"}
        }
    ]"#;
    let config = config(&[
        (ENV_MODEL_PROVIDER, "gateway"),
        (ENV_MODEL_PROVIDERS_JSON, json),
    ]);
    let catalog = config.providers.profiles[0]
        .catalog
        .as_ref()
        .expect("catalog");
    assert!(!catalog.list_models);
    assert_eq!(config.providers.profiles[0].models, vec!["model-a"]);

    let json = r#"[
        {
            "id": "gateway",
            "protocol": "anthropic",
            "catalog": {
                "protocol": "openai-compatible",
                "list_models": false
            }
        }
    ]"#;
    let error = config_error(&[
        (ENV_MODEL_PROVIDER, "gateway"),
        (ENV_MODEL_PROVIDERS_JSON, json),
    ]);
    assert!(
        matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
        "{error:?}"
    );
    assert!(error.to_string().contains("list_models"), "{error}");
}

#[test]
fn rejects_invalid_catalog_keys_urls_protocols_and_paths() {
    for (deployment, catalog) in [
        (
            "development",
            r#"{"protocol":"openai-compatible","api_key":"x","api_key_env":"KEY"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","api_key":""}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","api_key_env":""}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","api_key_env":"MISSING_KEY"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","base_url":"ftp://catalog.example.test"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","base_url":"https://user:pass@catalog.example.test"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","base_url":"https://catalog.example.test?key=1"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","base_url":"https://catalog.example.test#x"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","base_url":"http://catalog.example.test"}"#,
        ),
        (
            "production",
            r#"{"protocol":"openai-compatible","base_url":"http://127.0.0.1:8080"}"#,
        ),
        ("development", r#"{"protocol":"openai_compatible"}"#),
        ("development", r#"{"protocol":"unknown"}"#),
        (
            "development",
            r#"{"base_url":"https://catalog.example.test"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","extra":1}"#,
        ),
        (
            "development",
            r#"{"protocol":"anthropic","path":"/models"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","path":"models"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","path":"/models?x=1"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","path":"/models#x"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","path":"/ models"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","path":"/../models"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","path":"//x"}"#,
        ),
        (
            "development",
            r#"{"protocol":"openai-compatible","path":"/models//x"}"#,
        ),
    ] {
        let json = format!(r#"[{{"id":"gateway","protocol":"anthropic","catalog":{catalog}}}]"#);
        let error = Config::from_source(lookup(&base_pairs(&[
            (ENV_DEPLOYMENT_PROFILE, deployment),
            (ENV_MODEL_PROVIDER, "gateway"),
            (ENV_MODEL_PROVIDERS_JSON, json.as_str()),
        ])))
        .expect_err("invalid catalog");
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_MODEL_PROVIDERS_JSON),
            "{catalog}: {error:?}"
        );
        assert!(!error.to_string().contains("user:pass"), "{error}");
    }
}

#[test]
fn config_report_redacts_catalog_keys_and_explains_catalog_blocks() {
    let json = r#"[{
        "id": "gateway",
        "protocol": "anthropic",
        "api_key": "profile-report-secret",
        "catalog": {
            "protocol": "openai-compatible",
            "base_url": "https://catalog.example.test/v1",
            "api_key": "catalog-report-secret"
        }
    }]"#;
    let loaded = build_loaded_config(
        None,
        ValueSource::Default,
        lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (ENV_MODEL_PROVIDER, "gateway"),
            (ENV_MODEL_PROVIDERS_JSON, json),
        ]),
    )
    .expect("loaded");
    let report = render_config_report(&loaded, None, true);
    assert!(report.contains("model_providers_json = "), "{report}");
    assert!(!report.contains("profile-report-secret"), "{report}");
    assert!(!report.contains("catalog-report-secret"), "{report}");
    assert!(report.contains("<redacted>"), "{report}");
    assert!(
        report.contains("catalog blocks decouple model discovery"),
        "{report}"
    );
}
