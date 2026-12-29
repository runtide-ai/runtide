// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use super::super::{Config, ConfigError, MultiagentConfig};

fn base_env() -> HashMap<String, String> {
    HashMap::from([(
        "MA_DATABASE_URL".to_owned(),
        "postgres://postgres:postgres@127.0.0.1:5432/runtide".to_owned(),
    )])
}

#[test]
fn multiagent_config_defaults_and_valid_overrides() {
    let env = base_env();
    let cfg = Config::from_source(|key| env.get(key).cloned()).expect("defaults");
    assert_eq!(cfg.multiagent, MultiagentConfig::default());
    assert_eq!(cfg.multiagent.max_concurrent_threads, 8);
    assert_eq!(cfg.multiagent.max_threads_per_session, 64);

    let mut env = base_env();
    env.insert(
        "MA_MULTIAGENT_MAX_CONCURRENT_THREADS".to_owned(),
        "25".to_owned(),
    );
    env.insert(
        "MA_MULTIAGENT_MAX_THREADS_PER_SESSION".to_owned(),
        "1000".to_owned(),
    );
    let cfg = Config::from_source(|key| env.get(key).cloned()).expect("max bounds");
    assert_eq!(cfg.multiagent.max_concurrent_threads, 25);
    assert_eq!(cfg.multiagent.max_threads_per_session, 1000);
}

#[test]
fn multiagent_config_rejects_out_of_range_bounds() {
    for (key, value) in [
        ("MA_MULTIAGENT_MAX_CONCURRENT_THREADS", "0"),
        ("MA_MULTIAGENT_MAX_CONCURRENT_THREADS", "26"),
        ("MA_MULTIAGENT_MAX_THREADS_PER_SESSION", "0"),
        ("MA_MULTIAGENT_MAX_THREADS_PER_SESSION", "1001"),
    ] {
        let mut env = base_env();
        env.insert(key.to_owned(), value.to_owned());
        let err = Config::from_source(|k| env.get(k).cloned()).expect_err("must reject");
        assert!(
            matches!(err, ConfigError::Invalid { name, .. } if name == key),
            "unexpected error for {key}={value}: {err}"
        );
    }
}
