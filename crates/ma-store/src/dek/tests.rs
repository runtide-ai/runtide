// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use zeroize::Zeroizing;

use crate::dek::{ActiveDek, DekCache};
use crate::kms::{Kms, LocalKms, VaultTransitConfig, VaultTransitKms};

#[test]
fn dek_cache_stores_evicts_oldest_and_respects_scopes() {
    let cache = DekCache::new(Duration::from_secs(60), 2);
    let key1 = Zeroizing::new([1u8; 32]);
    let key2 = Zeroizing::new([2u8; 32]);
    let key3 = Zeroizing::new([3u8; 32]);

    cache.insert_active("scope_a", "ws_1", 1, key1.clone());
    cache.insert_version("scope_a", "ws_2", 1, key2.clone());
    assert_eq!(cache.get_version("scope_a", "ws_1", 1), Some(key1.clone()));
    assert_eq!(cache.get_version("scope_b", "ws_1", 1), None);

    let active = cache
        .get_active("scope_a", "ws_1")
        .expect("cached active dek");
    assert_eq!(active.version, 1);
    assert_eq!(*active.key, [1u8; 32]);
    let debug = format!("{active:?}");
    assert!(debug.contains("<redacted>"), "{debug}");

    // Third insert overflows max_entries=2 and evicts oldest entry (not wholesale clear).
    cache.insert_version("scope_a", "ws_3", 1, key3.clone());
    assert_eq!(cache.get_version("scope_a", "ws_3", 1), Some(key3));
    let remaining = [
        cache.get_version("scope_a", "ws_1", 1).is_some(),
        cache.get_version("scope_a", "ws_2", 1).is_some(),
    ]
    .into_iter()
    .filter(|present| *present)
    .count();
    assert_eq!(remaining, 1, "only one prior entry should be evicted");

    cache.evict_version("scope_a", 1);
    cache.invalidate_workspace("ws_3");
    assert_eq!(cache.get_version("scope_a", "ws_3", 1), None);
}

#[test]
fn dek_cache_zero_ttl_disables_caching() {
    let cache = DekCache::new(Duration::ZERO, 16);
    cache.insert_active("scope_a", "ws_1", 1, Zeroizing::new([9u8; 32]));
    assert!(cache.get_active("scope_a", "ws_1").is_none());
    assert!(cache.get_version("scope_a", "ws_1", 1).is_none());
}

#[test]
fn dek_cache_clamps_huge_ttl_and_never_panics() {
    let cache = DekCache::new(Duration::MAX, 4);
    assert_eq!(
        cache.ttl(),
        Duration::from_secs(crate::MAX_DEK_CACHE_TTL_SECONDS)
    );
    cache.insert_active("scope_a", "ws_huge", 1, Zeroizing::new([7u8; 32]));
    let active = cache
        .get_active("scope_a", "ws_huge")
        .expect("clamped active entry");
    assert_eq!(active.version, 1);
    cache.insert_version("scope_a", "ws_huge_b", 2, Zeroizing::new([8u8; 32]));
    assert_eq!(
        cache.get_version("scope_a", "ws_huge_b", 2),
        Some(Zeroizing::new([8u8; 32]))
    );
}

#[test]
fn active_dek_debug_redacts_key_material() {
    let active = ActiveDek {
        version: 4,
        key: Zeroizing::new([0x42u8; 32]),
    };
    let debug = format!("{active:?}");
    assert!(debug.contains("version: 4"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
    assert!(!debug.contains("66"), "{debug}");
}

#[test]
fn local_kms_cache_scope_distinguishes_master_secrets_without_leaking_them() {
    let a = LocalKms::new("secret-alpha-never-leak");
    let b = LocalKms::new("secret-beta-never-leak");
    assert_ne!(a.cache_scope(), b.cache_scope());
    assert!(!a.cache_scope().contains("alpha"));
    assert!(!b.cache_scope().contains("beta"));
}

#[test]
fn vault_transit_rejects_remote_plaintext_http_but_allows_loopback_and_https() {
    let remote_http = VaultTransitKms::new(VaultTransitConfig {
        address: "http://vault.internal.example.com:8200".to_owned(),
        token: "vault-token".into(),
        transit_key: "runtide".to_owned(),
        namespace: None,
    });
    assert!(
        remote_http.is_err(),
        "remote plaintext http Vault URL must be rejected"
    );

    let loopback_http = VaultTransitKms::new(VaultTransitConfig {
        address: "http://127.0.0.1:8200".to_owned(),
        token: "vault-token".into(),
        transit_key: "runtide".to_owned(),
        namespace: None,
    });
    assert!(loopback_http.is_ok());

    let remote_https = VaultTransitKms::new(VaultTransitConfig {
        address: "https://vault.example.com:8200".to_owned(),
        token: "vault-token".into(),
        transit_key: "runtide".to_owned(),
        namespace: Some("team-a".to_owned()),
    })
    .expect("https vault");
    assert!(remote_https.cache_scope().contains("team-a"));
}

#[tokio::test]
async fn vault_transit_retries_transient_503_before_succeeding() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = Arc::clone(&attempts);
    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let n = attempts_clone.fetch_add(1, Ordering::SeqCst);
            let response = if n == 0 {
                "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_owned()
            } else {
                let body = r#"{"data":{"ciphertext":"vault:v2:retry-ok"}}"#;
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
            };
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });

    let kms = VaultTransitKms::new(VaultTransitConfig {
        address: format!("http://{addr}"),
        token: "vault-token".into(),
        transit_key: "runtide".to_owned(),
        namespace: None,
    })
    .expect("vault kms");
    let wrapped = kms
        .wrap_dek("ws_retry", &[5u8; 32])
        .await
        .expect("should succeed on retry");
    assert_eq!(wrapped, b"vault:v2:retry-ok");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    server.abort();
}
