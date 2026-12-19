// SPDX-License-Identifier: Apache-2.0

//! Proxy-side TLS interception certificate resolution and per-host leaf cache.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use tokio_rustls::TlsAcceptor;

use crate::sandbox::egress::ca::{EgressTlsError, EphemeralEgressCa};

/// Per-host leaf certificate cache backed by the ephemeral session CA.
pub(super) struct CertificateCache {
    ca: Arc<EphemeralEgressCa>,
    certs: Mutex<HashMap<String, Arc<CertifiedKey>>>,
}

impl fmt::Debug for CertificateCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CertificateCache")
            .field("ca", &self.ca)
            .field(
                "hosts",
                &self.certs.lock().map(|map| map.len()).unwrap_or(0),
            )
            .finish()
    }
}

impl CertificateCache {
    pub(super) fn new(ca: Arc<EphemeralEgressCa>) -> Self {
        Self {
            ca,
            certs: Mutex::new(HashMap::new()),
        }
    }

    pub(super) fn tls_acceptor(&self, host: &str) -> Result<TlsAcceptor, EgressTlsError> {
        let certified = self.certified_key(host)?;
        let resolver = Arc::new(SingleHostResolver {
            host: host.to_owned(),
            certified,
        });
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| EgressTlsError::ProtocolConfig)?;
        let mut config = builder.with_no_client_auth().with_cert_resolver(resolver);
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(TlsAcceptor::from(Arc::new(config)))
    }

    fn certified_key(&self, host: &str) -> Result<Arc<CertifiedKey>, EgressTlsError> {
        {
            let certs = self
                .certs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(certified) = certs.get(host) {
                return Ok(Arc::clone(certified));
            }
        }
        let now = EphemeralEgressCa::now_unix()?;
        let leaf = self.ca.issue_leaf(host, now)?;
        let chain = vec![CertificateDer::from(leaf.cert_der)];
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf.key_pkcs8));
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let certified = CertifiedKey::from_der(chain, key, &provider)
            .map_err(|_| EgressTlsError::KeyMismatch)?;
        let certified = Arc::new(certified);
        let mut certs = self
            .certs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = certs
            .entry(host.to_owned())
            .or_insert_with(|| Arc::clone(&certified));
        Ok(Arc::clone(entry))
    }

    pub(super) fn clear(&self) {
        let mut certs = self
            .certs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        certs.clear();
    }
}

struct SingleHostResolver {
    host: String,
    certified: Arc<CertifiedKey>,
}

impl fmt::Debug for SingleHostResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SingleHostResolver")
            .field("host", &self.host)
            .field("certified", &"<redacted>")
            .finish()
    }
}

impl ResolvesServerCert for SingleHostResolver {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let server_name = client_hello.server_name()?;
        if server_name.eq_ignore_ascii_case(&self.host) {
            Some(Arc::clone(&self.certified))
        } else {
            None
        }
    }
}
