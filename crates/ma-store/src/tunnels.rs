// SPDX-License-Identifier: Apache-2.0

//! MCP tunnels, encrypted connector tokens, and CA certificate persistence.

mod certificates;
mod crud;
mod tokens;
mod types;

pub use tokens::generate_tunnel_token;
pub use types::{
    NewTunnelCertificate, TunnelCertificateListFilters, TunnelCertificateRow, TunnelListFilters,
    TunnelRow, TunnelTokenSecret,
};

const TUNNEL_COLUMNS: &str = "id, workspace_id, domain, display_name, token_id, token_nonce, \
    token_ciphertext, token_encryption_version, token_dek_version, created_at, updated_at, \
    archived_at";
const CERTIFICATE_COLUMNS: &str = "id, workspace_id, tunnel_id, fingerprint, expires_at, \
    created_at, archived_at";
