// SPDX-License-Identifier: Apache-2.0

//! Single-flight credential refresh leasing, exchange, and commit.

use std::time::Duration;

use ma_store::Store;
use ma_store::vaults::{CommitRotatedOutcome, CredentialRow, RotatedOAuthToken};
use time::OffsetDateTime;

use super::parse::{
    ParsedExchange, build_refresh_request, parse_token_body, token_or_expiry_advanced,
};
use super::types::{OAuthCredentialState, OAuthRefreshConfig, RefreshOutcome};
use super::{MAX_TOKEN_PARSE_BYTES, McpOAuthService};

/// Cancellation-safe guard for an active OAuth refresh lease and its heartbeat task.
///
/// Dropping this guard (for example when an enclosing `tokio::select!` cancels
/// an in-flight refresh on `user.interrupt` or harness lease loss) immediately
/// aborts the heartbeat task and schedules a best-effort lease release so the
/// credential cannot remain locked indefinitely.
struct RefreshLeaseGuard {
    heartbeat: tokio::task::JoinHandle<()>,
    store: Store,
    workspace_id: String,
    vault_id: String,
    credential_id: String,
    owner: String,
    released: bool,
}

impl RefreshLeaseGuard {
    async fn release(mut self) {
        self.heartbeat.abort();
        self.released = true;
        let _ = self
            .store
            .release_credential_refresh_lease(
                &self.workspace_id,
                &self.vault_id,
                &self.credential_id,
                &self.owner,
            )
            .await;
    }
}

impl Drop for RefreshLeaseGuard {
    fn drop(&mut self) {
        self.heartbeat.abort();
        if !self.released
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let store = self.store.clone();
            let workspace_id = self.workspace_id.clone();
            let vault_id = self.vault_id.clone();
            let credential_id = self.credential_id.clone();
            let owner = self.owner.clone();
            handle.spawn(async move {
                let _ = store
                    .release_credential_refresh_lease(
                        &workspace_id,
                        &vault_id,
                        &credential_id,
                        &owner,
                    )
                    .await;
            });
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HeartbeatAction {
    Continue,
    Stop,
}

pub(super) fn heartbeat_action(
    renewed: &Result<bool, ma_store::StoreError>,
    elapsed_since_renewal: Duration,
    ttl: Duration,
    interval: Duration,
) -> HeartbeatAction {
    match renewed {
        Ok(true) => HeartbeatAction::Continue,
        Ok(false) => HeartbeatAction::Stop,
        Err(_) => {
            if elapsed_since_renewal >= ttl.saturating_sub(interval) {
                HeartbeatAction::Stop
            } else {
                HeartbeatAction::Continue
            }
        }
    }
}

impl McpOAuthService {
    /// Refreshes an `mcp_oauth` credential using single-flight DB leasing.
    ///
    /// A caller that passes the stale access token / expiry it observed gets
    /// the committed winner when another writer already rotated the token.
    /// The rotated token is persisted before it is returned; a commit
    /// conflict never dispatches the consumed refresh token.
    #[allow(clippy::too_many_arguments)]
    pub async fn refresh_credential(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        stale_access_token: Option<&str>,
        stale_expires_at: Option<OffsetDateTime>,
        actor: &str,
    ) -> Result<RefreshOutcome, ma_store::StoreError> {
        let Some((initial_row, initial_state)) = self
            .load_active_state(workspace_id, vault_id, credential_id)
            .await?
        else {
            return Ok(RefreshOutcome::NotFound);
        };
        if initial_row.auth_type != "mcp_oauth" {
            return Ok(RefreshOutcome::NoRefreshToken {
                access_token: initial_state.access_token,
            });
        }
        if let Some(winner) =
            self.winner_if_advanced(&initial_state, stale_access_token, stale_expires_at)
        {
            return Ok(winner);
        }
        if initial_state.refresh.is_none() {
            return Ok(RefreshOutcome::NoRefreshToken {
                access_token: initial_state.access_token,
            });
        }
        let owner = format!("mcp-oauth-{}", uuid::Uuid::now_v7().simple());
        let deadline = tokio::time::Instant::now() + self.timing.wait_timeout;
        let mut wait = self.timing.wait_initial;
        let mut current_row = initial_row;
        let mut current_state = initial_state;
        loop {
            let Some(claimed) = self
                .store
                .claim_credential_refresh_lease(
                    workspace_id,
                    vault_id,
                    credential_id,
                    &current_row.secret_nonce,
                    &current_row.secret_ciphertext,
                    &owner,
                    self.timing.lease_ttl,
                )
                .await?
            else {
                let Some((next_row, next_state)) = self
                    .load_active_state(workspace_id, vault_id, credential_id)
                    .await?
                else {
                    return Ok(RefreshOutcome::NotFound);
                };
                if let Some(winner) =
                    self.winner_if_advanced(&next_state, stale_access_token, stale_expires_at)
                {
                    return Ok(winner);
                }
                if next_row.secret_nonce != current_row.secret_nonce
                    || next_row.secret_ciphertext != current_row.secret_ciphertext
                {
                    return Ok(RefreshOutcome::Conflict);
                }
                if next_state.refresh.is_none() {
                    return Ok(RefreshOutcome::NoRefreshToken {
                        access_token: next_state.access_token,
                    });
                }
                if tokio::time::Instant::now() >= deadline {
                    return Ok(RefreshOutcome::ConnectError {
                        http_response: None,
                    });
                }
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(self.timing.wait_max);
                current_row = next_row;
                current_state = next_state;
                continue;
            };
            let Some(refresh) = current_state.refresh.clone() else {
                let _ = self
                    .store
                    .release_credential_refresh_lease(workspace_id, vault_id, credential_id, &owner)
                    .await;
                return Ok(RefreshOutcome::NoRefreshToken {
                    access_token: current_state.access_token,
                });
            };
            let guard = RefreshLeaseGuard {
                heartbeat: self.spawn_heartbeat(workspace_id, vault_id, credential_id, &owner),
                store: self.store.clone(),
                workspace_id: workspace_id.to_owned(),
                vault_id: vault_id.to_owned(),
                credential_id: credential_id.to_owned(),
                owner: owner.clone(),
                released: false,
            };
            let result = self
                .exchange_and_commit(
                    workspace_id,
                    vault_id,
                    credential_id,
                    &claimed,
                    &current_state,
                    &refresh,
                    stale_access_token,
                    stale_expires_at,
                    &owner,
                    actor,
                )
                .await;
            guard.release().await;
            return result;
        }
    }

    async fn load_active_state(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
    ) -> Result<Option<(CredentialRow, OAuthCredentialState)>, ma_store::StoreError> {
        let Some(row) = self
            .store
            .load_active_credential(workspace_id, vault_id, credential_id)
            .await?
        else {
            return Ok(None);
        };
        let secret = self
            .store
            .decrypt_credential_secret(workspace_id, &row, self.kms.as_ref())
            .await?;
        let state = OAuthCredentialState::parse(&row.auth_public, &secret);
        Ok(Some((row, state)))
    }

    fn winner_if_advanced(
        &self,
        state: &OAuthCredentialState,
        stale_access_token: Option<&str>,
        stale_expires_at: Option<OffsetDateTime>,
    ) -> Option<RefreshOutcome> {
        if !token_or_expiry_advanced(state, stale_access_token, stale_expires_at) {
            return None;
        }
        let access_token = state.access_token.clone()?;
        Some(RefreshOutcome::Succeeded {
            access_token,
            expires_at: state.expires_at,
            already_fresh: true,
        })
    }

    fn spawn_heartbeat(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        owner: &str,
    ) -> tokio::task::JoinHandle<()> {
        let store = self.store.clone();
        let workspace_id = workspace_id.to_owned();
        let vault_id = vault_id.to_owned();
        let credential_id = credential_id.to_owned();
        let owner = owner.to_owned();
        let ttl = self.timing.lease_ttl;
        let interval = self
            .timing
            .heartbeat_interval
            .min(self.timing.lease_ttl / 2)
            .max(Duration::from_millis(1));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            let mut last_renewed = tokio::time::Instant::now();
            loop {
                ticker.tick().await;
                // `tokio::spawn` does not inherit task-local state; re-enter
                // the workspace RLS context so the lease renewal matches rows
                // when the server connects under a restricted application role.
                let renewed = ma_store::rls::with_workspace_context(
                    workspace_id.clone(),
                    store.renew_credential_refresh_lease(
                        &workspace_id,
                        &vault_id,
                        &credential_id,
                        &owner,
                        ttl,
                    ),
                )
                .await;
                if let Err(error) = &renewed {
                    tracing::warn!(error = %error, "OAuth refresh lease renewal failed");
                }
                let action = heartbeat_action(&renewed, last_renewed.elapsed(), ttl, interval);
                if matches!(&renewed, Ok(true)) {
                    last_renewed = tokio::time::Instant::now();
                }
                if action == HeartbeatAction::Stop {
                    break;
                }
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn exchange_and_commit(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        claimed: &CredentialRow,
        state: &OAuthCredentialState,
        refresh: &OAuthRefreshConfig,
        stale_access_token: Option<&str>,
        stale_expires_at: Option<OffsetDateTime>,
        owner: &str,
        actor: &str,
    ) -> Result<RefreshOutcome, ma_store::StoreError> {
        let (body, headers, scrub) = build_refresh_request(refresh, state);
        let response = self
            .guarded_post(
                &refresh.token_endpoint,
                "OAuth token endpoint",
                &headers,
                &body,
                MAX_TOKEN_PARSE_BYTES,
            )
            .await;
        let Some(response) = response else {
            return Ok(RefreshOutcome::ConnectError {
                http_response: None,
            });
        };
        if response.status_code >= 200 && response.status_code < 300 {
            let parsed = parse_token_body(&response.text, response.read_truncated);
            let mut capture = self.capture_response(&response, &scrub);
            capture.body = "[redacted]".to_owned();
            capture.body_truncated = false;
            return match parsed {
                ParsedExchange::Issued(rotated) => {
                    self.commit_rotation(
                        workspace_id,
                        vault_id,
                        credential_id,
                        claimed,
                        &rotated,
                        stale_access_token,
                        stale_expires_at,
                        owner,
                        actor,
                    )
                    .await
                }
                ParsedExchange::Failed => Ok(RefreshOutcome::Failed {
                    http_response: Some(capture),
                }),
                ParsedExchange::ConnectError => Ok(RefreshOutcome::ConnectError {
                    http_response: Some(capture),
                }),
            };
        }
        let capture = self.capture_response(&response, &scrub);
        let outcome = if (400..500).contains(&response.status_code) && response.status_code != 429 {
            RefreshOutcome::Failed {
                http_response: Some(capture),
            }
        } else {
            RefreshOutcome::ConnectError {
                http_response: Some(capture),
            }
        };
        Ok(outcome)
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_rotation(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        claimed: &CredentialRow,
        rotated: &RotatedOAuthToken,
        stale_access_token: Option<&str>,
        stale_expires_at: Option<OffsetDateTime>,
        owner: &str,
        actor: &str,
    ) -> Result<RefreshOutcome, ma_store::StoreError> {
        match self
            .store
            .commit_rotated_oauth_token(
                workspace_id,
                vault_id,
                credential_id,
                &claimed.secret_nonce,
                &claimed.secret_ciphertext,
                owner,
                rotated,
                self.kms.as_ref(),
                actor,
            )
            .await?
        {
            CommitRotatedOutcome::Committed(_) => Ok(RefreshOutcome::Succeeded {
                access_token: rotated.access_token.clone(),
                expires_at: rotated.expires_at,
                already_fresh: false,
            }),
            CommitRotatedOutcome::NotFound => Ok(RefreshOutcome::NotFound),
            CommitRotatedOutcome::Conflict => {
                let Some((_, state)) = self
                    .load_active_state(workspace_id, vault_id, credential_id)
                    .await?
                else {
                    return Ok(RefreshOutcome::NotFound);
                };
                Ok(self
                    .winner_if_advanced(&state, stale_access_token, stale_expires_at)
                    .unwrap_or(RefreshOutcome::Conflict))
            }
        }
    }
}
