// SPDX-License-Identifier: Apache-2.0

//! Request-entry authorization context and typed Axum caller extractors for
//! privacy resource routes.

use axum::extract::FromRequestParts;
use axum::http::HeaderMap;
use axum::http::request::Parts;
use ma_api::ApiError;
use ma_domain::authorization::{
    AuthorizationContext, BreakGlassContext, CredentialKind, IsolationProfile, ScopeSet, Subject,
    SubjectContext,
};
use ma_domain::{AuthContext, Principal};
use ma_store::attribution::ResourceAttribution;
use ma_store::resource_access::{
    ApiKeyAuthentication, ApiKeySubjectFacts, RequestSubjectIdentity, ResourceAccess,
};
use ma_store::work::SessionFence;

use crate::error::{ApiFailure, store_error};
use crate::handlers::{actor, require_read, require_write};
use crate::state::AppState;

/// Break-glass headers accepted in the strict profile.
pub(crate) const BREAK_GLASS_HEADER: &str = "x-runtide-break-glass";
/// Operator-supplied break-glass reason header.
pub(crate) const BREAK_GLASS_REASON_HEADER: &str = "x-runtide-break-glass-reason";
const MAX_BREAK_GLASS_REASON_BYTES: usize = 256;

/// Request-level privacy authorization context built at request entry.
#[derive(Debug, Clone)]
pub(crate) struct PrivacyAccess {
    /// Authenticated subject context.
    pub subject: SubjectContext,
    /// Credential and request-id context.
    pub context: AuthorizationContext,
    /// Effective isolation profile from the process guard.
    pub profile: IsolationProfile,
    /// Legacy audit actor label for the credential.
    pub actor: String,
    /// Global human user id, when the actor is human.
    pub user_id: Option<String>,
    /// Explicitly bound principal id carried by the credential (`None` for
    /// legacy unbound workspace API keys).
    pub bound_principal_id: Option<String>,
    /// Pre-resolved `principals.kind == "user"` flag from request entry.
    pub is_human_owner: bool,
}

impl PrivacyAccess {
    /// Builds the store-facing access view.
    pub(crate) fn resource_access(&self) -> ResourceAccess<'_> {
        ResourceAccess::from_identity(
            &self.subject,
            &self.context,
            self.profile,
            &self.actor,
            self.user_id.as_deref(),
        )
    }

    /// Builds creator attribution reusing the principal kind already resolved
    /// at request entry, avoiding a second `principals` lookup on create.
    pub(crate) fn attribution(&self) -> ResourceAttribution {
        ResourceAttribution::resolved(
            self.actor.clone(),
            self.bound_principal_id.clone(),
            self.bound_principal_id.is_some() && self.is_human_owner,
        )
    }
}

/// Extension inserted on every authenticated `/v1/**` request.
#[derive(Debug, Clone)]
pub(crate) enum RequestAccess {
    /// User-facing privacy request with a subject context.
    Privacy(Box<PrivacyAccess>),
    /// Worker/session-token or administrative capability request.
    Capability,
}

impl RequestAccess {
    /// Returns the privacy context when this is a privacy request.
    pub(crate) fn privacy(&self) -> Option<&PrivacyAccess> {
        match self {
            Self::Privacy(access) => Some(access),
            Self::Capability => None,
        }
    }

    /// Requires a privacy context, rejecting capability-only callers.
    pub(crate) fn require_privacy(&self) -> Result<&PrivacyAccess, ApiFailure> {
        self.privacy().ok_or_else(|| {
            ApiFailure(ApiError::Permission(
                "credential cannot access this route".to_owned(),
            ))
        })
    }
}

/// Authentication result handed to the request pipeline: the credential
/// context, Workspace archive state, and same-request authorization facts
/// produced by the credential lookup.
#[derive(Debug, Clone)]
pub(crate) struct AuthenticatedRequest {
    /// Authenticated credential context.
    pub(crate) auth: AuthContext,
    /// Whether the owning Workspace is archived.
    pub(crate) workspace_archived: bool,
    /// Workspace API-key principal facts from the authentication query.
    pub(crate) api_key_subject: Option<ApiKeySubjectFacts>,
}

impl AuthenticatedRequest {
    /// Wraps a credential authenticated without authorization facts.
    pub(crate) fn credential(auth: AuthContext) -> Self {
        Self {
            auth,
            workspace_archived: false,
            api_key_subject: None,
        }
    }

    /// Uses a Workspace API-key lookup result, keeping its archive state and
    /// principal facts bound to the same request.
    pub(crate) fn workspace_api_key(authenticated: ApiKeyAuthentication) -> Self {
        Self {
            auth: authenticated.context,
            workspace_archived: authenticated.workspace_archived,
            api_key_subject: Some(authenticated.subject),
        }
    }
}

/// Authenticated user-facing caller for privacy-only routes.
///
/// Extracted via [`PrivacyRead`] or [`PrivacyWrite`], which verify both the
/// workspace read/write scope and the presence of a [`PrivacyAccess`] subject
/// before handler logic runs.
#[derive(Debug, Clone)]
pub(crate) struct PrivacyCaller {
    /// Authenticated workspace/principal context.
    pub auth: AuthContext,
    /// Privacy subject and isolation profile.
    pub privacy: PrivacyAccess,
}

impl PrivacyCaller {
    /// Authenticated workspace id.
    pub(crate) fn workspace_id(&self) -> &str {
        self.auth.workspace_id.as_str()
    }

    /// Store-facing authorization view.
    pub(crate) fn access(&self) -> ResourceAccess<'_> {
        self.privacy.resource_access()
    }

    /// Pre-resolved creator attribution for privacy resource creation.
    pub(crate) fn attribution(&self) -> ResourceAttribution {
        self.privacy.attribution()
    }

    /// Legacy audit actor label.
    pub(crate) fn actor(&self) -> &str {
        &self.privacy.actor
    }
}

/// Axum extractor enforcing workspace read scope and privacy caller context.
#[derive(Debug, Clone)]
pub(crate) struct PrivacyRead(pub(crate) PrivacyCaller);

/// Axum extractor enforcing workspace write scope and privacy caller context.
#[derive(Debug, Clone)]
pub(crate) struct PrivacyWrite(pub(crate) PrivacyCaller);

/// Authenticated caller for routes shared between user privacy credentials and
/// session-scoped capability tokens.
#[derive(Debug, Clone)]
pub(crate) struct ScopedCaller {
    /// Authenticated workspace/principal context.
    pub auth: AuthContext,
    /// Privacy subject or capability marker.
    pub request_access: RequestAccess,
}

impl ScopedCaller {
    /// Authenticated workspace id.
    pub(crate) fn workspace_id(&self) -> &str {
        self.auth.workspace_id.as_str()
    }

    /// Privacy context when the caller is a user-facing principal.
    pub(crate) fn privacy(&self) -> Option<&PrivacyAccess> {
        self.request_access.privacy()
    }

    /// Legacy audit actor label for capability-mode store calls.
    pub(crate) fn actor(&self) -> String {
        actor(&self.auth)
    }

    /// Optional session token fencing claim.
    pub(crate) fn fence(&self) -> Option<SessionFence> {
        SessionFence::from_auth(&self.auth)
    }
}

/// Axum extractor enforcing workspace read scope for privacy-or-session routes.
#[derive(Debug, Clone)]
pub(crate) struct ScopedRead(pub(crate) ScopedCaller);

/// Axum extractor enforcing workspace write scope for privacy-or-session routes.
#[derive(Debug, Clone)]
pub(crate) struct ScopedWrite(pub(crate) ScopedCaller);

fn extract_auth_and_access(parts: &Parts) -> Result<(AuthContext, RequestAccess), ApiFailure> {
    let auth = parts
        .extensions
        .get::<AuthContext>()
        .cloned()
        .ok_or_else(|| {
            ApiFailure(ApiError::Authentication(
                "authentication context missing".to_owned(),
            ))
        })?;
    let request_access = parts
        .extensions
        .get::<RequestAccess>()
        .cloned()
        .ok_or_else(|| {
            ApiFailure(ApiError::Authentication(
                "request authorization context missing".to_owned(),
            ))
        })?;
    Ok((auth, request_access))
}

impl<S> FromRequestParts<S> for PrivacyRead
where
    S: Send + Sync,
{
    type Rejection = ApiFailure;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let (auth, request_access) = extract_auth_and_access(parts)?;
        require_read(&auth)?;
        let privacy = request_access.require_privacy()?.clone();
        Ok(Self(PrivacyCaller { auth, privacy }))
    }
}

impl<S> FromRequestParts<S> for PrivacyWrite
where
    S: Send + Sync,
{
    type Rejection = ApiFailure;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let (auth, request_access) = extract_auth_and_access(parts)?;
        require_write(&auth)?;
        let privacy = request_access.require_privacy()?.clone();
        Ok(Self(PrivacyCaller { auth, privacy }))
    }
}

impl<S> FromRequestParts<S> for ScopedRead
where
    S: Send + Sync,
{
    type Rejection = ApiFailure;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let (auth, request_access) = extract_auth_and_access(parts)?;
        require_read(&auth)?;
        Ok(Self(ScopedCaller {
            auth,
            request_access,
        }))
    }
}

impl<S> FromRequestParts<S> for ScopedWrite
where
    S: Send + Sync,
{
    type Rejection = ApiFailure;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let (auth, request_access) = extract_auth_and_access(parts)?;
        require_write(&auth)?;
        Ok(Self(ScopedCaller {
            auth,
            request_access,
        }))
    }
}

/// Parses valid break-glass headers; invalid or missing headers are ignored.
pub(crate) fn parse_break_glass(headers: &HeaderMap) -> Option<BreakGlassContext> {
    let enabled = headers
        .get(BREAK_GLASS_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        == Some("true");
    if !enabled {
        return None;
    }
    let reason = headers
        .get(BREAK_GLASS_REASON_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|reason| !reason.is_empty() && reason.len() <= MAX_BREAK_GLASS_REASON_BYTES)?;
    Some(BreakGlassContext::new(reason))
}

/// Builds request access for a request admitted by the API pipeline.
pub(crate) fn for_request(
    state: &AppState,
    auth: &AuthContext,
    headers: &HeaderMap,
    skip_privacy: bool,
    api_key_subject: Option<ApiKeySubjectFacts>,
) -> Result<RequestAccess, ApiError> {
    if skip_privacy {
        return Ok(RequestAccess::Capability);
    }
    let (bound_principal_id, identity, role, oidc) = match &auth.principal {
        Principal::ApiKey {
            principal_id, role, ..
        } => {
            let facts = api_key_subject.ok_or_else(|| {
                ApiError::Authentication("request authorization facts missing".to_owned())
            })?;
            let identity = facts.into_request_identity().map_err(store_error)?;
            (principal_id.clone(), identity, *role, false)
        }
        // OIDC authentication already validated the enabled `kind = "user"`
        // principal and its active Workspace membership in this request, so
        // request authorization reuses those facts instead of querying again.
        Principal::Oidc {
            id,
            identity_provider,
            external_subject,
            role,
        } => (
            Some(id.clone()),
            RequestSubjectIdentity::for_oidc_principal(
                id.clone(),
                identity_provider.as_str(),
                external_subject.as_str(),
            ),
            *role,
            true,
        ),
        Principal::EnvironmentKey { .. } | Principal::SessionClaim { .. } => {
            return Ok(RequestAccess::Capability);
        }
    };
    let is_human_owner = identity.kind == "user";
    let credential = if oidc {
        CredentialKind::HumanOidc
    } else if is_human_owner {
        CredentialKind::HumanBoundKey
    } else {
        CredentialKind::ServiceKey
    };
    let subject = SubjectContext::from_principal_facts(
        auth.workspace_id.as_str(),
        Subject::principal(identity.principal_id),
        role,
        ScopeSet::from(auth.scopes.clone()),
        parse_break_glass(headers),
        identity.active_human_member,
    );
    let context = AuthorizationContext {
        credential,
        request_id: Some(ma_store::audit::current_request_id()),
    };
    Ok(RequestAccess::Privacy(Box::new(PrivacyAccess {
        subject,
        context,
        profile: state.isolation_guard.local_profile(),
        actor: actor(auth),
        user_id: identity.user_id,
        bound_principal_id,
        is_human_owner,
    })))
}
