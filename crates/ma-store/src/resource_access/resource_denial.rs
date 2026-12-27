// SPDX-License-Identifier: Apache-2.0

//! Wire error mapping for resource authorization denials by action family.

use ma_domain::ErrorCode;
use ma_domain::authorization::{Action, AuthorizationExplanation, AuthorizationReason, Subject};

use crate::StoreError;

/// Wire error family used to map a policy denial.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DenialKind {
    /// Generic point resource action denial.
    Action,
    /// Share and transfer denial (`resource_not_shared` / ownership conflict).
    Share,
    /// Claim denial (`claim_not_allowed` / already-owned conflict).
    Claim,
    /// Share management listing denial (share or view family by resolved action).
    ShareView,
}

/// Maps a share-action denial to the wire store error.
pub(crate) fn share_denial_error(
    explanation: &AuthorizationExplanation,
    owner: Option<&Subject>,
) -> StoreError {
    if !explanation.visible {
        return StoreError::NotFound;
    }
    if owner.is_none()
        && explanation.reason == AuthorizationReason::OwnerNull
        && explanation.visible_via == Some(AuthorizationReason::OwnerNull)
    {
        return StoreError::conflict(
            ErrorCode::ResourceNotOwned,
            "resource has no owner; claim it before sharing",
        );
    }
    StoreError::forbidden(
        ErrorCode::ResourceNotShared,
        "credential is not allowed to share this resource",
    )
}

/// Maps a claim-action denial to the wire store error.
pub(crate) fn claim_denial_error(
    explanation: &AuthorizationExplanation,
    owner: Option<&Subject>,
) -> StoreError {
    if !explanation.visible {
        return StoreError::NotFound;
    }
    if owner.is_some() {
        return StoreError::conflict(
            ErrorCode::ResourceAlreadyOwned,
            "resource already has an owner",
        );
    }
    StoreError::forbidden(
        ErrorCode::ClaimNotAllowed,
        "credential is not eligible to claim this resource",
    )
}

/// Maps a denial to the wire error for its action family.
pub(crate) fn denial_error(
    kind: DenialKind,
    explanation: &AuthorizationExplanation,
    owner: Option<&Subject>,
    action: Action,
) -> StoreError {
    match kind {
        DenialKind::Action => StoreError::Forbidden("resource action not permitted".to_owned()),
        DenialKind::Share => share_denial_error(explanation, owner),
        DenialKind::Claim => claim_denial_error(explanation, owner),
        DenialKind::ShareView => {
            if action == Action::Share {
                share_denial_error(explanation, owner)
            } else if explanation.visible {
                StoreError::Forbidden("credential may not view this resource".to_owned())
            } else {
                StoreError::NotFound
            }
        }
    }
}
