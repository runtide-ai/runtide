// SPDX-License-Identifier: Apache-2.0

//! Container claim label helpers and admission rejection messages.

use std::collections::BTreeMap;

use super::super::session::{SessionContainerLabels, SessionContainerRejectReason};

pub(super) fn labels_equal(
    labels: &BTreeMap<String, String>,
    expected: &SessionContainerLabels,
) -> bool {
    SessionContainerLabels::from_labels(labels).ok().as_ref() == Some(expected)
}

pub(super) fn reject_message(reason: SessionContainerRejectReason) -> String {
    match reason {
        SessionContainerRejectReason::RuntimeUnavailable => {
            "container runtime unavailable; session container admission rejected".to_owned()
        }
        SessionContainerRejectReason::EgressProxyUnavailable => {
            "egress proxy unavailable; session container admission rejected".to_owned()
        }
        SessionContainerRejectReason::ContainerQuotaExceeded => {
            "per-worker session container quota exceeded; admission rejected".to_owned()
        }
    }
}

pub(super) type ClaimKey = (String, String, u64);

pub(super) fn key_for(labels: &SessionContainerLabels) -> ClaimKey {
    (
        labels.worker_id().to_owned(),
        labels.work_id().to_owned(),
        labels.claim_generation(),
    )
}
