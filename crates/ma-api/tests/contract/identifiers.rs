// SPDX-License-Identifier: Apache-2.0

//! Identifier wire contract: every resource family keeps its pinned prefix and
//! generated identifiers stay opaque 32-character hexadecimal suffixes.

use ma_api::ids::{IdPrefix, new_id};
use std::collections::BTreeSet;

/// Every family with the prefix literal clients see in API payloads.
const PREFIXES: [(IdPrefix, &str); 32] = [
    (IdPrefix::Workspace, "ws"),
    (IdPrefix::ApiKey, "key"),
    (IdPrefix::Principal, "prin"),
    (IdPrefix::Grant, "grnt"),
    (IdPrefix::ModelAttempt, "matt"),
    (IdPrefix::EnvironmentKey, "envkey"),
    (IdPrefix::SessionToken, "stok"),
    (IdPrefix::Agent, "agent"),
    (IdPrefix::Environment, "env"),
    (IdPrefix::Session, "sesn"),
    (IdPrefix::File, "file"),
    (IdPrefix::MemoryStore, "memstore"),
    (IdPrefix::Memory, "mem"),
    (IdPrefix::MemoryVersion, "memver"),
    (IdPrefix::Skill, "skill"),
    (IdPrefix::SkillVersion, "skillver"),
    (IdPrefix::Vault, "vlt"),
    (IdPrefix::Credential, "vcrd"),
    (IdPrefix::Work, "work"),
    (IdPrefix::Event, "sevt"),
    (IdPrefix::Thread, "sthr"),
    (IdPrefix::SessionResource, "sesrsc"),
    (IdPrefix::Outcome, "outc"),
    (IdPrefix::Deployment, "depl"),
    (IdPrefix::DeploymentRun, "drun"),
    (IdPrefix::Dream, "drm"),
    (IdPrefix::Tunnel, "tnl"),
    (IdPrefix::TunnelToken, "ttok"),
    (IdPrefix::TunnelCertificate, "tcrt"),
    (IdPrefix::UserProfile, "uprof"),
    (IdPrefix::UserProfileEnrollment, "upe"),
    (IdPrefix::WorkerLaunch, "launch"),
];

fn generated(prefix: IdPrefix, pinned: &str) -> String {
    let id = new_id(prefix);
    let suffix = id
        .strip_prefix(&format!("{pinned}_"))
        .unwrap_or_else(|| panic!("{} must start with {pinned}_", id));
    assert_eq!(
        suffix.len(),
        32,
        "{id} carries a {}-character suffix",
        suffix.len(),
    );
    assert!(
        suffix
            .chars()
            .all(|character| character.is_ascii_digit() || matches!(character, 'a'..='f')),
        "{id} must end in lowercase hexadecimal",
    );
    id
}

#[test]
fn every_family_keeps_its_pinned_prefix() {
    for (prefix, pinned) in PREFIXES {
        generated(prefix, pinned);
    }
}

#[test]
fn prefixes_are_distinct_and_never_claim_another_family() {
    let literals = PREFIXES
        .iter()
        .map(|(_, pinned)| *pinned)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        literals.len(),
        PREFIXES.len(),
        "two families must not share one prefix",
    );
    // A generated identifier must be attributable to exactly one family, which
    // is what lets a log line or audit record name the resource it references.
    for (prefix, pinned) in PREFIXES {
        let id = generated(prefix, pinned);
        for (other_prefix, other_pinned) in PREFIXES {
            if other_prefix == prefix {
                continue;
            }
            assert!(
                !id.starts_with(&format!("{other_pinned}_")),
                "{id} also matches the {other_pinned} family",
            );
        }
    }
}

#[test]
fn generated_identifiers_are_unique_within_and_across_families() {
    let mut seen = BTreeSet::new();
    for _ in 0..200 {
        assert!(
            seen.insert(new_id(IdPrefix::Session)),
            "identifier collision",
        );
    }
    for (prefix, pinned) in PREFIXES {
        assert!(
            seen.insert(generated(prefix, pinned)),
            "{pinned} collided with a session identifier",
        );
    }
}
