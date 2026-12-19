// SPDX-License-Identifier: Apache-2.0

//! Offline conformance fixtures for the ADR 0040 session-container seams: egress policy and
//! credential injection, container-runtime admission, and orphan-cleanup planning. Every decision
//! runs from recorded JSON fixtures plus fakes at the Docker daemon and egress-proxy boundaries,
//! so no daemon, proxy, network access, or sleeping is involved.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use ma_worker::sandbox::{
    ActiveWorkClaim, CONTAINER_LABEL_CLAIM_GENERATION, CONTAINER_LABEL_MANAGED,
    CONTAINER_LABEL_WORK_ID, CONTAINER_LABEL_WORKER_ID, ContainerRuntimeAvailability,
    ContainerRuntimeProbe, ContainerRuntimeUnavailableReason, CredentialBinding,
    DEFAULT_HTTPS_PORT, DockerRuntimeProbe, EgressAllowEntry, EgressCredentialProvider,
    EgressDecision, EgressDenyReason, EgressDestination, EgressError, EgressGateway,
    EgressGatewayState, EgressPolicy, EgressPolicyError, ObservedContainer,
    SessionContainerAdmission, SessionContainerLabels, SessionContainerQuotas,
    SessionContainerRejectReason, SessionLabelError, SessionLifecyclePolicy,
    admit_session_container, inject_credential, plan_orphan_cleanup,
};
use secrecy::SecretString;
use serde_json::Value;

const SYNTHETIC_SECRET: &str = "synthetic-egress-secret";

fn global_ip() -> IpAddr {
    "93.184.216.34".parse().expect("fixture address parses")
}

fn fixture(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/egress_seams")
        .join(name);
    let raw = std::fs::read_to_string(&path).unwrap_or_else(|error| {
        panic!("read fixture {}: {error}", path.display());
    });
    serde_json::from_str(&raw).unwrap_or_else(|error| {
        panic!("parse fixture {}: {error}", path.display());
    })
}

fn cases(doc: &Value) -> &[Value] {
    doc["cases"].as_array().expect("cases array").as_slice()
}

fn str_field<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key]
        .as_str()
        .unwrap_or_else(|| panic!("missing string field {key}"))
}

fn u64_field(value: &Value, key: &str) -> u64 {
    value[key]
        .as_u64()
        .unwrap_or_else(|| panic!("missing integer field {key}"))
}

fn string_list(value: &Value) -> Vec<String> {
    value
        .as_array()
        .expect("string array")
        .iter()
        .map(|item| item.as_str().expect("string item").to_owned())
        .collect()
}

fn label_map(value: &Value) -> BTreeMap<String, String> {
    value
        .as_object()
        .expect("labels object")
        .iter()
        .map(|(key, item)| {
            (
                key.clone(),
                item.as_str().expect("label value is a string").to_owned(),
            )
        })
        .collect()
}

fn gateway_state(case: &Value) -> EgressGatewayState {
    match str_field(case, "gateway") {
        "available" => EgressGatewayState::Available,
        "unavailable" => EgressGatewayState::Unavailable,
        other => panic!("unknown gateway state {other}"),
    }
}

// ---------------------------------------------------------------------------
// Fakes at the daemon and proxy boundaries.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
struct FixedRuntimeProbe(ContainerRuntimeAvailability);

#[async_trait]
impl ContainerRuntimeProbe for FixedRuntimeProbe {
    async fn probe(&self) -> ContainerRuntimeAvailability {
        self.0
    }
}

#[derive(Debug, Clone)]
struct FixedEgressGateway {
    state: EgressGatewayState,
    policy: EgressPolicy,
}

#[async_trait]
impl EgressGateway for FixedEgressGateway {
    async fn state(&self) -> EgressGatewayState {
        self.state
    }

    fn policy(&self) -> &EgressPolicy {
        &self.policy
    }
}

struct SyntheticCredentialProvider;

impl EgressCredentialProvider for SyntheticCredentialProvider {
    fn resolve(&self, _binding: &CredentialBinding) -> Result<SecretString, EgressError> {
        Ok(SecretString::from(SYNTHETIC_SECRET.to_owned()))
    }
}

struct UnavailableCredentialProvider;

impl EgressCredentialProvider for UnavailableCredentialProvider {
    fn resolve(&self, _binding: &CredentialBinding) -> Result<SecretString, EgressError> {
        Err(EgressError::CredentialUnavailable)
    }
}

// ---------------------------------------------------------------------------
// Deny-all defaults and safe boundaries.
// ---------------------------------------------------------------------------

#[test]
fn egress_policy_default_denies_and_gateway_state_defaults_to_unavailable() {
    assert_eq!(
        EgressGatewayState::default(),
        EgressGatewayState::Unavailable
    );
    assert!(!EgressGatewayState::default().is_available());
    assert!(EgressGatewayState::Available.is_available());
    let default_policy = EgressPolicy::default();
    assert_eq!(EgressPolicy::new(), default_policy);
    let destination = EgressDestination::https("api.example.com");
    assert_eq!(
        default_policy.evaluate(&destination, EgressGatewayState::Available, &[global_ip()]),
        EgressDecision::Deny(EgressDenyReason::HostNotAllowlisted)
    );
    assert_eq!(
        default_policy.evaluate(&destination, EgressGatewayState::default(), &[global_ip()]),
        EgressDecision::Deny(EgressDenyReason::ProxyUnavailable)
    );
}

#[test]
fn credential_binding_normalizes_and_rejects_invalid_input() {
    assert_eq!(CredentialBinding::DEFAULT_HEADER, "authorization");
    let binding = CredentialBinding::authorization("github-token").expect("valid binding");
    assert_eq!(binding.credential_id(), "github-token");
    assert_eq!(binding.header_name(), "authorization");
    assert_eq!(
        CredentialBinding::new("deploy-key", "Authorization")
            .expect("case-normalized header")
            .header_name(),
        "authorization"
    );
    assert_eq!(
        CredentialBinding::new("deploy-key", "X-Api-Key")
            .expect("custom header")
            .header_name(),
        "x-api-key"
    );
    for forbidden in [
        "host",
        "proxy-authorization",
        "cookie",
        "content-length",
        "connection",
        "transfer-encoding",
        "upgrade",
        "te",
    ] {
        for header in [forbidden.to_owned(), forbidden.to_uppercase()] {
            assert!(
                matches!(
                    CredentialBinding::new("id", header.clone()),
                    Err(EgressPolicyError::InvalidCredentialHeader(_))
                ),
                "reserved header {header} must be rejected"
            );
        }
    }
    for bad_id in [
        "",
        " ",
        "   ",
        &"c".repeat(129),
        "crédencial",
        "bad id",
        "bad*id",
    ] {
        assert!(
            matches!(
                CredentialBinding::authorization(bad_id),
                Err(EgressPolicyError::InvalidCredentialId(_))
            ),
            "invalid credential id {bad_id:?} must be rejected"
        );
    }
    assert!(CredentialBinding::authorization("c".repeat(128)).is_ok());
}

#[test]
fn allow_entry_rejects_invalid_hosts_and_ports() {
    assert_eq!(DEFAULT_HTTPS_PORT, 443);
    for bad_host in [
        "203.0.113.10",
        "2001:db8::1",
        "*.example.com",
        "example.com.",
        ".example.com",
        "localhost",
        "exa mple.com",
        " api.example.com",
        "",
    ] {
        assert!(
            matches!(
                EgressAllowEntry::https(bad_host),
                Err(EgressPolicyError::InvalidHost(_))
            ),
            "invalid host {bad_host:?} must be rejected"
        );
    }
    assert_eq!(
        EgressAllowEntry::new("api.example.com", 0),
        Err(EgressPolicyError::InvalidPort)
    );
    let entry = EgressAllowEntry::https("API.Example.com").expect("uppercase host normalizes");
    assert_eq!(entry.host(), "api.example.com");
    assert_eq!(entry.port(), 443);
    let custom = EgressAllowEntry::new("api.example.com", 8443).expect("explicit port");
    assert_eq!(custom.port(), 8443);
}

#[test]
fn credential_binding_requires_allowlist_and_rejects_duplicates() {
    let mut policy = EgressPolicy::new();
    let entry = EgressAllowEntry::https("api.example.com").expect("valid entry");
    let binding = CredentialBinding::authorization("token-a").expect("valid binding");
    assert_eq!(
        policy.bind_credential(entry.clone(), binding.clone()),
        Err(EgressPolicyError::DestinationNotAllowlisted)
    );
    policy.allow_entry(entry.clone());
    assert_eq!(policy.credential_for(&entry), None);
    policy
        .bind_credential(entry.clone(), binding.clone())
        .expect("bind on allowlisted entry");
    assert_eq!(policy.credential_for(&entry), Some(&binding));
    assert_eq!(
        policy.bind_credential(
            entry.clone(),
            CredentialBinding::authorization("token-b").expect("valid")
        ),
        Err(EgressPolicyError::DuplicateCredentialBinding)
    );
    assert!(matches!(
        policy.allow_https("*.example.com"),
        Err(EgressPolicyError::InvalidHost(_))
    ));
    let mut scoped = EgressPolicy::new();
    scoped
        .allow_https_with_credential("api.github.com", binding.clone())
        .expect("allow with credential");
    assert_eq!(
        scoped.evaluate(
            &EgressDestination::https("api.github.com"),
            EgressGatewayState::Available,
            &[global_ip()],
        ),
        EgressDecision::Allow {
            credential: Some(binding),
        }
    );
    assert_eq!(
        scoped.allow_https_with_credential(
            "api.github.com",
            CredentialBinding::authorization("token-b").expect("valid"),
        ),
        Err(EgressPolicyError::DuplicateCredentialBinding)
    );
}

#[test]
fn injected_credential_redacts_secret_and_propagates_provider_errors() {
    let binding = CredentialBinding::authorization("github-token").expect("valid binding");
    let injected = inject_credential(&SyntheticCredentialProvider, &binding).expect("resolve");
    assert_eq!(injected.header_name(), "authorization");
    assert_eq!(injected.expose_header_value(), SYNTHETIC_SECRET);
    let rendered = format!("{injected:?}");
    assert!(
        !rendered.contains(SYNTHETIC_SECRET),
        "Debug output must not contain the secret"
    );
    assert!(
        rendered.contains("redacted"),
        "Debug output redacts: {rendered}"
    );
    assert!(
        matches!(
            inject_credential(&UnavailableCredentialProvider, &binding),
            Err(EgressError::CredentialUnavailable)
        ),
        "provider failures must propagate unchanged"
    );
    let _unsupported: EgressError = EgressError::UnsupportedBinding;
}

#[tokio::test]
async fn runtime_probe_fixtures_report_every_availability_reason() {
    let available = FixedRuntimeProbe(ContainerRuntimeAvailability::Available);
    assert_eq!(
        available.probe().await,
        ContainerRuntimeAvailability::Available
    );
    assert!(available.probe().await.is_available());
    for reason in [
        ContainerRuntimeUnavailableReason::SocketUnavailable,
        ContainerRuntimeUnavailableReason::ConnectionFailed,
        ContainerRuntimeUnavailableReason::TimedOut,
    ] {
        let probe = FixedRuntimeProbe(ContainerRuntimeAvailability::Unavailable(reason));
        let availability = probe.probe().await;
        assert_eq!(
            availability,
            ContainerRuntimeAvailability::Unavailable(reason)
        );
        assert!(!availability.is_available());
    }
}

#[test]
fn docker_runtime_probe_constructs_without_probing() {
    let custom = DockerRuntimeProbe::new(Duration::from_millis(250));
    let standard = DockerRuntimeProbe::default();
    assert!(format!("{custom:?}").contains("DockerRuntimeProbe"));
    assert!(format!("{standard:?}").contains("DockerRuntimeProbe"));
}

#[tokio::test]
async fn egress_gateway_fixtures_report_state_and_policy() {
    let mut policy = EgressPolicy::new();
    policy
        .allow_https("api.example.com")
        .expect("allowlisted fixture host");
    let up = FixedEgressGateway {
        state: EgressGatewayState::Available,
        policy: policy.clone(),
    };
    assert_eq!(up.state().await, EgressGatewayState::Available);
    assert_eq!(up.policy(), &policy);
    let down = FixedEgressGateway {
        state: EgressGatewayState::Unavailable,
        policy: EgressPolicy::default(),
    };
    assert_eq!(down.state().await, EgressGatewayState::Unavailable);
    assert_eq!(down.policy(), &EgressPolicy::default());
}

#[test]
fn session_container_labels_round_trip_and_validate() {
    let labels = SessionContainerLabels::new("worker-1", "work-42", 3).expect("valid labels");
    assert_eq!(labels.worker_id(), "worker-1");
    assert_eq!(labels.work_id(), "work-42");
    assert_eq!(labels.claim_generation(), 3);
    let rendered = labels.to_labels();
    assert_eq!(CONTAINER_LABEL_MANAGED, "runtide.managed");
    assert_eq!(CONTAINER_LABEL_WORKER_ID, "runtide.worker_id");
    assert_eq!(CONTAINER_LABEL_WORK_ID, "runtide.work_id");
    assert_eq!(CONTAINER_LABEL_CLAIM_GENERATION, "runtide.claim_generation");
    assert_eq!(
        rendered.get("runtide.managed").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        rendered.get("runtide.claim_generation").map(String::as_str),
        Some("3")
    );
    assert_eq!(
        SessionContainerLabels::from_labels(&rendered).expect("round trip"),
        labels
    );
    let too_long = "x".repeat(257);
    for (worker_id, work_id) in [
        ("", "work-1"),
        ("worker-1", ""),
        (" ", "work-1"),
        ("worker-1", "work 1"),
        (&too_long, "work-1"),
    ] {
        assert!(
            matches!(
                SessionContainerLabels::new(worker_id, work_id, 1),
                Err(SessionLabelError::Invalid { .. })
            ),
            "invalid label value {worker_id:?}/{work_id:?} must be rejected"
        );
    }
    assert_eq!(
        SessionContainerLabels::from_labels(&BTreeMap::new()),
        Err(SessionLabelError::NotManaged)
    );
    let unmanaged = BTreeMap::from([(CONTAINER_LABEL_MANAGED.to_owned(), "false".to_owned())]);
    assert_eq!(
        SessionContainerLabels::from_labels(&unmanaged),
        Err(SessionLabelError::NotManaged)
    );
    let missing_worker = BTreeMap::from([(CONTAINER_LABEL_MANAGED.to_owned(), "true".to_owned())]);
    assert_eq!(
        SessionContainerLabels::from_labels(&missing_worker),
        Err(SessionLabelError::Missing {
            field: CONTAINER_LABEL_WORKER_ID,
        })
    );
    let mut whitespace_value = labels.to_labels();
    whitespace_value.insert(CONTAINER_LABEL_WORKER_ID.to_owned(), " ".to_owned());
    assert_eq!(
        SessionContainerLabels::from_labels(&whitespace_value),
        Err(SessionLabelError::Invalid {
            field: CONTAINER_LABEL_WORKER_ID,
        })
    );
    for bad_generation in ["abc", "1.5", "-1", ""] {
        let mut malformed = labels.to_labels();
        malformed.insert(
            CONTAINER_LABEL_CLAIM_GENERATION.to_owned(),
            bad_generation.to_owned(),
        );
        assert_eq!(
            SessionContainerLabels::from_labels(&malformed),
            Err(SessionLabelError::InvalidClaimGeneration),
            "generation {bad_generation:?} must be rejected"
        );
    }
}

#[test]
fn session_container_quotas_have_safe_defaults_and_bounded_ranges() {
    let defaults = SessionContainerQuotas::default();
    assert_eq!(defaults.cpus, 1.0);
    assert_eq!(defaults.memory_mb, 512);
    assert_eq!(defaults.pids_limit, 256);
    assert_eq!(defaults.disk_mb, 1024);
    defaults.validate().expect("defaults are valid");
    let rejected = [
        SessionContainerQuotas {
            cpus: 0.0,
            ..SessionContainerQuotas::default()
        },
        SessionContainerQuotas {
            memory_mb: 8,
            ..SessionContainerQuotas::default()
        },
        SessionContainerQuotas {
            pids_limit: 0,
            ..SessionContainerQuotas::default()
        },
        SessionContainerQuotas {
            disk_mb: 8,
            ..SessionContainerQuotas::default()
        },
        SessionContainerQuotas {
            disk_mb: 1_048_577,
            ..SessionContainerQuotas::default()
        },
    ];
    for quota in rejected {
        assert!(
            quota.validate().is_err(),
            "quota {quota:?} must be rejected"
        );
    }
    assert!(defaults.validate().is_ok());
}

#[test]
fn session_lifecycle_policy_has_safe_defaults_and_rejects_zeroes() {
    let defaults = SessionLifecyclePolicy::default();
    assert_eq!(defaults.max_containers_per_worker, 8);
    assert_eq!(defaults.idle_timeout, Duration::from_secs(1800));
    assert_eq!(defaults.cleanup_timeout, Duration::from_secs(10));
    defaults.validate().expect("defaults are valid");
    let rejected = [
        SessionLifecyclePolicy {
            max_containers_per_worker: 0,
            ..SessionLifecyclePolicy::default()
        },
        SessionLifecyclePolicy {
            idle_timeout: Duration::ZERO,
            ..SessionLifecyclePolicy::default()
        },
        SessionLifecyclePolicy {
            cleanup_timeout: Duration::ZERO,
            ..SessionLifecyclePolicy::default()
        },
    ];
    for policy in rejected {
        assert!(
            policy.validate().is_err(),
            "lifecycle policy {policy:?} must be rejected"
        );
    }
}

// ---------------------------------------------------------------------------
// Recorded JSON fixtures.
// ---------------------------------------------------------------------------

fn deny_reason(name: &str) -> EgressDenyReason {
    match name {
        "proxy_unavailable" => EgressDenyReason::ProxyUnavailable,
        "invalid_host" => EgressDenyReason::InvalidHost,
        "invalid_port" => EgressDenyReason::InvalidPort,
        "host_not_allowlisted" => EgressDenyReason::HostNotAllowlisted,
        "unresolved_host" => EgressDenyReason::UnresolvedHost,
        "non_global_address" => EgressDenyReason::NonGlobalAddress,
        other => panic!("unknown deny reason {other}"),
    }
}

fn policy_from_case(case: &Value) -> EgressPolicy {
    let mut policy = EgressPolicy::new();
    for host in case["allowed_hosts"]
        .as_array()
        .expect("allowed_hosts array")
    {
        policy
            .allow_https(host.as_str().expect("allowed host is a string"))
            .expect("fixture allowlist host is valid");
    }
    for credential in case["credentials"].as_array().expect("credentials array") {
        let entry = EgressAllowEntry::new(
            str_field(credential, "host"),
            u64_field(credential, "port") as u16,
        )
        .expect("fixture credential host is valid");
        policy.allow_entry(entry.clone());
        let binding = CredentialBinding::new(
            str_field(credential, "credential_id"),
            str_field(credential, "header"),
        )
        .expect("fixture credential binding is valid");
        policy
            .bind_credential(entry, binding)
            .expect("fixture credential binds");
    }
    policy
}

fn expected_decision(expected: &Value) -> EgressDecision {
    match str_field(expected, "decision") {
        "allow" => EgressDecision::Allow {
            credential: expected["credential"].as_str().map(|credential_id| {
                CredentialBinding::authorization(credential_id)
                    .expect("fixture credential id is valid")
            }),
        },
        "deny" => EgressDecision::Deny(deny_reason(str_field(expected, "reason"))),
        other => panic!("unknown egress decision {other}"),
    }
}

#[test]
fn recorded_egress_decisions_match_policy_evaluation() {
    let mut checked = 0;
    for case in cases(&fixture("egress_decisions.json")) {
        let name = str_field(case, "name");
        let request = &case["request"];
        let resolved: Vec<IpAddr> = case["resolved"]
            .as_array()
            .expect("resolved array")
            .iter()
            .map(|ip| {
                ip.as_str()
                    .expect("resolved ip is a string")
                    .parse()
                    .expect("resolved ip parses")
            })
            .collect();
        let decision = policy_from_case(case).evaluate(
            &EgressDestination::new(
                str_field(request, "host"),
                u64_field(request, "port") as u16,
            ),
            gateway_state(case),
            &resolved,
        );
        assert_eq!(
            decision,
            expected_decision(&case["expected"]),
            "case {name}"
        );
        checked += 1;
    }
    assert!(checked >= 16, "expected >=16 egress cases, got {checked}");
}

fn availability_from_case(case: &Value) -> ContainerRuntimeAvailability {
    match str_field(case, "runtime") {
        "available" => ContainerRuntimeAvailability::Available,
        "unavailable" => {
            let reason = match case["runtime_reason"].as_str() {
                None => ContainerRuntimeUnavailableReason::SocketUnavailable,
                Some("socket_unavailable") => ContainerRuntimeUnavailableReason::SocketUnavailable,
                Some("connection_failed") => ContainerRuntimeUnavailableReason::ConnectionFailed,
                Some("timed_out") => ContainerRuntimeUnavailableReason::TimedOut,
                Some(other) => panic!("unknown runtime reason {other}"),
            };
            ContainerRuntimeAvailability::Unavailable(reason)
        }
        other => panic!("unknown runtime state {other}"),
    }
}

fn reject_reason(name: &str) -> SessionContainerRejectReason {
    match name {
        "runtime_unavailable" => SessionContainerRejectReason::RuntimeUnavailable,
        "egress_proxy_unavailable" => SessionContainerRejectReason::EgressProxyUnavailable,
        "container_quota_exceeded" => SessionContainerRejectReason::ContainerQuotaExceeded,
        other => panic!("unknown reject reason {other}"),
    }
}

#[test]
fn recorded_runtime_admission_decisions_match_admission_gate() {
    let mut checked = 0;
    for case in cases(&fixture("runtime_admission.json")) {
        let name = str_field(case, "name");
        let lifecycle = SessionLifecyclePolicy {
            max_containers_per_worker: u64_field(case, "max_containers") as usize,
            ..SessionLifecyclePolicy::default()
        };
        lifecycle.validate().expect("fixture lifecycle is valid");
        let admission = admit_session_container(
            availability_from_case(case),
            case["egress_required"]
                .as_bool()
                .expect("egress_required boolean"),
            gateway_state(case),
            u64_field(case, "active_containers") as usize,
            &lifecycle,
        );
        let expected = &case["expected"];
        match str_field(expected, "decision") {
            "admit" => assert_eq!(admission, SessionContainerAdmission::Admit, "case {name}"),
            "reject" => assert_eq!(
                admission,
                SessionContainerAdmission::Reject(reject_reason(str_field(expected, "reason"))),
                "case {name}"
            ),
            other => panic!("unknown admission decision {other}"),
        }
        checked += 1;
    }
    assert!(checked >= 8, "expected >=8 admission cases, got {checked}");
}

#[test]
fn recorded_orphan_cleanup_plans_match_reconciliation() {
    let mut checked = 0;
    for case in cases(&fixture("orphan_cleanup.json")) {
        let name = str_field(case, "name");
        let claims: Vec<ActiveWorkClaim> = case["active_claims"]
            .as_array()
            .expect("active_claims array")
            .iter()
            .map(|claim| ActiveWorkClaim {
                work_id: str_field(claim, "work_id").to_owned(),
                claim_generation: u64_field(claim, "claim_generation"),
            })
            .collect();
        let observed: Vec<ObservedContainer> = case["containers"]
            .as_array()
            .expect("containers array")
            .iter()
            .map(|container| ObservedContainer {
                name: str_field(container, "name").to_owned(),
                labels: label_map(&container["labels"]),
            })
            .collect();
        let plan = plan_orphan_cleanup(str_field(case, "worker_id"), &claims, &observed);
        let expected = &case["expected"];
        assert_eq!(
            plan.remove,
            string_list(&expected["remove"]),
            "case {name} remove"
        );
        assert_eq!(
            plan.keep,
            string_list(&expected["keep"]),
            "case {name} keep"
        );
        assert_eq!(
            plan.foreign,
            string_list(&expected["foreign"]),
            "case {name} foreign"
        );
        checked += 1;
    }
    assert!(checked >= 5, "expected >=5 orphan cases, got {checked}");
}
