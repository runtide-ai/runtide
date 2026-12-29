// SPDX-License-Identifier: Apache-2.0

//! Sandbox trait plus local development and container production implementations.

mod container;
mod contract;
mod egress;
#[cfg(unix)]
mod fd;
mod kubernetes;
mod local;
mod local_io;
mod local_shell;
mod mounts;
mod paths;
#[path = "egress/proxy_process.rs"]
pub(crate) mod proxy_process;
mod runtime;
mod runtime_shell;
mod session;
mod shell;
mod tools;
mod truncate;

#[cfg(test)]
mod tests;

/// Name prefix of host egress CA trust directories created beside work directories.
pub(crate) const EGRESS_CA_DIR_PREFIX: &str = ".runtide-egress-ca-";

pub use container::{
    ContainerSandbox, ContainerSandboxFactory, ContainerSandboxOptions, DEFAULT_CONTAINER_CPUS,
    DEFAULT_CONTAINER_MEMORY_MB, DEFAULT_CONTAINER_PIDS_LIMIT, DEFAULT_CONTAINER_RUNTIME,
    SandboxEgressMode,
};
pub(crate) use container::{
    validate_container_cpus, validate_container_disk_mb, validate_container_image,
    validate_container_memory_mb, validate_container_pids_limit, validate_container_runtime,
};
pub(crate) use contract::HYDRATION_MARKER_PATH;
pub(crate) use contract::MAX_TOOL_TIMEOUT_MS;
pub use contract::{
    LocalSandboxFactory, LocalSandboxOptions, ReapedSandbox, Sandbox, SandboxBindingState,
    SandboxCapabilities, SandboxError, SandboxFactory, SandboxIsolation, ToolExecution,
};
pub use egress::{
    CredentialBinding, DEFAULT_HTTPS_PORT, EgressAllowEntry, EgressConfig, EgressConfigError,
    EgressCredentialProvider, EgressCredentialScope, EgressCredentialStore, EgressDecision,
    EgressDenyReason, EgressDestination, EgressError, EgressGatewayState, EgressPolicy,
    EgressPolicyError, EgressProxyError, EgressProxyIdentity, EgressProxySession,
    EgressResolveError, EgressResolver, EgressTlsError, EgressUpstream, EphemeralEgressCa,
    InjectedCredential, ReqwestUpstream, SystemEgressResolver, UpstreamError, UpstreamRequest,
    UpstreamResponse, basic_authorization_secret, git_resource_credential_id, inject_credential,
    parse_egress_allowlist,
};
pub use kubernetes::{
    DEFAULT_KUBERNETES_API_URL, DEFAULT_KUBERNETES_CA_CERT_FILE, DEFAULT_KUBERNETES_TOKEN_FILE,
    KubernetesPodSandbox, KubernetesPodSandboxFactory, KubernetesPodSandboxOptions,
    KubernetesWorkVolume, PodExecChunk, PodExecProcess, PodExecSpec, PodExitFuture, PodInspect,
    PodOutputStream, PodReadOnlyMount, PodRuntime, PodRuntimeError, PodSpec,
};
pub(crate) use kubernetes::{validate_kubernetes_namespace, validate_kubernetes_node_name};
pub use local::LocalSandbox;
pub(crate) use paths::{normalize_logical_path, normalize_tool_path};
pub use proxy_process::run_egress_proxy_child_if_requested;
pub use runtime::{ContainerRuntimeAvailability, ContainerRuntimeUnavailableReason};
pub(crate) use session::MAX_LABEL_VALUE_LENGTH;
pub use session::{
    ActiveWorkClaim, CONTAINER_LABEL_CLAIM_GENERATION, CONTAINER_LABEL_MANAGED,
    CONTAINER_LABEL_WORK_ID, CONTAINER_LABEL_WORKER_ID, DEFAULT_MAX_SESSION_CONTAINERS_PER_WORKER,
    DEFAULT_SESSION_CLEANUP_TIMEOUT, DEFAULT_SESSION_CONTAINER_DISK_MB,
    DEFAULT_SESSION_IDLE_TIMEOUT, ObservedContainer, OrphanCleanupPlan, SessionClaim,
    SessionContainerAdmission, SessionContainerLabels, SessionContainerQuotas,
    SessionContainerRejectReason, SessionLabelError, SessionLifecyclePolicy,
    admit_session_container, plan_orphan_cleanup,
};
