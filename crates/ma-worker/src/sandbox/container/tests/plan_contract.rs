// SPDX-License-Identifier: Apache-2.0

//! Container plan/config rendering: the Docker API create body and CLI `create` arguments must
//! describe the same persistent container hardening contract.

use super::super::spec::{
    EgressContainerBinding, MAX_CONTAINER_MEMORY_MB, build_container_create_args,
    build_session_spec_with_egress, container_memory_bytes, container_nano_cpus, format_cpus,
    render_create_config, split_image_reference,
};
use super::combine_stream_text;
use super::tool_exec_spec;
use super::{labels, options};
use crate::sandbox::SandboxEgressMode;
use std::path::{Path, PathBuf};

#[test]
fn maps_api_config_and_cli_args_to_the_same_hardening_contract() {
    let mut options = options();
    options.cpus = 0.5;
    options.memory_mb = 256;
    options.pids_limit = 64;
    let labels = labels();
    let spec = super::super::spec::build_session_spec(
        &options,
        "ma-worker-test",
        Path::new("/var/lib/worker/root"),
        "1000:1000",
        &[(
            PathBuf::from("/var/lib/worker/sealed/mnt/memory/ro"),
            "mnt/memory/ro".to_owned(),
        )],
        &labels,
    )
    .expect("session spec");

    let config = render_create_config(&spec);
    assert_eq!(config.image.as_deref(), Some("alpine:3.20"));
    assert_eq!(config.working_dir.as_deref(), Some("/workspace"));
    assert_eq!(config.user.as_deref(), Some("1000:1000"));
    let config_labels = config.labels.as_ref().expect("labels");
    assert_eq!(
        config_labels.get("runtide.managed").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        config_labels.get("runtide.worker_id").map(String::as_str),
        Some("worker-1")
    );
    assert_eq!(
        config_labels.get("runtide.work_id").map(String::as_str),
        Some("work-42")
    );
    assert_eq!(
        config_labels
            .get("runtide.claim_generation")
            .map(String::as_str),
        Some("3")
    );
    let expected_env = [
        "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "HOME=/workspace",
        "PWD=/workspace",
        "TMPDIR=/workspace/.tmp",
        "TERM=dumb",
        "PS1=",
        "PS2=",
        "HISTFILE=",
    ]
    .map(String::from);
    assert_eq!(config.env.as_deref(), Some(&expected_env[..]));
    let host = config.host_config.expect("host config");
    assert_eq!(
        host.binds.as_deref(),
        Some(
            [
                "/var/lib/worker/root:/workspace:rw",
                "/var/lib/worker/sealed/mnt/memory/ro:/workspace/mnt/memory/ro:ro",
            ]
            .map(str::to_owned)
            .as_slice()
        )
    );
    assert_eq!(host.network_mode.as_deref(), Some("none"));
    assert_eq!(host.dns, None);
    assert_eq!(host.nano_cpus, Some(500_000_000));
    assert_eq!(host.memory, Some(256 * 1024 * 1024));
    assert_eq!(host.pids_limit, Some(64));
    assert_eq!(host.cap_drop.as_deref(), Some(&["ALL".to_owned()][..]));
    assert_eq!(
        host.security_opt.as_deref(),
        Some(&["no-new-privileges".to_owned()][..])
    );
    assert_eq!(host.readonly_rootfs, Some(true));
    assert_eq!(host.init, Some(true));
    assert_eq!(host.auto_remove, Some(false));
    assert_eq!(
        host.tmpfs
            .as_ref()
            .and_then(|tmpfs| tmpfs.get("/tmp"))
            .map(String::as_str),
        Some("rw,noexec,nosuid,size=64m")
    );
    assert_eq!(
        host.storage_opt
            .as_ref()
            .and_then(|opt| opt.get("size"))
            .map(String::as_str),
        Some("1024m")
    );

    let args = build_container_create_args(&spec);
    let joined = args.join(" ");
    assert!(args[0] == "create", "{joined}");
    assert!(joined.contains("--init"), "{joined}");
    assert!(joined.contains("--network none"), "{joined}");
    assert!(!joined.contains("--dns"), "{joined}");
    assert!(joined.contains("--cpus 0.5"), "{joined}");
    assert!(joined.contains("--memory 256m"), "{joined}");
    assert!(joined.contains("--pids-limit 64"), "{joined}");
    assert!(joined.contains("--user 1000:1000"), "{joined}");
    assert!(joined.contains("--cap-drop ALL"), "{joined}");
    assert!(
        joined.contains("--security-opt no-new-privileges"),
        "{joined}"
    );
    assert!(joined.contains("--read-only"), "{joined}");
    assert!(joined.contains("--storage-opt size=1024m"), "{joined}");
    assert!(joined.contains("--label runtide.managed=true"), "{joined}");
    assert!(
        joined.contains("--label runtide.claim_generation=3"),
        "{joined}"
    );
    assert!(
        joined.contains("-v /var/lib/worker/root:/workspace:rw"),
        "{joined}"
    );
    assert!(
        joined.contains("-v /var/lib/worker/sealed/mnt/memory/ro:/workspace/mnt/memory/ro:ro"),
        "{joined}"
    );
    assert!(
        !joined.contains("--rm"),
        "persistent containers must not auto-remove: {joined}"
    );
    assert!(joined.contains("alpine:3.20 /bin/sh -c"), "{joined}");
}

#[test]
fn api_config_and_args_reject_invalid_mounts_and_names() {
    let options = options();
    let labels = labels();
    let build = |workdir: &Path,
                 name: &str,
                 mount: Option<(PathBuf, String)>|
     -> Result<super::super::backend::ContainerSpec, String> {
        let mounts = mount.into_iter().collect::<Vec<_>>();
        super::super::spec::build_session_spec(
            &options,
            name,
            workdir,
            "1000:1000",
            &mounts,
            &labels,
        )
    };
    let error = build(Path::new("/tmp/with:colon"), "ma-worker-test", None)
        .expect_err("colon workdir rejected");
    assert!(error.contains("':'"), "{error}");
    let error = build(Path::new("/tmp/root"), "bad/name", None).expect_err("invalid name rejected");
    assert!(error.contains("unsupported characters"), "{error}");
    let error = build(
        Path::new("/tmp/root"),
        "ma-worker-test",
        Some((PathBuf::from("/tmp/with:colon"), "ro".to_owned())),
    )
    .expect_err("colon mount rejected");
    assert!(error.contains("':'"), "{error}");
    let error = build(
        Path::new("/tmp/root"),
        "ma-worker-test",
        Some((PathBuf::from("/tmp/root/ro"), "ro".to_owned())),
    )
    .expect_err("read-only source inside workdir rejected");
    assert!(error.contains("outside the writable workdir"), "{error}");
    let error = build(
        Path::new("/tmp/root"),
        "ma-worker-test",
        Some((PathBuf::from("/tmp/sealed/ro"), "../escape".to_owned())),
    )
    .expect_err("traversal display rejected");
    assert!(error.contains("invalid read-only mount path"), "{error}");
    let error = build(
        Path::new("/tmp/root"),
        "ma-worker-test",
        Some((PathBuf::from("relative/ro"), "ro".to_owned())),
    )
    .expect_err("relative read-only host rejected");
    assert!(error.contains("must be absolute"), "{error}");
}

#[test]
fn formats_limits_and_image_references() {
    assert_eq!(container_nano_cpus(1.0), 1_000_000_000);
    assert_eq!(container_nano_cpus(0.5), 500_000_000);
    assert_eq!(container_nano_cpus(0.01), 10_000_000);
    assert_eq!(
        container_memory_bytes(512).expect("512 MiB"),
        512 * 1024 * 1024
    );
    assert_eq!(
        container_memory_bytes(MAX_CONTAINER_MEMORY_MB).expect("max"),
        i64::try_from(MAX_CONTAINER_MEMORY_MB).expect("fits") * 1024 * 1024
    );
    assert!(container_memory_bytes(u64::MAX).is_err());
    assert_eq!(format_cpus(1.0), "1");
    assert_eq!(format_cpus(0.5), "0.5");
    assert_eq!(format_cpus(1.25), "1.25");
    assert_eq!(split_image_reference("alpine"), ("alpine", Some("latest")));
    assert_eq!(
        split_image_reference("alpine:3.20"),
        ("alpine", Some("3.20"))
    );
    assert_eq!(
        split_image_reference("registry:5000/ns/app:v1"),
        ("registry:5000/ns/app", Some("v1"))
    );
    assert_eq!(
        split_image_reference("ghcr.io/foo/bar"),
        ("ghcr.io/foo/bar", Some("latest"))
    );
    assert_eq!(
        split_image_reference("alpine@sha256:abc"),
        ("alpine@sha256:abc", None)
    );
}

#[test]
fn builds_exec_arguments_and_combines_streams() {
    let spec = tool_exec_spec(
        "ma-worker-test",
        "1000:1000",
        "/workspace",
        vec![],
        "printf hi",
    );
    let args = super::super::spec::build_exec_args(&spec);
    assert_eq!(args[0], "exec");
    assert!(args.windows(2).any(|pair| pair == ["-u", "1000:1000"]));
    assert!(args.windows(2).any(|pair| pair == ["-w", "/workspace"]));
    assert!(args.contains(&"ma-worker-test".to_owned()));
    assert!(args.contains(&"printf hi".to_owned()));
    assert_eq!(combine_stream_text(b"out", b"err"), "out\nerr");
    assert_eq!(combine_stream_text(b"out\n", b"err"), "out\nerr");
    assert_eq!(combine_stream_text(b"", b"err"), "err");
    assert_eq!(combine_stream_text(b"out", b""), "out");
    assert_eq!(combine_stream_text(b"", b""), "");
}

#[test]
fn proxied_egress_spec_pins_dns_and_renders_proxy_trust_mounts() {
    let mut options = options();
    options.egress = SandboxEgressMode::Proxied;
    let labels = labels();
    let binding = EgressContainerBinding {
        network: "ma-worker-net-test".to_owned(),
        env: vec![
            "HTTPS_PROXY=http://127.0.0.1:3128".to_owned(),
            "HTTP_PROXY=http://127.0.0.1:3128".to_owned(),
            "SSL_CERT_FILE=/run/runtide/ca.pem".to_owned(),
            "GIT_SSL_CAINFO=/run/runtide/ca.pem".to_owned(),
            "NODE_EXTRA_CA_CERTS=/run/runtide/ca.pem".to_owned(),
            "REQUESTS_CA_BUNDLE=/run/runtide/ca.pem".to_owned(),
            "CURL_CA_BUNDLE=/run/runtide/ca.pem".to_owned(),
            "PIP_CERT=/run/runtide/ca.pem".to_owned(),
        ],
        ca_host_dir: PathBuf::from("/var/lib/worker/ca-test"),
    };
    let spec = build_session_spec_with_egress(
        &options,
        "ma-worker-test",
        Path::new("/var/lib/worker/root"),
        "1000:1000",
        &[],
        &labels,
        Some(&binding),
    )
    .expect("proxied spec");
    assert_eq!(spec.dns_servers, vec!["127.0.0.1".to_owned()]);
    let config = render_create_config(&spec);
    let host = config.host_config.expect("host config");
    assert_eq!(host.network_mode.as_deref(), Some("ma-worker-net-test"));
    assert_eq!(host.dns, Some(vec!["127.0.0.1".to_owned()]));
    let env = config.env.as_deref().expect("env");
    assert!(
        env.iter()
            .any(|entry| entry == "HTTPS_PROXY=http://127.0.0.1:3128")
    );
    assert!(
        env.iter()
            .any(|entry| entry == "SSL_CERT_FILE=/run/runtide/ca.pem")
    );
    assert!(
        env.iter()
            .any(|entry| entry == "GIT_SSL_CAINFO=/run/runtide/ca.pem")
    );
    for expected in [
        "NODE_EXTRA_CA_CERTS=/run/runtide/ca.pem",
        "REQUESTS_CA_BUNDLE=/run/runtide/ca.pem",
        "CURL_CA_BUNDLE=/run/runtide/ca.pem",
        "PIP_CERT=/run/runtide/ca.pem",
    ] {
        assert!(
            env.iter().any(|entry| entry == expected),
            "missing {expected} in {env:?}"
        );
    }
    assert!(env.iter().all(|entry| !entry.contains("PRIVATE KEY")));
    let args = build_container_create_args(&spec).join(" ");
    assert!(args.contains("--network ma-worker-net-test"), "{args}");
    assert!(args.contains("--dns 127.0.0.1"), "{args}");
    assert!(
        args.contains("/var/lib/worker/ca-test:/run/runtide:ro"),
        "{args}"
    );
}
