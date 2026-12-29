// SPDX-License-Identifier: Apache-2.0

//! Offline fake Kubernetes Pod runtime used by Kubernetes sandbox conformance tests.
//!
//! It records Pod specifications and lifecycle calls in memory and executes `exec` commands with
//! the host `/bin/bash` in the Pod's mapped workdir. It is a test double for orchestration, not
//! evidence of Pod isolation or cluster API behavior.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::stream;
use ma_worker::sandbox::{
    ContainerRuntimeAvailability, ContainerRuntimeUnavailableReason, KubernetesWorkVolume,
    ObservedContainer, PodExecChunk, PodExecProcess, PodExecSpec, PodInspect, PodRuntime,
    PodRuntimeError, PodSpec,
};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
struct FakePod {
    spec: PodSpec,
    running: bool,
    labels: BTreeMap<String, String>,
    uid: String,
    generation: i64,
}

#[derive(Debug)]
struct FakeState {
    work_root: std::path::PathBuf,
    pods: BTreeMap<String, FakePod>,
    policies: BTreeMap<String, BTreeMap<String, String>>,
    available: bool,
    fail_next_create: bool,
    fail_next_remove: bool,
    fail_next_list: bool,
    fail_next_exec: bool,
    create_count: usize,
    remove_count: usize,
    specs: Vec<PodSpec>,
    next_uid: Arc<AtomicU64>,
}

/// Fake Pod runtime with isolated in-memory state.
#[derive(Debug, Clone)]
pub struct FakePodRuntime {
    state: Arc<Mutex<FakeState>>,
}

impl FakePodRuntime {
    /// Creates a fake runtime executing Pod commands in workdirs below `work_root`.
    pub fn new(work_root: impl Into<std::path::PathBuf>) -> Self {
        Self {
            state: Arc::new(Mutex::new(FakeState {
                work_root: work_root.into(),
                pods: BTreeMap::new(),
                policies: BTreeMap::new(),
                available: true,
                fail_next_create: false,
                fail_next_remove: false,
                fail_next_list: false,
                fail_next_exec: false,
                create_count: 0,
                remove_count: 0,
                specs: Vec::new(),
                next_uid: Arc::new(AtomicU64::new(1)),
            })),
        }
    }

    /// Records a Pod as already present (for adoption and orphan tests).
    pub fn seed_pod(
        &self,
        name: &str,
        labels: &[(&str, &str)],
        running: bool,
        work_sub_path: &str,
    ) {
        let labels: BTreeMap<String, String> = labels
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        let spec = PodSpec {
            name: name.to_owned(),
            image: "alpine:3.20".to_owned(),
            labels: labels.clone(),
            env: Vec::new(),
            workdir: "/workspace".to_owned(),
            work_sub_path: work_sub_path.to_owned(),
            read_only_mounts: Vec::new(),
            work_volume: KubernetesWorkVolume::PersistentVolumeClaim {
                claim_name: "work".to_owned(),
            },
            node_name: None,
            run_as_user: 1000,
            run_as_group: 1000,
            cpus: 1.0,
            memory_mb: 512,
            disk_mb: 1024,
        };
        self.state.lock().expect("state lock").pods.insert(
            name.to_owned(),
            FakePod {
                spec,
                running,
                labels: labels.clone(),
                uid: format!("seeded-{name}"),
                generation: 1,
            },
        );
    }

    /// Records a managed NetworkPolicy as already present (for orphan tests).
    pub fn seed_policy(&self, name: &str, labels: &[(&str, &str)]) {
        let labels: BTreeMap<String, String> = labels
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        self.state
            .lock()
            .expect("state lock")
            .policies
            .insert(name.to_owned(), labels);
    }

    /// NetworkPolicies currently present in the fake cluster.
    pub fn policy_names(&self) -> Vec<String> {
        self.state
            .lock()
            .expect("state lock")
            .policies
            .keys()
            .cloned()
            .collect()
    }

    /// Replaces the stored Pod with a new UID to simulate out-of-band replacement.
    pub fn replace_pod_identity(&self, name: &str) {
        let mut state = self.state.lock().expect("state lock");
        let counter = state.next_uid.fetch_add(1, Ordering::SeqCst);
        if let Some(pod) = state.pods.get_mut(name) {
            pod.uid = format!("replaced-{name}-{counter}");
            pod.generation += 1;
        }
    }

    /// Pods currently present in the fake cluster.
    pub fn pod_names(&self) -> Vec<String> {
        self.state
            .lock()
            .expect("state lock")
            .pods
            .keys()
            .cloned()
            .collect()
    }

    /// Pod specifications passed to `create_and_start`.
    pub fn specs(&self) -> Vec<PodSpec> {
        self.state.lock().expect("state lock").specs.clone()
    }

    /// Number of `create_and_start` attempts.
    pub fn create_count(&self) -> usize {
        self.state.lock().expect("state lock").create_count
    }

    /// Number of `remove_force` attempts.
    pub fn remove_count(&self) -> usize {
        self.state.lock().expect("state lock").remove_count
    }

    /// Enables or disables the runtime availability probe.
    pub fn set_available(&self, available: bool) {
        self.state.lock().expect("state lock").available = available;
    }

    /// Fails the next Pod create attempt once.
    pub fn fail_next_create(&self) {
        self.state.lock().expect("state lock").fail_next_create = true;
    }

    /// Fails the next Pod removal attempt once.
    pub fn fail_next_remove(&self) {
        self.state.lock().expect("state lock").fail_next_remove = true;
    }

    /// Fails the next managed Pod list attempt once.
    pub fn fail_next_list(&self) {
        self.state.lock().expect("state lock").fail_next_list = true;
    }

    /// Fails the next Pod exec start attempt once (for transport-failure tests).
    pub fn fail_next_exec(&self) {
        self.state.lock().expect("state lock").fail_next_exec = true;
    }
}

#[async_trait]
impl PodRuntime for FakePodRuntime {
    async fn probe(&self) -> ContainerRuntimeAvailability {
        let state = self.state.lock().expect("state lock");
        if state.available {
            ContainerRuntimeAvailability::Available
        } else {
            ContainerRuntimeAvailability::Unavailable(
                ContainerRuntimeUnavailableReason::ConnectionFailed,
            )
        }
    }

    async fn create_and_start(&self, spec: &PodSpec) -> Result<(), PodRuntimeError> {
        let mut state = self.state.lock().expect("state lock");
        state.create_count += 1;
        state.specs.push(spec.clone());
        if state.fail_next_create {
            state.fail_next_create = false;
            return Err(PodRuntimeError::Message(
                "mock pod create failure".to_owned(),
            ));
        }
        if state.pods.contains_key(&spec.name) {
            return Err(PodRuntimeError::Message(
                "mock pod already exists".to_owned(),
            ));
        }
        let counter = state.next_uid.fetch_add(1, Ordering::SeqCst);
        state
            .policies
            .insert(spec.name.clone(), spec.labels.clone());
        state.pods.insert(
            spec.name.clone(),
            FakePod {
                spec: spec.clone(),
                running: true,
                labels: spec.labels.clone(),
                uid: format!("pod-uid-{}-{counter}", spec.name),
                generation: 1,
            },
        );
        Ok(())
    }

    async fn inspect(&self, name: &str) -> Result<Option<PodInspect>, PodRuntimeError> {
        let state = self.state.lock().expect("state lock");
        Ok(state.pods.get(name).map(|pod| PodInspect {
            running: pod.running,
            uid: pod.uid.clone(),
            generation: pod.generation,
            labels: pod.labels.clone(),
        }))
    }

    async fn list_managed(&self) -> Result<Vec<ObservedContainer>, PodRuntimeError> {
        let mut state = self.state.lock().expect("state lock");
        if state.fail_next_list {
            state.fail_next_list = false;
            return Err(PodRuntimeError::Message("mock pod list failure".to_owned()));
        }
        let mut pods: Vec<ObservedContainer> = state
            .pods
            .values()
            .filter(|pod| pod.labels.get("runtide.managed").map(String::as_str) == Some("true"))
            .map(|pod| ObservedContainer {
                name: pod.spec.name.clone(),
                labels: pod.labels.clone(),
            })
            .collect();
        pods.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(pods)
    }

    async fn list_managed_network_policies(
        &self,
    ) -> Result<Vec<ObservedContainer>, PodRuntimeError> {
        let state = self.state.lock().expect("state lock");
        let mut policies: Vec<ObservedContainer> = state
            .policies
            .iter()
            .filter(|(_, labels)| labels.get("runtide.managed").map(String::as_str) == Some("true"))
            .map(|(name, labels)| ObservedContainer {
                name: name.clone(),
                labels: labels.clone(),
            })
            .collect();
        policies.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(policies)
    }

    async fn remove_network_policy(&self, name: &str) -> Result<(), PodRuntimeError> {
        self.state.lock().expect("state lock").policies.remove(name);
        Ok(())
    }

    async fn start_exec(&self, spec: &PodExecSpec) -> Result<PodExecProcess, PodRuntimeError> {
        let (work_sub_path, env, work_root) = {
            let mut state = self.state.lock().expect("state lock");
            if state.fail_next_exec {
                state.fail_next_exec = false;
                return Err(PodRuntimeError::Message(
                    "mock pod exec transport failure".to_owned(),
                ));
            }
            let pod = state.pods.get(&spec.pod).ok_or_else(|| {
                PodRuntimeError::Message(format!("mock pod {} does not exist", spec.pod))
            })?;
            (
                pod.spec.work_sub_path.clone(),
                spec.env.clone(),
                state.work_root.clone(),
            )
        };
        let cwd = if work_sub_path.is_empty() {
            work_root
        } else {
            work_root.join(work_sub_path)
        };
        let program = spec
            .command
            .first()
            .ok_or_else(|| PodRuntimeError::Message("mock exec requires a command".to_owned()))?;
        let mut command = Command::new(program);
        command
            .args(&spec.command[1..])
            .current_dir(cwd)
            .stdin(if spec.stdin {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(env) = &env {
            command.env_clear();
            for entry in env {
                if let Some((key, value)) = entry.split_once('=') {
                    command.env(key, value);
                }
            }
        }
        let mut child = command.spawn().map_err(|error| {
            PodRuntimeError::Message(format!("mock exec spawn failed: {error}"))
        })?;
        let stdin = if spec.stdin {
            child.stdin.take().map(|stdin| {
                Box::pin(stdin) as std::pin::Pin<Box<dyn tokio::io::AsyncWrite + Send>>
            })
        } else {
            None
        };
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let (sender, receiver) = mpsc::channel(32);
        let stdout_tx = sender.clone();
        let stderr_tx = sender.clone();
        drop(sender);
        tokio::spawn(stream_pipe(stdout, PodExecChunk::Stdout, stdout_tx));
        tokio::spawn(stream_pipe(stderr, PodExecChunk::Stderr, stderr_tx));
        let (exit_tx, exit_rx) = oneshot::channel();
        tokio::spawn(async move {
            let code = match child.wait().await {
                Ok(status) => status.code().map(i64::from).unwrap_or(-1),
                Err(_) => -1,
            };
            let _ = exit_tx.send(Ok(code));
        });
        let output = Box::pin(stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|item| (item, receiver))
        }));
        let exit = Box::pin(async move {
            exit_rx.await.unwrap_or_else(|_| {
                Err(PodRuntimeError::Message(
                    "mock exec exited without a status".to_owned(),
                ))
            })
        });
        Ok(PodExecProcess {
            output,
            exit,
            stdin,
        })
    }

    async fn remove_force(&self, name: &str) -> Result<(), PodRuntimeError> {
        let mut state = self.state.lock().expect("state lock");
        state.remove_count += 1;
        if state.fail_next_remove {
            state.fail_next_remove = false;
            return Err(PodRuntimeError::Message(
                "mock pod remove failure".to_owned(),
            ));
        }
        state.pods.remove(name);
        state.policies.remove(name);
        Ok(())
    }
}

async fn stream_pipe<R>(
    stream: Option<R>,
    wrap: fn(Vec<u8>) -> PodExecChunk,
    sender: mpsc::Sender<Result<PodExecChunk, PodRuntimeError>>,
) where
    R: AsyncRead + Unpin + Send + 'static,
{
    let Some(mut stream) = stream else {
        return;
    };
    let mut buffer = [0u8; 4096];
    loop {
        match stream.read(&mut buffer).await {
            Ok(0) => break,
            Ok(read) => {
                if sender
                    .send(Ok(wrap(buffer[..read].to_vec())))
                    .await
                    .is_err()
                {
                    break;
                }
            }
            Err(error) => {
                let _ = sender
                    .send(Err(PodRuntimeError::Message(format!(
                        "mock exec read failed: {error}"
                    ))))
                    .await;
                break;
            }
        }
    }
}
