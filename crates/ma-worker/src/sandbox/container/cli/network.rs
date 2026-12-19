// SPDX-License-Identifier: Apache-2.0

//! Runtime CLI network management for per-session internal egress networks.

use std::collections::BTreeMap;
use std::net::IpAddr;

use serde_json::Value;

use super::CliBackend;
use super::bounded_detail;
use crate::sandbox::container::backend::RuntimeError;
use crate::sandbox::container::spec::validate_container_name;
use crate::sandbox::session::ObservedNetwork;

impl CliBackend {
    pub(super) async fn inspect_network_detail(
        &self,
        name: &str,
    ) -> Result<Option<(IpAddr, BTreeMap<String, String>)>, RuntimeError> {
        let args = vec!["network".to_owned(), "inspect".to_owned(), name.to_owned()];
        let output = self.run(&args, None).await?;
        if !output.status.success() {
            if network_not_found(&output.stderr) {
                return Ok(None);
            }
            return Err(RuntimeError::Message(format!(
                "network inspect failed: {}",
                bounded_detail(&output.stderr)
            )));
        }
        let value: Value = serde_json::from_slice(&output.stdout).map_err(|error| {
            RuntimeError::Message(format!("network inspect returned invalid JSON: {error}"))
        })?;
        let object = match &value {
            Value::Array(items) => items.first().unwrap_or(&Value::Null),
            other => other,
        };
        let gateway = object
            .pointer("/IPAM/Config/0/Gateway")
            .and_then(Value::as_str)
            .and_then(|raw| raw.parse::<IpAddr>().ok())
            .ok_or_else(|| {
                RuntimeError::Message(
                    "internal network inspect did not report a gateway address".to_owned(),
                )
            })?;
        let mut labels = BTreeMap::new();
        if let Some(map) = object.get("Labels").and_then(Value::as_object) {
            for (key, value) in map {
                if let Some(value) = value.as_str() {
                    labels.insert(key.clone(), value.to_owned());
                }
            }
        }
        Ok(Some((gateway, labels)))
    }

    pub(super) async fn ensure_internal_network_impl(
        &self,
        name: &str,
        labels: &BTreeMap<String, String>,
    ) -> Result<IpAddr, RuntimeError> {
        validate_container_name(name)
            .map_err(|error| RuntimeError::Message(format!("invalid network name: {error}")))?;
        if name.starts_with('-') {
            return Err(RuntimeError::Message(
                "network name must not start with '-'".to_owned(),
            ));
        }
        if let Some((gateway, _)) = self.inspect_network_detail(name).await? {
            return Ok(gateway);
        }
        let mut args = vec![
            "network".to_owned(),
            "create".to_owned(),
            "--driver".to_owned(),
            "bridge".to_owned(),
            "--internal".to_owned(),
        ];
        for (key, value) in labels {
            args.push("--label".to_owned());
            args.push(format!("{key}={value}"));
        }
        args.push(name.to_owned());
        let created = self.run(&args, None).await?;
        if !created.status.success() {
            return Err(RuntimeError::Message(format!(
                "network create failed: {}",
                bounded_detail(&created.stderr)
            )));
        }
        let Some((gateway, _)) = self.inspect_network_detail(name).await? else {
            return Err(RuntimeError::Message(
                "internal network disappeared after create".to_owned(),
            ));
        };
        Ok(gateway)
    }

    pub(super) async fn remove_network_impl(&self, name: &str) -> Result<(), RuntimeError> {
        validate_container_name(name)
            .map_err(|error| RuntimeError::Message(format!("invalid network name: {error}")))?;
        let args = vec!["network".to_owned(), "rm".to_owned(), name.to_owned()];
        let output = self.run(&args, None).await?;
        if output.status.success() || network_not_found(&output.stderr) {
            return Ok(());
        }
        Err(RuntimeError::Message(format!(
            "network removal failed: {}",
            bounded_detail(&output.stderr)
        )))
    }

    pub(super) async fn list_managed_networks_impl(
        &self,
    ) -> Result<Vec<ObservedNetwork>, RuntimeError> {
        let args = vec![
            "network".to_owned(),
            "ls".to_owned(),
            "--filter".to_owned(),
            "label=runtide.managed=true".to_owned(),
            "--format".to_owned(),
            "{{.Name}}".to_owned(),
        ];
        let output = self.run(&args, None).await?;
        if !output.status.success() {
            if network_not_found(&output.stderr) {
                return Ok(Vec::new());
            }
            return Err(RuntimeError::Message(format!(
                "network list failed: {}",
                bounded_detail(&output.stderr)
            )));
        }
        let mut names: Vec<String> = String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|line| line.trim().to_owned())
            .filter(|line| !line.is_empty())
            .collect();
        names.sort();
        names.dedup();
        let mut observed = Vec::new();
        for name in names {
            if let Some((_, labels)) = self.inspect_network_detail(&name).await? {
                observed.push(ObservedNetwork { name, labels });
            }
        }
        Ok(observed)
    }
}

pub(super) fn network_not_found(stderr: &[u8]) -> bool {
    let lowered = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    lowered.contains("no such")
        || lowered.contains("not found")
        || lowered.contains("no network with")
}
