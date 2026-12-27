// SPDX-License-Identifier: Apache-2.0

use serde_json::json;

use crate::driver::{
    DriverError, DriverStepInput, DriverStepOutcome, HarnessCapabilities, HarnessDescriptor,
    HarnessDriver, HarnessHost, HarnessLane,
};
use crate::registry::HarnessRegistry;

#[test]
fn native_v1_capabilities_admit_standard_agent_snapshots() {
    let caps = HarnessCapabilities::native_v1();
    assert!(caps.server_loop);
    assert!(caps.worker_tool_dispatch);
    assert!(caps.custom_tools);
    assert!(caps.tool_confirmation);
    assert!(caps.mcp_tools);
    assert!(caps.compaction);

    let snapshot = json!({
        "name": "agent",
        "model": "claude-sonnet-4-6",
        "tools": [
            {
                "type": "agent_toolset_20260401",
                "default_config": {
                    "enabled": true,
                    "permission_policy": {"type": "always_ask"}
                }
            },
            {
                "type": "custom",
                "name": "lookup",
                "description": "lookup",
                "input_schema": {"type": "object"}
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "docs"
            }
        ],
        "mcp_servers": [
            {"type": "url", "name": "docs", "url": "https://mcp.example.com"}
        ]
    });
    assert!(caps.validate_agent_snapshot(&snapshot).is_ok());
    assert!(caps.validate_session_execution(&snapshot).is_ok());

    let legacy_coordinator_snapshot = json!({
        "name": "coord",
        "model": "claude-sonnet-4-6",
        "multiagent": {"type": "coordinator"}
    });
    let agent_multiagent_config = json!({
        "name": "coord",
        "model": "claude-sonnet-4-6",
        "multiagent": {
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "enabled"},
                "predefined_agents": [{"type": "agent", "id": "agt_member", "version": 1}]
            },
            "workflows": {"type": "disabled"},
            "advisor": {"type": "disabled"}
        }
    });
    let session_multiagent_snapshot = json!({
        "name": "coord",
        "model": "claude-sonnet-4-6",
        "multiagent": {
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "enabled"},
                "predefined_agents": [{
                    "type": "agent",
                    "id": "agt_member",
                    "version": 1,
                    "name": "Member",
                    "description": null,
                    "model": {"id": "claude-sonnet-4-6"},
                    "system": "help",
                    "tools": [],
                    "mcp_servers": [],
                    "skills": [],
                    "execution_identity": {"type": "service_account"}
                }]
            },
            "workflows": {"type": "disabled"},
            "advisor": {"type": "disabled"}
        }
    });
    // `native@1` supports multiagent execution (`subagents == true`); drivers with
    // `subagents == false` (such as ACP) still allow agent CRUD while failing closed at session
    // execution. Legacy coordinator snapshots fail closed at both agent and session admission.
    assert!(
        caps.validate_agent_snapshot(&agent_multiagent_config)
            .is_ok()
    );
    assert!(
        caps.validate_session_execution(&session_multiagent_snapshot)
            .is_ok()
    );
    assert!(
        caps.validate_agent_snapshot(&legacy_coordinator_snapshot)
            .expect_err("legacy coordinator agent config must fail closed")
            .contains("multiagent_20261001")
    );
    assert!(
        caps.validate_session_execution(&legacy_coordinator_snapshot)
            .expect_err("legacy coordinator session snapshot must fail closed")
            .contains("multiagent_20261001")
    );

    let mut no_subagents = caps;
    no_subagents.subagents = false;
    assert!(
        no_subagents
            .validate_agent_snapshot(&agent_multiagent_config)
            .is_ok()
    );
    assert!(
        no_subagents
            .validate_session_execution(&session_multiagent_snapshot)
            .expect_err("multiagent execution must fail closed when subagents == false")
            .contains("multiagent/subagent")
    );
}

#[test]
fn restricted_capabilities_fail_closed_for_custom_confirmation_and_mcp() {
    let minimal = HarnessCapabilities {
        server_loop: true,
        worker_tool_dispatch: true,
        steering: false,
        interrupt: true,
        custom_tools: false,
        tool_confirmation: false,
        mcp_tools: false,
        mcp_tool_exposure: false,
        subagents: false,
        compaction: false,
    };
    let custom_snapshot = json!({
        "tools": [{
            "type": "custom",
            "name": "lookup",
            "description": "lookup",
            "input_schema": {"type": "object"}
        }]
    });
    assert!(
        minimal
            .validate_agent_snapshot(&custom_snapshot)
            .expect_err("custom tool must be rejected")
            .contains("custom tools")
    );

    let ask_snapshot = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]
        }]
    });
    assert!(
        minimal
            .validate_agent_snapshot(&ask_snapshot)
            .expect_err("always_ask must be rejected")
            .contains("tool confirmation")
    );

    let mcp_ask_snapshot = json!({
        "tools": [{
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "default_config": {"permission_policy": {"type": "always_ask"}}
        }],
        "mcp_servers": [{"type": "url", "name": "docs", "url": "https://mcp.example.com"}]
    });
    assert!(
        minimal
            .validate_agent_snapshot(&mcp_ask_snapshot)
            .expect_err("mcp always_ask must be rejected")
            .contains("tool confirmation")
    );

    let mcp_only_snapshot = json!({
        "tools": [{
            "type": "mcp_toolset",
            "mcp_server_name": "docs"
        }],
        "mcp_servers": [{"type": "url", "name": "docs", "url": "https://mcp.example.com"}]
    });
    assert!(
        minimal
            .validate_agent_snapshot(&mcp_only_snapshot)
            .expect_err("mcp toolset must be rejected")
            .contains("MCP toolsets")
    );

    let basic_snapshot = json!({
        "tools": [{"type": "agent_toolset_20260401"}]
    });
    assert!(minimal.validate_agent_snapshot(&basic_snapshot).is_ok());

    let eager_only = HarnessCapabilities {
        mcp_tools: true,
        mcp_tool_exposure: false,
        ..minimal.clone()
    };
    assert!(
        eager_only
            .validate_agent_snapshot(&mcp_only_snapshot)
            .is_ok(),
        "drivers without exposure support remain eager legacy instead of rejecting snapshots"
    );
    assert!(HarnessCapabilities::native_v1().mcp_tool_exposure);

    let no_worker_dispatch = HarnessCapabilities {
        worker_tool_dispatch: false,
        ..minimal.clone()
    };
    assert!(
        no_worker_dispatch
            .validate_agent_snapshot(&basic_snapshot)
            .expect_err("built-in tools must be rejected when worker_tool_dispatch=false")
            .contains("worker built-in tool dispatch")
    );
    assert!(
        no_worker_dispatch
            .validate_agent_snapshot(&json!({"tools": []}))
            .is_ok()
    );

    let no_server_loop = HarnessCapabilities {
        server_loop: false,
        ..minimal
    };
    assert!(
        no_server_loop
            .validate_agent_snapshot(&json!({"tools": []}))
            .expect_err("server_loop=false must fail closed")
            .contains("server-loop")
    );

    assert_eq!(
        serde_json::to_value(HarnessLane::ServerLoop).expect("serialize lane"),
        json!("server_loop")
    );
}

#[test]
fn registry_pins_native_and_registers_custom_drivers() {
    use std::sync::Arc;

    struct TestDriver;

    #[async_trait::async_trait]
    impl HarnessDriver for TestDriver {
        fn descriptor(&self) -> HarnessDescriptor {
            HarnessDescriptor {
                id: "test-driver".to_owned(),
                version: 7,
                lane: HarnessLane::ServerLoop,
                description: "test".to_owned(),
                capabilities: HarnessCapabilities::native_v1(),
            }
        }

        fn id(&self) -> &str {
            "test-driver"
        }

        fn version(&self) -> i32 {
            7
        }

        async fn execute_step(
            &self,
            _host: &dyn HarnessHost,
            _input: &DriverStepInput,
        ) -> Result<DriverStepOutcome, DriverError> {
            Ok(DriverStepOutcome::InterruptedBeforeAttempt)
        }
    }

    let mut registry = HarnessRegistry::new();
    assert!(registry.contains("native", 1));
    assert!(registry.resolve("test-driver", 7).is_err());
    registry
        .register(Arc::new(TestDriver))
        .expect("valid driver registers");
    assert_eq!(
        registry
            .resolve("test-driver", 7)
            .expect("registered")
            .version(),
        7
    );
    assert_eq!(registry.list_descriptors().len(), 2);
    assert!(registry.resolve("native", 2).is_err());

    struct MismatchedDriver;
    #[async_trait::async_trait]
    impl HarnessDriver for MismatchedDriver {
        fn descriptor(&self) -> HarnessDescriptor {
            HarnessDescriptor {
                id: "other-id".to_owned(),
                version: 1,
                lane: HarnessLane::ServerLoop,
                description: "bad".to_owned(),
                capabilities: HarnessCapabilities::native_v1(),
            }
        }
        fn id(&self) -> &str {
            "declared-id"
        }
        fn version(&self) -> i32 {
            1
        }
        async fn execute_step(
            &self,
            _host: &dyn HarnessHost,
            _input: &DriverStepInput,
        ) -> Result<DriverStepOutcome, DriverError> {
            Ok(DriverStepOutcome::InterruptedBeforeAttempt)
        }
    }

    struct NonServerLoopDriver;
    #[async_trait::async_trait]
    impl HarnessDriver for NonServerLoopDriver {
        fn descriptor(&self) -> HarnessDescriptor {
            HarnessDescriptor {
                id: "non-loop".to_owned(),
                version: 1,
                lane: HarnessLane::ServerLoop,
                description: "bad".to_owned(),
                capabilities: HarnessCapabilities {
                    server_loop: false,
                    ..HarnessCapabilities::native_v1()
                },
            }
        }
        fn id(&self) -> &str {
            "non-loop"
        }
        fn version(&self) -> i32 {
            1
        }
        async fn execute_step(
            &self,
            _host: &dyn HarnessHost,
            _input: &DriverStepInput,
        ) -> Result<DriverStepOutcome, DriverError> {
            Ok(DriverStepOutcome::InterruptedBeforeAttempt)
        }
    }

    assert!(
        registry
            .register(Arc::new(MismatchedDriver))
            .expect_err("mismatched descriptor id must fail")
            .to_string()
            .contains("does not match")
    );
    assert!(
        registry
            .register(Arc::new(NonServerLoopDriver))
            .expect_err("server_loop=false driver must fail")
            .to_string()
            .contains("server_loop=true")
    );
    assert!(
        registry
            .register(Arc::new(crate::registry::NativeHarnessDriver::default()))
            .expect_err("built-in native@1 duplicate must fail")
            .to_string()
            .contains("already registered")
    );
    assert!(
        registry
            .register(Arc::new(TestDriver))
            .expect_err("duplicate custom driver must fail")
            .to_string()
            .contains("already registered")
    );
    assert_eq!(
        registry
            .resolve("test-driver", 7)
            .expect("original registration stays pinned")
            .version(),
        7
    );
}

#[test]
fn authoritative_tool_catalog_enforces_driver_capabilities_fail_closed() {
    use std::collections::BTreeMap;

    use crate::mcp_types::McpDiscoveredTool;
    use crate::policy::EvaluatedPermission;

    let snapshot = json!({
        "tools": [
            {
                "type": "agent_toolset_20260401",
                "configs": [
                    {"name": "bash", "permission_policy": {"type": "always_ask"}}
                ]
            },
            {
                "type": "custom",
                "name": "lookup",
                "description": "lookup",
                "input_schema": {"type": "object"}
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "docs"
            }
        ],
        "mcp_servers": [{"type": "url", "name": "docs", "url": "https://mcp.example.com"}]
    });
    let mut mcp = BTreeMap::new();
    mcp.insert(
        "docs".to_owned(),
        vec![McpDiscoveredTool {
            name: "search".to_owned(),
            description: "search".to_owned(),
            input_schema: json!({"type": "object"}),
        }],
    );

    let full = HarnessCapabilities::native_v1()
        .authoritative_tool_catalog(&snapshot, &mcp)
        .expect("full catalog");
    assert_eq!(full.permission("bash"), EvaluatedPermission::Ask);
    assert_eq!(full.permission("read"), EvaluatedPermission::Allow);
    assert!(full.is_custom("lookup"));
    assert!(full.is_mcp("docs_search"));

    let stripped = HarnessCapabilities {
        server_loop: true,
        worker_tool_dispatch: false,
        steering: false,
        interrupt: false,
        custom_tools: false,
        tool_confirmation: false,
        mcp_tools: false,
        mcp_tool_exposure: false,
        subagents: false,
        compaction: false,
    }
    .authoritative_tool_catalog(&snapshot, &mcp)
    .expect("stripped catalog");
    assert_eq!(stripped.permission("bash"), EvaluatedPermission::Deny);
    assert_eq!(stripped.permission("read"), EvaluatedPermission::Deny);
    assert_eq!(stripped.permission("lookup"), EvaluatedPermission::Deny);
    assert!(!stripped.is_custom("lookup"));
    assert_eq!(
        stripped.permission("docs_search"),
        EvaluatedPermission::Deny
    );
    assert!(!stripped.is_mcp("docs_search"));
    assert!(stripped.mcp_tool_evaluation("docs", "search").is_none());
}

#[tokio::test]
async fn registry_shutdown_all_invokes_driver_shutdown() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct ShutdownDriver(Arc<AtomicBool>);

    #[async_trait::async_trait]
    impl HarnessDriver for ShutdownDriver {
        fn descriptor(&self) -> HarnessDescriptor {
            HarnessDescriptor {
                id: "shutdown-driver".to_owned(),
                version: 1,
                lane: HarnessLane::ServerLoop,
                description: "test shutdown".to_owned(),
                capabilities: HarnessCapabilities::native_v1(),
            }
        }

        fn id(&self) -> &str {
            "shutdown-driver"
        }

        fn version(&self) -> i32 {
            1
        }

        async fn execute_step(
            &self,
            _host: &dyn HarnessHost,
            _input: &DriverStepInput,
        ) -> Result<DriverStepOutcome, DriverError> {
            Ok(DriverStepOutcome::InterruptedBeforeAttempt)
        }

        async fn shutdown(&self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let called = Arc::new(AtomicBool::new(false));
    let mut registry = HarnessRegistry::new();
    registry
        .register(Arc::new(ShutdownDriver(Arc::clone(&called))))
        .expect("register shutdown driver");
    registry.shutdown_all().await;
    assert!(called.load(Ordering::SeqCst));
}
