// SPDX-License-Identifier: Apache-2.0

//! Native `@1` system-prompt exposure of per-thread custom skills, including
//! multiagent coordinator/child isolation and unresolvable skill references.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::sanitize_skill_directory;
use ma_harness::model::ModelEventStream as EventStream;
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use serde_json::{Value, json};

use super::common::Auth;
use super::{
    ScriptedReply, ScriptedRoute, create_environment, create_session, reply_stream,
    scripted_runtime, send, setup,
};

async fn seed_skill(
    store: &Store,
    workspace_id: &str,
    name: &str,
    description: &str,
    directory: &str,
) -> String {
    let skill_id = new_id(IdPrefix::Skill);
    let version_id = new_id(IdPrefix::SkillVersion);
    store
        .create_skill(
            &skill_id,
            &version_id,
            workspace_id,
            None,
            name,
            description,
            directory,
            &format!("{workspace_id}/skills/{version_id}"),
            0,
            &"0".repeat(64),
            "test",
        )
        .await
        .expect("create skill");
    skill_id
}

async fn add_skill_version(
    store: &Store,
    workspace_id: &str,
    skill_id: &str,
    name: &str,
    description: &str,
    directory: &str,
) {
    let version_id = new_id(IdPrefix::SkillVersion);
    store
        .create_skill_version(
            &version_id,
            workspace_id,
            skill_id,
            name,
            description,
            directory,
            &format!("{workspace_id}/skills/{version_id}"),
            0,
            &"0".repeat(64),
            "test",
        )
        .await
        .expect("create skill version");
}

async fn create_skill_agent(
    router: &axum::Router,
    key: &str,
    name: &str,
    system: &str,
    skills: Value,
    multiagent: Option<Value>,
) -> String {
    let mut body = json!({
        "name": name,
        "model": "claude-sonnet-4-6",
        "system": system,
        "tools": [],
        "skills": skills,
    });
    if let Some(multiagent) = multiagent {
        body["multiagent"] = multiagent;
    }
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(body),
        &[],
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

fn skill_location(directory: &str) -> String {
    format!("skills/{}/SKILL.md", sanitize_skill_directory(directory))
}

#[tokio::test]
async fn native_prompt_exposes_resolved_custom_skills_in_stable_order() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let alpha = seed_skill(
        &store,
        &workspace_id,
        "Alpha Skill",
        "Alpha v1 description",
        "alpha-v1",
    )
    .await;
    add_skill_version(
        &store,
        &workspace_id,
        &alpha,
        "Alpha Skill",
        "Alpha latest <rules> & tips",
        "alpha latest!",
    )
    .await;
    let beta = seed_skill(
        &store,
        &workspace_id,
        "Beta Skill",
        "Beta pinned description",
        "beta-dir",
    )
    .await;
    let gamma = seed_skill(
        &store,
        &workspace_id,
        "Gamma Skill",
        "Gamma v1 description",
        "gamma-v1",
    )
    .await;
    add_skill_version(
        &store,
        &workspace_id,
        &gamma,
        "Gamma Skill",
        "Gamma latest description",
        "gamma-v2",
    )
    .await;
    let agent_id = create_skill_agent(
        &router,
        &admin_key,
        "skills-agent",
        "SYS_SKILLS",
        json!([
            {"type": "custom", "skill_id": alpha},
            {"type": "custom", "skill_id": beta, "version": "1"},
            {"type": "custom", "skill_id": gamma, "version": null},
            {"type": "custom", "skill_id": "skill_missing"},
            {"type": "anthropic", "skill_id": "xlsx"}
        ]),
        None,
    )
    .await;
    let environment_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &environment_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("ok".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let requests = route.requests();
    assert_eq!(requests.len(), 1);
    let system = &requests[0].system;
    assert!(system.starts_with("SYS_SKILLS"), "{system}");
    assert!(system.contains("<available_skills>"), "{system}");
    assert!(system.contains("<name>Alpha Skill</name>"), "{system}");
    assert!(
        system.contains("<description>Alpha latest &lt;rules&gt; &amp; tips</description>"),
        "{system}"
    );
    assert!(
        system.contains(&format!(
            "<location>{}</location>",
            skill_location("alpha latest!")
        )),
        "{system}"
    );
    assert!(
        system.contains("<description>Beta pinned description</description>"),
        "{system}"
    );
    assert!(
        system.contains(&format!(
            "<location>{}</location>",
            skill_location("beta-dir")
        )),
        "{system}"
    );
    assert!(
        system.contains("<description>Gamma latest description</description>"),
        "{system}"
    );
    assert!(
        system.contains(&format!(
            "<location>{}</location>",
            skill_location("gamma-v2")
        )),
        "{system}"
    );
    assert!(!system.contains("Alpha v1 description"), "{system}");
    assert!(!system.contains("Gamma v1 description"), "{system}");
    assert!(!system.contains("skill_missing"), "{system}");
    assert!(!system.contains("xlsx"), "{system}");
    let alpha_at = system.find("<name>Alpha Skill</name>").expect("alpha");
    let beta_at = system.find("<name>Beta Skill</name>").expect("beta");
    let gamma_at = system.find("<name>Gamma Skill</name>").expect("gamma");
    assert!(
        alpha_at < beta_at && beta_at < gamma_at,
        "skills must sort by name: {system}"
    );

    // An agent with no skills, or only unresolvable/non-custom refs, gets no
    // empty skills section.
    let no_skills_agent = create_skill_agent(
        &router,
        &admin_key,
        "no-skills-agent",
        "SYS_PLAIN",
        json!([
            {"type": "custom", "skill_id": "skill_missing"},
            {"type": "anthropic", "skill_id": "xlsx"}
        ]),
        None,
    )
    .await;
    let session_id = create_session(&router, &admin_key, &no_skills_agent, &environment_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("ok".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let system = &route.requests()[0].system;
    assert!(system.starts_with("SYS_PLAIN"), "{system}");
    assert!(!system.contains("<available_skills>"), "{system}");
    assert!(!system.contains("# Skills"), "{system}");
}

struct MarkerRoute {
    queues: Mutex<HashMap<&'static str, VecDeque<ScriptedReply>>>,
    requests: Mutex<Vec<ModelRequest>>,
}

impl MarkerRoute {
    fn new(scripts: Vec<(&'static str, Vec<ScriptedReply>)>) -> Arc<Self> {
        let queues = scripts
            .into_iter()
            .map(|(marker, replies)| (marker, replies.into()))
            .collect();
        Arc::new(Self {
            queues: Mutex::new(queues),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().expect("requests lock").clone()
    }
}

impl std::fmt::Debug for MarkerRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MarkerRoute")
            .field(
                "requests",
                &self.requests.lock().map(|r| r.len()).unwrap_or(0),
            )
            .finish()
    }
}

#[async_trait]
impl ModelProviderRoute for MarkerRoute {
    fn provider_id(&self) -> &str {
        "marker"
    }

    fn route(&self) -> &str {
        "marker://skills"
    }

    fn wire_model(&self) -> &str {
        "marker-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        self.requests
            .lock()
            .map_err(|_| ProviderFailure {
                message: "requests lock poisoned".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?
            .push((*request).clone());
        let marker = if request.system.starts_with("SYS_COORD") {
            "SYS_COORD"
        } else if request.system.starts_with("SYS_CHILD") {
            "SYS_CHILD"
        } else {
            return Err(ProviderFailure {
                message: "unexpected system prompt".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        };
        let reply = self
            .queues
            .lock()
            .map_err(|_| ProviderFailure {
                message: "queues lock poisoned".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?
            .get_mut(marker)
            .and_then(VecDeque::pop_front)
            .ok_or_else(|| ProviderFailure {
                message: format!("no scripted reply left for {marker}"),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?;
        reply_stream(reply)
    }
}

struct MarkerResolver(Arc<MarkerRoute>);

impl ModelRouteResolver for MarkerResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn multiagent_threads_expose_only_their_own_skills() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let coord_skill = seed_skill(
        &store,
        &workspace_id,
        "Coord Skill",
        "Coordinator only",
        "coord-dir",
    )
    .await;
    let child_skill = seed_skill(
        &store,
        &workspace_id,
        "Child Skill",
        "Child only",
        "child-dir",
    )
    .await;
    let child_id = create_skill_agent(
        &router,
        &admin_key,
        "Child",
        "SYS_CHILD",
        json!([{"type": "custom", "skill_id": child_skill}]),
        None,
    )
    .await;
    let coordinator_id = create_skill_agent(
        &router,
        &admin_key,
        "Coordinator",
        "SYS_COORD",
        json!([{"type": "custom", "skill_id": coord_skill}]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [child_id]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let environment_id = create_environment(&router, &admin_key).await;
    let _session_id = create_session(&router, &admin_key, &coordinator_id, &environment_id).await;

    let route = MarkerRoute::new(vec![
        (
            "SYS_COORD",
            vec![
                ScriptedReply::Tool {
                    name: "send_to_agent".to_owned(),
                    input: json!({"agent_id": child_id, "message": "do child work"}),
                },
                ScriptedReply::Text("coordinator done".to_owned()),
            ],
        ),
        (
            "SYS_CHILD",
            vec![ScriptedReply::Text("child done".to_owned())],
        ),
    ]);
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(MarkerResolver(route.clone())),
        "skills-multiagent-owner".to_owned(),
        30,
        2,
        10,
    );
    for _ in 0..10 {
        if !runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("run_once")
        {
            break;
        }
    }
    let requests = route.requests();
    let coordinator_requests: Vec<&ModelRequest> = requests
        .iter()
        .filter(|request| request.system.starts_with("SYS_COORD"))
        .collect();
    let child_requests: Vec<&ModelRequest> = requests
        .iter()
        .filter(|request| request.system.starts_with("SYS_CHILD"))
        .collect();
    assert_eq!(coordinator_requests.len(), 2, "{requests:?}");
    assert_eq!(child_requests.len(), 1, "{requests:?}");
    let coordinator_system = &coordinator_requests[0].system;
    assert!(coordinator_system.contains("<name>Coord Skill</name>"));
    assert!(coordinator_system.contains(&format!(
        "<location>{}</location>",
        skill_location("coord-dir")
    )));
    assert!(!coordinator_system.contains("Child Skill"));
    assert!(!coordinator_system.contains("child-dir"));
    let child_system = &child_requests[0].system;
    assert!(child_system.contains("<name>Child Skill</name>"));
    assert!(child_system.contains(&format!(
        "<location>{}</location>",
        skill_location("child-dir")
    )));
    assert!(!child_system.contains("Coord Skill"));
    assert!(!child_system.contains("coord-dir"));
    assert!(coordinator_system.starts_with("SYS_COORD"));
    assert!(child_system.starts_with("SYS_CHILD"));
}
