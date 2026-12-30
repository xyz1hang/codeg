//! `/api/cli_*`: the routes `codeg-cli` talks to.
//!
//! Mounted twice, on the same handlers: under the main `/api` router (main
//! token; how CI reaches a remote `codeg-server`), and on the loopback-only
//! listener a runtime opens for the CLIs of its own machine (per-launch CLI
//! token; see `listener.rs`).

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Extension};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};

use crate::acp::session_messaging::{SessionListResult, SiblingMessageOutcome};

use super::service::{CliError, CliRunService, MAX_PROMPT_BYTES};
use super::wire::{
    self, AgentEntry, AssistantEntry, CancelRequest, EventsRequest, EventsResponse, FindRequest,
    FindResponse, GetRequest, GetResponse, HelloRequest, HelloResponse, ReserveResponse,
    StartRequest, StartResponse,
};

/// Room for the JSON around a prompt at its size limit.
const START_BODY_LIMIT: usize = MAX_PROMPT_BYTES + 256 * 1024;

/// What `cli_hello` signs with: the token clients of these routes hold, and,
/// on the loopback listener, its own port.
#[derive(Clone)]
pub struct HelloKey {
    pub token: String,
    pub port: Option<u16>,
}

impl IntoResponse for CliError {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::BAD_REQUEST);
        (status, Json(self.body)).into_response()
    }
}

/// The routes that need a token, wired to `service`.
pub fn routes(service: Arc<CliRunService>) -> Router {
    Router::new()
        .route("/cli_run_reserve", post(reserve))
        .route(
            "/cli_run_start",
            post(start).layer(DefaultBodyLimit::max(START_BODY_LIMIT)),
        )
        .route("/cli_run_events", post(events))
        .route("/cli_run_cancel", post(cancel))
        .route("/cli_run_get", post(get))
        .route("/cli_run_find", post(find))
        .route("/cli_automations", post(automations))
        .route("/cli_automation_run", post(automation_run))
        .route("/cli_automation_run_get", post(automation_run_get))
        .route("/cli_agent_install", post(agent_install))
        .route("/cli_agent_install_get", post(agent_install_get))
        .route("/cli_agents", post(agents))
        .route("/cli_assistants", post(assistants))
        .route("/cli_sessions", post(sessions))
        .route("/cli_session_message", post(session_message))
        .layer(Extension(service))
}

/// `cli_hello`, which must answer WITHOUT a token.
pub fn public_routes(service: Arc<CliRunService>, key: HelloKey) -> Router {
    Router::new()
        .route("/cli_hello", post(hello))
        .layer(Extension(key))
        .layer(Extension(service))
}

async fn hello(
    Extension(service): Extension<Arc<CliRunService>>,
    Extension(key): Extension<HelloKey>,
    Json(req): Json<HelloRequest>,
) -> Result<Json<HelloResponse>, CliError> {
    if req.api_version != wire::API_VERSION {
        return Err(CliError::incompatible(
            "api_version",
            format!(
                "this codeg speaks CLI API {}, the CLI speaks {}; use a codeg-cli from the same \
                 release as this codeg ({})",
                wire::API_VERSION,
                req.api_version,
                env!("CARGO_PKG_VERSION")
            ),
        ));
    }
    if req.nonce.len() < 32 || req.nonce.len() > 256 {
        return Err(CliError::usage(
            "bad_nonce",
            "the nonce must be 32–256 characters",
        ));
    }
    Ok(Json(HelloResponse {
        proof: super::hello::proof(&key.token, &req.nonce, key.port),
        runtime: service.runtime(),
        build: wire::BuildKind::current(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        api_version: wire::API_VERSION,
        capabilities: service.capabilities(),
    }))
}

async fn reserve(
    Extension(service): Extension<Arc<CliRunService>>,
) -> Result<Json<ReserveResponse>, CliError> {
    service.reserve().map(Json)
}

async fn start(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<StartRequest>,
) -> Result<Json<StartResponse>, CliError> {
    service.start(req).await.map(Json)
}

async fn events(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<EventsRequest>,
) -> Result<Json<EventsResponse>, CliError> {
    service.events(&req).await.map(Json)
}

async fn cancel(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<CancelRequest>,
) -> Result<Json<serde_json::Value>, CliError> {
    service.cancel(&req.run_id, req.reason).await?;
    Ok(Json(serde_json::json!({})))
}

async fn get(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<GetRequest>,
) -> Result<Json<GetResponse>, CliError> {
    service.get(&req).await.map(Json)
}

async fn find(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<FindRequest>,
) -> Result<Json<FindResponse>, CliError> {
    service.find(&req).await.map(Json)
}

async fn automations(
    Extension(service): Extension<Arc<CliRunService>>,
) -> Result<Json<Vec<wire::AutomationEntry>>, CliError> {
    service.automations().await.map(Json)
}

async fn automation_run(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<wire::AutomationRunRequest>,
) -> Result<Json<wire::AutomationRunState>, CliError> {
    service.automation_run(&req).await.map(Json)
}

async fn automation_run_get(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<wire::AutomationRunGetRequest>,
) -> Result<Json<wire::AutomationRunState>, CliError> {
    service.automation_run_get(&req).await.map(Json)
}

async fn agent_install(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<wire::AgentInstallRequest>,
) -> Result<Json<wire::AgentInstallState>, CliError> {
    service.agent_install(&req).map(Json)
}

async fn agent_install_get(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<wire::AgentInstallGetRequest>,
) -> Result<Json<wire::AgentInstallState>, CliError> {
    service.agent_install_get(&req).await.map(Json)
}

async fn agents(
    Extension(service): Extension<Arc<CliRunService>>,
) -> Result<Json<Vec<AgentEntry>>, CliError> {
    service.agents().await.map(Json)
}

async fn assistants(
    Extension(service): Extension<Arc<CliRunService>>,
) -> Result<Json<Vec<AssistantEntry>>, CliError> {
    service.assistants().await.map(Json)
}

async fn sessions(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<wire::SessionsRequest>,
) -> Result<Json<SessionListResult>, CliError> {
    service.sessions(&req).await.map(Json)
}

async fn session_message(
    Extension(service): Extension<Arc<CliRunService>>,
    Json(req): Json<wire::SessionMessageRequest>,
) -> Result<Json<SiblingMessageOutcome>, CliError> {
    service.session_message(req).await.map(Json)
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    use axum_test::TestServer;
    use serde_json::{json, Value};

    use super::*;
    use crate::acp::manager::ConnectionManager;
    use crate::acp::session_messaging::{
        SessionListScope, SessionMessagingAccess, SessionSummaryItem, SiblingDeliveryMode,
        SiblingMessageStatus,
    };
    use crate::acp::{EventBusMetrics, InternalEventBus};
    use crate::db::test_helpers::fresh_in_memory_db;
    use crate::web::event_bridge::EventEmitter;

    /// What reached the messaging service, one line per call.
    #[derive(Default)]
    struct Recorder(Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl SessionMessagingAccess for Recorder {
        async fn list_sessions(
            &self,
            caller_conn_id: Option<&str>,
            caller_working_dir: Option<&Path>,
            scope: SessionListScope,
            limit: u32,
        ) -> SessionListResult {
            self.0.lock().unwrap().push(format!(
                "{caller_conn_id:?} {caller_working_dir:?} {scope:?} {limit}"
            ));
            SessionListResult {
                caller_session_id: None,
                sessions: vec![SessionSummaryItem {
                    session_id: 214,
                    external_id: None,
                    agent_type: "codex".into(),
                    title: None,
                    workspace_path: None,
                    git_branch: None,
                    live: true,
                    busy: false,
                    is_self: false,
                    updated_at: "2026-01-01T00:00:00+00:00".into(),
                }],
            }
        }

        async fn send_message(
            &self,
            caller_conn_id: Option<&str>,
            sender_label: Option<&str>,
            session_id: Option<i32>,
            external_id: Option<&str>,
            message: String,
            mode: SiblingDeliveryMode,
            expect_reply: bool,
        ) -> SiblingMessageOutcome {
            self.0.lock().unwrap().push(format!(
                "{caller_conn_id:?} {sender_label:?} {session_id:?} {external_id:?} {message} \
                 {mode:?} {expect_reply}"
            ));
            SiblingMessageOutcome {
                delivered: true,
                status: SiblingMessageStatus::Queued,
                target_session_id: session_id,
                target_title: None,
                hop: 1,
                queue_position: Some(1),
                detail: "queued".into(),
            }
        }
    }

    async fn server(messaging: Option<Arc<Recorder>>) -> (TestServer, Arc<CliRunService>) {
        let service = CliRunService::new(
            &fresh_in_memory_db().await,
            &ConnectionManager::new(),
            EventEmitter::Noop,
            Arc::new(InternalEventBus::new(Arc::new(EventBusMetrics::default()))),
            PathBuf::new(),
            wire::RuntimeKind::Server,
        );
        if let Some(messaging) = messaging {
            service.set_session_messaging(messaging);
        }
        (
            TestServer::new(routes(service.clone())).expect("server"),
            service,
        )
    }

    #[tokio::test]
    async fn cli_sessions_lists_through_the_messaging_service() {
        let recorder = Arc::new(Recorder::default());
        let (server, _) = server(Some(recorder.clone())).await;
        let listed = server.post("/cli_sessions").json(&json!({})).await;
        assert_eq!(listed.status_code(), 200);
        assert_eq!(listed.json::<SessionListResult>().sessions[0].session_id, 214);
        server
            .post("/cli_sessions")
            .json(&json!({ "scope": "workspace", "limit": 5, "workingDir": "/repo" }))
            .await;
        assert_eq!(
            *recorder.0.lock().unwrap(),
            [
                "None None Live 20".to_string(),
                "None Some(\"/repo\") Workspace 5".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn cli_session_message_is_from_codeg_cli() {
        let recorder = Arc::new(Recorder::default());
        let (server, _) = server(Some(recorder.clone())).await;
        let sent = server
            .post("/cli_session_message")
            .json(&json!({ "sessionId": 214, "message": "done" }))
            .await;
        assert_eq!(sent.status_code(), 200);
        let outcome: SiblingMessageOutcome = sent.json();
        assert_eq!(outcome.status, SiblingMessageStatus::Queued);
        assert_eq!(outcome.hop, 1);
        server
            .post("/cli_session_message")
            .json(&json!({
                "externalId": "ext-1", "message": "urgent", "mode": "steer", "expectReply": true
            }))
            .await;
        assert_eq!(
            *recorder.0.lock().unwrap(),
            [
                "None Some(\"codeg-cli\") Some(214) None done Queue false".to_string(),
                "None Some(\"codeg-cli\") None Some(\"ext-1\") urgent Steer true".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn without_a_messaging_service_the_routes_and_the_capability_say_so() {
        let has = |service: &CliRunService| {
            service
                .capabilities()
                .iter()
                .any(|c| c == wire::capability::SESSION_MESSAGING)
        };
        let (_, wired) = server(Some(Arc::default())).await;
        assert!(has(&wired));
        let (server, bare) = server(None).await;
        assert!(!has(&bare));
        let refused = server.post("/cli_sessions").json(&json!({})).await;
        assert_eq!(refused.status_code(), 409);
        assert_eq!(
            refused.json::<Value>()["error"]["code"],
            "runtime_incompatible"
        );
    }
}
