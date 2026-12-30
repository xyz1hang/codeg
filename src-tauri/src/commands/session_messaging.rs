//! `list_sessions` / `send_session_message` backing logic + settings persistence.
//!
//!   * [`DbSessionMessagingService`] — the production [`SessionMessagingAccess`]:
//!     decides which sessions may be seen and reached, who the sender is, and how
//!     far and how often a message may travel. Handing it over is
//!     [`ConnectionManager::deliver_sibling_message`]'s job.
//!   * The `session_messaging.enabled` settings knob (**default true**), persisted,
//!     applied and broadcast like the one in `crate::commands::session_info`. Read
//!     at MCP injection time, and again on every call, so switching it off also
//!     reaches the sessions already running.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};

use crate::acp::manager::ConnectionManager;
use crate::acp::session_messaging::{
    format_sibling_envelope, validate_message_body, PairRateLimiter, SenderIdentity,
    SessionListResult, SessionListScope, SessionMessagingAccess, SessionMessagingConfig,
    SessionMessagingRuntimeConfig, SessionSummaryItem, SiblingDeliveryMode, SiblingMessageOutcome,
    SiblingMessageStatus, MAX_SESSION_LIST_LIMIT, MAX_SIBLING_HOPS,
};
use crate::app_error::AppCommandError;
use crate::commands::session_info::agent_type_str;
use crate::db::entities::conversation::ConversationKind;
use crate::db::error::DbError;
use crate::db::service::{app_metadata_service, conversation_service, folder_service};
use crate::db::AppDatabase;
use crate::models::DbConversationSummary;
use crate::web::event_bridge::{
    emit_event, EventEmitter, SESSION_MESSAGING_SETTINGS_CHANGED_EVENT,
};

/// Production [`SessionMessagingAccess`]. One instance serves every caller, so
/// that the rate limit counts all of a sender's messages.
pub struct DbSessionMessagingService {
    db: Arc<AppDatabase>,
    manager: Arc<ConnectionManager>,
    config: SessionMessagingRuntimeConfig,
    limiter: PairRateLimiter,
}

/// Who is calling: the session its connection is on, as far as it is known.
#[derive(Default)]
struct Caller {
    conversation_id: Option<i32>,
    external_id: Option<String>,
    summary: Option<DbConversationSummary>,
}

impl DbSessionMessagingService {
    pub fn new(
        db: Arc<AppDatabase>,
        manager: Arc<ConnectionManager>,
        config: SessionMessagingRuntimeConfig,
    ) -> Self {
        Self {
            db,
            manager,
            config,
            limiter: PairRateLimiter::new(),
        }
    }

    async fn caller(&self, conn_id: Option<&str>) -> Caller {
        let Some(conn_id) = conn_id else {
            return Caller::default();
        };
        let Some(state) = self.manager.get_state(conn_id).await else {
            return Caller::default();
        };
        let (conversation_id, external_id) = {
            let s = state.read().await;
            (s.conversation_id, s.external_id.clone())
        };
        let summary = match conversation_id {
            Some(id) => conversation_service::get_by_id(&self.db.conn, id).await.ok(),
            None => None,
        };
        Caller {
            conversation_id,
            external_id,
            summary,
        }
    }

    /// The path of a folder that is still there.
    async fn folder_path(&self, folder_id: i32) -> Result<Option<String>, DbError> {
        Ok(folder_service::get_folder_by_id(&self.db.conn, folder_id)
            .await?
            .map(|folder| folder.path))
    }

    /// The conversation behind `id`, if it is one a sibling may see: a person's
    /// own session, neither deleted nor in a deleted folder, nor driven by an
    /// engine right now (`engine_owned`).
    async fn eligible(
        &self,
        id: i32,
        engine_owned: &HashSet<i32>,
    ) -> Result<Option<DbConversationSummary>, DbError> {
        if engine_owned.contains(&id) {
            return Ok(None);
        }
        // `get_by_id` answers a missing row with an error too.
        let Ok(row) = conversation_service::get_by_id(&self.db.conn, id).await else {
            return Ok(None);
        };
        if row.kind != ConversationKind::Regular || self.folder_path(row.folder_id).await?.is_none()
        {
            return Ok(None);
        }
        Ok(Some(row))
    }

    async fn list(
        &self,
        caller: &Caller,
        caller_working_dir: Option<&Path>,
        scope: SessionListScope,
        limit: u32,
    ) -> Result<Vec<SessionSummaryItem>, DbError> {
        let conn = &self.db.conn;
        let limit = limit.clamp(1, MAX_SESSION_LIST_LIMIT) as usize;
        let engine_owned = conversation_service::engine_owned_conversation_ids(conn).await?;
        // Live conversations, and whether each is busy.
        let mut live: HashMap<i32, bool> = HashMap::new();
        for snapshot in self.manager.live_connection_snapshots().await {
            if let Some(id) = snapshot.conversation_id {
                *live.entry(id).or_default() |= snapshot.busy;
            }
        }
        let folder_id = match scope {
            SessionListScope::Workspace => {
                let folder_id = match (&caller.summary, caller_working_dir) {
                    (Some(summary), _) => Some(summary.folder_id),
                    (None, Some(dir)) => {
                        folder_service::live_folder_id_by_path(conn, &dir.to_string_lossy()).await?
                    }
                    (None, None) => None,
                };
                if folder_id.is_none() {
                    return Ok(Vec::new());
                }
                folder_id
            }
            SessionListScope::Live | SessionListScope::Recent => None,
        };

        let mut rows: Vec<DbConversationSummary> = Vec::new();
        // The live ones first: a workspace's older live session must not be cut
        // off by newer ones nobody can reach.
        if scope != SessionListScope::Recent {
            for id in live.keys() {
                if let Some(row) = self.eligible(*id, &engine_owned).await? {
                    if folder_id.is_none_or(|folder| folder == row.folder_id) {
                        rows.push(row);
                    }
                }
            }
            rows.sort_by_key(|r| std::cmp::Reverse((r.updated_at, r.id)));
        }
        if scope != SessionListScope::Live {
            let fetch = (limit + engine_owned.len()) as u64;
            for row in conversation_service::list_regular_recent(conn, folder_id, fetch).await? {
                if !engine_owned.contains(&row.id) && !rows.iter().any(|r| r.id == row.id) {
                    rows.push(row);
                }
            }
        }
        rows.truncate(limit);

        let mut paths: HashMap<i32, Option<String>> = HashMap::new();
        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let workspace_path = match paths.get(&row.folder_id) {
                Some(path) => path.clone(),
                None => {
                    let path = self.folder_path(row.folder_id).await?;
                    paths.insert(row.folder_id, path.clone());
                    path
                }
            };
            items.push(SessionSummaryItem {
                session_id: row.id,
                agent_type: agent_type_str(row.agent_type),
                title: row.title.filter(|t| !t.trim().is_empty()),
                external_id: row.external_id,
                workspace_path,
                git_branch: row.git_branch,
                live: live.contains_key(&row.id),
                busy: live.get(&row.id).copied().unwrap_or(false),
                is_self: caller.conversation_id == Some(row.id),
                updated_at: row.updated_at.to_rfc3339(),
            });
        }
        Ok(items)
    }

    /// The session a message is for, or why there is none to send to.
    async fn target(
        &self,
        session_id: Option<i32>,
        external_id: Option<&str>,
    ) -> Result<DbConversationSummary, String> {
        let conn = &self.db.conn;
        let unavailable = |e: DbError| {
            tracing::warn!("[session-messaging] target lookup failed: {e}");
            "The session could not be looked up; try again.".to_string()
        };
        let engine_owned = conversation_service::engine_owned_conversation_ids(conn)
            .await
            .map_err(unavailable)?;
        match (session_id, external_id) {
            (Some(id), None) => self
                .eligible(id, &engine_owned)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| {
                    format!("Session {id} does not exist or does not take messages.")
                }),
            (None, Some(external_id)) => {
                let mut rows = conversation_service::list_regular_by_external_id(conn, external_id)
                    .await
                    .map_err(unavailable)?;
                rows.retain(|row| !engine_owned.contains(&row.id));
                if rows.len() > 1 {
                    // Different agents' sessions can share the id: only the live
                    // one can be meant, if there is just one.
                    let ids: Vec<String> = rows.iter().map(|r| r.id.to_string()).collect();
                    let live: HashSet<i32> = self
                        .manager
                        .live_connection_snapshots()
                        .await
                        .into_iter()
                        .filter_map(|s| s.conversation_id)
                        .collect();
                    rows.retain(|row| live.contains(&row.id));
                    if rows.len() != 1 {
                        return Err(format!(
                            "Several sessions share external_id {external_id} (session_id {}); \
                             pass the integer session_id instead.",
                            ids.join(", ")
                        ));
                    }
                }
                rows.pop().ok_or_else(|| {
                    format!("No session with external_id {external_id} takes messages.")
                })
            }
            _ => Err("Pass exactly one of session_id and external_id.".to_string()),
        }
    }
}

fn refused(
    target_session_id: Option<i32>,
    target_title: Option<String>,
    hop: u8,
    detail: impl Into<String>,
) -> SiblingMessageOutcome {
    SiblingMessageOutcome {
        delivered: false,
        status: SiblingMessageStatus::Refused,
        target_session_id,
        target_title,
        hop,
        queue_position: None,
        detail: detail.into(),
    }
}

#[async_trait]
impl SessionMessagingAccess for DbSessionMessagingService {
    async fn list_sessions(
        &self,
        caller_conn_id: Option<&str>,
        caller_working_dir: Option<&Path>,
        scope: SessionListScope,
        limit: u32,
    ) -> SessionListResult {
        if !self.config.is_enabled().await {
            return SessionListResult::default();
        }
        let caller = self.caller(caller_conn_id).await;
        let sessions = self
            .list(&caller, caller_working_dir, scope, limit)
            .await
            .unwrap_or_else(|e| {
                tracing::warn!("[session-messaging] listing sessions failed: {e}");
                Vec::new()
            });
        SessionListResult {
            caller_session_id: caller.conversation_id,
            sessions,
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
        if !self.config.is_enabled().await {
            return refused(session_id, None, 0, "Session messaging is switched off in codeg.");
        }
        let body = match validate_message_body(&message, mode) {
            Ok(body) => body,
            Err(detail) => return refused(session_id, None, 0, detail),
        };
        let target = match self.target(session_id, external_id).await {
            Ok(target) => target,
            Err(detail) => return refused(session_id, None, 0, detail),
        };
        let caller = self.caller(caller_conn_id).await;
        if caller.conversation_id == Some(target.id) {
            return refused(
                Some(target.id),
                target.title,
                0,
                "That is this session itself.",
            );
        }

        // One further than the message this turn is answering, if it is one.
        let hop = match caller_conn_id {
            Some(conn_id) => self.manager.active_turn_sibling_hop(conn_id).await,
            None => 0,
        }
        .saturating_add(1);
        if hop > MAX_SIBLING_HOPS {
            return refused(
                Some(target.id),
                target.title,
                hop,
                format!(
                    "Sibling message hop limit ({MAX_SIBLING_HOPS}) reached; \
                     tell the user instead of passing it on."
                ),
            );
        }
        let sender_key = match (caller.conversation_id, caller_conn_id) {
            (Some(id), _) => format!("session:{id}"),
            (None, Some(conn_id)) => format!("connection:{conn_id}"),
            (None, None) => format!("label:{}", sender_label.unwrap_or_default()),
        };
        if let Err(retry_after) =
            self.limiter
                .check_and_record(&sender_key, target.id, Instant::now())
        {
            return refused(
                Some(target.id),
                target.title,
                hop,
                format!("Too many messages to this session; retry in {retry_after} seconds."),
            );
        }

        let (title, agent_type) = match caller.summary {
            Some(summary) => (summary.title, Some(agent_type_str(summary.agent_type))),
            None => (None, None),
        };
        let sender = SenderIdentity {
            conversation_id: caller.conversation_id,
            external_id: caller.external_id,
            title,
            agent_type,
            working_dir: None,
            label_override: sender_label.map(str::to_string),
        };
        let envelope = format_sibling_envelope(&sender, hop, mode, expect_reply, &body);
        self.manager
            .deliver_sibling_message(target.id, target.title, hop, envelope, mode)
            .await
    }
}

// ===========================================================================
// Settings persistence — `session_messaging.enabled` (default ON). Mirrors
// `crate::commands::session_info`.
// ===========================================================================

pub const KEY_SESSION_MESSAGING_ENABLED: &str = "session_messaging.enabled";

/// On by default (`enabled: true`): only a person's own interactive sessions get
/// the tools, and only such sessions can be reached.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionMessagingSettings {
    pub enabled: bool,
}

impl Default for SessionMessagingSettings {
    fn default() -> Self {
        Self { enabled: true }
    }
}

impl SessionMessagingSettings {
    fn into_runtime_config(self) -> SessionMessagingConfig {
        SessionMessagingConfig {
            enabled: self.enabled,
        }
    }
}

/// Read the persisted key from `app_metadata`, falling back to the default
/// (enabled) for a missing or malformed value. Never errors hard.
pub async fn load_session_messaging_settings(
    conn: &DatabaseConnection,
) -> SessionMessagingSettings {
    let mut settings = SessionMessagingSettings::default();
    if let Ok(Some(raw)) =
        app_metadata_service::get_value(conn, KEY_SESSION_MESSAGING_ENABLED).await
    {
        if let Ok(v) = raw.parse::<bool>() {
            settings.enabled = v;
        }
    }
    settings
}

/// Pull settings from the DB and push them onto the shared runtime handle.
/// Idempotent — safe on startup or after any save.
pub async fn apply_persisted_session_messaging_config(
    conn: &DatabaseConnection,
    config: &SessionMessagingRuntimeConfig,
) {
    let settings = load_session_messaging_settings(conn).await;
    config.set(settings.into_runtime_config()).await;
}

/// Persist + apply + broadcast. Shared by the Tauri command and the HTTP handler.
pub async fn set_session_messaging_settings_core(
    conn: &DatabaseConnection,
    config: &SessionMessagingRuntimeConfig,
    emitter: &EventEmitter,
    desired: SessionMessagingSettings,
) -> Result<SessionMessagingSettings, AppCommandError> {
    app_metadata_service::upsert_value(
        conn,
        KEY_SESSION_MESSAGING_ENABLED,
        &desired.enabled.to_string(),
    )
    .await
    .map_err(AppCommandError::from)?;
    config.set(desired.clone().into_runtime_config()).await;
    emit_event(emitter, SESSION_MESSAGING_SETTINGS_CHANGED_EVENT, &desired);
    Ok(desired)
}

// -------- Tauri commands -----------------------------------------------------

#[cfg_attr(feature = "tauri-runtime", tauri::command)]
pub async fn get_session_messaging_settings(
    #[cfg(feature = "tauri-runtime")] db: tauri::State<'_, crate::db::AppDatabase>,
) -> Result<SessionMessagingSettings, AppCommandError> {
    #[cfg(feature = "tauri-runtime")]
    {
        Ok(load_session_messaging_settings(&db.conn).await)
    }
    #[cfg(not(feature = "tauri-runtime"))]
    {
        Err(AppCommandError::configuration_invalid("tauri-only command"))
    }
}

#[cfg_attr(feature = "tauri-runtime", tauri::command)]
pub async fn set_session_messaging_settings(
    #[cfg(feature = "tauri-runtime")] app: tauri::AppHandle,
    #[cfg(feature = "tauri-runtime")] db: tauri::State<'_, crate::db::AppDatabase>,
    #[cfg(feature = "tauri-runtime")] config: tauri::State<'_, SessionMessagingRuntimeConfig>,
    settings: SessionMessagingSettings,
) -> Result<SessionMessagingSettings, AppCommandError> {
    #[cfg(feature = "tauri-runtime")]
    {
        let emitter = EventEmitter::from_app(&app);
        set_session_messaging_settings_core(&db.conn, &config, &emitter, settings).await
    }
    #[cfg(not(feature = "tauri-runtime"))]
    {
        let _ = settings;
        Err(AppCommandError::configuration_invalid("tauri-only command"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acp::connection::ConnectionCommand;
    use crate::acp::session_messaging::RATE_LIMIT_MAX;
    use crate::db::entities::{conversation, work_task};
    use crate::db::test_helpers::{fresh_in_memory_db, seed_conversation, seed_folder};
    use crate::models::agent::AgentType;
    use sea_orm::sea_query::Expr;
    use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set};
    use tokio::sync::mpsc::Receiver;

    struct Fixture {
        db: Arc<AppDatabase>,
        manager: Arc<ConnectionManager>,
        config: SessionMessagingRuntimeConfig,
        service: DbSessionMessagingService,
    }

    impl Fixture {
        async fn new() -> Self {
            let db = Arc::new(fresh_in_memory_db().await);
            let manager = Arc::new(ConnectionManager::new());
            let config = SessionMessagingRuntimeConfig::new();
            config.set(SessionMessagingConfig { enabled: true }).await;
            let service =
                DbSessionMessagingService::new(db.clone(), manager.clone(), config.clone());
            Self {
                db,
                manager,
                config,
                service,
            }
        }

        async fn session(&self, folder: i32) -> i32 {
            seed_conversation(&self.db, folder, AgentType::ClaudeCode).await
        }

        /// A live, idle connection `conn_id` on `conversation`. Keep the receiver:
        /// dropping it is the agent's process exiting.
        async fn connect(&self, conn_id: &str, conversation: i32) -> Receiver<ConnectionCommand> {
            let rx = self
                .manager
                .insert_test_connection_live(
                    conn_id,
                    AgentType::ClaudeCode,
                    None,
                    EventEmitter::Noop,
                )
                .await;
            let state = self.manager.get_state(conn_id).await.unwrap();
            state.write().await.conversation_id = Some(conversation);
            rx
        }

        async fn set_kind(&self, id: i32, kind: ConversationKind) {
            let row = conversation::Entity::find_by_id(id)
                .one(&self.db.conn)
                .await
                .unwrap()
                .unwrap();
            let mut row: conversation::ActiveModel = row.into();
            row.kind = Set(kind);
            row.update(&self.db.conn).await.unwrap();
        }

        async fn set_external_id(&self, id: i32, external_id: &str) {
            conversation::Entity::update_many()
                .col_expr(conversation::Column::ExternalId, Expr::value(external_id))
                .filter(conversation::Column::Id.eq(id))
                .exec(&self.db.conn)
                .await
                .unwrap();
        }

        async fn send(&self, from: &str, to: i32) -> SiblingMessageOutcome {
            self.service
                .send_message(
                    Some(from),
                    None,
                    Some(to),
                    None,
                    "ping".into(),
                    SiblingDeliveryMode::Queue,
                    false,
                )
                .await
        }

        async fn send_external(&self, from: &str, to: &str) -> SiblingMessageOutcome {
            self.service
                .send_message(
                    Some(from),
                    None,
                    None,
                    Some(to),
                    "ping".into(),
                    SiblingDeliveryMode::Queue,
                    false,
                )
                .await
        }

        async fn listed(&self, from: &str, scope: SessionListScope) -> SessionListResult {
            self.service.list_sessions(Some(from), None, scope, 20).await
        }

        /// A running board task on `conversation`.
        async fn run_task_on(&self, folder: i32, conversation: i32) {
            let now = chrono::Utc::now();
            work_task::ActiveModel {
                folder_id: Set(folder),
                title: Set("task".into()),
                config: Set("{}".into()),
                status: Set(work_task::WorkTaskStatus::Running),
                run_seq: Set(1),
                sort_order: Set(0),
                conversation_id: Set(Some(conversation)),
                created_at: Set(now),
                updated_at: Set(now),
                ..Default::default()
            }
            .insert(&self.db.conn)
            .await
            .unwrap();
        }
    }

    /// `codeg-cli notify`: no connection, a label of its own, the first hop —
    /// and all of its messages under one rate limit.
    #[tokio::test]
    async fn a_labelled_sender_without_a_connection_is_named_and_rate_limited() {
        let f = Fixture::new().await;
        let folder = seed_folder(&f.db, "/tmp/sm-label").await;
        let target = f.session(folder).await;
        let _target = f.connect("target", target).await;
        let send = || {
            f.service.send_message(
                None,
                Some("codeg-cli"),
                Some(target),
                None,
                "ping".into(),
                SiblingDeliveryMode::Queue,
                false,
            )
        };
        for _ in 0..RATE_LIMIT_MAX {
            let sent = send().await;
            assert!(sent.delivered, "{}", sent.detail);
            assert_eq!(sent.hop, 1);
        }
        let refused = send().await;
        assert_eq!(refused.status, SiblingMessageStatus::Refused);
        assert!(refused.detail.contains("Too many"), "{}", refused.detail);
    }

    #[tokio::test]
    async fn send_message_rejects_self_send_non_regular_kind_and_hop_limit_4() {
        let f = Fixture::new().await;
        let folder = seed_folder(&f.db, "/tmp/sm-reject").await;
        let me = f.session(folder).await;
        let target = f.session(folder).await;
        let _me = f.connect("me", me).await;
        let _target = f.connect("target", target).await;

        assert_eq!(f.send("me", me).await.status, SiblingMessageStatus::Refused);
        assert_eq!(
            f.send("me", 999_999).await.status,
            SiblingMessageStatus::Refused
        );
        for kind in [
            ConversationKind::Delegate,
            ConversationKind::Personal,
            ConversationKind::Chat,
        ] {
            f.set_kind(target, kind).await;
            let sent = f.send("me", target).await;
            assert_eq!(sent.status, SiblingMessageStatus::Refused);
            assert!(!sent.delivered);
        }
        f.set_kind(target, ConversationKind::Regular).await;

        let state = f.manager.get_state("me").await.unwrap();
        state.write().await.active_turn_sibling_hop = 3;
        let sent = f.send("me", target).await;
        assert_eq!(sent.status, SiblingMessageStatus::Refused);
        assert!(sent.detail.contains("hop limit"), "{}", sent.detail);

        state.write().await.active_turn_sibling_hop = 2;
        let sent = f.send("me", target).await;
        assert_eq!(sent.status, SiblingMessageStatus::Woken, "{}", sent.detail);
        assert_eq!(sent.hop, 3);
    }

    #[tokio::test]
    async fn send_message_refuses_an_engine_owned_target_and_a_switched_off_feature() {
        let f = Fixture::new().await;
        let folder = seed_folder(&f.db, "/tmp/sm-owned").await;
        let me = f.session(folder).await;
        let owned = f.session(folder).await;
        let free = f.session(folder).await;
        let _me = f.connect("me", me).await;
        let _owned = f.connect("owned", owned).await;
        let _free = f.connect("free", free).await;
        f.run_task_on(folder, owned).await;
        assert_eq!(
            f.send("me", owned).await.status,
            SiblingMessageStatus::Refused
        );

        f.config.set(SessionMessagingConfig { enabled: false }).await;
        assert_eq!(
            f.send("me", free).await.status,
            SiblingMessageStatus::Refused
        );
        assert_eq!(
            f.listed("me", SessionListScope::Live).await,
            SessionListResult::default()
        );
    }

    #[tokio::test]
    async fn send_message_by_external_id_resolves_unique_live_fork_and_refuses_ambiguous_forks() {
        let f = Fixture::new().await;
        let folder = seed_folder(&f.db, "/tmp/sm-forks").await;
        let me = f.session(folder).await;
        let a = f.session(folder).await;
        // `(external_id, agent_type)` is unique, so only another agent's row can
        // share the id.
        let b = seed_conversation(&f.db, folder, AgentType::Codex).await;
        f.set_external_id(a, "shared").await;
        f.set_external_id(b, "shared").await;
        let _me = f.connect("me", me).await;

        let neither = f.send_external("me", "shared").await;
        assert_eq!(neither.status, SiblingMessageStatus::Refused);
        assert!(neither.detail.contains("session_id"), "{}", neither.detail);

        let _b = f.connect("b", b).await;
        let one = f.send_external("me", "shared").await;
        assert_eq!(one.status, SiblingMessageStatus::Woken, "{}", one.detail);
        assert_eq!(one.target_session_id, Some(b));

        let _a = f.connect("a", a).await;
        let both = f.send_external("me", "shared").await;
        assert_eq!(both.status, SiblingMessageStatus::Refused);
        assert!(both.detail.contains("session_id"), "{}", both.detail);

        assert_eq!(
            f.send_external("me", "nobody").await.status,
            SiblingMessageStatus::Refused
        );
    }

    #[tokio::test]
    async fn send_message_cross_workspace_live_wakes_target_and_cold_returns_offline() {
        let f = Fixture::new().await;
        let here = seed_folder(&f.db, "/tmp/sm-here").await;
        let there = seed_folder(&f.db, "/tmp/sm-there").await;
        let me = f.session(here).await;
        let target = f.session(there).await;
        let cold = f.session(there).await;
        let _me = f.connect("me", me).await;
        let mut target_rx = f.connect("target", target).await;

        let sent = f.send("me", target).await;
        assert!(sent.delivered, "{}", sent.detail);
        assert_eq!(sent.status, SiblingMessageStatus::Woken);
        assert_eq!(sent.hop, 1);
        assert!(matches!(
            target_rx.try_recv(),
            Ok(ConnectionCommand::Prompt { .. })
        ));

        let offline = f.send("me", cold).await;
        assert!(!offline.delivered);
        assert_eq!(offline.status, SiblingMessageStatus::Offline);
    }

    #[tokio::test]
    async fn send_message_is_rate_limited_per_target() {
        use crate::acp::session_messaging::RATE_LIMIT_MAX;
        let f = Fixture::new().await;
        let folder = seed_folder(&f.db, "/tmp/sm-rate").await;
        let me = f.session(folder).await;
        let cold = f.session(folder).await;
        let other = f.session(folder).await;
        let _me = f.connect("me", me).await;
        for _ in 0..RATE_LIMIT_MAX {
            assert_eq!(
                f.send("me", cold).await.status,
                SiblingMessageStatus::Offline
            );
        }
        let limited = f.send("me", cold).await;
        assert_eq!(limited.status, SiblingMessageStatus::Refused);
        assert!(limited.detail.contains("retry in"), "{}", limited.detail);
        assert_eq!(
            f.send("me", other).await.status,
            SiblingMessageStatus::Offline
        );
    }

    #[tokio::test]
    async fn list_sessions_filters_non_regular_and_marks_live_busy_and_is_self() {
        let f = Fixture::new().await;
        let here = seed_folder(&f.db, "/tmp/sm-list-here").await;
        let there = seed_folder(&f.db, "/tmp/sm-list-there").await;
        let me = f.session(here).await;
        let busy = f.session(there).await;
        let cold = f.session(here).await;
        let owned = f.session(here).await;
        let _me = f.connect("me", me).await;
        let _busy = f.connect("busy", busy).await;
        let _owned = f.connect("owned", owned).await;
        f.run_task_on(here, owned).await;
        let state = f.manager.get_state("busy").await.unwrap();
        state.write().await.turn_in_flight = true;
        let mut hidden = Vec::new();
        for (i, kind) in [
            ConversationKind::Personal,
            ConversationKind::Delegate,
            ConversationKind::Loop,
            ConversationKind::Ask,
            ConversationKind::Check,
        ]
        .into_iter()
        .enumerate()
        {
            let id = f.session(here).await;
            f.set_kind(id, kind).await;
            hidden.push(f.connect(&format!("hidden-{i}"), id).await);
        }

        let ids = |list: &SessionListResult| {
            let mut ids: Vec<i32> = list.sessions.iter().map(|s| s.session_id).collect();
            ids.sort_unstable();
            ids
        };
        let live = f.listed("me", SessionListScope::Live).await;
        assert_eq!(live.caller_session_id, Some(me));
        assert_eq!(ids(&live), vec![me, busy]);
        for s in &live.sessions {
            assert!(s.live);
            assert_eq!(s.is_self, s.session_id == me);
            assert_eq!(s.busy, s.session_id == busy);
            assert_eq!(s.agent_type, "claude_code");
        }

        let workspace = f.listed("me", SessionListScope::Workspace).await;
        assert_eq!(ids(&workspace), vec![me, cold]);
        assert_eq!(workspace.sessions[0].session_id, me, "live ones come first");
        assert!(!workspace.sessions[1].live);

        let recent = f.listed("me", SessionListScope::Recent).await;
        assert_eq!(ids(&recent), vec![me, busy, cold]);
        let capped = f
            .service
            .list_sessions(Some("me"), None, SessionListScope::Recent, 1)
            .await;
        assert_eq!(capped.sessions.len(), 1);
    }

    #[tokio::test]
    async fn settings_default_on_and_round_trip() {
        let db = fresh_in_memory_db().await;
        assert!(load_session_messaging_settings(&db.conn).await.enabled);
        let config = SessionMessagingRuntimeConfig::new();
        apply_persisted_session_messaging_config(&db.conn, &config).await;
        assert!(config.is_enabled().await);

        set_session_messaging_settings_core(
            &db.conn,
            &config,
            &EventEmitter::Noop,
            SessionMessagingSettings { enabled: false },
        )
        .await
        .unwrap();
        assert!(!load_session_messaging_settings(&db.conn).await.enabled);
        assert!(!config.is_enabled().await);
    }
}
