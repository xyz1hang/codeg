//! Wire DTOs for cross-session discovery and sibling push messaging
//! (`list_sessions` and `send_session_message` MCP tools / broker arms).

use serde::{Deserialize, Serialize};

/// Most sessions `list_sessions` returns, whatever `limit` asks for.
pub const MAX_SESSION_LIST_LIMIT: u32 = 50;
/// How many it returns when `limit` is left out.
pub const DEFAULT_SESSION_LIST_LIMIT: u32 = 20;

/// Scope filter for `list_sessions`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionListScope {
    /// Only currently live (attached/connected) sibling sessions.
    #[default]
    Live,
    /// Recent regular sessions in the caller's workspace.
    Workspace,
    /// Recent regular sessions across workspaces.
    Recent,
}

/// Summary of a single `Regular` session returned by `list_sessions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSummaryItem {
    pub session_id: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_id: Option<String>,
    pub agent_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
    pub live: bool,
    pub busy: bool,
    pub is_self: bool,
    pub updated_at: String,
}

/// Response payload for `BrokerMessage::ListSessions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionListResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_session_id: Option<i32>,
    #[serde(default)]
    pub sessions: Vec<SessionSummaryItem>,
}

/// How `send_session_message` should deliver a message to a live target.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SiblingDeliveryMode {
    /// Queue onto the target session's inbox (or wake if dormant).
    #[default]
    Queue,
    /// Attempt to steer an in-flight turn immediately.
    Steer,
}

/// Delivery outcome status for `send_session_message`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SiblingMessageStatus {
    Woken,
    Queued,
    SteeredSent,
    SteeredDelivered,
    SteeredPending,
    Offline,
    Refused,
}

/// Response payload for `BrokerMessage::SendSessionMessage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SiblingMessageOutcome {
    pub delivered: bool,
    pub status: SiblingMessageStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_session_id: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_title: Option<String>,
    pub hop: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_position: Option<usize>,
    pub detail: String,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::acp::delegation::transport::{
        BrokerListSessionsRequest, BrokerMessage, BrokerSendSessionMessageRequest,
    };

    #[test]
    fn broker_session_messaging_messages_round_trip() {
        let list_wire = json!({
            "kind": "list_sessions",
            "token": "tok-1"
        });
        let parsed_list: BrokerMessage = serde_json::from_value(list_wire.clone()).unwrap();
        match &parsed_list {
            BrokerMessage::ListSessions(req) => {
                assert_eq!(req.token, "tok-1");
                assert_eq!(req.scope, SessionListScope::Live);
                assert_eq!(req.limit, None);
            }
            other => panic!("expected ListSessions, got {other:?}"),
        }
        assert_eq!(
            serde_json::to_value(&parsed_list).unwrap(),
            json!({
                "kind": "list_sessions",
                "token": "tok-1",
                "scope": "live"
            })
        );

        let list_recent = BrokerMessage::ListSessions(BrokerListSessionsRequest {
            token: "tok-2".into(),
            scope: SessionListScope::Recent,
            limit: Some(15),
        });
        let list_recent_json = serde_json::to_value(&list_recent).unwrap();
        assert_eq!(
            list_recent_json,
            json!({
                "kind": "list_sessions",
                "token": "tok-2",
                "scope": "recent",
                "limit": 15
            })
        );

        let send_wire = json!({
            "kind": "send_session_message",
            "token": "tok-1",
            "session_id": 42,
            "message": "ping sibling"
        });
        let parsed_send: BrokerMessage = serde_json::from_value(send_wire).unwrap();
        match &parsed_send {
            BrokerMessage::SendSessionMessage(req) => {
                assert_eq!(req.token, "tok-1");
                assert_eq!(req.session_id, Some(42));
                assert_eq!(req.external_id, None);
                assert_eq!(req.message, "ping sibling");
                assert_eq!(req.mode, SiblingDeliveryMode::Queue);
                assert!(!req.expect_reply);
            }
            other => panic!("expected SendSessionMessage, got {other:?}"),
        }
        assert_eq!(
            serde_json::to_value(&parsed_send).unwrap(),
            json!({
                "kind": "send_session_message",
                "token": "tok-1",
                "session_id": 42,
                "message": "ping sibling",
                "mode": "queue",
                "expect_reply": false
            })
        );

        let steer_send = BrokerMessage::SendSessionMessage(BrokerSendSessionMessageRequest {
            token: "tok-3".into(),
            session_id: None,
            external_id: Some("ext-99".into()),
            message: "steer now".into(),
            mode: SiblingDeliveryMode::Steer,
            expect_reply: true,
        });
        let steer_json = serde_json::to_value(&steer_send).unwrap();
        assert_eq!(
            steer_json,
            json!({
                "kind": "send_session_message",
                "token": "tok-3",
                "external_id": "ext-99",
                "message": "steer now",
                "mode": "steer",
                "expect_reply": true
            })
        );
        let round_tripped: BrokerMessage = serde_json::from_value(steer_json).unwrap();
        match round_tripped {
            BrokerMessage::SendSessionMessage(req) => {
                assert_eq!(req.external_id.as_deref(), Some("ext-99"));
                assert_eq!(req.mode, SiblingDeliveryMode::Steer);
                assert!(req.expect_reply);
            }
            other => panic!("expected SendSessionMessage, got {other:?}"),
        }
    }

    #[test]
    fn session_messaging_dtos_serialize_expected_shapes() {
        let list_result = SessionListResult {
            caller_session_id: Some(7),
            sessions: vec![SessionSummaryItem {
                session_id: 12,
                external_id: Some("ext-12".into()),
                agent_type: "claude_code".into(),
                title: Some("Auth refactor".into()),
                workspace_path: Some("/tmp/repo".into()),
                git_branch: Some("main".into()),
                live: true,
                busy: false,
                is_self: false,
                updated_at: "2026-12-29T19:00:00Z".into(),
            }],
        };
        let list_json = serde_json::to_value(&list_result).unwrap();
        assert_eq!(
            list_json,
            json!({
                "caller_session_id": 7,
                "sessions": [{
                    "session_id": 12,
                    "external_id": "ext-12",
                    "agent_type": "claude_code",
                    "title": "Auth refactor",
                    "workspace_path": "/tmp/repo",
                    "git_branch": "main",
                    "live": true,
                    "busy": false,
                    "is_self": false,
                    "updated_at": "2026-12-29T19:00:00Z"
                }]
            })
        );
        assert_eq!(
            serde_json::from_value::<SessionListResult>(list_json).unwrap(),
            list_result
        );

        for (status, expected) in [
            (SiblingMessageStatus::Woken, "woken"),
            (SiblingMessageStatus::Queued, "queued"),
            (SiblingMessageStatus::SteeredSent, "steered_sent"),
            (SiblingMessageStatus::SteeredDelivered, "steered_delivered"),
            (SiblingMessageStatus::SteeredPending, "steered_pending"),
            (SiblingMessageStatus::Offline, "offline"),
            (SiblingMessageStatus::Refused, "refused"),
        ] {
            let outcome = SiblingMessageOutcome {
                delivered: matches!(
                    status,
                    SiblingMessageStatus::Woken
                        | SiblingMessageStatus::Queued
                        | SiblingMessageStatus::SteeredSent
                        | SiblingMessageStatus::SteeredDelivered
                ),
                status,
                target_session_id: Some(12),
                target_title: None,
                hop: 1,
                queue_position: Some(0),
                detail: "ok".into(),
            };
            let v = serde_json::to_value(&outcome).unwrap();
            assert_eq!(v["status"], expected);
            assert!(v.get("target_title").is_none());
            assert_eq!(
                serde_json::from_value::<SiblingMessageOutcome>(v).unwrap(),
                outcome
            );
        }
    }
}
