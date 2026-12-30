//! Cross-session discovery and sibling push messaging domain types, envelope
//! formatting, and loop/rate guards — backing the `list_sessions` and
//! `send_session_message` MCP tools.

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::RwLock;

pub use codeg_core::acp::feedback::MAX_FEEDBACK_CHARS;
pub use codeg_protocol::acp::session_messaging::*;

/// Maximum body length (in Unicode scalar values) for `SiblingDeliveryMode::Queue`.
pub const MAX_QUEUE_MESSAGE_CHARS: usize = 4000;
/// Maximum body length (in Unicode scalar values) for `SiblingDeliveryMode::Steer`.
/// Leaves headroom for the XML envelope within [`MAX_FEEDBACK_CHARS`] (`4096`).
pub const MAX_STEER_MESSAGE_CHARS: usize = 3500;
/// Maximum raw length (in Unicode scalar values) of the `title` attribute in a
/// sibling message envelope.
pub const MAX_ENVELOPE_TITLE_CHARS: usize = 80;
/// Maximum sibling-to-sibling forwarding depth before a send is refused.
pub const MAX_SIBLING_HOPS: u8 = 3;
/// Maximum queued sibling messages per live connection inbox.
pub const MAX_QUEUED_PER_CONN: usize = 8;
/// Maximum messages allowed from one sender key to one target session per window.
pub const RATE_LIMIT_MAX: usize = 6;
/// Sliding window for [`PairRateLimiter`].
pub const RATE_LIMIT_WINDOW: Duration = Duration::from_secs(60);

// Escaped per-attribute character caps chosen so that:
// fixed envelope overhead (<= 200 chars) + sum of max escaped attrs (392 chars) = 592 chars
// <= MAX_FEEDBACK_CHARS (4096) - MAX_STEER_MESSAGE_CHARS (3500) = 596 chars.
const MAX_ESCAPED_FROM_CHARS: usize = 80;
const MAX_ESCAPED_EXTERNAL_ID_CHARS: usize = 64;
const MAX_ESCAPED_TITLE_CHARS: usize = 200;
const MAX_ESCAPED_AGENT_CHARS: usize = 48;

/// Hot-swappable feature config read at MCP injection time.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionMessagingConfig {
    pub enabled: bool,
}

/// Shared, hot-swappable handle to [`SessionMessagingConfig`]. Mirrors
/// [`crate::acp::session_info::SessionInfoRuntimeConfig`].
#[derive(Clone, Default)]
pub struct SessionMessagingRuntimeConfig {
    inner: Arc<RwLock<SessionMessagingConfig>>,
}

impl SessionMessagingRuntimeConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn snapshot(&self) -> SessionMessagingConfig {
        self.inner.read().await.clone()
    }

    pub async fn set(&self, cfg: SessionMessagingConfig) {
        *self.inner.write().await = cfg;
    }

    /// Convenience read used at MCP injection time.
    pub async fn is_enabled(&self) -> bool {
        self.inner.read().await.enabled
    }
}

/// Metadata describing the sender of a sibling session message.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SenderIdentity {
    pub conversation_id: Option<i32>,
    pub external_id: Option<String>,
    pub title: Option<String>,
    pub agent_type: Option<String>,
    pub working_dir: Option<PathBuf>,
    pub label_override: Option<String>,
}

/// Validate and trim a sibling message body for the chosen delivery mode.
pub fn validate_message_body(message: &str, mode: SiblingDeliveryMode) -> Result<String, String> {
    let trimmed = message.trim();
    if trimmed.is_empty() {
        return Err("Message body must not be empty.".to_string());
    }
    let char_count = trimmed.chars().count();
    match mode {
        SiblingDeliveryMode::Steer if char_count > MAX_STEER_MESSAGE_CHARS => Err(format!(
            "Message body is {char_count} characters, exceeding the {MAX_STEER_MESSAGE_CHARS}-character limit for steer mode; shorten the message or use mode: \"queue\"."
        )),
        SiblingDeliveryMode::Queue if char_count > MAX_QUEUE_MESSAGE_CHARS => Err(format!(
            "Message body is {char_count} characters, exceeding the {MAX_QUEUE_MESSAGE_CHARS}-character limit for queue mode; shorten the message."
        )),
        _ => Ok(trimmed.to_string()),
    }
}

/// Escape an XML double-quoted attribute value while collapsing control characters
/// to single spaces, optionally truncating the raw input to `max_raw_chars`, and
/// bounding the escaped character count without splitting an XML entity.
fn escape_xml_attr(raw: &str, max_raw_chars: Option<usize>, max_escaped_chars: usize) -> String {
    let trimmed = raw.trim();
    let mut out = String::new();
    let mut escaped_chars = 0usize;
    let mut prev_was_control = false;

    for ch in trimmed.chars().take(max_raw_chars.unwrap_or(usize::MAX)) {
        if ch.is_control() {
            if prev_was_control {
                continue;
            }
            if escaped_chars + 1 > max_escaped_chars {
                break;
            }
            out.push(' ');
            escaped_chars += 1;
            prev_was_control = true;
            continue;
        }
        prev_was_control = false;

        let piece: Option<&str> = match ch {
            '&' => Some("&amp;"),
            '"' => Some("&quot;"),
            '<' => Some("&lt;"),
            '>' => Some("&gt;"),
            _ => None,
        };
        if let Some(entity) = piece {
            let entity_len = entity.len();
            if escaped_chars + entity_len > max_escaped_chars {
                break;
            }
            out.push_str(entity);
            escaped_chars += entity_len;
        } else {
            if escaped_chars + 1 > max_escaped_chars {
                break;
            }
            out.push(ch);
            escaped_chars += 1;
        }
    }

    out
}

/// Format the `<sibling-session-message ...>` XML envelope around `message`.
pub fn format_sibling_envelope(
    sender: &SenderIdentity,
    hop: u8,
    mode: SiblingDeliveryMode,
    expect_reply: bool,
    message: &str,
) -> String {
    let from_raw: Cow<'_, str> = sender
        .label_override
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(Cow::Borrowed)
        .or_else(|| {
            sender
                .conversation_id
                .map(|id| Cow::Owned(format!("codeg://session/{id}")))
        })
        .unwrap_or(Cow::Borrowed("unknown"));
    let from_escaped = {
        let escaped = escape_xml_attr(&from_raw, None, MAX_ESCAPED_FROM_CHARS);
        if escaped.is_empty() {
            "unknown".to_string()
        } else {
            escaped
        }
    };

    let mut out = String::new();
    let _ = write!(out, "<sibling-session-message from=\"{from_escaped}\"");

    if let Some(external_id) = sender
        .external_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let escaped = escape_xml_attr(external_id, None, MAX_ESCAPED_EXTERNAL_ID_CHARS);
        if !escaped.is_empty() {
            let _ = write!(out, " external_id=\"{escaped}\"");
        }
    }

    if let Some(title) = sender
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let escaped = escape_xml_attr(
            title,
            Some(MAX_ENVELOPE_TITLE_CHARS),
            MAX_ESCAPED_TITLE_CHARS,
        );
        if !escaped.is_empty() {
            let _ = write!(out, " title=\"{escaped}\"");
        }
    }

    if let Some(agent) = sender
        .agent_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let escaped = escape_xml_attr(agent, None, MAX_ESCAPED_AGENT_CHARS);
        if !escaped.is_empty() {
            let _ = write!(out, " agent=\"{escaped}\"");
        }
    }

    let mode_str = match mode {
        SiblingDeliveryMode::Queue => "queue",
        SiblingDeliveryMode::Steer => "steer",
    };
    let _ = write!(
        out,
        " hop=\"{hop}\" mode=\"{mode_str}\" expect_reply=\"{expect_reply}\">\n{message}"
    );
    if !expect_reply {
        out.push_str("\nNo reply needed unless you have concrete results to send back.");
    }
    out.push_str("\n</sibling-session-message>");
    out
}

/// Sliding-window rate limiter keyed by `(sender_key, target_conversation_id)`.
#[derive(Debug, Default)]
pub struct PairRateLimiter {
    inner: Mutex<HashMap<(String, i32), VecDeque<Instant>>>,
}

impl PairRateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a send from `sender_key` to `target_id` at `now`, returning
    /// `Err(retry_after_secs)` if the pair has already hit [`RATE_LIMIT_MAX`]
    /// within [`RATE_LIMIT_WINDOW`].
    pub fn check_and_record(
        &self,
        sender_key: &str,
        target_id: i32,
        now: Instant,
    ) -> Result<(), u64> {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, queue| {
            while let Some(&front) = queue.front() {
                if now.saturating_duration_since(front) >= RATE_LIMIT_WINDOW {
                    queue.pop_front();
                } else {
                    break;
                }
            }
            !queue.is_empty()
        });

        let queue = map.entry((sender_key.to_string(), target_id)).or_default();
        if queue.len() >= RATE_LIMIT_MAX {
            let oldest = *queue
                .front()
                .expect("queue is non-empty when len >= RATE_LIMIT_MAX");
            let elapsed = now.saturating_duration_since(oldest);
            let remaining = RATE_LIMIT_WINDOW.saturating_sub(elapsed);
            let retry_secs =
                (remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0)).max(1);
            return Err(retry_secs);
        }

        queue.push_back(now);
        Ok(())
    }
}

/// Listener-facing access to discover and message sibling sessions.
#[async_trait]
pub trait SessionMessagingAccess: Send + Sync {
    async fn list_sessions(
        &self,
        caller_conn_id: Option<&str>,
        caller_working_dir: Option<&Path>,
        scope: SessionListScope,
        limit: u32,
    ) -> SessionListResult;

    #[allow(clippy::too_many_arguments)]
    async fn send_message(
        &self,
        caller_conn_id: Option<&str>,
        sender_label: Option<&str>,
        session_id: Option<i32>,
        external_id: Option<&str>,
        message: String,
        mode: SiblingDeliveryMode,
        expect_reply: bool,
    ) -> SiblingMessageOutcome;
}

/// Default no-op implementation used when sibling messaging is unwired.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopSessionMessagingAccess;

#[async_trait]
impl SessionMessagingAccess for NoopSessionMessagingAccess {
    async fn list_sessions(
        &self,
        _caller_conn_id: Option<&str>,
        _caller_working_dir: Option<&Path>,
        _scope: SessionListScope,
        _limit: u32,
    ) -> SessionListResult {
        SessionListResult::default()
    }

    async fn send_message(
        &self,
        _caller_conn_id: Option<&str>,
        _sender_label: Option<&str>,
        session_id: Option<i32>,
        _external_id: Option<&str>,
        _message: String,
        _mode: SiblingDeliveryMode,
        _expect_reply: bool,
    ) -> SiblingMessageOutcome {
        SiblingMessageOutcome {
            delivered: false,
            status: SiblingMessageStatus::Refused,
            target_session_id: session_id,
            target_title: None,
            hop: 0,
            queue_position: None,
            detail: "Session messaging is unavailable.".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extract_attr<'a>(xml: &'a str, attr: &str) -> Option<&'a str> {
        let needle = format!("{attr}=\"");
        let start = xml.find(&needle)? + needle.len();
        let rest = &xml[start..];
        let end = rest.find('"')?;
        Some(&rest[..end])
    }

    #[test]
    fn envelope_escapes_xml_attributes_and_truncates_title_to_80_chars() {
        let long_title = format!("\"Auth\" <refactor> & cleanup\n{}", "a".repeat(200));
        let sender = SenderIdentity {
            conversation_id: Some(214),
            external_id: Some("ext-\"1\"<2>&3\t\n4".into()),
            title: Some(long_title),
            agent_type: Some("antigravity<\"&>".into()),
            working_dir: None,
            label_override: None,
        };

        let no_reply = format_sibling_envelope(
            &sender,
            1,
            SiblingDeliveryMode::Queue,
            false,
            "please check tests",
        );

        assert!(no_reply.starts_with("<sibling-session-message "));
        assert!(no_reply.ends_with("</sibling-session-message>"));
        assert_eq!(extract_attr(&no_reply, "from"), Some("codeg://session/214"));
        assert_eq!(extract_attr(&no_reply, "hop"), Some("1"));
        assert_eq!(extract_attr(&no_reply, "mode"), Some("queue"));
        assert_eq!(extract_attr(&no_reply, "expect_reply"), Some("false"));

        let ext_attr = extract_attr(&no_reply, "external_id").unwrap();
        assert!(!ext_attr.contains(['<', '>', '\t', '\n', '\r']));
        assert!(ext_attr.contains("&quot;"));
        assert!(ext_attr.contains("&lt;"));
        assert!(ext_attr.contains("&gt;"));
        assert!(ext_attr.contains("&amp;"));

        let title_attr = extract_attr(&no_reply, "title").unwrap();
        assert!(!title_attr.contains(['<', '>', '\n', '\r', '\t']));
        assert!(title_attr.contains("&quot;"));
        assert!(title_attr.contains("&lt;"));
        assert!(title_attr.contains("&gt;"));
        assert!(title_attr.contains("&amp;"));
        let unescaped_title = title_attr
            .replace("&quot;", "\"")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&amp;", "&");
        assert!(
            unescaped_title.chars().count() <= MAX_ENVELOPE_TITLE_CHARS,
            "unescaped title len {} > {}",
            unescaped_title.chars().count(),
            MAX_ENVELOPE_TITLE_CHARS
        );

        let agent_attr = extract_attr(&no_reply, "agent").unwrap();
        assert!(!agent_attr.contains(['<', '>', '\n', '\r', '\t']));
        assert!(agent_attr.contains("&lt;"));

        assert!(
            no_reply.contains("No reply needed unless you have concrete results to send back.")
        );

        let with_reply = format_sibling_envelope(
            &sender,
            2,
            SiblingDeliveryMode::Steer,
            true,
            "please reply",
        );
        assert_eq!(extract_attr(&with_reply, "expect_reply"), Some("true"));
        assert_eq!(extract_attr(&with_reply, "mode"), Some("steer"));
        assert!(!with_reply
            .contains("No reply needed unless you have concrete results to send back."));
    }

    #[test]
    fn envelope_falls_back_to_unknown_and_omits_absent_optional_attrs() {
        let sender = SenderIdentity::default();
        let envelope =
            format_sibling_envelope(&sender, 1, SiblingDeliveryMode::Queue, true, "ping");
        assert_eq!(extract_attr(&envelope, "from"), Some("unknown"));
        assert!(extract_attr(&envelope, "external_id").is_none());
        assert!(extract_attr(&envelope, "title").is_none());
        assert!(extract_attr(&envelope, "agent").is_none());

        let labeled = SenderIdentity {
            conversation_id: Some(9),
            label_override: Some("cli:worker-1".into()),
            ..Default::default()
        };
        let labeled_env =
            format_sibling_envelope(&labeled, 1, SiblingDeliveryMode::Queue, true, "ping");
        assert_eq!(extract_attr(&labeled_env, "from"), Some("cli:worker-1"));
    }

    #[test]
    fn steer_message_over_3500_chars_is_rejected_and_3500_fits_within_max_feedback_chars() {
        assert!(validate_message_body("", SiblingDeliveryMode::Queue).is_err());
        assert!(validate_message_body("   \n\t ", SiblingDeliveryMode::Steer).is_err());

        let steer_err =
            validate_message_body(&"x".repeat(3501), SiblingDeliveryMode::Steer).unwrap_err();
        assert!(
            steer_err.contains("queue") || steer_err.contains("3500"),
            "steer rejection should guide caller to shorten or use queue: {steer_err}"
        );

        assert_eq!(
            validate_message_body("  hello  ", SiblingDeliveryMode::Steer).unwrap(),
            "hello"
        );
        assert!(validate_message_body(&"x".repeat(3500), SiblingDeliveryMode::Steer).is_ok());
        assert!(validate_message_body(&"x".repeat(4000), SiblingDeliveryMode::Queue).is_ok());
        assert!(validate_message_body(&"x".repeat(4001), SiblingDeliveryMode::Queue).is_err());

        // Adversarial sender fields packed with 6x-expanding XML entities (`"` -> `&quot;`).
        let adversarial_sender = SenderIdentity {
            conversation_id: Some(i32::MAX),
            external_id: Some("\"".repeat(200)),
            title: Some("\"".repeat(80)),
            agent_type: Some("&<>".repeat(50)),
            working_dir: None,
            label_override: Some("\"".repeat(200)),
        };

        let body_3500 = "x".repeat(MAX_STEER_MESSAGE_CHARS);
        let envelope = format_sibling_envelope(
            &adversarial_sender,
            u8::MAX,
            SiblingDeliveryMode::Steer,
            false,
            &body_3500,
        );
        assert!(
            envelope.chars().count() <= MAX_FEEDBACK_CHARS,
            "envelope length {} exceeded MAX_FEEDBACK_CHARS ({MAX_FEEDBACK_CHARS})",
            envelope.chars().count()
        );
        for attr in ["from", "external_id", "title", "agent"] {
            let val = extract_attr(&envelope, attr).unwrap();
            let stripped = val
                .replace("&quot;", "")
                .replace("&amp;", "")
                .replace("&lt;", "")
                .replace("&gt;", "");
            assert!(
                !stripped.contains('&'),
                "attribute `{attr}` has broken XML entity: {val}"
            );
        }
    }

    #[test]
    fn pair_rate_limiter_allows_6_per_60s_and_rejects_7th_with_retry_after() {
        let limiter = PairRateLimiter::new();
        let t0 = Instant::now();

        for i in 0..RATE_LIMIT_MAX {
            assert_eq!(
                limiter.check_and_record("conn-a", 42, t0 + Duration::from_secs(i as u64)),
                Ok(())
            );
        }

        // 7th within 60s for same (sender, target) is rejected with retry_secs > 0.
        let retry = limiter
            .check_and_record("conn-a", 42, t0 + Duration::from_secs(10))
            .unwrap_err();
        assert!(retry > 0 && retry <= 60, "unexpected retry_after: {retry}");

        // Different target or different sender is independent.
        assert_eq!(
            limiter.check_and_record("conn-a", 43, t0 + Duration::from_secs(10)),
            Ok(())
        );
        assert_eq!(
            limiter.check_and_record("conn-b", 42, t0 + Duration::from_secs(10)),
            Ok(())
        );

        // Subsecond remaining still yields retry_secs >= 1.
        let subsec_retry = limiter
            .check_and_record(
                "conn-a",
                42,
                t0 + Duration::from_secs(59) + Duration::from_millis(500),
            )
            .unwrap_err();
        assert_eq!(subsec_retry, 1);

        // Advancing 61s from t0 expires earlier entries and allows again.
        assert_eq!(
            limiter.check_and_record("conn-a", 42, t0 + Duration::from_secs(61)),
            Ok(())
        );
        assert!(limiter.inner.lock().unwrap().contains_key(&("conn-a".into(), 42)));

        // Advancing past t0 + 70s evicts stale ("conn-a", 43) and ("conn-b", 42) entries.
        assert_eq!(
            limiter.check_and_record("conn-a", 42, t0 + Duration::from_secs(70)),
            Ok(())
        );
        assert!(!limiter.inner.lock().unwrap().contains_key(&("conn-a".into(), 43)));
        assert!(!limiter.inner.lock().unwrap().contains_key(&("conn-b".into(), 42)));
    }

    #[tokio::test]
    async fn runtime_config_round_trips() {
        let cfg = SessionMessagingRuntimeConfig::new();
        assert!(!cfg.is_enabled().await);
        assert_eq!(cfg.snapshot().await, SessionMessagingConfig { enabled: false });

        cfg.set(SessionMessagingConfig { enabled: true }).await;
        assert!(cfg.is_enabled().await);
        assert_eq!(cfg.snapshot().await, SessionMessagingConfig { enabled: true });
    }
}
