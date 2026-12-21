//! Ingest: validate an inbound request, apply the client policy, and persist
//! one notification row per recipient. Used by REST, Kafka and RabbitMQ.

#[cfg(feature = "kafka")]
pub mod kafka;
#[cfg(feature = "rabbitmq")]
pub mod rabbitmq;

use crate::crypto::sha256_hex;
use crate::models::{AttachmentRef, Channel, ClientApp, FallbackStep, IncomingMessage};
use crate::state::AppState;
use base64::Engine;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

/// Max attachments per request and default max total size (when no client limit applies)
const MAX_ATTACHMENTS: usize = 10;
const DEFAULT_MAX_ATTACHMENT_BYTES: usize = 10 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct IngestContext {
    pub source: String,
    pub source_ip: Option<String>,
    pub client: Option<ClientApp>,
}

#[derive(Debug, Serialize)]
pub struct Accepted {
    pub recipient: String,
    pub id: Uuid,
}

#[derive(Debug, Serialize)]
pub struct IngestResult {
    pub request_id: String,
    pub accepted: Vec<Accepted>,
    /// Recipients already submitted with the same request_id (idempotent replay)
    pub duplicates: Vec<String>,
    /// Recipients on the blacklist / opted out (recorded with status `suppressed`, not sent)
    pub suppressed: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Forbidden(String),
    #[error("rate limit exceeded")]
    RateLimited,
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<sqlx::Error> for IngestError {
    fn from(e: sqlx::Error) -> Self {
        IngestError::Internal(e.into())
    }
}

fn allowed(list: &[String], value: &str) -> bool {
    list.is_empty() || list.iter().any(|v| v == value || v == "*")
}

/// Canonical form used for blacklist matching: lower-case emails, phone numbers as 84xxxxxxxxx.
pub fn normalize_recipient(r: &str) -> String {
    let t = r.trim();
    if t.contains('@') && !t.starts_with('@') {
        return t.to_lowercase();
    }
    let phone_like = t.len() >= 8 && t.chars().all(|c| c.is_ascii_digit() || matches!(c, '+' | ' ' | '-' | '.' | '(' | ')'));
    if phone_like {
        return crate::channels::normalize_vn_phone(t);
    }
    t.to_string()
}

/// Returns the reason if the recipient is suppressed (blacklisted / opted out) for this channel.
pub async fn suppression_reason<'e, E>(db: E, channel: &str, recipient: &str) -> sqlx::Result<Option<String>>
where
    E: sqlx::PgExecutor<'e>,
{
    sqlx::query_scalar(
        "SELECT COALESCE(reason, 'blacklisted') FROM suppressions
         WHERE recipient = $1 AND (channel IS NULL OR channel = $2) AND (expires_at IS NULL OR expires_at > now())
         LIMIT 1",
    )
    .bind(normalize_recipient(recipient))
    .bind(channel)
    .fetch_optional(db)
    .await
}

/// A channel/account/template combination after policy checks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedStep {
    pub channel: String,
    pub account: String,
    pub template: Option<String>,
    pub category: String,
    #[serde(default)]
    pub to: Option<String>,
    #[serde(default)]
    pub subject: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub data: Option<Value>,
}

/// Validate channel / account / template against the client policy and the DB.
async fn resolve_step(
    state: &AppState,
    client: Option<&ClientApp>,
    channel: Channel,
    account: Option<&str>,
    template: Option<&str>,
    raw_category: Option<&str>,
) -> Result<(String, String), IngestError> {
    if let Some(c) = client {
        if !allowed(&c.allowed_channels, channel.as_str()) {
            return Err(IngestError::Forbidden(format!("client '{}' may not use channel {channel}", c.code)));
        }
        match template {
            Some(t) if !allowed(&c.allowed_templates, t) => {
                return Err(IngestError::Forbidden(format!("client '{}' may not use template '{t}'", c.code)));
            }
            None if !c.allow_raw_content => {
                return Err(IngestError::Forbidden(format!(
                    "client '{}' must send with a template (raw content is not allowed)",
                    c.code
                )));
            }
            _ => {}
        }
    }

    let account_code: String = match account {
        Some(code) => {
            let row: Option<(String, bool)> =
                sqlx::query_as("SELECT channel, enabled FROM channel_accounts WHERE code = $1")
                    .bind(code)
                    .fetch_optional(&state.db)
                    .await?;
            match row {
                None => return Err(IngestError::Invalid(format!("account '{code}' not found"))),
                Some((ch, _)) if ch != channel.as_str() => {
                    return Err(IngestError::Invalid(format!("account '{code}' is not a {channel} account")));
                }
                Some((_, false)) => return Err(IngestError::Invalid(format!("account '{code}' is disabled"))),
                Some(_) => code.to_string(),
            }
        }
        None => sqlx::query_scalar("SELECT code FROM channel_accounts WHERE channel = $1 AND is_default AND enabled")
            .bind(channel.as_str())
            .fetch_optional(&state.db)
            .await?
            .ok_or_else(|| IngestError::Invalid(format!("no default {channel} account configured")))?,
    };
    if let Some(c) = client
        && !allowed(&c.allowed_accounts, &account_code) {
            return Err(IngestError::Forbidden(format!("client '{}' may not use account '{account_code}'", c.code)));
        }

    let category = match template {
        Some(t) => {
            let row: Option<(bool, String, String)> = sqlx::query_as(
                "SELECT enabled, approval_status, category FROM templates WHERE code = $1 AND channel = $2",
            )
            .bind(t)
            .bind(channel.as_str())
            .fetch_optional(&state.db)
            .await?;
            match row {
                None => return Err(IngestError::Invalid(format!("template '{t}' not found for channel {channel}"))),
                Some((false, _, _)) => return Err(IngestError::Invalid(format!("template '{t}' is disabled"))),
                Some((_, st, _)) if st != "approved" => {
                    return Err(IngestError::Invalid(format!("template '{t}' is waiting for approval")));
                }
                Some((_, _, cat)) => cat,
            }
        }
        None => match raw_category.unwrap_or("transactional") {
            c @ ("transactional" | "marketing") => c.to_string(),
            other => return Err(IngestError::Invalid(format!("invalid category '{other}'"))),
        },
    };
    Ok((account_code, category))
}

fn guess_content_type(name: &str) -> &'static str {
    let ext = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "txt" | "log" => "text/plain",
        "csv" => "text/csv",
        "html" | "htm" => "text/html",
        "json" => "application/json",
        "xml" => "application/xml",
        "zip" => "application/zip",
        "doc" => "application/msword",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xls" => "application/vnd.ms-excel",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        _ => "application/octet-stream",
    }
}

async fn store_attachments(
    state: &AppState,
    client: Option<&ClientApp>,
    channel: Channel,
    items: &[crate::models::AttachmentIn],
) -> Result<Vec<AttachmentRef>, IngestError> {
    if items.is_empty() {
        return Ok(vec![]);
    }
    if let Some(c) = client
        && !c.allow_attachments {
            return Err(IngestError::Forbidden(format!("client '{}' may not send attachments", c.code)));
        }
    if !matches!(channel, Channel::Email | Channel::Telegram | Channel::Sms) {
        // SMS only through the generic HTTP API provider (checked again when sending)
        return Err(IngestError::Invalid(format!("attachments are not supported on channel {channel}")));
    }
    if items.len() > MAX_ATTACHMENTS {
        return Err(IngestError::Invalid(format!("too many attachments (max {MAX_ATTACHMENTS})")));
    }
    let limit = client.map(|c| c.max_attachment_bytes.max(0) as usize).unwrap_or(DEFAULT_MAX_ATTACHMENT_BYTES);
    let mut total = 0usize;
    let mut out = Vec::new();
    for a in items {
        let name: String = a
            .name
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or("file")
            .chars()
            .filter(|c| !c.is_control())
            .take(200)
            .collect();
        if name.is_empty() {
            return Err(IngestError::Invalid("attachment name is required".into()));
        }
        let b64: String = a.content_base64.chars().filter(|c| !c.is_whitespace()).collect();
        let data = base64::engine::general_purpose::STANDARD
            .decode(b64.as_bytes())
            .map_err(|e| IngestError::Invalid(format!("attachment '{name}': invalid base64: {e}")))?;
        total += data.len();
        if total > limit {
            return Err(IngestError::Invalid(format!("attachments too large (max {limit} bytes in total)")));
        }
        let sha = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&data));
        sqlx::query(
            "INSERT INTO attachments (sha256, content, size_bytes) VALUES ($1, $2, $3)
             ON CONFLICT (sha256) DO UPDATE SET last_used_at = now()",
        )
        .bind(&sha)
        .bind(&data)
        .bind(data.len() as i32)
        .execute(&state.db)
        .await?;
        let content_type = a.content_type.clone().filter(|c| !c.is_empty()).unwrap_or_else(|| guess_content_type(&name).into());
        out.push(AttachmentRef { name, content_type, sha256: sha, size: data.len() as i64 });
    }
    Ok(out)
}

pub async fn ingest(state: &AppState, mut msg: IncomingMessage, ctx: &IngestContext) -> Result<IngestResult, IngestError> {
    // ---- basic validation --------------------------------------------------
    let channel: Channel = msg.channel.parse().map_err(IngestError::Invalid)?;
    msg.recipients = msg.recipients.iter().map(|r| r.trim().to_string()).filter(|r| !r.is_empty()).collect();
    msg.recipients.sort();
    msg.recipients.dedup();
    if msg.recipients.is_empty() {
        return Err(IngestError::Invalid("at least one recipient is required".into()));
    }
    if msg.recipients.iter().any(|r| r.len() > 320) {
        return Err(IngestError::Invalid("recipient too long".into()));
    }
    if msg.template.is_none() && msg.body.as_deref().map(str::trim).unwrap_or("").is_empty() {
        return Err(IngestError::Invalid("either 'template' or 'body' is required".into()));
    }
    if !msg.data.is_object() {
        return Err(IngestError::Invalid("'data' must be a JSON object".into()));
    }
    let format = msg.format.clone().unwrap_or_else(|| "text".into());
    if !["text", "html", "markdown"].contains(&format.as_str()) {
        return Err(IngestError::Invalid("format must be text|html|markdown".into()));
    }
    let priority = msg.priority.unwrap_or(5).clamp(1, 9);
    let max_attempts = msg.max_attempts.unwrap_or(state.cfg.default_max_attempts).clamp(1, 50);
    let client = ctx.client.as_ref();

    if let Some(c) = client {
        if !c.enabled {
            return Err(IngestError::Forbidden(format!("client '{}' is disabled", c.code)));
        }
        if msg.recipients.len() > c.max_recipients.max(1) as usize {
            return Err(IngestError::Invalid(format!("too many recipients (max {})", c.max_recipients)));
        }
    }

    // ---- main step + fallback chain (all checked against the policy) -------
    let (account_code, category) =
        resolve_step(state, client, channel, msg.account.as_deref(), msg.template.as_deref(), msg.category.as_deref()).await?;

    if msg.fallback.len() > 3 {
        return Err(IngestError::Invalid("at most 3 fallback steps".into()));
    }
    let mut fallback = Vec::new();
    for (i, f) in msg.fallback.iter().enumerate() {
        let FallbackStep { channel: fch, account, template, to, subject, body, data } = f.clone();
        let fch: Channel = fch.parse().map_err(|e| IngestError::Invalid(format!("fallback[{i}]: {e}")))?;
        if template.is_none() && body.as_deref().map(str::trim).unwrap_or("").is_empty() {
            return Err(IngestError::Invalid(format!("fallback[{i}]: either 'template' or 'body' is required")));
        }
        if to.is_some() && msg.recipients.len() > 1 {
            return Err(IngestError::Invalid(format!("fallback[{i}]: 'to' is only allowed with a single recipient")));
        }
        if data.as_ref().is_some_and(|d| !d.is_object()) {
            return Err(IngestError::Invalid(format!("fallback[{i}]: 'data' must be an object")));
        }
        let (acc, cat) = resolve_step(state, client, fch, account.as_deref(), template.as_deref(), msg.category.as_deref())
            .await
            .map_err(|e| match e {
                IngestError::Invalid(m) => IngestError::Invalid(format!("fallback[{i}]: {m}")),
                IngestError::Forbidden(m) => IngestError::Forbidden(format!("fallback[{i}]: {m}")),
                other => other,
            })?;
        fallback.push(ResolvedStep { channel: fch.as_str().into(), account: acc, template, category: cat, to, subject, body, data });
    }
    let fallback_json = serde_json::to_value(&fallback).unwrap_or(json!([]));

    if let Some(c) = client
        && !state.client_limiter.try_acquire(&c.code, c.rate_limit_per_min, msg.recipients.len() as u32) {
            return Err(IngestError::RateLimited);
        }

    let attachments = store_attachments(state, client, channel, &msg.attachments).await?;
    let attachments_json = serde_json::to_value(&attachments).unwrap_or(json!([]));

    // ---- persist -----------------------------------------------------------
    let client_code = client.map(|c| c.code.clone());
    let request_id = msg.request_id.clone().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| Uuid::new_v4().to_string());
    let next_at = msg.send_at.filter(|t| *t > Utc::now()).unwrap_or_else(Utc::now);
    let (subject, body) = if msg.template.is_some() { (None, None) } else { (msg.subject.clone(), msg.body.clone()) };

    let mut tx = state.db.begin().await?;
    let mut accepted = Vec::new();
    let mut duplicates = Vec::new();
    let mut suppressed = Vec::new();
    for recipient in &msg.recipients {
        let key = sha256_hex(&format!("{}|{}|{}|{}", client_code.as_deref().unwrap_or("-"), request_id, channel, recipient));
        let id = Uuid::new_v4();
        let inserted: Option<Uuid> = sqlx::query_scalar(
            "INSERT INTO notification_keys (idempotency_key, notification_id) VALUES ($1, $2)
             ON CONFLICT (idempotency_key) DO NOTHING RETURNING notification_id",
        )
        .bind(&key)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if inserted.is_none() {
            duplicates.push(recipient.clone());
            continue;
        }
        let suppress = suppression_reason(&mut *tx, channel.as_str(), recipient).await?;
        let status = if suppress.is_some() { "suppressed" } else { "pending" };
        let last_error = suppress.as_ref().map(|r| format!("recipient suppressed: {r}"));
        sqlx::query(
            r#"INSERT INTO notifications
                 (id, request_id, idempotency_key, client_code, source, source_ip, channel, account_code,
                  template_code, recipient, subject, body, format, data, metadata, priority, status,
                  max_attempts, send_at, next_attempt_at, category, attachments, fallback, last_error)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24)"#,
        )
        .bind(id)
        .bind(&request_id)
        .bind(&key)
        .bind(&client_code)
        .bind(&ctx.source)
        .bind(&ctx.source_ip)
        .bind(channel.as_str())
        .bind(&account_code)
        .bind(&msg.template)
        .bind(recipient)
        .bind(&subject)
        .bind(&body)
        .bind(&format)
        .bind(&msg.data)
        .bind(&msg.metadata)
        .bind(priority)
        .bind(status)
        .bind(max_attempts)
        .bind(msg.send_at)
        .bind(next_at)
        .bind(&category)
        .bind(&attachments_json)
        .bind(&fallback_json)
        .bind(&last_error)
        .execute(&mut *tx)
        .await?;
        if suppress.is_some() {
            crate::events::emit(
                &mut tx,
                state,
                &crate::events::EventInfo {
                    id,
                    request_id: request_id.clone(),
                    client_code: client_code.clone(),
                    channel: channel.as_str().into(),
                    recipient: recipient.clone(),
                    account_code: Some(account_code.clone()),
                    template_code: msg.template.clone(),
                    attempts: 0,
                    error: last_error.clone(),
                    provider_message_id: None,
                    metadata: msg.metadata.clone(),
                    parent_id: None,
                },
                "suppressed",
            )
            .await?;
            suppressed.push(recipient.clone());
        }
        // Suppressed recipients are accepted too (recorded, queryable) but never sent.
        accepted.push(Accepted { recipient: recipient.clone(), id });
    }
    tx.commit().await?;
    crate::metrics::METRICS.ingested(&ctx.source, channel.as_str(), accepted.len() as u64);
    if !accepted.is_empty() {
        state.wake.notify_one();
    }
    Ok(IngestResult { request_id, accepted, duplicates, suppressed })
}

pub async fn record_reject(state: &AppState, source: &str, client: Option<&str>, ip: Option<&str>, raw: &str, error: &str) {
    crate::metrics::METRICS.rejected(source);
    let raw = crate::channels::truncate(raw, 16_000);
    if let Err(e) = sqlx::query(
        "INSERT INTO inbound_rejects (source, client_code, source_ip, raw, error) VALUES ($1,$2,$3,$4,$5)",
    )
    .bind(source)
    .bind(client)
    .bind(ip)
    .bind(raw)
    .bind(error)
    .execute(&state.db)
    .await
    {
        tracing::error!(error = %e, "failed to record inbound reject");
    }
}

pub async fn find_client(state: &AppState, code: &str) -> Result<Option<ClientApp>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM clients WHERE code = $1")
        .bind(code)
        .fetch_optional(&state.db)
        .await
}

/// Handle one raw broker message. Returns Err only on transient failures
/// (e.g. database down) - the caller must then NOT ack so it is redelivered.
pub async fn ingest_broker_message(
    state: &AppState,
    source: &str,
    payload: &[u8],
    header_client: Option<String>,
) -> anyhow::Result<()> {
    let raw = String::from_utf8_lossy(payload).to_string();
    let msg: IncomingMessage = match serde_json::from_slice(payload) {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!(%source, error = %e, "invalid inbound message");
            record_reject(state, source, header_client.as_deref(), None, &raw, &format!("invalid JSON: {e}")).await;
            return Ok(());
        }
    };
    let client_code = msg.client.clone().or(header_client);
    let client = match &client_code {
        Some(code) => find_client(state, code).await?,
        None => None,
    };
    if state.cfg.broker_require_client && client.is_none() {
        let err = match &client_code {
            Some(c) => format!("unknown client '{c}'"),
            None => "missing 'client' (BROKER_REQUIRE_CLIENT=true)".to_string(),
        };
        record_reject(state, source, client_code.as_deref(), None, &raw, &err).await;
        return Ok(());
    }
    let ctx = IngestContext { source: source.to_string(), source_ip: None, client };
    match ingest(state, msg, &ctx).await {
        Ok(r) => {
            tracing::debug!(%source, request_id = %r.request_id, accepted = r.accepted.len(), "ingested");
            Ok(())
        }
        Err(IngestError::Internal(e)) => Err(e),
        // Back-pressure: the consumer retries the same message after a pause.
        Err(IngestError::RateLimited) => Err(anyhow::anyhow!("client rate limit exceeded")),
        Err(e) => {
            tracing::warn!(%source, error = %e, "inbound message rejected");
            record_reject(state, source, client_code.as_deref(), None, &raw, &e.to_string()).await;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize() {
        assert_eq!(normalize_recipient(" An@Example.VN "), "an@example.vn");
        assert_eq!(normalize_recipient("0912 345 678"), "84912345678");
        assert_eq!(normalize_recipient("+84912345678"), "84912345678");
        assert_eq!(normalize_recipient("@channel_name"), "@channel_name");
        assert_eq!(normalize_recipient("123"), "123");
    }

    #[test]
    fn content_type() {
        assert_eq!(guess_content_type("Bao-cao.PDF"), "application/pdf");
        assert_eq!(guess_content_type("x"), "application/octet-stream");
    }
}
