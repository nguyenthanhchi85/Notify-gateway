//! Ingest: validate an inbound request, apply the client policy, and persist
//! one notification row per recipient. Used by REST, Kafka and RabbitMQ.

#[cfg(feature = "kafka")]
pub mod kafka;
#[cfg(feature = "rabbitmq")]
pub mod rabbitmq;

use crate::crypto::sha256_hex;
use crate::models::{Channel, ClientApp, IncomingMessage};
use crate::state::AppState;
use chrono::Utc;
use serde::Serialize;
use uuid::Uuid;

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

pub async fn ingest(state: &AppState, mut msg: IncomingMessage, ctx: &IngestContext) -> Result<IngestResult, IngestError> {
    // ---- basic validation --------------------------------------------------
    let channel: Channel = msg.channel.parse().map_err(IngestError::Invalid)?;
    msg.recipients = msg
        .recipients
        .iter()
        .map(|r| r.trim().to_string())
        .filter(|r| !r.is_empty())
        .collect();
    msg.recipients.dedup();
    if msg.recipients.is_empty() {
        return Err(IngestError::Invalid("at least one recipient is required".into()));
    }
    if let Some(r) = msg.recipients.iter().find(|r| r.len() > 320) {
        return Err(IngestError::Invalid(format!("recipient too long: {}…", &r[..32])));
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

    // ---- client policy: channel / content (checked first) ------------------
    if let Some(c) = &ctx.client {
        if !c.enabled {
            return Err(IngestError::Forbidden(format!("client '{}' is disabled", c.code)));
        }
        if !allowed(&c.allowed_channels, channel.as_str()) {
            return Err(IngestError::Forbidden(format!("client '{}' may not use channel {channel}", c.code)));
        }
        match &msg.template {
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
        if msg.recipients.len() > c.max_recipients.max(1) as usize {
            return Err(IngestError::Invalid(format!("too many recipients (max {})", c.max_recipients)));
        }
    }

    // ---- resolve account ---------------------------------------------------
    let account_code: String = match &msg.account {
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
                Some(_) => code.clone(),
            }
        }
        None => sqlx::query_scalar(
            "SELECT code FROM channel_accounts WHERE channel = $1 AND is_default AND enabled",
        )
        .bind(channel.as_str())
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| IngestError::Invalid(format!("no default {channel} account configured")))?,
    };

    // ---- template ----------------------------------------------------------
    if let Some(t) = &msg.template {
        let enabled: Option<bool> =
            sqlx::query_scalar("SELECT enabled FROM templates WHERE code = $1 AND channel = $2")
                .bind(t)
                .bind(channel.as_str())
                .fetch_optional(&state.db)
                .await?;
        match enabled {
            None => return Err(IngestError::Invalid(format!("template '{t}' not found for channel {channel}"))),
            Some(false) => return Err(IngestError::Invalid(format!("template '{t}' is disabled"))),
            Some(true) => {}
        }
    }

    // ---- client policy: account / rate limit -------------------------------
    if let Some(c) = &ctx.client {
        if !allowed(&c.allowed_accounts, &account_code) {
            return Err(IngestError::Forbidden(format!("client '{}' may not use account '{account_code}'", c.code)));
        }
        if !state.client_limiter.try_acquire(&c.code, c.rate_limit_per_min, msg.recipients.len() as u32) {
            return Err(IngestError::RateLimited);
        }
    }

    // ---- persist -----------------------------------------------------------
    let client_code = ctx.client.as_ref().map(|c| c.code.clone());
    let request_id = msg.request_id.clone().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| Uuid::new_v4().to_string());
    let next_at = msg.send_at.filter(|t| *t > Utc::now()).unwrap_or_else(Utc::now);
    let (subject, body) = if msg.template.is_some() { (None, None) } else { (msg.subject.clone(), msg.body.clone()) };

    let mut tx = state.db.begin().await?;
    let mut accepted = Vec::new();
    let mut duplicates = Vec::new();
    for recipient in &msg.recipients {
        let key = sha256_hex(&format!(
            "{}|{}|{}|{}",
            client_code.as_deref().unwrap_or("-"),
            request_id,
            channel,
            recipient
        ));
        let id: Option<Uuid> = sqlx::query_scalar(
            r#"INSERT INTO notifications
                 (id, request_id, idempotency_key, client_code, source, source_ip, channel, account_code,
                  template_code, recipient, subject, body, format, data, metadata, priority, status,
                  max_attempts, send_at, next_attempt_at)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,'pending',$17,$18,$19)
               ON CONFLICT (idempotency_key) DO NOTHING
               RETURNING id"#,
        )
        .bind(Uuid::new_v4())
        .bind(&request_id)
        .bind(key)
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
        .bind(max_attempts)
        .bind(msg.send_at)
        .bind(next_at)
        .fetch_optional(&mut *tx)
        .await?;
        match id {
            Some(id) => accepted.push(Accepted { recipient: recipient.clone(), id }),
            None => duplicates.push(recipient.clone()),
        }
    }
    tx.commit().await?;
    if !accepted.is_empty() {
        state.wake.notify_one();
    }
    Ok(IngestResult { request_id, accepted, duplicates })
}

pub async fn record_reject(state: &AppState, source: &str, client: Option<&str>, ip: Option<&str>, raw: &str, error: &str) {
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
