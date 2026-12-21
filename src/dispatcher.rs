//! Dispatcher: claims due notifications from PostgreSQL (FOR UPDATE SKIP LOCKED,
//! safe with many instances), renders templates, sends through the provider,
//! records each attempt and schedules retries with exponential backoff.

use crate::channels::{AccountCtx, Attachment, OutMessage, SendError, SendOk};
use crate::crypto::sha256_hex;
use crate::events::{self, EventInfo};
use crate::ingest::ResolvedStep;
use crate::metrics::METRICS;
use crate::models::{AttachmentRef, ChannelAccount, Notification, Template};
use crate::settings::QuietHours;
use crate::state::AppState;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::json;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;
use rand::Rng;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

pub async fn run(state: AppState, shutdown: CancellationToken) {
    let sem = Arc::new(Semaphore::new(state.cfg.worker_concurrency.max(1)));
    tracing::info!(concurrency = state.cfg.worker_concurrency, "dispatcher started");
    loop {
        if shutdown.is_cancelled() {
            break;
        }
        let free = sem.available_permits() as i64;
        let mut claimed = 0usize;
        if free > 0 {
            match claim(&state, free.min(state.cfg.worker_batch_size)).await {
                Ok(batch) => {
                    claimed = batch.len();
                    for n in batch {
                        let permit = sem.clone().acquire_owned().await.expect("semaphore closed");
                        let st = state.clone();
                        tokio::spawn(async move {
                            process(&st, n).await;
                            drop(permit);
                        });
                    }
                }
                Err(e) => tracing::error!(error = %e, "dispatcher: claim failed"),
            }
        }
        if claimed == 0 || free == 0 {
            tokio::select! {
                _ = state.wake.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(state.cfg.poll_interval_ms)) => {}
                _ = shutdown.cancelled() => break,
            }
        }
    }
    // Graceful shutdown: wait for in-flight sends.
    let _ = sem.acquire_many(state.cfg.worker_concurrency.max(1) as u32).await;
    tracing::info!("dispatcher stopped");
}

async fn claim(state: &AppState, limit: i64) -> sqlx::Result<Vec<Notification>> {
    sqlx::query_as(
        r#"UPDATE notifications n
           SET status = 'processing',
               attempts = n.attempts + 1,
               locked_until = now() + make_interval(secs => $2),
               updated_at = now()
           WHERE n.id IN (
               SELECT id FROM notifications
               WHERE status IN ('pending', 'retrying') AND next_attempt_at <= now()
               ORDER BY priority ASC, next_attempt_at ASC
               LIMIT $1
               FOR UPDATE SKIP LOCKED)
           RETURNING n.*"#,
    )
    .bind(limit)
    .bind(state.cfg.lock_timeout_secs as f64)
    .fetch_all(&state.db)
    .await
}

/// Exponential backoff with jitter: base * 2^(attempt-1), capped.
pub fn backoff_secs(attempt: i32, base: i64, max: i64) -> i64 {
    let exp = base.saturating_mul(1i64 << (attempt.clamp(1, 20) - 1));
    let capped = exp.min(max).max(1);
    let jitter = rand::thread_rng().gen_range(0..=capped / 5 + 1);
    (capped + jitter).min(max.max(1))
}

/// Account named on the notification (or the channel default).
pub async fn load_account(state: &AppState, n: &Notification) -> anyhow::Result<Option<ChannelAccount>> {
    let acc = if let Some(code) = &n.account_code {
        sqlx::query_as("SELECT * FROM channel_accounts WHERE code = $1").bind(code).fetch_optional(&state.db).await?
    } else if let Some(id) = n.account_id {
        sqlx::query_as("SELECT * FROM channel_accounts WHERE id = $1").bind(id).fetch_optional(&state.db).await?
    } else {
        sqlx::query_as("SELECT * FROM channel_accounts WHERE channel = $1 AND is_default")
            .bind(&n.channel)
            .fetch_optional(&state.db)
            .await?
    };
    Ok(acc)
}

/// Account failover: the base account followed by its `fallback_accounts`;
/// attempt N starts at candidate (N-1) mod len and takes the first enabled one.
async fn pick_account(state: &AppState, n: &Notification) -> Result<ChannelAccount, SendError> {
    let db = |e: anyhow::Error| SendError::retryable(format!("db: {e}"));
    let base = load_account(state, n)
        .await
        .map_err(db)?
        .ok_or_else(|| SendError::permanent("channel account not found"))?;
    if base.channel != n.channel {
        return Err(SendError::permanent("account channel mismatch"));
    }
    if base.fallback_accounts.is_empty() {
        if !base.enabled {
            // Admin may re-enable it: keep retrying.
            return Err(SendError::retryable(format!("account '{}' is disabled", base.code)));
        }
        return Ok(base);
    }
    let mut codes = vec![base.code.clone()];
    codes.extend(base.fallback_accounts.iter().filter(|c| **c != base.code).cloned());
    let len = codes.len();
    let start = (n.attempts.max(1) as usize - 1) % len;
    let rows: Vec<ChannelAccount> = sqlx::query_as("SELECT * FROM channel_accounts WHERE code = ANY($1)")
        .bind(&codes)
        .fetch_all(&state.db)
        .await
        .map_err(|e| db(e.into()))?;
    for i in 0..len {
        let code = &codes[(start + i) % len];
        if let Some(a) = rows.iter().find(|a| &a.code == code && a.enabled && a.channel == n.channel) {
            return Ok(a.clone());
        }
    }
    Err(SendError::retryable(format!("account '{}' and all its fallback accounts are disabled", base.code)))
}

pub fn webhook_url(state: &AppState, acc: &ChannelAccount) -> Option<String> {
    state
        .cfg
        .public_base_url
        .as_ref()
        .map(|b| format!("{}/webhooks/{}?token={}", b.trim_end_matches('/'), acc.code, acc.webhook_token))
}

pub fn account_ctx(state: &AppState, acc: &ChannelAccount) -> anyhow::Result<AccountCtx> {
    let secrets = match &acc.secrets_enc {
        Some(enc) => state.secrets.decrypt_json(enc)?,
        None => serde_json::json!({}),
    };
    Ok(AccountCtx {
        id: acc.id,
        code: acc.code.clone(),
        provider: acc.provider.clone(),
        config: acc.config.clone(),
        secrets,
        webhook_url: webhook_url(state, acc),
    })
}

pub async fn load_attachments(state: &AppState, refs: &serde_json::Value) -> Result<Vec<Attachment>, SendError> {
    let refs: Vec<AttachmentRef> = serde_json::from_value(refs.clone()).unwrap_or_default();
    let mut out = Vec::with_capacity(refs.len());
    for r in refs {
        let data: Option<Vec<u8>> = sqlx::query_scalar("SELECT content FROM attachments WHERE sha256 = $1")
            .bind(&r.sha256)
            .fetch_optional(&state.db)
            .await
            .map_err(|e| SendError::retryable(format!("db: {e}")))?;
        let data = data.ok_or_else(|| SendError::permanent(format!("attachment '{}' no longer exists", r.name)))?;
        out.push(Attachment { name: r.name, content_type: r.content_type, data });
    }
    Ok(out)
}

enum Outcome {
    Sent(SendOk),
    Failed(SendError),
    /// Recipient is on the blacklist (added after the request was accepted)
    Suppressed(String),
    /// Quiet hours: postpone without consuming an attempt
    Deferred(DateTime<Utc>),
}

/// Prepare: checks, template rendering (first attempt only), account selection.
async fn prepare(state: &AppState, n: &mut Notification) -> Result<Result<(ChannelAccount, OutMessage), Outcome>, SendError> {
    let db = |e: sqlx::Error| SendError::retryable(format!("db: {e}"));
    if let Some(reason) = crate::ingest::suppression_reason(&state.db, &n.channel, &n.recipient).await.map_err(db)? {
        return Ok(Err(Outcome::Suppressed(reason)));
    }
    let quiet: QuietHours = state.settings.get(&state.db, crate::settings::QUIET_HOURS).await;
    if quiet.applies(&n.channel, &n.category) {
        if let Some(until) = quiet.window_end(Utc::now()) {
            return Ok(Err(Outcome::Deferred(until)));
        }
    }

    let mut provider_template_id = None;
    if let Some(code) = &n.template_code {
        let tpl: Option<Template> = sqlx::query_as("SELECT * FROM templates WHERE code = $1 AND channel = $2")
            .bind(code)
            .bind(&n.channel)
            .fetch_optional(&state.db)
            .await
            .map_err(db)?;
        let tpl = tpl.ok_or_else(|| SendError::permanent(format!("template '{code}' not found")))?;
        if !tpl.enabled {
            return Err(SendError::permanent(format!("template '{code}' is disabled")));
        }
        if tpl.approval_status != "approved" {
            return Err(SendError::retryable(format!("template '{code}' is waiting for approval")));
        }
        provider_template_id = tpl.provider_template_id.clone();
        if n.body.is_none() {
            let r = crate::template::render(tpl.subject.as_deref(), &tpl.body, &tpl.format, &n.data)
                .map_err(|e| SendError::permanent(e.to_string()))?;
            // Persist the exact content that is sent (audit).
            sqlx::query("UPDATE notifications SET subject = $1, body = $2, format = $3 WHERE id = $4")
                .bind(&r.subject)
                .bind(&r.body)
                .bind(&tpl.format)
                .bind(n.id)
                .execute(&state.db)
                .await
                .map_err(db)?;
            n.subject = r.subject;
            n.body = Some(r.body);
            n.format = tpl.format.clone();
        }
    }

    let acc = pick_account(state, n).await?;
    let attachments = load_attachments(state, &n.attachments).await?;
    let msg = OutMessage {
        notification_id: n.id,
        recipient: n.recipient.clone(),
        subject: n.subject.clone(),
        body: n.body.clone().unwrap_or_default(),
        format: n.format.clone(),
        data: n.data.clone(),
        provider_template_id,
        attachments,
    };
    Ok(Ok((acc, msg)))
}

async fn send(state: &AppState, acc: &ChannelAccount, msg: &OutMessage) -> Result<SendOk, SendError> {
    let provider = state
        .registry
        .get(&acc.provider)
        .ok_or_else(|| SendError::permanent(format!("unknown provider '{}'", acc.provider)))?;
    if !msg.attachments.is_empty() && !provider.supports_attachments() {
        return Err(SendError::permanent(format!("provider '{}' does not support attachments", acc.provider)));
    }
    let ctx = account_ctx(state, acc).map_err(|e| SendError::permanent(format!("secrets: {e}")))?;
    state.account_limiter.wait(acc.id, acc.rate_limit_per_sec).await;
    provider.send(&state.deps, &ctx, msg).await
}

pub async fn process(state: &AppState, mut n: Notification) {
    let started = Instant::now();
    let mut account = None;
    let outcome = match prepare(state, &mut n).await {
        Ok(Ok((acc, msg))) => {
            let r = send(state, &acc, &msg).await;
            account = Some(acc);
            match r {
                Ok(ok) => Outcome::Sent(ok),
                Err(e) => Outcome::Failed(e),
            }
        }
        Ok(Err(o)) => o,
        Err(e) => Outcome::Failed(e),
    };
    let elapsed = started.elapsed();
    let duration_ms = elapsed.as_millis().min(i32::MAX as u128) as i32;
    if let Err(e) = finish(state, &n, account.as_ref(), outcome, duration_ms, elapsed.as_secs_f64()).await {
        // Row stays 'processing' and will be recovered after LOCK_TIMEOUT.
        tracing::error!(id = %n.id, error = %e, "failed to record result");
    }
}

async fn record_attempt(
    tx: &mut Transaction<'_, Postgres>,
    n: &Notification,
    account_id: Option<i64>,
    result: &Result<SendOk, SendError>,
    duration_ms: i32,
) -> sqlx::Result<()> {
    let (success, retryable, error, response) = match result {
        Ok(ok) => (true, false, None, ok.response.clone()),
        Err(e) => (false, e.retryable, Some(e.message.clone()), e.response.clone()),
    };
    sqlx::query(
        "INSERT INTO notification_attempts (notification_id, attempt_no, account_id, success, retryable, error, response, duration_ms)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
    )
    .bind(n.id)
    .bind(n.attempts)
    .bind(account_id)
    .bind(success)
    .bind(retryable)
    .bind(error)
    .bind(response)
    .bind(duration_ms)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn finish(
    state: &AppState,
    n: &Notification,
    acc: Option<&ChannelAccount>,
    outcome: Outcome,
    duration_ms: i32,
    seconds: f64,
) -> sqlx::Result<()> {
    let account_id = acc.map(|a| a.id);
    let account_code = acc.map(|a| a.code.clone()).or_else(|| n.account_code.clone());
    let provider = acc.map(|a| a.provider.as_str()).unwrap_or("-");
    let mut info = EventInfo::from(n);
    info.account_code = account_code.clone();
    let mut tx = state.db.begin().await?;
    match outcome {
        Outcome::Deferred(until) => {
            sqlx::query(
                "UPDATE notifications SET status = 'pending', attempts = GREATEST(attempts - 1, 0), next_attempt_at = $2,
                        locked_until = NULL, last_error = 'quiet hours', updated_at = now() WHERE id = $1",
            )
            .bind(n.id)
            .bind(until)
            .execute(&mut *tx)
            .await?;
            tracing::info!(id = %n.id, until = %until, "quiet hours, postponed");
        }
        Outcome::Suppressed(reason) => {
            let msg = format!("recipient suppressed: {reason}");
            sqlx::query(
                "UPDATE notifications SET status = 'suppressed', last_error = $2, locked_until = NULL, updated_at = now() WHERE id = $1",
            )
            .bind(n.id)
            .bind(&msg)
            .execute(&mut *tx)
            .await?;
            info.error = Some(msg);
            events::emit(&mut tx, state, &info, "suppressed").await?;
            METRICS.send(&n.channel, provider, "suppressed", seconds);
        }
        Outcome::Sent(ok) => {
            record_attempt(&mut tx, n, account_id, &Ok(ok.clone()), duration_ms).await?;
            sqlx::query(
                "UPDATE notifications SET status = 'sent', sent_at = now(), updated_at = now(), locked_until = NULL,
                        provider_message_id = $2, account_id = $3, last_error = NULL, delivery_status = 'sent' WHERE id = $1",
            )
            .bind(n.id)
            .bind(&ok.provider_message_id)
            .bind(account_id)
            .execute(&mut *tx)
            .await?;
            info.error = None;
            info.provider_message_id = ok.provider_message_id.clone();
            events::emit(&mut tx, state, &info, "sent").await?;
            METRICS.send(&n.channel, provider, "success", seconds);
            tracing::info!(id = %n.id, channel = %n.channel, account = ?account_code, ms = duration_ms, "sent");
        }
        Outcome::Failed(e) => {
            record_attempt(&mut tx, n, account_id, &Err(e.clone()), duration_ms).await?;
            let will_retry = e.retryable && n.attempts < n.max_attempts;
            if will_retry {
                let mut delay = backoff_secs(n.attempts, state.cfg.retry_base_secs, state.cfg.retry_max_secs);
                if let Some(ra) = e.retry_after {
                    delay = delay.max(ra as i64);
                }
                // Another account is available for the next attempt: do not wait long.
                if acc.is_some_and(|a| !a.fallback_accounts.is_empty()) {
                    delay = delay.min(state.cfg.retry_base_secs.max(1));
                }
                let next = Utc::now() + ChronoDuration::seconds(delay);
                sqlx::query(
                    "UPDATE notifications SET status = 'retrying', next_attempt_at = $2, last_error = $3,
                            account_id = COALESCE($4, account_id), locked_until = NULL, updated_at = now() WHERE id = $1",
                )
                .bind(n.id)
                .bind(next)
                .bind(&e.message)
                .bind(account_id)
                .execute(&mut *tx)
                .await?;
                METRICS.send(&n.channel, provider, "retry", seconds);
                tracing::warn!(id = %n.id, attempt = n.attempts, retry_in = delay, error = %e.message, "send failed, will retry");
            } else {
                sqlx::query(
                    "UPDATE notifications SET status = 'failed', last_error = $2, account_id = COALESCE($3, account_id),
                            locked_until = NULL, updated_at = now() WHERE id = $1",
                )
                .bind(n.id)
                .bind(&e.message)
                .bind(account_id)
                .execute(&mut *tx)
                .await?;
                info.error = Some(e.message.clone());
                let child = spawn_fallback(&mut tx, n).await?;
                let extra = match child {
                    Some((id, ref ch)) => json!({ "fallback": { "notification_id": id, "channel": ch } }),
                    None => json!({}),
                };
                events::emit_conn(&mut tx, state, &info, "failed", extra).await?;
                METRICS.send(&n.channel, provider, "failed", seconds);
                tracing::warn!(id = %n.id, attempt = n.attempts, error = %e.message, fallback = ?child, "send failed permanently");
            }
        }
    }
    tx.commit().await?;
    state.wake.notify_one();
    Ok(())
}

/// Channel fallback (e.g. ZNS -> SMS): create the next notification of the chain.
async fn spawn_fallback(tx: &mut Transaction<'_, Postgres>, n: &Notification) -> sqlx::Result<Option<(Uuid, String)>> {
    let mut chain: Vec<ResolvedStep> = serde_json::from_value(n.fallback.clone()).unwrap_or_default();
    if chain.is_empty() {
        return Ok(None);
    }
    let step = chain.remove(0);
    let recipient = step.to.clone().unwrap_or_else(|| n.recipient.clone());
    let key = sha256_hex(&format!("{}|fallback|{}|{}", n.idempotency_key, step.channel, recipient));
    let id = Uuid::new_v4();
    let inserted: Option<Uuid> = sqlx::query_scalar(
        "INSERT INTO notification_keys (idempotency_key, notification_id) VALUES ($1, $2)
         ON CONFLICT (idempotency_key) DO NOTHING RETURNING notification_id",
    )
    .bind(&key)
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?;
    if inserted.is_none() {
        return Ok(None);
    }
    let (subject, body, format) = if step.template.is_some() {
        (None, None, "text".to_string())
    } else {
        (step.subject.clone().or_else(|| n.subject.clone()), step.body.clone(), "text".to_string())
    };
    let attachments = if matches!(step.channel.as_str(), "email" | "telegram" | "sms") { n.attachments.clone() } else { json!([]) };
    sqlx::query(
        r#"INSERT INTO notifications
             (id, request_id, idempotency_key, client_code, source, source_ip, channel, account_code,
              template_code, recipient, subject, body, format, data, metadata, priority, status,
              max_attempts, next_attempt_at, category, attachments, fallback, parent_id)
           VALUES ($1,$2,$3,$4,'fallback',$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,'pending',$16,now(),$17,$18,$19,$20)"#,
    )
    .bind(id)
    .bind(&n.request_id)
    .bind(&key)
    .bind(&n.client_code)
    .bind(&n.source_ip)
    .bind(&step.channel)
    .bind(&step.account)
    .bind(&step.template)
    .bind(&recipient)
    .bind(subject)
    .bind(body)
    .bind(format)
    .bind(step.data.clone().unwrap_or_else(|| n.data.clone()))
    .bind(&n.metadata)
    .bind(n.priority)
    .bind(n.max_attempts)
    .bind(&step.category)
    .bind(attachments)
    .bind(serde_json::to_value(&chain).unwrap_or(json!([])))
    .bind(n.id)
    .execute(&mut **tx)
    .await?;
    METRICS.ingested("fallback", &step.channel, 1);
    Ok(Some((id, step.channel)))
}

/// Background maintenance: recover stuck jobs, partitions, retention, token refresh.
pub async fn maintenance(state: AppState, shutdown: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(30));
    let mut last_hourly = Instant::now() - Duration::from_secs(7200);
    let mut last_tokens = Instant::now() - Duration::from_secs(7200);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = shutdown.cancelled() => return,
        }
        // Worker crashed mid-send: make it due again (provider might have
        // received it already - at-least-once semantics).
        match sqlx::query(
            "UPDATE notifications SET status = 'retrying', locked_until = NULL, next_attempt_at = now(),
                    last_error = 'recovered after lock timeout', updated_at = now()
             WHERE status = 'processing' AND locked_until < now()",
        )
        .execute(&state.db)
        .await
        {
            Ok(r) if r.rows_affected() > 0 => tracing::warn!(count = r.rows_affected(), "recovered stuck notifications"),
            Err(e) => tracing::error!(error = %e, "maintenance: recover failed"),
            _ => {}
        }
        if last_tokens.elapsed() > Duration::from_secs(600) {
            last_tokens = Instant::now();
            refresh_tokens(&state).await;
        }
        if last_hourly.elapsed() > Duration::from_secs(3600) {
            last_hourly = Instant::now();
            ensure_partitions(&state).await;
            if state.cfg.retention_days > 0 {
                retention(&state).await;
            }
        }
    }
}

async fn ensure_partitions(state: &AppState) {
    if let Err(e) = sqlx::query(
        "SELECT notify_ensure_partition((date_trunc('month', now()) + make_interval(months => m))::date)
         FROM generate_series(0, 2) AS m",
    )
    .execute(&state.db)
    .await
    {
        tracing::error!(error = %e, "cannot create notification partitions");
    }
}

/// Month partitions completely older than the retention period are dropped
/// (fast, no table bloat); small tables are cleaned with DELETE.
async fn retention(state: &AppState) {
    let days = state.cfg.retention_days as i32;
    let parts: Vec<(String, DateTime<Utc>)> = match sqlx::query_as(
        r#"SELECT c.relname::text, to_date(substring(c.relname from 'notifications_(\d{4}_\d{2})$'), 'YYYY_MM')::timestamptz
           FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
           WHERE i.inhparent = 'notifications'::regclass AND c.relname ~ '^notifications_\d{4}_\d{2}$'"#,
    )
    .fetch_all(&state.db)
    .await
    {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(error = %e, "retention: cannot list partitions");
            return;
        }
    };
    let cutoff = Utc::now() - ChronoDuration::days(days as i64);
    for (name, month) in parts {
        let month_end = month + ChronoDuration::days(32);
        if month_end >= cutoff {
            continue;
        }
        let busy: Option<i32> = sqlx::query_scalar(&format!(
            "SELECT 1 FROM \"{name}\" WHERE status IN ('pending','retrying','processing') LIMIT 1"
        ))
        .fetch_optional(&state.db)
        .await
        .unwrap_or(Some(1));
        if busy.is_some() {
            tracing::warn!(partition = %name, "retention: partition still has unfinished notifications, kept");
            continue;
        }
        match sqlx::query(&format!("DROP TABLE \"{name}\"")).execute(&state.db).await {
            Ok(_) => tracing::info!(partition = %name, "retention: dropped partition"),
            Err(e) => tracing::error!(partition = %name, error = %e, "retention: drop failed"),
        }
    }
    for (sql, what) in [
        ("DELETE FROM notifications_default WHERE created_at < now() - make_interval(days => $1) AND status IN ('sent','failed','cancelled','suppressed')", "notifications_default"),
        ("DELETE FROM notification_keys WHERE created_at < now() - make_interval(days => $1)", "notification_keys"),
        ("DELETE FROM notification_attempts WHERE created_at < now() - make_interval(days => $1)", "attempts"),
        ("DELETE FROM result_events WHERE created_at < now() - make_interval(days => $1) AND status <> 'pending'", "result_events"),
        ("DELETE FROM delivery_events WHERE created_at < now() - make_interval(days => $1)", "delivery_events"),
        ("DELETE FROM attachments WHERE last_used_at < now() - make_interval(days => $1)", "attachments"),
        ("DELETE FROM inbound_rejects WHERE created_at < now() - make_interval(days => $1)", "rejects"),
        ("DELETE FROM oidc_states WHERE created_at < now() - interval '1 hour' AND $1 > 0", "oidc_states"),
    ] {
        match sqlx::query(sql).bind(days).execute(&state.db).await {
            Ok(r) if r.rows_affected() > 0 => tracing::info!(count = r.rows_affected(), what, "retention cleanup"),
            Err(e) => tracing::error!(error = %e, what, "retention failed"),
            _ => {}
        }
    }
}

/// Refresh Zalo OA access tokens before they expire (they live ~25h).
async fn refresh_tokens(state: &AppState) {
    let accounts: Vec<ChannelAccount> =
        match sqlx::query_as("SELECT * FROM channel_accounts WHERE provider IN ('zalo_oa','zalo_zns') AND enabled")
            .fetch_all(&state.db)
            .await
        {
            Ok(a) => a,
            Err(e) => {
                tracing::error!(error = %e, "token refresh: db error");
                return;
            }
        };
    for acc in accounts {
        let Ok(ctx) = account_ctx(state, &acc) else { continue };
        match crate::channels::zalo::refresh_if_due(&state.deps, &ctx, ChronoDuration::hours(2)).await {
            Ok(true) => tracing::info!(account = %acc.code, "zalo access token refreshed proactively"),
            Ok(false) => {}
            Err(e) => tracing::warn!(account = %acc.code, error = %e.message, "zalo token refresh failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_and_caps() {
        let a = backoff_secs(1, 10, 3600);
        assert!((10..=13).contains(&a));
        let b = backoff_secs(4, 10, 3600);
        assert!((80..=97).contains(&b));
        assert_eq!(backoff_secs(30, 10, 3600), 3600);
    }
}
