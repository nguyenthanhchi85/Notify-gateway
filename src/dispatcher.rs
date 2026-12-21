//! Dispatcher: claims due notifications from PostgreSQL (FOR UPDATE SKIP LOCKED,
//! safe with many instances), renders templates, sends through the provider,
//! records each attempt and schedules retries with exponential backoff.

use crate::channels::{AccountCtx, OutMessage, SendError, SendOk};
use crate::models::{ChannelAccount, Notification, Template};
use crate::state::AppState;
use chrono::{Duration as ChronoDuration, Utc};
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

pub async fn load_account(state: &AppState, n: &Notification) -> anyhow::Result<Option<ChannelAccount>> {
    let acc = if let Some(id) = n.account_id {
        sqlx::query_as("SELECT * FROM channel_accounts WHERE id = $1").bind(id).fetch_optional(&state.db).await?
    } else if let Some(code) = &n.account_code {
        sqlx::query_as("SELECT * FROM channel_accounts WHERE code = $1").bind(code).fetch_optional(&state.db).await?
    } else {
        sqlx::query_as("SELECT * FROM channel_accounts WHERE channel = $1 AND is_default")
            .bind(&n.channel)
            .fetch_optional(&state.db)
            .await?
    };
    Ok(acc)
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
    })
}

/// Prepare: render the template (first attempt only) and resolve the account.
async fn prepare(state: &AppState, n: &mut Notification) -> Result<(ChannelAccount, OutMessage), SendError> {
    let mut provider_template_id = None;
    if let Some(code) = &n.template_code {
        let tpl: Option<Template> = sqlx::query_as("SELECT * FROM templates WHERE code = $1 AND channel = $2")
            .bind(code)
            .bind(&n.channel)
            .fetch_optional(&state.db)
            .await
            .map_err(|e| SendError::retryable(format!("db: {e}")))?;
        let tpl = tpl.ok_or_else(|| SendError::permanent(format!("template '{code}' not found")))?;
        if !tpl.enabled {
            return Err(SendError::permanent(format!("template '{code}' is disabled")));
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
                .map_err(|e| SendError::retryable(format!("db: {e}")))?;
            n.subject = r.subject;
            n.body = Some(r.body);
            n.format = tpl.format.clone();
        }
    }

    let acc = load_account(state, n)
        .await
        .map_err(|e| SendError::retryable(format!("db: {e}")))?
        .ok_or_else(|| SendError::permanent("channel account not found"))?;
    if !acc.enabled {
        // Admin may re-enable it: keep retrying.
        return Err(SendError::retryable(format!("account '{}' is disabled", acc.code)));
    }
    if acc.channel != n.channel {
        return Err(SendError::permanent("account channel mismatch"));
    }
    let msg = OutMessage {
        notification_id: n.id,
        recipient: n.recipient.clone(),
        subject: n.subject.clone(),
        body: n.body.clone().unwrap_or_default(),
        format: n.format.clone(),
        data: n.data.clone(),
        provider_template_id,
    };
    Ok((acc, msg))
}

async fn send(state: &AppState, acc: &ChannelAccount, msg: &OutMessage) -> Result<SendOk, SendError> {
    let provider = state
        .registry
        .get(&acc.provider)
        .ok_or_else(|| SendError::permanent(format!("unknown provider '{}'", acc.provider)))?;
    let ctx = account_ctx(state, acc).map_err(|e| SendError::permanent(format!("secrets: {e}")))?;
    state.account_limiter.wait(acc.id, acc.rate_limit_per_sec).await;
    provider.send(&state.deps, &ctx, msg).await
}

pub async fn process(state: &AppState, mut n: Notification) {
    let started = Instant::now();
    let mut account_id = None;
    let result = match prepare(state, &mut n).await {
        Ok((acc, msg)) => {
            account_id = Some(acc.id);
            send(state, &acc, &msg).await
        }
        Err(e) => Err(e),
    };
    let duration_ms = started.elapsed().as_millis().min(i32::MAX as u128) as i32;
    if let Err(e) = finish(state, &n, account_id, result, duration_ms).await {
        // Row stays 'processing' and will be recovered after LOCK_TIMEOUT.
        tracing::error!(id = %n.id, error = %e, "failed to record result");
    }
}

async fn finish(
    state: &AppState,
    n: &Notification,
    account_id: Option<i64>,
    result: Result<SendOk, SendError>,
    duration_ms: i32,
) -> sqlx::Result<()> {
    let mut tx = state.db.begin().await?;
    match result {
        Ok(ok) => {
            sqlx::query(
                "INSERT INTO notification_attempts (notification_id, attempt_no, account_id, success, response, duration_ms)
                 VALUES ($1,$2,$3,TRUE,$4,$5)",
            )
            .bind(n.id)
            .bind(n.attempts)
            .bind(account_id)
            .bind(&ok.response)
            .bind(duration_ms)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE notifications SET status = 'sent', sent_at = now(), updated_at = now(), locked_until = NULL,
                        provider_message_id = $2, account_id = $3, last_error = NULL WHERE id = $1",
            )
            .bind(n.id)
            .bind(&ok.provider_message_id)
            .bind(account_id)
            .execute(&mut *tx)
            .await?;
            tracing::info!(id = %n.id, channel = %n.channel, recipient = %n.recipient, ms = duration_ms, "sent");
        }
        Err(e) => {
            sqlx::query(
                "INSERT INTO notification_attempts (notification_id, attempt_no, account_id, success, retryable, error, response, duration_ms)
                 VALUES ($1,$2,$3,FALSE,$4,$5,$6,$7)",
            )
            .bind(n.id)
            .bind(n.attempts)
            .bind(account_id)
            .bind(e.retryable)
            .bind(&e.message)
            .bind(&e.response)
            .bind(duration_ms)
            .execute(&mut *tx)
            .await?;
            let will_retry = e.retryable && n.attempts < n.max_attempts;
            if will_retry {
                let mut delay = backoff_secs(n.attempts, state.cfg.retry_base_secs, state.cfg.retry_max_secs);
                if let Some(ra) = e.retry_after {
                    delay = delay.max(ra as i64);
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
                tracing::warn!(id = %n.id, attempt = n.attempts, error = %e.message, "send failed permanently");
            }
        }
    }
    tx.commit().await
}

/// Background maintenance: recover stuck jobs, apply retention.
pub async fn maintenance(state: AppState, shutdown: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(30));
    let mut last_retention = Instant::now() - Duration::from_secs(7200);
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
        if state.cfg.retention_days > 0 && last_retention.elapsed() > Duration::from_secs(3600) {
            last_retention = Instant::now();
            for (sql, what) in [
                ("DELETE FROM notifications WHERE created_at < now() - make_interval(days => $1) AND status IN ('sent','failed','cancelled')", "notifications"),
                ("DELETE FROM inbound_rejects WHERE created_at < now() - make_interval(days => $1)", "rejects"),
            ] {
                match sqlx::query(sql).bind(state.cfg.retention_days as i32).execute(&state.db).await {
                    Ok(r) if r.rows_affected() > 0 => tracing::info!(count = r.rows_affected(), what, "retention cleanup"),
                    Err(e) => tracing::error!(error = %e, "retention failed"),
                    _ => {}
                }
            }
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
