//! Operational alerts sent through the gateway itself (e.g. to an ops
//! Telegram group or e-mail): high failure rate, queue backlog, result
//! callbacks piling up, Zalo tokens about to expire.
//!
//! Configured from the admin web (settings key `alerts`). With several
//! worker instances only one evaluates at a time (advisory lock), and the
//! cooldown state is kept in the DB.

use crate::ingest::{self, IngestContext};
use crate::metrics::METRICS;
use crate::models::IncomingMessage;
use crate::settings::{ALERTS, Alerts};
use crate::state::AppState;
use chrono::Utc;
use serde_json::{Value, json};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const STATE_KEY: &str = "alerts_state";
const LOCK_ID: i64 = 0x6e6f_7469_6679; // "notify"

pub async fn run(state: AppState, shutdown: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = shutdown.cancelled() => return,
        }
        let cfg: Alerts = state.settings.get(&state.db, ALERTS).await;
        if !cfg.enabled || cfg.account.is_empty() || cfg.recipients.is_empty() {
            continue;
        }
        if let Err(e) = evaluate(&state, &cfg).await {
            tracing::error!(error = %e, "alerts: evaluation failed");
        }
    }
}

/// Returns (kind, message) for every condition currently true.
pub async fn check(state: &AppState, cfg: &Alerts) -> anyhow::Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    let rows: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT channel, count(*) FILTER (WHERE status = 'failed'), count(*) FROM notifications
         WHERE created_at > now() - make_interval(mins => $1) - interval '2 days'
           AND updated_at > now() - make_interval(mins => $1)
           AND status IN ('sent', 'failed') AND source <> 'system:alerts'
         GROUP BY channel",
    )
    .bind(cfg.window_minutes as i32)
    .fetch_all(&state.db)
    .await?;
    for (channel, failed, total) in rows {
        let pct = if total > 0 { failed as f64 * 100.0 / total as f64 } else { 0.0 };
        if total >= cfg.min_volume && pct >= cfg.failure_rate_pct {
            out.push((
                format!("failure_rate:{channel}"),
                format!("Kênh {channel}: {failed}/{total} tin thất bại ({pct:.0}%) trong {} phút qua", cfg.window_minutes),
            ));
        }
    }
    let backlog: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM notifications WHERE status IN ('pending','retrying') AND next_attempt_at < now() - interval '1 minute'",
    )
    .fetch_one(&state.db)
    .await?;
    if cfg.backlog_threshold > 0 && backlog >= cfg.backlog_threshold {
        out.push(("backlog".into(), format!("Hàng đợi tồn {backlog} tin đã đến hạn nhưng chưa gửi")));
    }
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM result_events WHERE status = 'pending'").fetch_one(&state.db).await?;
    if cfg.events_backlog_threshold > 0 && events >= cfg.events_backlog_threshold {
        out.push(("events_backlog".into(), format!("{events} sự kiện kết quả (callback) chưa gửi được cho ứng dụng")));
    }
    let failed_events: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM result_events WHERE status = 'failed' AND created_at > now() - make_interval(mins => $1)",
    )
    .bind(cfg.window_minutes as i32)
    .fetch_one(&state.db)
    .await?;
    if failed_events > 0 {
        out.push(("events_failed".into(), format!("{failed_events} callback kết quả bị bỏ sau khi thử lại nhiều lần")));
    }
    // Zalo tokens that will expire soon (proactive refresh failed)
    let accounts: Vec<crate::models::ChannelAccount> =
        sqlx::query_as("SELECT * FROM channel_accounts WHERE provider IN ('zalo_oa','zalo_zns') AND enabled").fetch_all(&state.db).await?;
    for a in accounts {
        let Ok(ctx) = crate::dispatcher::account_ctx(state, &a) else { continue };
        if let Some(exp) = ctx.secret_str("access_token_expires_at").and_then(|s| chrono::DateTime::parse_from_rfc3339(&s).ok()) {
            let left = exp.with_timezone(&Utc) - Utc::now();
            if left < chrono::Duration::hours(cfg.token_expiry_hours) {
                out.push((
                    format!("token:{}", a.code),
                    format!("Access token Zalo của tài khoản {} hết hạn sau {} phút, chưa làm mới được", a.code, left.num_minutes()),
                ));
            }
        }
    }
    Ok(out)
}

async fn evaluate(state: &AppState, cfg: &Alerts) -> anyhow::Result<()> {
    let mut tx = state.db.begin().await?;
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)").bind(LOCK_ID).fetch_one(&mut *tx).await?;
    if !locked {
        return Ok(());
    }
    let firing = check(state, cfg).await?;
    let mut last: Value = sqlx::query_scalar("SELECT value FROM settings WHERE key = $1")
        .bind(STATE_KEY)
        .fetch_optional(&mut *tx)
        .await?
        .unwrap_or_else(|| json!({}));
    let now = Utc::now().timestamp();
    let mut messages = Vec::new();
    for (kind, msg) in firing {
        let prev = last[&kind].as_i64().unwrap_or(0);
        if now - prev < cfg.cooldown_minutes * 60 {
            continue;
        }
        last[&kind] = json!(now);
        METRICS.alert(kind.split(':').next().unwrap_or(&kind));
        tracing::warn!(kind = %kind, "ALERT: {msg}");
        messages.push(msg);
    }
    if messages.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO settings (key, value, updated_by) VALUES ($1, $2, 'system') ON CONFLICT (key) DO UPDATE SET value = $2, updated_at = now()",
    )
    .bind(STATE_KEY)
    .bind(&last)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    send(state, cfg, &messages.join("\n")).await
}

pub async fn send(state: &AppState, cfg: &Alerts, text: &str) -> anyhow::Result<()> {
    let channel: String = sqlx::query_scalar("SELECT channel FROM channel_accounts WHERE code = $1")
        .bind(&cfg.account)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| anyhow::anyhow!("alert account '{}' not found", cfg.account))?;
    let msg: IncomingMessage = serde_json::from_value(json!({
        "channel": channel,
        "account": cfg.account,
        "recipients": cfg.recipients,
        "subject": "[Notify Gateway] Cảnh báo",
        "body": format!("⚠️ Notify Gateway ({})\n{text}", Utc::now().with_timezone(&chrono::FixedOffset::east_opt(7 * 3600).unwrap()).format("%H:%M %d/%m/%Y")),
        "priority": 1,
    }))?;
    let ctx = IngestContext { source: "system:alerts".into(), source_ip: None, client: None };
    ingest::ingest(state, msg, &ctx).await.map_err(|e| anyhow::anyhow!("{e}"))?;
    state.wake.notify_one();
    Ok(())
}
