//! Admin: notification history, detail, retry/cancel, manual send, statistics.

use super::admin::Page;
use super::auth::AdminAuth;
use super::{ApiError, ApiResult, audit};
use crate::ingest::{self, IngestContext, IngestResult};
use crate::models::{IncomingMessage, Notification, NotificationAttempt};
use crate::state::AppState;
use axum::extract::{Path, Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Postgres, QueryBuilder};
use uuid::Uuid;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/notifications", get(list))
        .route("/api/notifications/send", post(send))
        .route("/api/notifications/{id}", get(detail))
        .route("/api/notifications/{id}/retry", post(retry))
        .route("/api/notifications/{id}/cancel", post(cancel))
        .route("/api/stats", get(stats))
}

#[derive(Deserialize)]
pub(crate) struct Filter {
    status: Option<String>,
    channel: Option<String>,
    client: Option<String>,
    account: Option<String>,
    template: Option<String>,
    /// recipient / request_id / id (exact) or recipient prefix
    q: Option<String>,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    // Not `#[serde(flatten)]`: flatten breaks number parsing in query strings.
    page: Option<i64>,
    page_size: Option<i64>,
}

#[derive(Serialize, sqlx::FromRow)]
struct ListRow {
    id: Uuid,
    request_id: String,
    client_code: Option<String>,
    source: String,
    channel: String,
    account_code: Option<String>,
    template_code: Option<String>,
    recipient: String,
    subject: Option<String>,
    status: String,
    attempts: i32,
    max_attempts: i32,
    priority: i16,
    last_error: Option<String>,
    send_at: Option<DateTime<Utc>>,
    next_attempt_at: DateTime<Utc>,
    created_at: DateTime<Utc>,
    sent_at: Option<DateTime<Utc>>,
    delivery_status: Option<String>,
    parent_id: Option<Uuid>,
    category: String,
}

pub(crate) fn push_filters(qb: &mut QueryBuilder<'_, Postgres>, f: &Filter) {
    let some = |s: &Option<String>| s.as_ref().map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
    qb.push(" WHERE TRUE");
    if let Some(v) = some(&f.status) {
        qb.push(" AND status = ").push_bind(v);
    }
    if let Some(v) = some(&f.channel) {
        qb.push(" AND channel = ").push_bind(v);
    }
    if let Some(v) = some(&f.client) {
        qb.push(" AND client_code = ").push_bind(v);
    }
    if let Some(v) = some(&f.account) {
        qb.push(" AND account_code = ").push_bind(v);
    }
    if let Some(v) = some(&f.template) {
        qb.push(" AND template_code = ").push_bind(v);
    }
    if let Some(v) = some(&f.q) {
        if let Ok(id) = v.parse::<Uuid>() {
            qb.push(" AND (id = ").push_bind(id).push(" OR request_id = ").push_bind(v).push(")");
        } else {
            let like = format!("{}%", v.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_"));
            qb.push(" AND (request_id = ").push_bind(v).push(" OR recipient LIKE ").push_bind(like).push(")");
        }
    }
    if let Some(v) = f.from {
        qb.push(" AND created_at >= ").push_bind(v);
    }
    if let Some(v) = f.to {
        qb.push(" AND created_at < ").push_bind(v);
    }
}

async fn list(State(state): State<AppState>, _auth: AdminAuth, Query(f): Query<Filter>) -> ApiResult<Json<Value>> {
    let (limit, offset) = Page { page: f.page, page_size: f.page_size }.limit_offset();
    let mut qb = QueryBuilder::new(
        "SELECT id, request_id, client_code, source, channel, account_code, template_code, recipient, subject, status,
                attempts, max_attempts, priority, last_error, send_at, next_attempt_at, created_at, sent_at,
                delivery_status, parent_id, category FROM notifications",
    );
    push_filters(&mut qb, &f);
    qb.push(" ORDER BY created_at DESC LIMIT ").push_bind(limit).push(" OFFSET ").push_bind(offset);
    let items: Vec<ListRow> = qb.build_query_as().fetch_all(&state.db).await?;

    let mut cq = QueryBuilder::new("SELECT count(*) FROM (SELECT 1 FROM notifications");
    push_filters(&mut cq, &f);
    cq.push(" LIMIT 100000) t");
    let total: i64 = cq.build_query_scalar().fetch_one(&state.db).await?;
    Ok(Json(json!({ "items": items, "total": total, "page_size": limit })))
}

async fn detail(State(state): State<AppState>, _auth: AdminAuth, Path(id): Path<Uuid>) -> ApiResult<Json<Value>> {
    let n: Notification = sqlx::query_as("SELECT * FROM notifications WHERE id = $1").bind(id).fetch_one(&state.db).await?;
    let attempts: Vec<NotificationAttempt> =
        sqlx::query_as("SELECT * FROM notification_attempts WHERE notification_id = $1 ORDER BY id")
            .bind(id)
            .fetch_all(&state.db)
            .await?;
    let related: Vec<(Uuid, String, String, String)> = sqlx::query_as(
        "SELECT id, channel, recipient, status FROM notifications
         WHERE (parent_id = $1 OR id = $2) AND id <> $1 ORDER BY created_at",
    )
    .bind(id)
    .bind(n.parent_id)
    .fetch_all(&state.db)
    .await?;
    let related: Vec<Value> = related
        .into_iter()
        .map(|(rid, ch, r, st)| json!({"id": rid, "channel": ch, "recipient": r, "status": st, "relation": if Some(rid) == n.parent_id { "parent" } else { "fallback" }}))
        .collect();
    let reports: Vec<(String, chrono::DateTime<chrono::Utc>, Value)> =
        sqlx::query_as("SELECT event, created_at, payload FROM delivery_events WHERE notification_id = $1 ORDER BY id")
            .bind(id)
            .fetch_all(&state.db)
            .await?;
    let reports: Vec<Value> = reports.into_iter().map(|(e, t, p)| json!({"event": e, "at": t, "payload": p})).collect();
    Ok(Json(json!({ "notification": n, "attempts": attempts, "related": related, "delivery_reports": reports })))
}

async fn retry(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<Uuid>) -> ApiResult<Json<Value>> {
    auth.require("operator")?;
    let r = sqlx::query(
        "UPDATE notifications SET status = 'pending', next_attempt_at = now(), max_attempts = GREATEST(max_attempts, attempts + 1),
                updated_at = now() WHERE id = $1 AND status IN ('failed', 'cancelled', 'retrying')",
    )
    .bind(id)
    .execute(&state.db)
    .await?;
    if r.rows_affected() == 0 {
        return Err(ApiError::bad_request("only failed / cancelled / retrying notifications can be retried"));
    }
    state.wake.notify_one();
    audit(&state, &auth.username, "retry", "notification", Some(id.to_string()), json!({}), auth.ip).await;
    Ok(Json(json!({"ok": true})))
}

async fn cancel(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<Uuid>) -> ApiResult<Json<Value>> {
    auth.require("operator")?;
    let mut tx = state.db.begin().await?;
    let n: Option<Notification> = sqlx::query_as(
        "UPDATE notifications SET status = 'cancelled', updated_at = now() WHERE id = $1 AND status IN ('pending', 'retrying') RETURNING *",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(n) = n else {
        return Err(ApiError::bad_request("only pending / retrying notifications can be cancelled"));
    };
    let mut info = crate::events::EventInfo::from(&n);
    info.error = Some(format!("cancelled by {}", auth.username));
    crate::events::emit(&mut tx, &state, &info, "cancelled").await?;
    tx.commit().await?;
    audit(&state, &auth.username, "cancel", "notification", Some(id.to_string()), json!({}), auth.ip).await;
    Ok(Json(json!({"ok": true})))
}

/// Manual send from the admin web (goes through the same queue & history).
async fn send(State(state): State<AppState>, auth: AdminAuth, Json(msg): Json<IncomingMessage>) -> ApiResult<Json<IngestResult>> {
    auth.require("operator")?;
    let ctx = IngestContext { source: format!("admin:{}", auth.username), source_ip: auth.ip.clone(), client: None };
    let detail = json!({"channel": msg.channel, "recipients": msg.recipients, "template": msg.template});
    let r = ingest::ingest(&state, msg, &ctx).await?;
    audit(&state, &auth.username, "manual_send", "notification", Some(r.request_id.clone()), detail, auth.ip).await;
    Ok(Json(r))
}

#[derive(Deserialize)]
struct StatsQuery {
    hours: Option<i32>,
}

async fn stats(State(state): State<AppState>, _auth: AdminAuth, Query(q): Query<StatsQuery>) -> ApiResult<Json<Value>> {
    let hours = q.hours.unwrap_or(24).clamp(1, 24 * 90);
    let by_status: Vec<(String, i64)> = sqlx::query_as(
        "SELECT status, count(*) FROM notifications WHERE created_at > now() - make_interval(hours => $1) GROUP BY status",
    )
    .bind(hours)
    .fetch_all(&state.db)
    .await?;
    let by_channel: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT channel, status, count(*) FROM notifications WHERE created_at > now() - make_interval(hours => $1)
         GROUP BY channel, status ORDER BY channel",
    )
    .bind(hours)
    .fetch_all(&state.db)
    .await?;
    let by_client: Vec<(Option<String>, i64, i64)> = sqlx::query_as(
        "SELECT client_code, count(*), count(*) FILTER (WHERE status = 'failed') FROM notifications
         WHERE created_at > now() - make_interval(hours => $1) GROUP BY client_code ORDER BY 2 DESC LIMIT 20",
    )
    .bind(hours)
    .fetch_all(&state.db)
    .await?;
    let timeline: Vec<(DateTime<Utc>, i64, i64)> = sqlx::query_as(
        "SELECT date_trunc('hour', created_at) AS h,
                count(*) FILTER (WHERE status = 'sent'), count(*) FILTER (WHERE status = 'failed')
         FROM notifications WHERE created_at > now() - make_interval(hours => $1) GROUP BY h ORDER BY h",
    )
    .bind(hours)
    .fetch_all(&state.db)
    .await?;
    let queue: (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE status IN ('pending','retrying') AND next_attempt_at <= now()),
                count(*) FILTER (WHERE status IN ('pending','retrying') AND next_attempt_at > now())
         FROM notifications WHERE status IN ('pending','retrying')",
    )
    .fetch_one(&state.db)
    .await?;
    let rejects: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM inbound_rejects WHERE created_at > now() - make_interval(hours => $1)",
    )
    .bind(hours)
    .fetch_one(&state.db)
    .await?;
    Ok(Json(json!({
        "hours": hours,
        "by_status": by_status.into_iter().map(|(s, c)| (s, json!(c))).collect::<serde_json::Map<_, _>>(),
        "by_channel": by_channel.into_iter().map(|(ch, s, c)| json!({"channel": ch, "status": s, "count": c})).collect::<Vec<_>>(),
        "by_client": by_client.into_iter().map(|(cl, t, f)| json!({"client": cl, "total": t, "failed": f})).collect::<Vec<_>>(),
        "timeline": timeline.into_iter().map(|(h, s, f)| json!({"hour": h, "sent": s, "failed": f})).collect::<Vec<_>>(),
        "queue_due": queue.0,
        "queue_scheduled": queue.1,
        "rejects": rejects,
    })))
}
