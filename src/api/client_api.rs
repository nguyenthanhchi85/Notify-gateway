//! REST API for internal applications (authenticated by API key).

use super::auth::ClientAuth;
use super::{ApiError, ApiResult};
use crate::ingest::{self, IngestContext, IngestResult};
use crate::models::IncomingMessage;
use crate::state::AppState;
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// POST /api/v1/notifications
pub async fn submit(
    State(state): State<AppState>,
    auth: ClientAuth,
    body: axum::body::Bytes,
) -> ApiResult<(StatusCode, Json<IngestResult>)> {
    let raw = String::from_utf8_lossy(&body).to_string();
    let reject = |err: String| {
        let state = state.clone();
        let raw = raw.clone();
        let code = auth.client.code.clone();
        let ip = auth.ip.clone();
        async move { ingest::record_reject(&state, "api", Some(&code), ip.as_deref(), &raw, &err).await }
    };
    let mut msg: IncomingMessage = match serde_json::from_slice(&body) {
        Ok(m) => m,
        Err(e) => {
            reject(format!("invalid JSON: {e}")).await;
            return Err(ApiError(StatusCode::UNPROCESSABLE_ENTITY, format!("invalid JSON: {e}")));
        }
    };
    // The client identity comes from the API key, never from the payload.
    msg.client = Some(auth.client.code.clone());
    let ctx = IngestContext { source: "api".into(), source_ip: auth.ip.clone(), client: Some(auth.client.clone()) };
    match ingest::ingest(&state, msg, &ctx).await {
        Ok(r) => Ok((StatusCode::ACCEPTED, Json(r))),
        Err(e) => {
            if !matches!(e, ingest::IngestError::Internal(_)) {
                reject(e.to_string()).await;
            }
            Err(e.into())
        }
    }
}

#[derive(Serialize, sqlx::FromRow)]
pub struct StatusView {
    id: Uuid,
    request_id: String,
    channel: String,
    recipient: String,
    status: String,
    attempts: i32,
    last_error: Option<String>,
    provider_message_id: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
    sent_at: Option<chrono::DateTime<chrono::Utc>>,
    delivery_status: Option<String>,
    delivered_at: Option<chrono::DateTime<chrono::Utc>>,
    seen_at: Option<chrono::DateTime<chrono::Utc>>,
    parent_id: Option<Uuid>,
}

const STATUS_COLS: &str = "id, request_id, channel, recipient, status, attempts, last_error, provider_message_id, created_at, sent_at, \
     delivery_status, delivered_at, seen_at, parent_id";

/// GET /api/v1/notifications/{id}
pub async fn get_one(State(state): State<AppState>, auth: ClientAuth, Path(id): Path<Uuid>) -> ApiResult<Json<StatusView>> {
    let v: StatusView = sqlx::query_as(&format!("SELECT {STATUS_COLS} FROM notifications WHERE id = $1 AND client_code = $2"))
        .bind(id)
        .bind(&auth.client.code)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(ApiError::not_found)?;
    Ok(Json(v))
}

/// GET /api/v1/requests/{request_id}
pub async fn get_request(
    State(state): State<AppState>,
    auth: ClientAuth,
    Path(request_id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let v: Vec<StatusView> = sqlx::query_as(&format!(
        "SELECT {STATUS_COLS} FROM notifications WHERE request_id = $1 AND client_code = $2 ORDER BY created_at"
    ))
    .bind(&request_id)
    .bind(&auth.client.code)
    .fetch_all(&state.db)
    .await?;
    if v.is_empty() {
        return Err(ApiError::not_found());
    }
    Ok(Json(serde_json::json!({ "request_id": request_id, "items": v })) as Json<Value>)
}

#[derive(Deserialize)]
pub struct SuppressionReq {
    /// null / omitted = all channels
    #[serde(default)]
    channel: Option<String>,
    recipients: Vec<String>,
    #[serde(default)]
    reason: Option<String>,
}

/// POST /api/v1/suppressions - an application reports opt-outs (e.g. the user unsubscribed).
pub async fn add_suppression(
    State(state): State<AppState>,
    auth: ClientAuth,
    Json(req): Json<SuppressionReq>,
) -> ApiResult<Json<Value>> {
    if let Some(c) = &req.channel {
        c.parse::<crate::models::Channel>().map_err(ApiError::bad_request)?;
    }
    if req.recipients.is_empty() || req.recipients.len() > 1000 {
        return Err(ApiError::bad_request("1-1000 recipients"));
    }
    let reason = req.reason.unwrap_or_else(|| "opt-out".into());
    let n = super::admin::insert_suppressions(&state, req.channel.as_deref(), &req.recipients, &reason, &format!("client:{}", auth.client.code), None, None)
        .await?;
    Ok(Json(serde_json::json!({ "added": n })))
}
