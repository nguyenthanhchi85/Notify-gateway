pub mod admin;
pub mod auth;
pub mod client_api;
pub mod notifications;
pub mod reports;
pub mod sso;
pub mod webhooks;

use crate::ingest::IngestError;
use crate::state::AppState;
use axum::Router;
use axum::extract::{ConnectInfo, DefaultBodyLimit};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::json;
use std::net::{IpAddr, SocketAddr};

pub type ApiResult<T> = Result<T, ApiError>;

#[derive(Debug)]
pub struct ApiError(pub StatusCode, pub String);

impl ApiError {
    pub fn bad_request(m: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, m.into())
    }
    pub fn not_found() -> Self {
        Self(StatusCode::NOT_FOUND, "not found".into())
    }
    pub fn forbidden(m: impl Into<String>) -> Self {
        Self(StatusCode::FORBIDDEN, m.into())
    }
    pub fn unauthorized(m: impl Into<String>) -> Self {
        Self(StatusCode::UNAUTHORIZED, m.into())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, axum::Json(json!({ "error": self.1 }))).into_response()
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(e: sqlx::Error) -> Self {
        match &e {
            sqlx::Error::RowNotFound => ApiError::not_found(),
            sqlx::Error::Database(db) if db.code().as_deref() == Some("23505") => {
                ApiError(StatusCode::CONFLICT, format!("already exists: {}", db.message()))
            }
            sqlx::Error::Database(db) if db.code().as_deref() == Some("23514") => {
                ApiError::bad_request(format!("invalid value: {}", db.message()))
            }
            _ => {
                tracing::error!(error = %e, "database error");
                ApiError(StatusCode::INTERNAL_SERVER_ERROR, "database error".into())
            }
        }
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!(error = %e, "internal error");
        ApiError(StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
    }
}

impl From<IngestError> for ApiError {
    fn from(e: IngestError) -> Self {
        match e {
            IngestError::Invalid(m) => ApiError(StatusCode::UNPROCESSABLE_ENTITY, m),
            IngestError::Forbidden(m) => ApiError::forbidden(m),
            IngestError::RateLimited => ApiError(StatusCode::TOO_MANY_REQUESTS, "rate limit exceeded".into()),
            IngestError::Internal(e) => e.into(),
        }
    }
}

/// Client IP (honours X-Forwarded-For only when TRUST_PROXY_HEADERS=true).
pub fn client_ip(state: &AppState, headers: &HeaderMap, conn: Option<&ConnectInfo<SocketAddr>>) -> Option<String> {
    if state.cfg.trust_proxy_headers {
        if let Some(v) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
            && let Some(first) = v.split(',').next() {
                return Some(first.trim().to_string());
            }
        if let Some(v) = headers.get("x-real-ip").and_then(|v| v.to_str().ok()) {
            return Some(v.trim().to_string());
        }
    }
    conn.map(|c| c.0.ip().to_string())
}

/// Match an IP against a list of IPs / CIDRs. Empty list = allow all.
pub fn ip_allowed(list: &[String], ip: Option<&str>) -> bool {
    if list.is_empty() {
        return true;
    }
    let Some(ip) = ip.and_then(|s| s.parse::<IpAddr>().ok()) else { return false };
    list.iter().any(|entry| cidr_contains(entry.trim(), ip))
}

fn cidr_contains(entry: &str, ip: IpAddr) -> bool {
    let (net, bits) = match entry.split_once('/') {
        Some((n, b)) => (n, b.parse::<u32>().ok()),
        None => (entry, None),
    };
    let Ok(net) = net.parse::<IpAddr>() else { return false };
    match (net, ip) {
        (IpAddr::V4(n), IpAddr::V4(i)) => {
            let bits = bits.unwrap_or(32).min(32);
            let mask = if bits == 0 { 0 } else { u32::MAX << (32 - bits) };
            (u32::from(n) & mask) == (u32::from(i) & mask)
        }
        (IpAddr::V6(n), IpAddr::V6(i)) => {
            let bits = bits.unwrap_or(128).min(128);
            let mask = if bits == 0 { 0 } else { u128::MAX << (128 - bits) };
            (u128::from(n) & mask) == (u128::from(i) & mask)
        }
        (IpAddr::V4(n), IpAddr::V6(i)) => i.to_ipv4_mapped().is_some_and(|i4| {
            let bits = bits.unwrap_or(32).min(32);
            let mask = if bits == 0 { 0 } else { u32::MAX << (32 - bits) };
            (u32::from(n) & mask) == (u32::from(i4) & mask)
        }),
        _ => false,
    }
}

pub async fn audit(
    state: &AppState,
    actor: &str,
    action: &str,
    entity: &str,
    entity_id: Option<String>,
    detail: serde_json::Value,
    ip: Option<String>,
) {
    if let Err(e) = sqlx::query(
        "INSERT INTO audit_logs (actor, action, entity, entity_id, detail, ip) VALUES ($1,$2,$3,$4,$5,$6)",
    )
    .bind(actor)
    .bind(action)
    .bind(entity)
    .bind(entity_id)
    .bind(detail)
    .bind(ip)
    .execute(&state.db)
    .await
    {
        tracing::error!(error = %e, "audit log failed");
    }
}

const INDEX_HTML: &str = include_str!("../../web/index.html");

async fn index() -> impl IntoResponse {
    (
        [
            (header::CACHE_CONTROL, "no-cache"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::X_FRAME_OPTIONS, "DENY"),
        ],
        Html(INDEX_HTML),
    )
}

async fn health(axum::extract::State(state): axum::extract::State<AppState>) -> impl IntoResponse {
    match sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&state.db).await {
        Ok(_) => (StatusCode::OK, axum::Json(json!({"status": "ok"}))),
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, axum::Json(json!({"status": "db_down"}))),
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/health", get(health))
        // --- Client API (API key) ---
        .route("/api/v1/notifications", post(client_api::submit))
        .route("/api/v1/notifications/{id}", get(client_api::get_one))
        .route("/api/v1/requests/{request_id}", get(client_api::get_request))
        .route("/api/v1/suppressions", post(client_api::add_suppression))
        // --- Admin auth ---
        .route("/api/auth/login", post(auth::login))
        .route("/api/me", get(auth::me))
        .route("/api/me/password", post(auth::change_password))
        .route("/api/auth/methods", get(auth::methods))
        .route("/api/auth/oidc/start", get(sso::oidc_start))
        .route("/api/auth/oidc/callback", get(sso::oidc_callback))
        .route("/api/me/2fa/setup", post(auth::totp_setup))
        .route("/api/me/2fa/enable", post(auth::totp_enable))
        .route("/api/me/2fa/disable", post(auth::totp_disable))
        // --- Delivery reports from providers (the only path to expose to the Internet) ---
        .route("/webhooks/{account}", get(webhooks::receive_get).post(webhooks::receive))
        // --- Prometheus ---
        .route("/metrics", get(webhooks::metrics))
        // --- Admin ---
        .merge(admin::routes())
        .merge(notifications::routes())
        .merge(reports::routes())
        .layer(DefaultBodyLimit::max(state.cfg.max_body_bytes))
        .layer(tower_http::trace::TraceLayer::new_for_http())
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cidr() {
        let l = vec!["10.0.0.0/8".to_string(), "192.168.1.5".to_string(), "fd00::/8".to_string()];
        assert!(ip_allowed(&l, Some("10.1.2.3")));
        assert!(ip_allowed(&l, Some("192.168.1.5")));
        assert!(!ip_allowed(&l, Some("192.168.1.6")));
        assert!(ip_allowed(&l, Some("fd12::1")));
        assert!(ip_allowed(&l, Some("::ffff:10.0.0.1")));
        assert!(!ip_allowed(&l, Some("8.8.8.8")));
        assert!(!ip_allowed(&l, None));
        assert!(ip_allowed(&[], None));
    }
}
