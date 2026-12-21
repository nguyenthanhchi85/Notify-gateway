use super::{ApiError, ApiResult, audit, client_ip};
use crate::crypto;
use crate::models::{AdminUser, ClientApp};
use crate::state::AppState;
use axum::Json;
use axum::extract::{ConnectInfo, FromRequestParts, State};
use axum::http::HeaderMap;
use axum::http::request::Parts;
use chrono::Utc;
use jsonwebtoken::{DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::net::SocketAddr;

#[derive(Debug, Serialize, Deserialize)]
struct Claims {
    sub: String,
    uid: i64,
    role: String,
    exp: i64,
}

/// Authenticated admin-web user.
#[derive(Debug, Clone)]
pub struct AdminAuth {
    pub id: i64,
    pub username: String,
    pub role: String,
    pub ip: Option<String>,
}

impl AdminAuth {
    fn rank(role: &str) -> u8 {
        match role {
            "admin" => 3,
            "operator" => 2,
            _ => 1,
        }
    }
    /// viewer < operator < admin
    pub fn require(&self, role: &str) -> ApiResult<()> {
        if Self::rank(&self.role) >= Self::rank(role) {
            Ok(())
        } else {
            Err(ApiError::forbidden(format!("requires role '{role}'")))
        }
    }
}

fn bearer(parts: &Parts) -> Option<String> {
    parts
        .headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")))
        .map(|s| s.trim().to_string())
}

impl FromRequestParts<AppState> for AdminAuth {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let token = bearer(parts).ok_or_else(|| ApiError::unauthorized("missing bearer token"))?;
        let data = jsonwebtoken::decode::<Claims>(
            &token,
            &DecodingKey::from_secret(state.cfg.jwt_secret.as_bytes()),
            &Validation::default(),
        )
        .map_err(|_| ApiError::unauthorized("invalid or expired token"))?;
        // Re-check that the user still exists and is enabled; use the current role.
        let user: Option<(bool, String)> = sqlx::query_as("SELECT enabled, role FROM admin_users WHERE id = $1")
            .bind(data.claims.uid)
            .fetch_optional(&state.db)
            .await?;
        let role = match user {
            Some((true, role)) => role,
            _ => return Err(ApiError::unauthorized("user disabled")),
        };
        let conn = parts.extensions.get::<ConnectInfo<SocketAddr>>();
        Ok(AdminAuth { id: data.claims.uid, username: data.claims.sub, role, ip: client_ip(state, &parts.headers, conn) })
    }
}

/// Authenticated client application (API key).
#[derive(Debug, Clone)]
pub struct ClientAuth {
    pub client: ClientApp,
    pub ip: Option<String>,
}

impl FromRequestParts<AppState> for ClientAuth {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let key = parts
            .headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().to_string())
            .or_else(|| bearer(parts))
            .ok_or_else(|| ApiError::unauthorized("missing X-API-Key"))?;
        let client: Option<ClientApp> = sqlx::query_as("SELECT * FROM clients WHERE api_key_hash = $1")
            .bind(crypto::sha256_hex(&key))
            .fetch_optional(&state.db)
            .await?;
        let client = client.ok_or_else(|| ApiError::unauthorized("invalid API key"))?;
        if !client.enabled {
            return Err(ApiError::forbidden("client disabled"));
        }
        let conn = parts.extensions.get::<ConnectInfo<SocketAddr>>();
        let ip = client_ip(state, &parts.headers, conn);
        if !super::ip_allowed(&client.ip_allowlist, ip.as_deref()) {
            tracing::warn!(client = %client.code, ip = ?ip, "client IP not allowed");
            return Err(ApiError::forbidden("source IP not allowed for this client"));
        }
        Ok(ClientAuth { client, ip })
    }
}

#[derive(Deserialize)]
pub struct LoginReq {
    username: String,
    password: String,
    /// 6-digit code when two-factor authentication is enabled
    #[serde(default)]
    otp: Option<String>,
}

pub fn issue_token(state: &AppState, user: &AdminUser) -> ApiResult<(String, i64)> {
    let exp = (Utc::now() + chrono::Duration::hours(state.cfg.jwt_ttl_hours)).timestamp();
    let token = jsonwebtoken::encode(
        &Header::default(),
        &Claims { sub: user.username.clone(), uid: user.id, role: user.role.clone(), exp },
        &EncodingKey::from_secret(state.cfg.jwt_secret.as_bytes()),
    )
    .map_err(|e| anyhow::anyhow!(e))?;
    Ok((token, exp))
}

/// Create or update an externally authenticated user (LDAP / OIDC). A local
/// user with the same name is never taken over.
pub async fn upsert_external_user(state: &AppState, username: &str, role: &str, source: &str) -> ApiResult<AdminUser> {
    let user: Option<AdminUser> = sqlx::query_as(
        "INSERT INTO admin_users (username, password_hash, role, auth_source) VALUES ($1, '!external', $2, $3)
         ON CONFLICT (username) DO UPDATE SET role = EXCLUDED.role, updated_at = now()
             WHERE admin_users.auth_source = EXCLUDED.auth_source
         RETURNING *",
    )
    .bind(username)
    .bind(role)
    .bind(source)
    .fetch_optional(&state.db)
    .await?;
    let user = user.ok_or_else(|| ApiError::forbidden(format!("user '{username}' exists with another login method")))?;
    if !user.enabled {
        return Err(ApiError::unauthorized("user disabled"));
    }
    Ok(user)
}

pub async fn login(
    State(state): State<AppState>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<LoginReq>,
) -> ApiResult<Json<Value>> {
    let ip = client_ip(&state, &headers, Some(&ConnectInfo(addr)));
    let username = req.username.trim().to_string();
    let user: Option<AdminUser> = sqlx::query_as("SELECT * FROM admin_users WHERE username = $1")
        .bind(&username)
        .fetch_optional(&state.db)
        .await?;
    let fail = |reason: &'static str| {
        let state = state.clone();
        let username = username.clone();
        let ip = ip.clone();
        async move {
            audit(&state, &username, "login_failed", "admin_user", None, json!({ "reason": reason }), ip).await;
            // Slow down brute force a little
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            ApiError::unauthorized("invalid username or password")
        }
    };
    let user = match user {
        Some(u) if u.auth_source == "local" => {
            if !(u.enabled && crypto::verify_password(&req.password, &u.password_hash)) {
                return Err(fail("password").await);
            }
            u
        }
        Some(u) if u.auth_source == "oidc" => {
            let _ = u;
            return Err(ApiError::bad_request("this user signs in with SSO"));
        }
        // LDAP users (existing or new)
        _ => match &state.cfg.ldap {
            Some(cfg) if !req.password.is_empty() => match super::sso::ldap_authenticate(cfg, &username, &req.password).await {
                Ok(role) => upsert_external_user(&state, &username, &role, "ldap").await?,
                Err(e) => {
                    tracing::info!(user = %username, error = %e, "ldap login failed");
                    return Err(fail("ldap").await);
                }
            },
            _ => return Err(fail("unknown user").await),
        },
    };
    if user.totp_enabled {
        let Some(code) = req.otp.as_deref().filter(|c| !c.trim().is_empty()) else {
            return Ok(Json(json!({ "otp_required": true })));
        };
        let secret = user
            .totp_secret_enc
            .as_deref()
            .and_then(|e| state.secrets.decrypt_json(e).ok())
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_default();
        if !crate::totp::verify(&secret, code, Utc::now().timestamp()) {
            audit(&state, &user.username, "login_failed", "admin_user", Some(user.id.to_string()), json!({ "reason": "otp" }), ip).await;
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            return Err(ApiError::unauthorized("invalid two-factor code"));
        }
    }
    let (token, exp) = issue_token(&state, &user)?;
    sqlx::query("UPDATE admin_users SET last_login_at = now() WHERE id = $1").bind(user.id).execute(&state.db).await?;
    audit(&state, &user.username, "login", "admin_user", Some(user.id.to_string()), json!({ "source": user.auth_source }), ip).await;
    Ok(Json(json!({ "token": token, "username": user.username, "role": user.role, "expires_at": exp })))
}

/// Login methods available (for the login page).
pub async fn methods(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "local": true,
        "ldap": state.cfg.ldap.is_some(),
        "oidc": state.cfg.oidc.as_ref().map(|o| json!({ "label": o.button_label, "url": "/api/auth/oidc/start" })),
    }))
}

// ---------------------------------------------------------------------------
// Two-factor authentication (TOTP)
// ---------------------------------------------------------------------------

pub async fn totp_setup(State(state): State<AppState>, auth: AdminAuth) -> ApiResult<Json<Value>> {
    let enabled: bool = sqlx::query_scalar("SELECT totp_enabled FROM admin_users WHERE id = $1").bind(auth.id).fetch_one(&state.db).await?;
    if enabled {
        return Err(ApiError::bad_request("two-factor authentication is already enabled"));
    }
    let secret = crate::totp::new_secret();
    sqlx::query("UPDATE admin_users SET totp_secret_enc = $1, updated_at = now() WHERE id = $2")
        .bind(state.secrets.encrypt_json(&Value::String(secret.clone()))?)
        .bind(auth.id)
        .execute(&state.db)
        .await?;
    let url = crate::totp::otpauth_url("Notify Gateway", &auth.username, &secret);
    Ok(Json(json!({ "secret": secret, "otpauth_url": url, "qr_svg": crate::totp::qr_svg(&url) })))
}

#[derive(Deserialize)]
pub struct OtpReq {
    code: String,
}

async fn check_own_otp(state: &AppState, auth: &AdminAuth, code: &str) -> ApiResult<()> {
    let enc: Option<String> =
        sqlx::query_scalar("SELECT totp_secret_enc FROM admin_users WHERE id = $1").bind(auth.id).fetch_one(&state.db).await?;
    let secret = enc
        .and_then(|e| state.secrets.decrypt_json(&e).ok())
        .and_then(|v| v.as_str().map(str::to_string))
        .ok_or_else(|| ApiError::bad_request("call setup first"))?;
    if !crate::totp::verify(&secret, code, Utc::now().timestamp()) {
        return Err(ApiError::bad_request("invalid code"));
    }
    Ok(())
}

pub async fn totp_enable(State(state): State<AppState>, auth: AdminAuth, Json(req): Json<OtpReq>) -> ApiResult<Json<Value>> {
    check_own_otp(&state, &auth, &req.code).await?;
    sqlx::query("UPDATE admin_users SET totp_enabled = TRUE, updated_at = now() WHERE id = $1").bind(auth.id).execute(&state.db).await?;
    audit(&state, &auth.username, "enable_2fa", "admin_user", Some(auth.id.to_string()), json!({}), auth.ip).await;
    Ok(Json(json!({ "ok": true })))
}

pub async fn totp_disable(State(state): State<AppState>, auth: AdminAuth, Json(req): Json<OtpReq>) -> ApiResult<Json<Value>> {
    check_own_otp(&state, &auth, &req.code).await?;
    sqlx::query("UPDATE admin_users SET totp_enabled = FALSE, totp_secret_enc = NULL, updated_at = now() WHERE id = $1")
        .bind(auth.id)
        .execute(&state.db)
        .await?;
    audit(&state, &auth.username, "disable_2fa", "admin_user", Some(auth.id.to_string()), json!({}), auth.ip).await;
    Ok(Json(json!({ "ok": true })))
}

pub async fn me(State(state): State<AppState>, auth: AdminAuth) -> ApiResult<Json<Value>> {
    let (totp, source): (bool, String) =
        sqlx::query_as("SELECT totp_enabled, auth_source FROM admin_users WHERE id = $1").bind(auth.id).fetch_one(&state.db).await?;
    Ok(Json(json!({ "id": auth.id, "username": auth.username, "role": auth.role, "totp_enabled": totp, "auth_source": source })))
}

#[derive(Deserialize)]
pub struct ChangePasswordReq {
    old_password: String,
    new_password: String,
}

pub async fn change_password(
    State(state): State<AppState>,
    auth: AdminAuth,
    Json(req): Json<ChangePasswordReq>,
) -> ApiResult<Json<Value>> {
    if req.new_password.len() < 8 {
        return Err(ApiError::bad_request("password must be at least 8 characters"));
    }
    let (hash, source): (String, String) = sqlx::query_as("SELECT password_hash, auth_source FROM admin_users WHERE id = $1")
        .bind(auth.id)
        .fetch_one(&state.db)
        .await?;
    if source != "local" {
        return Err(ApiError::bad_request(format!("password is managed by {source}")));
    }
    if !crypto::verify_password(&req.old_password, &hash) {
        return Err(ApiError::bad_request("old password is incorrect"));
    }
    sqlx::query("UPDATE admin_users SET password_hash = $1, updated_at = now() WHERE id = $2")
        .bind(crypto::hash_password(&req.new_password)?)
        .bind(auth.id)
        .execute(&state.db)
        .await?;
    audit(&state, &auth.username, "change_password", "admin_user", Some(auth.id.to_string()), json!({}), auth.ip).await;
    Ok(Json(json!({ "ok": true })))
}

/// Create the first admin user from ADMIN_USERNAME / ADMIN_PASSWORD if none exists.
pub async fn bootstrap_admin(state: &AppState) -> anyhow::Result<()> {
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM admin_users").fetch_one(&state.db).await?;
    if count > 0 {
        return Ok(());
    }
    let Some(pw) = &state.cfg.admin_password else {
        tracing::warn!("no admin user exists; set ADMIN_PASSWORD to create '{}'", state.cfg.admin_username);
        return Ok(());
    };
    sqlx::query("INSERT INTO admin_users (username, password_hash, role) VALUES ($1, $2, 'admin')")
        .bind(&state.cfg.admin_username)
        .bind(crypto::hash_password(pw)?)
        .execute(&state.db)
        .await?;
    tracing::info!(username = %state.cfg.admin_username, "bootstrap admin user created");
    Ok(())
}
