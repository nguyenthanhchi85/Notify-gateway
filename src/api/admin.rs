//! Admin API: providers, channel accounts, templates, client apps, users, audit.

use super::auth::AdminAuth;
use super::{ApiError, ApiResult, audit};
use crate::channels::{OutMessage, ProviderSchema};
use crate::crypto;
use crate::models::{AdminUser, Channel, ChannelAccount, ClientApp, Template};
use crate::state::AppState;
use axum::extract::{Path, Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/providers", get(list_providers))
        .route("/api/accounts", get(list_accounts).post(create_account))
        .route("/api/accounts/{id}", get(get_account).put(update_account).delete(delete_account))
        .route("/api/accounts/{id}/test", post(test_account))
        .route("/api/templates", get(list_templates).post(create_template))
        .route("/api/templates/preview", post(preview_template))
        .route("/api/templates/{id}", get(get_template).put(update_template).delete(delete_template))
        .route("/api/clients", get(list_clients).post(create_client))
        .route("/api/clients/{id}", get(get_client).put(update_client).delete(delete_client))
        .route("/api/clients/{id}/rotate-key", post(rotate_client_key))
        .route("/api/users", get(list_users).post(create_user))
        .route("/api/users/{id}", axum::routing::put(update_user))
        .route("/api/audit", get(list_audit))
        .route("/api/rejects", get(list_rejects))
}

#[derive(Deserialize)]
pub struct Page {
    #[serde(default)]
    pub page: Option<i64>,
    #[serde(default)]
    pub page_size: Option<i64>,
}

impl Page {
    pub fn limit_offset(&self) -> (i64, i64) {
        let size = self.page_size.unwrap_or(50).clamp(1, 500);
        let page = self.page.unwrap_or(1).max(1);
        (size, (page - 1) * size)
    }
}

fn validate_code(code: &str) -> ApiResult<()> {
    let ok = !code.is_empty()
        && code.len() <= 64
        && code.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    if ok { Ok(()) } else { Err(ApiError::bad_request("code must be 1-64 chars [A-Za-z0-9-_.]")) }
}

async fn list_providers(State(state): State<AppState>, _auth: AdminAuth) -> Json<Vec<ProviderSchema>> {
    Json(state.registry.schemas())
}

// ============================================================================
// Channel accounts
// ============================================================================

#[derive(Serialize)]
struct AccountView {
    id: i64,
    code: String,
    name: String,
    channel: String,
    provider: String,
    config: Value,
    /// Names of secrets that are set (values are never returned)
    secret_keys: Vec<String>,
    is_default: bool,
    enabled: bool,
    rate_limit_per_sec: Option<i32>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: chrono::DateTime<chrono::Utc>,
}

fn account_view(state: &AppState, a: ChannelAccount) -> AccountView {
    let secret_keys = a
        .secrets_enc
        .as_deref()
        .and_then(|e| state.secrets.decrypt_json(e).ok())
        .and_then(|v| v.as_object().map(|m| {
            m.iter()
                .filter(|(k, v)| !k.ends_with("_expires_at") && !v.is_null() && v.as_str() != Some(""))
                .map(|(k, _)| k.clone())
                .collect()
        }))
        .unwrap_or_default();
    AccountView {
        id: a.id,
        code: a.code,
        name: a.name,
        channel: a.channel,
        provider: a.provider,
        config: a.config,
        secret_keys,
        is_default: a.is_default,
        enabled: a.enabled,
        rate_limit_per_sec: a.rate_limit_per_sec,
        created_at: a.created_at,
        updated_at: a.updated_at,
    }
}

#[derive(Deserialize)]
struct AccountInput {
    code: String,
    name: String,
    channel: String,
    provider: String,
    #[serde(default)]
    config: Map<String, Value>,
    /// Only keys present are changed: "" keeps the old value, null removes it.
    #[serde(default)]
    secrets: Map<String, Value>,
    #[serde(default)]
    is_default: bool,
    #[serde(default = "yes")]
    enabled: bool,
    #[serde(default)]
    rate_limit_per_sec: Option<i32>,
}

fn yes() -> bool {
    true
}

fn merge_secrets(mut current: Map<String, Value>, input: &Map<String, Value>) -> Map<String, Value> {
    for (k, v) in input {
        match v {
            Value::Null => {
                current.remove(k);
            }
            Value::String(s) if s.is_empty() => {}
            other => {
                current.insert(k.clone(), other.clone());
            }
        }
    }
    current
}

async fn save_account(state: &AppState, id: Option<i64>, input: AccountInput) -> ApiResult<ChannelAccount> {
    validate_code(&input.code)?;
    let channel: Channel = input.channel.parse().map_err(ApiError::bad_request)?;
    let existing: Option<ChannelAccount> = match id {
        Some(id) => Some(
            sqlx::query_as("SELECT * FROM channel_accounts WHERE id = $1").bind(id).fetch_one(&state.db).await?,
        ),
        None => None,
    };
    let current = existing
        .as_ref()
        .and_then(|a| a.secrets_enc.as_deref())
        .map(|e| state.secrets.decrypt_json(e))
        .transpose()?
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let secrets = Value::Object(merge_secrets(current, &input.secrets));
    // Drop empty config values
    let config: Map<String, Value> =
        input.config.into_iter().filter(|(_, v)| !(v.is_null() || v.as_str() == Some(""))).collect();
    let config = Value::Object(config);
    state
        .registry
        .validate_account(&input.provider, channel, &config, &secrets)
        .map_err(ApiError::bad_request)?;
    let enc = state.secrets.encrypt_json(&secrets)?;

    let mut tx = state.db.begin().await?;
    if input.is_default {
        sqlx::query("UPDATE channel_accounts SET is_default = FALSE WHERE channel = $1 AND id IS DISTINCT FROM $2")
            .bind(channel.as_str())
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    let row: ChannelAccount = match id {
        None => sqlx::query_as(
            "INSERT INTO channel_accounts (code, name, channel, provider, config, secrets_enc, is_default, enabled, rate_limit_per_sec)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING *",
        ),
        Some(_) => sqlx::query_as(
            "UPDATE channel_accounts SET code=$1, name=$2, channel=$3, provider=$4, config=$5, secrets_enc=$6,
                    is_default=$7, enabled=$8, rate_limit_per_sec=$9, updated_at=now()
             WHERE id = $10 RETURNING *",
        ),
    }
    .bind(&input.code)
    .bind(&input.name)
    .bind(channel.as_str())
    .bind(&input.provider)
    .bind(&config)
    .bind(enc)
    .bind(input.is_default)
    .bind(input.enabled)
    .bind(input.rate_limit_per_sec.filter(|r| *r > 0))
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(row)
}

async fn list_accounts(State(state): State<AppState>, _auth: AdminAuth) -> ApiResult<Json<Vec<AccountView>>> {
    let rows: Vec<ChannelAccount> =
        sqlx::query_as("SELECT * FROM channel_accounts ORDER BY channel, code").fetch_all(&state.db).await?;
    Ok(Json(rows.into_iter().map(|a| account_view(&state, a)).collect()))
}

async fn get_account(State(state): State<AppState>, _auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<AccountView>> {
    let a: ChannelAccount =
        sqlx::query_as("SELECT * FROM channel_accounts WHERE id = $1").bind(id).fetch_one(&state.db).await?;
    Ok(Json(account_view(&state, a)))
}

async fn create_account(
    State(state): State<AppState>,
    auth: AdminAuth,
    Json(input): Json<AccountInput>,
) -> ApiResult<Json<AccountView>> {
    auth.require("admin")?;
    let secret_keys: Vec<String> = input.secrets.keys().cloned().collect();
    let a = save_account(&state, None, input).await?;
    audit(&state, &auth.username, "create", "channel_account", Some(a.id.to_string()),
        json!({"code": a.code, "provider": a.provider, "config": a.config, "secrets_changed": secret_keys}), auth.ip.clone()).await;
    Ok(Json(account_view(&state, a)))
}

async fn update_account(
    State(state): State<AppState>,
    auth: AdminAuth,
    Path(id): Path<i64>,
    Json(input): Json<AccountInput>,
) -> ApiResult<Json<AccountView>> {
    auth.require("admin")?;
    let secret_keys: Vec<String> = input
        .secrets
        .iter()
        .filter(|(_, v)| v.as_str() != Some(""))
        .map(|(k, _)| k.clone())
        .collect();
    let a = save_account(&state, Some(id), input).await?;
    audit(&state, &auth.username, "update", "channel_account", Some(id.to_string()),
        json!({"code": a.code, "config": a.config, "enabled": a.enabled, "secrets_changed": secret_keys}), auth.ip.clone()).await;
    Ok(Json(account_view(&state, a)))
}

async fn delete_account(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    auth.require("admin")?;
    let code: String = sqlx::query_scalar("DELETE FROM channel_accounts WHERE id = $1 RETURNING code")
        .bind(id)
        .fetch_one(&state.db)
        .await?;
    audit(&state, &auth.username, "delete", "channel_account", Some(id.to_string()), json!({"code": code}), auth.ip).await;
    Ok(Json(json!({"ok": true})))
}

#[derive(Deserialize)]
struct TestReq {
    recipient: String,
    #[serde(default)]
    subject: Option<String>,
    #[serde(default)]
    body: Option<String>,
}

/// Send a test message immediately (synchronously) with this account.
async fn test_account(
    State(state): State<AppState>,
    auth: AdminAuth,
    Path(id): Path<i64>,
    Json(req): Json<TestReq>,
) -> ApiResult<Json<Value>> {
    auth.require("operator")?;
    let acc: ChannelAccount =
        sqlx::query_as("SELECT * FROM channel_accounts WHERE id = $1").bind(id).fetch_one(&state.db).await?;
    let provider = state.registry.get(&acc.provider).ok_or_else(|| ApiError::bad_request("unknown provider"))?;
    let ctx = crate::dispatcher::account_ctx(&state, &acc)?;
    let msg = OutMessage {
        notification_id: uuid::Uuid::new_v4(),
        recipient: req.recipient.clone(),
        subject: req.subject.or_else(|| Some("Notify Gateway test".into())),
        body: req.body.unwrap_or_else(|| format!("Tin nhắn thử từ Notify Gateway ({}) lúc {}", acc.code, chrono::Local::now().format("%H:%M:%S %d/%m/%Y"))),
        format: "text".into(),
        data: json!({}),
        provider_template_id: None,
        attachments: vec![],
    };
    let result = provider.send(&state.deps, &ctx, &msg).await;
    let out = match &result {
        Ok(ok) => json!({"success": true, "provider_message_id": ok.provider_message_id, "response": ok.response}),
        Err(e) => json!({"success": false, "error": e.message, "retryable": e.retryable, "response": e.response}),
    };
    audit(&state, &auth.username, "test_send", "channel_account", Some(id.to_string()),
        json!({"code": acc.code, "recipient": req.recipient, "success": result.is_ok()}), auth.ip).await;
    Ok(Json(out))
}

// ============================================================================
// Templates
// ============================================================================

#[derive(Deserialize, Serialize)]
struct TemplateInput {
    code: String,
    channel: String,
    name: String,
    #[serde(default)]
    subject: Option<String>,
    body: String,
    #[serde(default = "text_fmt")]
    format: String,
    #[serde(default)]
    provider_template_id: Option<String>,
    #[serde(default)]
    sample_data: Option<Value>,
    #[serde(default = "yes")]
    enabled: bool,
}

fn text_fmt() -> String {
    "text".into()
}

#[derive(Deserialize)]
struct TemplateFilter {
    #[serde(default)]
    channel: Option<String>,
}

async fn list_templates(
    State(state): State<AppState>,
    _auth: AdminAuth,
    Query(f): Query<TemplateFilter>,
) -> ApiResult<Json<Vec<Template>>> {
    let rows = sqlx::query_as("SELECT * FROM templates WHERE ($1::text IS NULL OR channel = $1) ORDER BY code, channel")
        .bind(f.channel.filter(|c| !c.is_empty()))
        .fetch_all(&state.db)
        .await?;
    Ok(Json(rows))
}

async fn get_template(State(state): State<AppState>, _auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Template>> {
    Ok(Json(sqlx::query_as("SELECT * FROM templates WHERE id = $1").bind(id).fetch_one(&state.db).await?))
}

fn check_template(t: &TemplateInput) -> ApiResult<()> {
    validate_code(&t.code)?;
    t.channel.parse::<Channel>().map_err(ApiError::bad_request)?;
    if !["text", "html", "markdown"].contains(&t.format.as_str()) {
        return Err(ApiError::bad_request("format must be text|html|markdown"));
    }
    crate::template::validate(&t.body).map_err(|e| ApiError::bad_request(e.to_string()))?;
    if let Some(s) = &t.subject {
        crate::template::validate(s).map_err(|e| ApiError::bad_request(format!("subject: {e}")))?;
    }
    if let Some(d) = &t.sample_data
        && !d.is_object() {
            return Err(ApiError::bad_request("sample_data must be a JSON object"));
        }
    Ok(())
}

async fn create_template(
    State(state): State<AppState>,
    auth: AdminAuth,
    Json(t): Json<TemplateInput>,
) -> ApiResult<Json<Template>> {
    auth.require("admin")?;
    check_template(&t)?;
    let row: Template = sqlx::query_as(
        "INSERT INTO templates (code, channel, name, subject, body, format, provider_template_id, sample_data, enabled)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING *",
    )
    .bind(&t.code)
    .bind(t.channel.to_lowercase())
    .bind(&t.name)
    .bind(t.subject.as_ref().filter(|s| !s.is_empty()))
    .bind(&t.body)
    .bind(&t.format)
    .bind(t.provider_template_id.as_ref().filter(|s| !s.is_empty()))
    .bind(t.sample_data.clone().unwrap_or_else(|| json!({})))
    .bind(t.enabled)
    .fetch_one(&state.db)
    .await?;
    audit(&state, &auth.username, "create", "template", Some(row.id.to_string()), serde_json::to_value(&t).unwrap_or_default(), auth.ip).await;
    Ok(Json(row))
}

async fn update_template(
    State(state): State<AppState>,
    auth: AdminAuth,
    Path(id): Path<i64>,
    Json(t): Json<TemplateInput>,
) -> ApiResult<Json<Template>> {
    auth.require("admin")?;
    check_template(&t)?;
    let old: Template = sqlx::query_as("SELECT * FROM templates WHERE id = $1").bind(id).fetch_one(&state.db).await?;
    let row: Template = sqlx::query_as(
        "UPDATE templates SET code=$1, channel=$2, name=$3, subject=$4, body=$5, format=$6, provider_template_id=$7,
                sample_data=$8, enabled=$9, version = version + 1, updated_at = now()
         WHERE id = $10 RETURNING *",
    )
    .bind(&t.code)
    .bind(t.channel.to_lowercase())
    .bind(&t.name)
    .bind(t.subject.as_ref().filter(|s| !s.is_empty()))
    .bind(&t.body)
    .bind(&t.format)
    .bind(t.provider_template_id.as_ref().filter(|s| !s.is_empty()))
    .bind(t.sample_data.clone().unwrap_or_else(|| json!({})))
    .bind(t.enabled)
    .bind(id)
    .fetch_one(&state.db)
    .await?;
    audit(&state, &auth.username, "update", "template", Some(id.to_string()),
        json!({"old": old, "new": t}), auth.ip).await;
    Ok(Json(row))
}

async fn delete_template(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    auth.require("admin")?;
    let old: Template = sqlx::query_as("DELETE FROM templates WHERE id = $1 RETURNING *").bind(id).fetch_one(&state.db).await?;
    audit(&state, &auth.username, "delete", "template", Some(id.to_string()), json!({"old": old}), auth.ip).await;
    Ok(Json(json!({"ok": true})))
}

#[derive(Deserialize)]
struct PreviewReq {
    #[serde(default)]
    subject: Option<String>,
    body: String,
    #[serde(default = "text_fmt")]
    format: String,
    #[serde(default)]
    data: Value,
}

async fn preview_template(_auth: AdminAuth, Json(req): Json<PreviewReq>) -> Json<Value> {
    let data = if req.data.is_object() { req.data } else { json!({}) };
    match crate::template::render(req.subject.as_deref(), &req.body, &req.format, &data) {
        Ok(r) => Json(json!({"ok": true, "subject": r.subject, "body": r.body})),
        Err(e) => Json(json!({"ok": false, "error": e.to_string()})),
    }
}

// ============================================================================
// Client applications
// ============================================================================

#[derive(Deserialize, Serialize)]
struct ClientInput {
    code: String,
    name: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    allowed_channels: Vec<String>,
    #[serde(default)]
    allowed_accounts: Vec<String>,
    #[serde(default)]
    allowed_templates: Vec<String>,
    #[serde(default)]
    allow_raw_content: bool,
    #[serde(default)]
    ip_allowlist: Vec<String>,
    #[serde(default)]
    rate_limit_per_min: Option<i32>,
    #[serde(default = "default_max_recipients")]
    max_recipients: i32,
    #[serde(default = "yes")]
    enabled: bool,
}

fn default_max_recipients() -> i32 {
    100
}

fn clean(v: &[String]) -> Vec<String> {
    v.iter().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect()
}

fn check_client(c: &ClientInput) -> ApiResult<()> {
    validate_code(&c.code)?;
    for ch in clean(&c.allowed_channels) {
        ch.parse::<Channel>().map_err(ApiError::bad_request)?;
    }
    for ip in clean(&c.ip_allowlist) {
        let net = ip.split('/').next().unwrap_or_default();
        if net.parse::<std::net::IpAddr>().is_err() {
            return Err(ApiError::bad_request(format!("invalid IP/CIDR '{ip}'")));
        }
    }
    Ok(())
}

async fn list_clients(State(state): State<AppState>, _auth: AdminAuth) -> ApiResult<Json<Vec<ClientApp>>> {
    Ok(Json(sqlx::query_as("SELECT * FROM clients ORDER BY code").fetch_all(&state.db).await?))
}

async fn get_client(State(state): State<AppState>, _auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<ClientApp>> {
    Ok(Json(sqlx::query_as("SELECT * FROM clients WHERE id = $1").bind(id).fetch_one(&state.db).await?))
}

async fn create_client(
    State(state): State<AppState>,
    auth: AdminAuth,
    Json(c): Json<ClientInput>,
) -> ApiResult<Json<Value>> {
    auth.require("admin")?;
    check_client(&c)?;
    let key = crypto::generate_api_key();
    let row: ClientApp = sqlx::query_as(
        "INSERT INTO clients (code, name, description, api_key_prefix, api_key_hash, allowed_channels, allowed_accounts,
                              allowed_templates, allow_raw_content, ip_allowlist, rate_limit_per_min, max_recipients, enabled)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) RETURNING *",
    )
    .bind(&c.code)
    .bind(&c.name)
    .bind(&c.description)
    .bind(&key[..12])
    .bind(crypto::sha256_hex(&key))
    .bind(clean(&c.allowed_channels).iter().map(|s| s.to_lowercase()).collect::<Vec<_>>())
    .bind(clean(&c.allowed_accounts))
    .bind(clean(&c.allowed_templates))
    .bind(c.allow_raw_content)
    .bind(clean(&c.ip_allowlist))
    .bind(c.rate_limit_per_min.filter(|r| *r > 0))
    .bind(c.max_recipients.max(1))
    .bind(c.enabled)
    .fetch_one(&state.db)
    .await?;
    audit(&state, &auth.username, "create", "client", Some(row.id.to_string()), serde_json::to_value(&c).unwrap_or_default(), auth.ip).await;
    // The plain API key is shown only once.
    Ok(Json(json!({"client": row, "api_key": key})))
}

async fn update_client(
    State(state): State<AppState>,
    auth: AdminAuth,
    Path(id): Path<i64>,
    Json(c): Json<ClientInput>,
) -> ApiResult<Json<ClientApp>> {
    auth.require("admin")?;
    check_client(&c)?;
    let row: ClientApp = sqlx::query_as(
        "UPDATE clients SET code=$1, name=$2, description=$3, allowed_channels=$4, allowed_accounts=$5, allowed_templates=$6,
                allow_raw_content=$7, ip_allowlist=$8, rate_limit_per_min=$9, max_recipients=$10, enabled=$11, updated_at=now()
         WHERE id = $12 RETURNING *",
    )
    .bind(&c.code)
    .bind(&c.name)
    .bind(&c.description)
    .bind(clean(&c.allowed_channels).iter().map(|s| s.to_lowercase()).collect::<Vec<_>>())
    .bind(clean(&c.allowed_accounts))
    .bind(clean(&c.allowed_templates))
    .bind(c.allow_raw_content)
    .bind(clean(&c.ip_allowlist))
    .bind(c.rate_limit_per_min.filter(|r| *r > 0))
    .bind(c.max_recipients.max(1))
    .bind(c.enabled)
    .bind(id)
    .fetch_one(&state.db)
    .await?;
    audit(&state, &auth.username, "update", "client", Some(id.to_string()), serde_json::to_value(&c).unwrap_or_default(), auth.ip).await;
    Ok(Json(row))
}

async fn delete_client(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    auth.require("admin")?;
    let code: String = sqlx::query_scalar("DELETE FROM clients WHERE id = $1 RETURNING code").bind(id).fetch_one(&state.db).await?;
    audit(&state, &auth.username, "delete", "client", Some(id.to_string()), json!({"code": code}), auth.ip).await;
    Ok(Json(json!({"ok": true})))
}

async fn rotate_client_key(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    auth.require("admin")?;
    let key = crypto::generate_api_key();
    let code: String = sqlx::query_scalar(
        "UPDATE clients SET api_key_prefix = $1, api_key_hash = $2, updated_at = now() WHERE id = $3 RETURNING code",
    )
    .bind(&key[..12])
    .bind(crypto::sha256_hex(&key))
    .bind(id)
    .fetch_one(&state.db)
    .await?;
    audit(&state, &auth.username, "rotate_key", "client", Some(id.to_string()), json!({"code": code}), auth.ip).await;
    Ok(Json(json!({"api_key": key})))
}

// ============================================================================
// Admin users
// ============================================================================

async fn list_users(State(state): State<AppState>, auth: AdminAuth) -> ApiResult<Json<Vec<AdminUser>>> {
    auth.require("admin")?;
    Ok(Json(sqlx::query_as("SELECT * FROM admin_users ORDER BY username").fetch_all(&state.db).await?))
}

#[derive(Deserialize)]
struct UserInput {
    username: Option<String>,
    password: Option<String>,
    role: Option<String>,
    enabled: Option<bool>,
}

async fn create_user(State(state): State<AppState>, auth: AdminAuth, Json(u): Json<UserInput>) -> ApiResult<Json<AdminUser>> {
    auth.require("admin")?;
    let username = u.username.filter(|s| !s.trim().is_empty()).ok_or_else(|| ApiError::bad_request("username required"))?;
    let password = u.password.filter(|p| p.len() >= 8).ok_or_else(|| ApiError::bad_request("password must be at least 8 characters"))?;
    let row: AdminUser = sqlx::query_as(
        "INSERT INTO admin_users (username, password_hash, role, enabled) VALUES ($1,$2,$3,$4) RETURNING *",
    )
    .bind(username.trim())
    .bind(crypto::hash_password(&password)?)
    .bind(u.role.unwrap_or_else(|| "viewer".into()))
    .bind(u.enabled.unwrap_or(true))
    .fetch_one(&state.db)
    .await?;
    audit(&state, &auth.username, "create", "admin_user", Some(row.id.to_string()), json!({"username": row.username, "role": row.role}), auth.ip).await;
    Ok(Json(row))
}

async fn update_user(
    State(state): State<AppState>,
    auth: AdminAuth,
    Path(id): Path<i64>,
    Json(u): Json<UserInput>,
) -> ApiResult<Json<AdminUser>> {
    auth.require("admin")?;
    if id == auth.id && (u.enabled == Some(false) || u.role.as_deref().is_some_and(|r| r != "admin")) {
        return Err(ApiError::bad_request("you cannot disable or demote yourself"));
    }
    let hash = match &u.password {
        Some(p) if p.len() >= 8 => Some(crypto::hash_password(p)?),
        Some(p) if !p.is_empty() => return Err(ApiError::bad_request("password must be at least 8 characters")),
        _ => None,
    };
    let row: AdminUser = sqlx::query_as(
        "UPDATE admin_users SET role = COALESCE($1, role), enabled = COALESCE($2, enabled),
                password_hash = COALESCE($3, password_hash), updated_at = now()
         WHERE id = $4 RETURNING *",
    )
    .bind(&u.role)
    .bind(u.enabled)
    .bind(hash)
    .bind(id)
    .fetch_one(&state.db)
    .await?;
    audit(&state, &auth.username, "update", "admin_user", Some(id.to_string()),
        json!({"role": u.role, "enabled": u.enabled, "password_changed": u.password.as_deref().is_some_and(|p| !p.is_empty())}), auth.ip).await;
    Ok(Json(row))
}

// ============================================================================
// Audit & rejects
// ============================================================================

#[derive(Serialize, sqlx::FromRow)]
struct AuditRow {
    id: i64,
    actor: String,
    action: String,
    entity: String,
    entity_id: Option<String>,
    detail: Value,
    ip: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
}

async fn list_audit(State(state): State<AppState>, auth: AdminAuth, Query(p): Query<Page>) -> ApiResult<Json<Vec<AuditRow>>> {
    auth.require("admin")?;
    let (limit, offset) = p.limit_offset();
    Ok(Json(
        sqlx::query_as("SELECT * FROM audit_logs ORDER BY id DESC LIMIT $1 OFFSET $2")
            .bind(limit)
            .bind(offset)
            .fetch_all(&state.db)
            .await?,
    ))
}

#[derive(Serialize, sqlx::FromRow)]
struct RejectRow {
    id: i64,
    source: String,
    client_code: Option<String>,
    source_ip: Option<String>,
    raw: String,
    error: String,
    created_at: chrono::DateTime<chrono::Utc>,
}

async fn list_rejects(State(state): State<AppState>, _auth: AdminAuth, Query(p): Query<Page>) -> ApiResult<Json<Vec<RejectRow>>> {
    let (limit, offset) = p.limit_offset();
    Ok(Json(
        sqlx::query_as("SELECT * FROM inbound_rejects ORDER BY id DESC LIMIT $1 OFFSET $2")
            .bind(limit)
            .bind(offset)
            .fetch_all(&state.db)
            .await?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge() {
        let cur: Map<String, Value> = serde_json::from_value(json!({"a":"1","b":"2"})).unwrap();
        let inp: Map<String, Value> = serde_json::from_value(json!({"a":"","b":null,"c":"3"})).unwrap();
        let m = merge_secrets(cur, &inp);
        assert_eq!(Value::Object(m), json!({"a":"1","c":"3"}));
    }
}
