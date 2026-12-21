//! Admin API: providers, channel accounts, templates, client apps, users, audit.

use super::auth::AdminAuth;
use super::{ApiError, ApiResult, audit};
use crate::channels::{OutMessage, ProviderSchema};
use crate::crypto;
use crate::models::{AdminUser, Channel, ChannelAccount, ClientApp, Template};
use crate::settings::TemplateApproval;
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
        .route("/api/accounts/{id}/register-webhook", post(register_webhook))
        .route("/api/accounts/{id}/telegram/{action}", post(telegram_login))
        .route("/api/templates/{id}/approve", post(approve_template))
        .route("/api/templates/{id}/reject", post(reject_template))
        .route("/api/users/{id}/reset-2fa", post(reset_2fa))
        .route("/api/suppressions", get(list_suppressions).post(add_suppressions))
        .route("/api/suppressions/{id}", axum::routing::delete(delete_suppression))
        .route("/api/settings/{key}", get(get_setting).put(put_setting))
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
    fallback_accounts: Vec<String>,
    /// URL to register at the provider for delivery reports (needs PUBLIC_BASE_URL)
    webhook_url: Option<String>,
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
    let webhook_url = crate::dispatcher::webhook_url(state, &a);
    AccountView {
        webhook_url,
        fallback_accounts: a.fallback_accounts,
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
    /// Accounts of the same channel tried in turn when this one fails
    #[serde(default)]
    fallback_accounts: Vec<String>,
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
    let fallback: Vec<String> =
        input.fallback_accounts.iter().map(|c| c.trim().to_string()).filter(|c| !c.is_empty() && *c != input.code).collect();
    for code in &fallback {
        let ch: Option<String> = sqlx::query_scalar("SELECT channel FROM channel_accounts WHERE code = $1").bind(code).fetch_optional(&state.db).await?;
        match ch {
            None => return Err(ApiError::bad_request(format!("fallback account '{code}' not found"))),
            Some(c) if c != channel.as_str() => return Err(ApiError::bad_request(format!("fallback account '{code}' is not a {channel} account"))),
            _ => {}
        }
    }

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
            "INSERT INTO channel_accounts (code, name, channel, provider, config, secrets_enc, is_default, enabled, rate_limit_per_sec, fallback_accounts)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$11) RETURNING *",
        ),
        Some(_) => sqlx::query_as(
            "UPDATE channel_accounts SET code=$1, name=$2, channel=$3, provider=$4, config=$5, secrets_enc=$6,
                    is_default=$7, enabled=$8, rate_limit_per_sec=$9, fallback_accounts=$11, updated_at=now()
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
    .bind(&fallback)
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
    /// transactional | marketing (marketing respects quiet hours)
    #[serde(default = "transactional")]
    category: String,
}

fn transactional() -> String {
    "transactional".into()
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
    if !["transactional", "marketing"].contains(&t.category.as_str()) {
        return Err(ApiError::bad_request("category must be transactional|marketing"));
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
    let approval: TemplateApproval = state.settings.get(&state.db, crate::settings::TEMPLATE_APPROVAL).await;
    let status = if approval.required { "pending" } else { "approved" };
    let row: Template = sqlx::query_as(
        "INSERT INTO templates (code, channel, name, subject, body, format, provider_template_id, sample_data, enabled,
                                category, approval_status, pending_by, pending_at, approved_by, approved_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,
                 CASE WHEN $11 = 'pending' THEN $12 END, CASE WHEN $11 = 'pending' THEN now() END,
                 CASE WHEN $11 = 'approved' THEN $12 END, CASE WHEN $11 = 'approved' THEN now() END) RETURNING *",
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
    .bind(&t.category)
    .bind(status)
    .bind(&auth.username)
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
    let approval: TemplateApproval = state.settings.get(&state.db, crate::settings::TEMPLATE_APPROVAL).await;
    if approval.required && old.approval_status == "approved" {
        // Maker-checker: keep sending the approved version until another admin approves the change.
        let row: Template = sqlx::query_as(
            "UPDATE templates SET pending_changes = $1, pending_by = $2, pending_at = now() WHERE id = $3 RETURNING *",
        )
        .bind(serde_json::to_value(&t).unwrap_or_default())
        .bind(&auth.username)
        .bind(id)
        .fetch_one(&state.db)
        .await?;
        audit(&state, &auth.username, "propose_change", "template", Some(id.to_string()), json!({"old": old, "new": t}), auth.ip).await;
        return Ok(Json(row));
    }
    let row = apply_template(&state, id, &t, None).await?;
    if approval.required {
        sqlx::query("UPDATE templates SET pending_by = $1, pending_at = now() WHERE id = $2").bind(&auth.username).bind(id).execute(&state.db).await?;
    }
    audit(&state, &auth.username, "update", "template", Some(id.to_string()),
        json!({"old": old, "new": t}), auth.ip).await;
    Ok(Json(row))
}

/// Write template content; `approved_by` = Some(..) marks it approved and clears pending changes.
async fn apply_template(state: &AppState, id: i64, t: &TemplateInput, approved_by: Option<&str>) -> ApiResult<Template> {
    let row: Template = sqlx::query_as(
        "UPDATE templates SET code=$1, channel=$2, name=$3, subject=$4, body=$5, format=$6, provider_template_id=$7,
                sample_data=$8, enabled=$9, category=$11, version = version + 1, updated_at = now(),
                approval_status = CASE WHEN $12::text IS NULL THEN approval_status ELSE 'approved' END,
                approved_by = COALESCE($12, approved_by),
                approved_at = CASE WHEN $12::text IS NULL THEN approved_at ELSE now() END,
                pending_changes = CASE WHEN $12::text IS NULL THEN pending_changes END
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
    .bind(&t.category)
    .bind(approved_by)
    .fetch_one(&state.db)
    .await?;
    Ok(row)
}

async fn approve_template(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Template>> {
    auth.require("admin")?;
    let t: Template = sqlx::query_as("SELECT * FROM templates WHERE id = $1").bind(id).fetch_one(&state.db).await?;
    if t.approval_status == "approved" && t.pending_changes.is_none() {
        return Err(ApiError::bad_request("nothing to approve"));
    }
    if t.pending_by.as_deref() == Some(auth.username.as_str()) {
        return Err(ApiError::forbidden("a change must be approved by another admin (maker-checker)"));
    }
    let row = match &t.pending_changes {
        Some(changes) => {
            let input: TemplateInput = serde_json::from_value(changes.clone()).map_err(|e| ApiError::bad_request(e.to_string()))?;
            check_template(&input)?;
            apply_template(&state, id, &input, Some(&auth.username)).await?
        }
        None => sqlx::query_as(
            "UPDATE templates SET approval_status = 'approved', approved_by = $1, approved_at = now(), updated_at = now()
             WHERE id = $2 RETURNING *",
        )
        .bind(&auth.username)
        .bind(id)
        .fetch_one(&state.db)
        .await?,
    };
    audit(&state, &auth.username, "approve", "template", Some(id.to_string()),
        json!({"code": row.code, "maker": t.pending_by, "changes": t.pending_changes}), auth.ip).await;
    Ok(Json(row))
}

async fn reject_template(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    auth.require("admin")?;
    let t: Template = sqlx::query_as("SELECT * FROM templates WHERE id = $1").bind(id).fetch_one(&state.db).await?;
    if t.pending_changes.is_some() {
        sqlx::query("UPDATE templates SET pending_changes = NULL, pending_by = NULL, pending_at = NULL WHERE id = $1")
            .bind(id)
            .execute(&state.db)
            .await?;
    } else if t.approval_status == "pending" {
        // never approved: drop the draft
        sqlx::query("DELETE FROM templates WHERE id = $1").bind(id).execute(&state.db).await?;
    } else {
        return Err(ApiError::bad_request("nothing to reject"));
    }
    audit(&state, &auth.username, "reject", "template", Some(id.to_string()),
        json!({"code": t.code, "maker": t.pending_by, "changes": t.pending_changes}), auth.ip).await;
    Ok(Json(json!({"ok": true})))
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
    /// Result callback (webhook) URL
    #[serde(default)]
    callback_url: Option<String>,
    /// HMAC secret: omitted/"" = keep, null... use clear_callback_secret to remove
    #[serde(default, skip_serializing)]
    callback_secret: Option<String>,
    #[serde(default)]
    clear_callback_secret: bool,
    #[serde(default = "default_events")]
    callback_events: Vec<String>,
    #[serde(default)]
    allow_attachments: bool,
    #[serde(default = "default_attach_bytes")]
    max_attachment_bytes: i32,
}

fn default_events() -> Vec<String> {
    ["sent", "failed", "delivered", "seen", "suppressed"].iter().map(|s| s.to_string()).collect()
}

fn default_attach_bytes() -> i32 {
    5 * 1024 * 1024
}

const EVENTS: [&str; 7] = ["sent", "failed", "delivered", "seen", "undelivered", "suppressed", "cancelled"];

/// (callback_url, secret_enc_or_keep) after validation
fn client_callback(state: &AppState, c: &ClientInput) -> ApiResult<(Option<String>, Option<String>)> {
    let url = c.callback_url.as_ref().map(|u| u.trim().to_string()).filter(|u| !u.is_empty());
    if let Some(u) = &url
        && !(u.starts_with("http://") || u.starts_with("https://")) {
            return Err(ApiError::bad_request("callback_url must be http(s)"));
        }
    for e in &c.callback_events {
        if !EVENTS.contains(&e.as_str()) {
            return Err(ApiError::bad_request(format!("unknown event '{e}'")));
        }
    }
    let secret = match c.callback_secret.as_deref().map(str::trim) {
        Some(s) if !s.is_empty() => Some(state.secrets.encrypt_json(&Value::String(s.to_string()))?),
        _ => None,
    };
    Ok((url, secret))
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
    let (cb_url, cb_secret) = client_callback(&state, &c)?;
    let key = crypto::generate_api_key();
    let row: ClientApp = sqlx::query_as(
        "INSERT INTO clients (code, name, description, api_key_prefix, api_key_hash, allowed_channels, allowed_accounts,
                              allowed_templates, allow_raw_content, ip_allowlist, rate_limit_per_min, max_recipients, enabled,
                              callback_url, callback_secret_enc, callback_events, allow_attachments, max_attachment_bytes)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18) RETURNING *",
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
    .bind(&cb_url)
    .bind(&cb_secret)
    .bind(&c.callback_events)
    .bind(c.allow_attachments)
    .bind(c.max_attachment_bytes.max(0))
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
    let (cb_url, cb_secret) = client_callback(&state, &c)?;
    let row: ClientApp = sqlx::query_as(
        "UPDATE clients SET code=$1, name=$2, description=$3, allowed_channels=$4, allowed_accounts=$5, allowed_templates=$6,
                allow_raw_content=$7, ip_allowlist=$8, rate_limit_per_min=$9, max_recipients=$10, enabled=$11,
                callback_url=$13, callback_secret_enc = CASE WHEN $18 THEN NULL ELSE COALESCE($14, callback_secret_enc) END,
                callback_events=$15, allow_attachments=$16, max_attachment_bytes=$17, updated_at=now()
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
    .bind(&cb_url)
    .bind(&cb_secret)
    .bind(&c.callback_events)
    .bind(c.allow_attachments)
    .bind(c.max_attachment_bytes.max(0))
    .bind(c.clear_callback_secret)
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


async fn reset_2fa(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    auth.require("admin")?;
    let name: String = sqlx::query_scalar(
        "UPDATE admin_users SET totp_enabled = FALSE, totp_secret_enc = NULL, updated_at = now() WHERE id = $1 RETURNING username",
    )
    .bind(id)
    .fetch_one(&state.db)
    .await?;
    audit(&state, &auth.username, "reset_2fa", "admin_user", Some(id.to_string()), json!({"username": name}), auth.ip).await;
    Ok(Json(json!({"ok": true})))
}

// ============================================================================
// Delivery-report webhook registration & Telegram user login
// ============================================================================

async fn register_webhook(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    auth.require("admin")?;
    let acc: ChannelAccount = sqlx::query_as("SELECT * FROM channel_accounts WHERE id = $1").bind(id).fetch_one(&state.db).await?;
    let url = crate::dispatcher::webhook_url(&state, &acc)
        .ok_or_else(|| ApiError::bad_request("PUBLIC_BASE_URL is not configured"))?;
    let ctx = crate::dispatcher::account_ctx(&state, &acc)?;
    let out = match acc.provider.as_str() {
        "viber_bot" => {
            let token = ctx.secret_str("auth_token").ok_or_else(|| ApiError::bad_request("auth_token missing"))?;
            let resp = state
                .deps
                .http
                .post("https://chatapi.viber.com/pa/set_webhook")
                .header("X-Viber-Auth-Token", token)
                .json(&json!({ "url": url, "event_types": ["delivered", "seen", "failed"], "send_name": false, "send_photo": false }))
                .send()
                .await
                .map_err(|e| ApiError(axum::http::StatusCode::BAD_GATEWAY, e.to_string()))?;
            let j: Value = resp.json().await.unwrap_or_default();
            if j["status"].as_i64() != Some(0) {
                return Err(ApiError(axum::http::StatusCode::BAD_GATEWAY, format!("viber: {}", j["status_message"])));
            }
            json!({ "ok": true, "url": url, "provider_response": j })
        }
        _ => json!({
            "ok": false,
            "url": url,
            "message": "Đăng ký URL này trong trang quản trị của nhà cung cấp (Zalo: Webhook của ứng dụng; SMS HTTP API: URL DLR; Twilio: tự gửi kèm mỗi tin)."
        }),
    };
    audit(&state, &auth.username, "register_webhook", "channel_account", Some(id.to_string()), json!({"code": acc.code}), auth.ip).await;
    Ok(Json(out))
}

#[derive(Deserialize, Default)]
struct TelegramLoginReq {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    password: Option<String>,
}

#[allow(unused_variables)]
async fn telegram_login(
    State(state): State<AppState>,
    auth: AdminAuth,
    Path((id, action)): Path<(i64, String)>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    #[cfg(feature = "telegram-user")]
    {
        use crate::channels::telegram_user as tg;
        if action != "status" {
            auth.require("admin")?;
        }
        let acc: ChannelAccount = sqlx::query_as("SELECT * FROM channel_accounts WHERE id = $1").bind(id).fetch_one(&state.db).await?;
        if acc.provider != "telegram_user" {
            return Err(ApiError::bad_request("not a telegram_user account"));
        }
        let ctx = crate::dispatcher::account_ctx(&state, &acc)?;
        let req: TelegramLoginReq = serde_json::from_slice(&body).unwrap_or_default();
        let r = match action.as_str() {
            "status" => tg::status(&state.deps, &ctx).await,
            "start" => tg::login_start(&state.deps, &ctx).await,
            "code" => tg::login_code(&state.deps, &ctx, req.code.as_deref().unwrap_or("")).await,
            "password" => tg::login_password(&state.deps, &ctx, req.password.as_deref().unwrap_or("")).await,
            "logout" => tg::logout(&state.deps, &ctx).await,
            _ => return Err(ApiError::not_found()),
        }
        .map_err(ApiError::bad_request)?;
        if action != "status" {
            audit(&state, &auth.username, &format!("telegram_{action}"), "channel_account", Some(id.to_string()),
                json!({"code": acc.code, "state": r.state}), auth.ip).await;
        }
        Ok(Json(serde_json::to_value(r).unwrap_or_default()))
    }
    #[cfg(not(feature = "telegram-user"))]
    Err(ApiError::bad_request("built without the telegram-user feature"))
}

// ============================================================================
// Suppressions (blacklist / opt-out)
// ============================================================================

#[derive(Serialize, sqlx::FromRow)]
struct SuppressionRow {
    id: i64,
    channel: Option<String>,
    recipient: String,
    reason: Option<String>,
    source: String,
    created_by: Option<String>,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
    created_at: chrono::DateTime<chrono::Utc>,
}

/// Insert (or refresh) suppressions; returns the number of rows written.
pub async fn insert_suppressions(
    state: &AppState,
    channel: Option<&str>,
    recipients: &[String],
    reason: &str,
    source: &str,
    created_by: Option<&str>,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
) -> ApiResult<u64> {
    let mut n = 0;
    let mut tx = state.db.begin().await?;
    for r in recipients.iter().map(|r| r.trim()).filter(|r| !r.is_empty()) {
        let res = sqlx::query(
            "INSERT INTO suppressions (channel, recipient, reason, source, created_by, expires_at) VALUES ($1,$2,$3,$4,$5,$6)
             ON CONFLICT (COALESCE(channel, '*'), recipient) DO UPDATE
                 SET reason = EXCLUDED.reason, source = EXCLUDED.source, expires_at = EXCLUDED.expires_at, created_at = now()",
        )
        .bind(channel)
        .bind(crate::ingest::normalize_recipient(r))
        .bind(reason)
        .bind(source)
        .bind(created_by)
        .bind(expires_at)
        .execute(&mut *tx)
        .await?;
        n += res.rows_affected();
    }
    tx.commit().await?;
    Ok(n)
}

#[derive(Deserialize)]
struct SuppressionFilter {
    #[serde(default)]
    q: Option<String>,
    #[serde(default)]
    page: Option<i64>,
    #[serde(default)]
    page_size: Option<i64>,
}

async fn list_suppressions(State(state): State<AppState>, _auth: AdminAuth, Query(f): Query<SuppressionFilter>) -> ApiResult<Json<Value>> {
    let (limit, offset) = Page { page: f.page, page_size: f.page_size }.limit_offset();
    let q = f.q.filter(|s| !s.trim().is_empty()).map(|s| {
        let t = s.trim();
        // phone fragments are stored normalised (0912... -> 84912...)
        let t = if t.starts_with('0') && t.chars().all(|c| c.is_ascii_digit()) { crate::channels::normalize_vn_phone(t) } else { t.to_lowercase() };
        format!("%{}%", t.replace('%', "\\%").replace('_', "\\_"))
    });
    let rows: Vec<SuppressionRow> = sqlx::query_as(
        "SELECT * FROM suppressions WHERE ($1::text IS NULL OR recipient LIKE $1) ORDER BY id DESC LIMIT $2 OFFSET $3",
    )
    .bind(&q)
    .bind(limit)
    .bind(offset)
    .fetch_all(&state.db)
    .await?;
    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM suppressions WHERE ($1::text IS NULL OR recipient LIKE $1)")
        .bind(&q)
        .fetch_one(&state.db)
        .await?;
    Ok(Json(json!({"items": rows, "total": total})))
}

#[derive(Deserialize)]
struct SuppressionInput {
    #[serde(default)]
    channel: Option<String>,
    /// One or more recipients (also accepts a newline separated `text` for bulk import)
    #[serde(default)]
    recipients: Vec<String>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

async fn add_suppressions(State(state): State<AppState>, auth: AdminAuth, Json(i): Json<SuppressionInput>) -> ApiResult<Json<Value>> {
    auth.require("operator")?;
    let channel = i.channel.filter(|c| !c.is_empty());
    if let Some(c) = &channel {
        c.parse::<Channel>().map_err(ApiError::bad_request)?;
    }
    let mut list = i.recipients;
    if let Some(t) = i.text {
        list.extend(t.split(['\n', ',', ';']).map(|s| s.trim().to_string()));
    }
    list.retain(|s| !s.is_empty());
    if list.is_empty() || list.len() > 100_000 {
        return Err(ApiError::bad_request("1-100000 recipients"));
    }
    let reason = i.reason.unwrap_or_else(|| "blacklisted".into());
    let n = insert_suppressions(&state, channel.as_deref(), &list, &reason, "admin", Some(&auth.username), i.expires_at).await?;
    audit(&state, &auth.username, "add", "suppression", None, json!({"channel": channel, "count": list.len(), "reason": reason}), auth.ip).await;
    Ok(Json(json!({"added": n})))
}

async fn delete_suppression(State(state): State<AppState>, auth: AdminAuth, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    auth.require("operator")?;
    let r: (Option<String>, String) = sqlx::query_as("DELETE FROM suppressions WHERE id = $1 RETURNING channel, recipient")
        .bind(id)
        .fetch_one(&state.db)
        .await?;
    audit(&state, &auth.username, "delete", "suppression", Some(id.to_string()), json!({"channel": r.0, "recipient": r.1}), auth.ip).await;
    Ok(Json(json!({"ok": true})))
}

// ============================================================================
// Settings (quiet hours, alerts, template approval)
// ============================================================================

fn setting_default(key: &str) -> Option<Value> {
    use crate::settings::*;
    Some(match key {
        QUIET_HOURS => serde_json::to_value(QuietHours::default()).ok()?,
        ALERTS => serde_json::to_value(Alerts::default()).ok()?,
        TEMPLATE_APPROVAL => serde_json::to_value(TemplateApproval::default()).ok()?,
        _ => return None,
    })
}

async fn get_setting(State(state): State<AppState>, _auth: AdminAuth, Path(key): Path<String>) -> ApiResult<Json<Value>> {
    let default = setting_default(&key).ok_or_else(ApiError::not_found)?;
    let mut v = state.settings.get_raw(&state.db, &key).await;
    if let (Some(d), Some(cur)) = (default.as_object(), v.as_object_mut()) {
        for (k, dv) in d {
            cur.entry(k.clone()).or_insert(dv.clone());
        }
    } else {
        v = default;
    }
    Ok(Json(v))
}

async fn put_setting(State(state): State<AppState>, auth: AdminAuth, Path(key): Path<String>, Json(v): Json<Value>) -> ApiResult<Json<Value>> {
    use crate::settings::*;
    auth.require("admin")?;
    setting_default(&key).ok_or_else(ApiError::not_found)?;
    let bad = |e: serde_json::Error| ApiError::bad_request(format!("invalid value: {e}"));
    // Validate by parsing into the typed struct, then store the normalised form.
    let normalised = match key.as_str() {
        QUIET_HOURS => {
            let q: QuietHours = serde_json::from_value(v).map_err(bad)?;
            q.validate().map_err(ApiError::bad_request)?;
            serde_json::to_value(q).unwrap_or_default()
        }
        ALERTS => serde_json::to_value(serde_json::from_value::<Alerts>(v).map_err(bad)?).unwrap_or_default(),
        _ => serde_json::to_value(serde_json::from_value::<TemplateApproval>(v).map_err(bad)?).unwrap_or_default(),
    };
    let old = state.settings.get_raw(&state.db, &key).await;
    state.settings.set(&state.db, &key, &normalised, &auth.username).await?;
    audit(&state, &auth.username, "update", "setting", Some(key), json!({"old": old, "new": normalised}), auth.ip).await;
    Ok(Json(normalised))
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
