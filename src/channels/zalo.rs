//! Zalo Official Account (OA) API v3 and Zalo Notification Service (ZNS).
//!
//! - OA message (to a follower's user_id): POST https://openapi.zalo.me/v3.0/oa/message/{cs|transaction|promotion}
//! - ZNS (to a phone number, approved template): POST https://business.openapi.zalo.me/message/template
//! - Token refresh: POST https://oauth.zaloapp.com/v4/oa/access_token (refresh_token is single-use!)
//!
//! Note: Zalo has no official API for personal (user) accounts; only OA / ZNS are supported.

use super::*;
use chrono::Utc;
use serde_json::json;
use tokio::sync::Mutex;

const OA_BASE: &str = "https://openapi.zalo.me";
const ZNS_BASE: &str = "https://business.openapi.zalo.me";
const OAUTH_BASE: &str = "https://oauth.zaloapp.com";

/// Zalo error codes meaning "access token invalid/expired".
fn is_token_error(code: i64) -> bool {
    matches!(code, -216 | -124)
}

fn common_config() -> Vec<Field> {
    vec![
        Field::text("app_id", "App ID", false).help("Cần để tự động refresh access token"),
        Field::text("oauth_base", "OAuth base URL", false).default(OAUTH_BASE),
    ]
}

fn common_secrets() -> Vec<Field> {
    vec![
        Field::secret("access_token", "Access token", true),
        Field::secret("refresh_token", "Refresh token", false)
            .help("Gateway sẽ tự refresh và lưu token mới (refresh token chỉ dùng 1 lần)"),
        Field::secret("secret_key", "App secret key", false),
    ]
}

/// Serialises token refreshes per account (refresh tokens are single-use).
#[derive(Default)]
pub struct TokenManager {
    locks: std::sync::Mutex<HashMap<i64, Arc<Mutex<()>>>>,
}

impl TokenManager {
    fn lock_for(&self, id: i64) -> Arc<Mutex<()>> {
        self.locks.lock().unwrap().entry(id).or_default().clone()
    }

    /// Refresh the token unless another worker already did it. Returns the access token to use.
    pub async fn refresh(&self, deps: &ProviderDeps, acc: &AccountCtx, failed_token: &str) -> Result<String, SendError> {
        let lock = self.lock_for(acc.id);
        let _g = lock.lock().await;
        // Someone else may have refreshed while we waited.
        let mut secrets = deps
            .load_secrets(acc.id)
            .await
            .map_err(|e| SendError::retryable(format!("load secrets: {e}")))?;
        let current = get_str(&secrets, "access_token").unwrap_or_default();
        if !current.is_empty() && current != failed_token {
            return Ok(current);
        }
        let app_id = acc.cfg_str("app_id").ok_or_else(|| SendError::permanent("zalo access token expired and app_id is not configured"))?;
        let refresh_token = get_str(&secrets, "refresh_token").ok_or_else(|| SendError::permanent("zalo access token expired and no refresh_token"))?;
        let secret_key = get_str(&secrets, "secret_key").ok_or_else(|| SendError::permanent("zalo access token expired and no secret_key"))?;
        let base = acc.cfg_str("oauth_base").unwrap_or_else(|| OAUTH_BASE.into());

        let resp = deps
            .http
            .post(format!("{}/v4/oa/access_token", base.trim_end_matches('/')))
            .header("secret_key", secret_key)
            .form(&[("refresh_token", refresh_token.as_str()), ("app_id", app_id.as_str()), ("grant_type", "refresh_token")])
            .send()
            .await?;
        let (_status, body, j) = read_json(resp).await?;
        let new_access = j["access_token"].as_str().map(str::to_string);
        let Some(new_access) = new_access else {
            return Err(SendError::permanent("zalo token refresh failed").with_response(body));
        };
        secrets["access_token"] = json!(new_access);
        if let Some(rt) = j["refresh_token"].as_str() {
            secrets["refresh_token"] = json!(rt);
        }
        let expires_in = j["expires_in"]
            .as_i64()
            .or_else(|| j["expires_in"].as_str().and_then(|s| s.parse().ok()))
            .unwrap_or(90000);
        secrets["access_token_expires_at"] = json!((Utc::now() + chrono::Duration::seconds(expires_in)).to_rfc3339());
        deps.save_secrets(acc.id, &secrets)
            .await
            .map_err(|e| SendError::retryable(format!("save refreshed token: {e}")))?;
        tracing::info!(account = %acc.code, "zalo access token refreshed");
        Ok(new_access)
    }
}

/// Shared by OA and ZNS providers and the proactive refresher.
pub static TOKENS: std::sync::LazyLock<TokenManager> = std::sync::LazyLock::new(TokenManager::default);

/// Refresh the access token ahead of expiry (called by the maintenance loop).
/// Returns Ok(true) if refreshed, Ok(false) if not due / not refreshable.
pub async fn refresh_if_due(deps: &ProviderDeps, acc: &AccountCtx, within: chrono::Duration) -> Result<bool, SendError> {
    let Some(exp) = acc
        .secret_str("access_token_expires_at")
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(&s).ok())
    else {
        return Ok(false);
    };
    if exp.with_timezone(&Utc) > Utc::now() + within || acc.secret_str("refresh_token").is_none() {
        return Ok(false);
    }
    let current = acc.secret_str("access_token").unwrap_or_default();
    TOKENS.refresh(deps, acc, &current).await?;
    Ok(true)
}

/// POST JSON with the access_token header, refreshing the token once if needed.
async fn post_with_token(
    tokens: &TokenManager,
    deps: &ProviderDeps,
    acc: &AccountCtx,
    url: &str,
    payload: &Value,
) -> Result<(String, Value), SendError> {
    let mut token = acc.require_secret("access_token")?;
    for attempt in 0..2 {
        let resp = deps.http.post(url).header("access_token", &token).json(payload).send().await?;
        let (status, body, j) = read_json(resp).await?;
        if !status.is_success() && j.is_null() {
            return Err(SendError::from_status(status, &body));
        }
        let code = j["error"].as_i64().unwrap_or(-1);
        if code == 0 {
            return Ok((body, j));
        }
        if attempt == 0 && is_token_error(code) {
            token = tokens.refresh(deps, acc, &token).await?;
            continue;
        }
        let msg = j["message"].as_str().unwrap_or("unknown error");
        // Negative codes in the -1xx range are request/validation errors; treat
        // server/rate errors as retryable.
        let retryable = status.is_server_error() || matches!(code, -32 | -1 | -500);
        return Err(SendError {
            retryable,
            message: format!("zalo error {code}: {msg}"),
            response: None,
            retry_after: None,
        }
        .with_response(body));
    }
    Err(SendError::retryable("zalo: token refresh loop"))
}

// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct ZaloOa;

#[async_trait]
impl Provider for ZaloOa {
    fn schema(&self) -> ProviderSchema {
        let mut config = vec![
            Field::text("api_base", "API base URL", false).default(OA_BASE),
            Field::text("message_type", "Loại tin", false)
                .options(&["cs", "transaction", "promotion"])
                .default("cs")
                .help("cs = tin tư vấn (trong 7 ngày kể từ tương tác cuối của user)"),
        ];
        config.extend(common_config());
        ProviderSchema {
            id: "zalo_oa",
            name: "Zalo OA (tin nhắn OA)",
            channels: vec![Channel::Zalo],
            description: "Gửi tin nhắn từ Zalo Official Account tới người dùng đã quan tâm OA.",
            recipient_hint: "Zalo user_id (theo OA)",
            config_fields: config,
            secret_fields: common_secrets(),
        }
    }

    async fn send(&self, deps: &ProviderDeps, acc: &AccountCtx, msg: &OutMessage) -> Result<SendOk, SendError> {
        let base = acc.cfg_str("api_base").unwrap_or_else(|| OA_BASE.into());
        let kind = acc.cfg_str("message_type").unwrap_or_else(|| "cs".into());
        let url = format!("{}/v3.0/oa/message/{}", base.trim_end_matches('/'), kind);
        let mut text = msg.body.clone();
        if let Some(s) = &msg.subject {
            text = format!("{s}\n{text}");
        }
        let payload = json!({
            "recipient": { "user_id": msg.recipient },
            "message": { "text": truncate(&text, 2000) }
        });
        let (body, j) = post_with_token(&TOKENS, deps, acc, &url, &payload).await?;
        Ok(SendOk {
            provider_message_id: j["data"]["message_id"].as_str().map(str::to_string),
            response: Some(truncate(&body, 2000)),
        })
    }
}

// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct ZaloZns;

#[async_trait]
impl Provider for ZaloZns {
    fn schema(&self) -> ProviderSchema {
        let mut config = vec![
            Field::text("api_base", "ZNS API base URL", false).default(ZNS_BASE),
            Field::text("development_mode", "Development mode", false)
                .kind("bool")
                .help("Gửi ở chế độ development (chỉ tới SĐT quản trị OA)"),
        ];
        config.extend(common_config());
        ProviderSchema {
            id: "zalo_zns",
            name: "Zalo ZNS (thông báo qua SĐT)",
            channels: vec![Channel::Zalo],
            description: "Zalo Notification Service: gửi theo template đã được Zalo duyệt tới số điện thoại. Template trong gateway cần khai báo 'Provider template id' = template_id ZNS; dữ liệu `data` được gửi làm template_data.",
            recipient_hint: "Số điện thoại (0912345678 hoặc 84912345678)",
            config_fields: config,
            secret_fields: common_secrets(),
        }
    }

    async fn send(&self, deps: &ProviderDeps, acc: &AccountCtx, msg: &OutMessage) -> Result<SendOk, SendError> {
        let template_id = msg
            .provider_template_id
            .clone()
            .ok_or_else(|| SendError::permanent("ZNS requires a template with provider_template_id"))?;
        let base = acc.cfg_str("api_base").unwrap_or_else(|| ZNS_BASE.into());
        let url = format!("{}/message/template", base.trim_end_matches('/'));
        // ZNS template params must be strings
        let template_data: serde_json::Map<String, Value> = msg
            .data
            .as_object()
            .map(|m| {
                m.iter()
                    .map(|(k, v)| {
                        let s = match v {
                            Value::String(s) => s.clone(),
                            other => other.to_string(),
                        };
                        (k.clone(), Value::String(s))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let mut payload = json!({
            "phone": normalize_vn_phone(&msg.recipient),
            "template_id": template_id,
            "template_data": template_data,
            "tracking_id": msg.notification_id.to_string(),
        });
        if acc.cfg_bool("development_mode") {
            payload["mode"] = json!("development");
        }
        let (body, j) = post_with_token(&TOKENS, deps, acc, &url, &payload).await?;
        Ok(SendOk {
            provider_message_id: j["data"]["msg_id"].as_str().map(str::to_string),
            response: Some(truncate(&body, 2000)),
        })
    }
}
