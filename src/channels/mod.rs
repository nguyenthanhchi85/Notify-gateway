//! Channel providers: each provider knows how to send a message through one
//! external service (Telegram Bot API, Zalo OA, Viber Bot, SMTP, SMS APIs...).

pub mod email;
pub mod http_api;
pub mod sms;
pub mod telegram;
#[cfg(feature = "telegram-user")]
pub mod telegram_user;
pub mod viber;
pub mod zalo;

use crate::crypto::SecretBox;
use crate::models::Channel;
use async_trait::async_trait;
use serde::Serialize;
use serde_json::Value;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

/// The message, ready to send (template already rendered).
#[derive(Debug, Clone)]
pub struct OutMessage {
    pub notification_id: Uuid,
    pub recipient: String,
    pub subject: Option<String>,
    pub body: String,
    /// text | html | markdown
    pub format: String,
    /// Raw template data (used by template-based providers like Zalo ZNS)
    pub data: Value,
    pub provider_template_id: Option<String>,
    pub attachments: Vec<Attachment>,
}

#[derive(Debug, Clone)]
pub struct Attachment {
    pub name: String,
    pub content_type: String,
    pub data: Vec<u8>,
}

/// An account with decrypted secrets.
#[derive(Debug, Clone)]
pub struct AccountCtx {
    pub id: i64,
    pub code: String,
    #[allow(dead_code)]
    pub provider: String,
    pub config: Value,
    pub secrets: Value,
    /// Public URL where the provider can post delivery reports (if PUBLIC_BASE_URL is set)
    pub webhook_url: Option<String>,
}

impl AccountCtx {
    pub fn cfg_str(&self, key: &str) -> Option<String> {
        get_str(&self.config, key)
    }
    pub fn secret_str(&self, key: &str) -> Option<String> {
        get_str(&self.secrets, key)
    }
    pub fn cfg_bool(&self, key: &str) -> bool {
        match self.config.get(key) {
            Some(Value::Bool(b)) => *b,
            Some(Value::String(s)) => matches!(s.as_str(), "true" | "1" | "yes" | "on"),
            _ => false,
        }
    }
    pub fn require_cfg(&self, key: &str) -> Result<String, SendError> {
        self.cfg_str(key)
            .ok_or_else(|| SendError::permanent(format!("account config '{key}' is missing")))
    }
    pub fn require_secret(&self, key: &str) -> Result<String, SendError> {
        self.secret_str(key)
            .ok_or_else(|| SendError::permanent(format!("account secret '{key}' is missing")))
    }
}

pub fn get_str(v: &Value, key: &str) -> Option<String> {
    match v.get(key) {
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    }
}

#[derive(Debug, Clone, Default)]
pub struct SendOk {
    pub provider_message_id: Option<String>,
    pub response: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SendError {
    pub retryable: bool,
    pub message: String,
    pub response: Option<String>,
    /// Provider asked us to wait (seconds)
    pub retry_after: Option<u64>,
}

impl SendError {
    pub fn permanent(msg: impl Into<String>) -> Self {
        Self { retryable: false, message: msg.into(), response: None, retry_after: None }
    }
    pub fn retryable(msg: impl Into<String>) -> Self {
        Self { retryable: true, message: msg.into(), response: None, retry_after: None }
    }
    pub fn with_response(mut self, r: impl Into<String>) -> Self {
        self.response = Some(truncate(&r.into(), 4000));
        self
    }
    /// Classify by HTTP status: 408/429/5xx are retryable.
    pub fn from_status(status: reqwest::StatusCode, body: &str) -> Self {
        let retryable = status.as_u16() == 408 || status.as_u16() == 429 || status.is_server_error();
        Self {
            retryable,
            message: format!("HTTP {status}"),
            response: Some(truncate(body, 4000)),
            retry_after: None,
        }
    }
}

impl From<reqwest::Error> for SendError {
    fn from(e: reqwest::Error) -> Self {
        // Network errors / timeouts are retryable.
        SendError::retryable(format!("http error: {e}"))
    }
}

pub fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

/// Shared dependencies for providers.
#[derive(Clone)]
pub struct ProviderDeps {
    pub http: reqwest::Client,
    pub db: PgPool,
    pub secrets: SecretBox,
}

impl ProviderDeps {
    /// Persist (merged) secrets for an account, e.g. after an OAuth token refresh.
    pub async fn save_secrets(&self, account_id: i64, secrets: &Value) -> anyhow::Result<()> {
        let enc = self.secrets.encrypt_json(secrets)?;
        sqlx::query("UPDATE channel_accounts SET secrets_enc = $1, updated_at = now() WHERE id = $2")
            .bind(enc)
            .bind(account_id)
            .execute(&self.db)
            .await?;
        Ok(())
    }

    pub async fn load_secrets(&self, account_id: i64) -> anyhow::Result<Value> {
        let enc: Option<String> =
            sqlx::query_scalar("SELECT secrets_enc FROM channel_accounts WHERE id = $1")
                .bind(account_id)
                .fetch_one(&self.db)
                .await?;
        match enc {
            Some(e) => self.secrets.decrypt_json(&e),
            None => Ok(Value::Object(Default::default())),
        }
    }
}

// ---------------------------------------------------------------------------
// Provider schema (drives the admin web forms)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct Field {
    pub key: &'static str,
    pub label: &'static str,
    pub kind: &'static str, // text | number | bool | select | textarea | password
    pub required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default: Option<&'static str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub help: Option<&'static str>,
}

impl Field {
    pub fn text(key: &'static str, label: &'static str, required: bool) -> Self {
        Self { key, label, kind: "text", required, default: None, options: vec![], help: None }
    }
    pub fn secret(key: &'static str, label: &'static str, required: bool) -> Self {
        Self { kind: "password", ..Self::text(key, label, required) }
    }
    pub fn kind(mut self, kind: &'static str) -> Self {
        self.kind = kind;
        self
    }
    pub fn default(mut self, d: &'static str) -> Self {
        self.default = Some(d);
        self
    }
    pub fn options(mut self, o: &[&'static str]) -> Self {
        self.kind = "select";
        self.options = o.to_vec();
        self
    }
    pub fn help(mut self, h: &'static str) -> Self {
        self.help = Some(h);
        self
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ProviderSchema {
    pub id: &'static str,
    pub name: &'static str,
    pub channels: Vec<Channel>,
    pub description: &'static str,
    pub recipient_hint: &'static str,
    pub config_fields: Vec<Field>,
    pub secret_fields: Vec<Field>,
}

#[async_trait]
pub trait Provider: Send + Sync {
    fn schema(&self) -> ProviderSchema;
    fn supports_attachments(&self) -> bool {
        false
    }
    async fn send(
        &self,
        deps: &ProviderDeps,
        account: &AccountCtx,
        msg: &OutMessage,
    ) -> Result<SendOk, SendError>;
}

pub struct Registry {
    providers: HashMap<&'static str, Arc<dyn Provider>>,
}

impl Registry {
    pub fn new() -> Self {
        let list: Vec<Arc<dyn Provider>> = vec![
            Arc::new(telegram::TelegramBot),
            Arc::new(zalo::ZaloOa),
            Arc::new(zalo::ZaloZns),
            Arc::new(viber::ViberBot),
            Arc::new(email::Smtp::default()),
            Arc::new(sms::Twilio),
            Arc::new(http_api::HttpApi),
            #[cfg(feature = "telegram-user")]
            Arc::new(telegram_user::TelegramUser::default()),
        ];
        let providers = list.into_iter().map(|p| (p.schema().id, p)).collect();
        Self { providers }
    }

    pub fn get(&self, id: &str) -> Option<Arc<dyn Provider>> {
        self.providers.get(id).cloned()
    }

    pub fn schemas(&self) -> Vec<ProviderSchema> {
        let mut v: Vec<_> = self.providers.values().map(|p| p.schema()).collect();
        v.sort_by_key(|s| (s.channels.first().map(|c| c.as_str()), s.id));
        v
    }

    /// Validate an account's provider / channel / required fields.
    pub fn validate_account(
        &self,
        provider: &str,
        channel: Channel,
        config: &Value,
        secrets: &Value,
    ) -> Result<(), String> {
        let p = self.get(provider).ok_or_else(|| format!("unknown provider '{provider}'"))?;
        let s = p.schema();
        if !s.channels.contains(&channel) {
            return Err(format!("provider '{provider}' does not support channel '{channel}'"));
        }
        for f in s.config_fields.iter().filter(|f| f.required) {
            if get_str(config, f.key).is_none() && f.default.is_none() {
                return Err(format!("config field '{}' is required", f.key));
            }
        }
        for f in s.secret_fields.iter().filter(|f| f.required) {
            if get_str(secrets, f.key).is_none() {
                return Err(format!("secret field '{}' is required", f.key));
            }
        }
        Ok(())
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

/// Read a JSON response body as text and parse it (keeps the text for audit).
pub async fn read_json(resp: reqwest::Response) -> Result<(reqwest::StatusCode, String, Value), SendError> {
    let status = resp.status();
    let text = resp.text().await?;
    let json = serde_json::from_str::<Value>(&text).unwrap_or(Value::Null);
    Ok((status, text, json))
}

/// Normalise Vietnamese phone numbers: 0912345678 / +84912345678 -> 84912345678
pub fn normalize_vn_phone(p: &str) -> String {
    let digits: String = p.chars().filter(|c| c.is_ascii_digit()).collect();
    if let Some(rest) = digits.strip_prefix('0') {
        format!("84{rest}")
    } else {
        digits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phone() {
        assert_eq!(normalize_vn_phone("0912 345 678"), "84912345678");
        assert_eq!(normalize_vn_phone("+84912345678"), "84912345678");
    }

    #[test]
    fn trunc() {
        assert_eq!(truncate("xin chào", 5), "xin c…");
        assert_eq!(truncate("chào", 3), "ch…"); // must not split 'à'
    }

    #[test]
    fn registry_validation() {
        let r = Registry::new();
        let ok = r.validate_account(
            "telegram_bot",
            Channel::Telegram,
            &serde_json::json!({}),
            &serde_json::json!({"bot_token":"x"}),
        );
        assert!(ok.is_ok());
        assert!(r
            .validate_account("telegram_bot", Channel::Email, &serde_json::json!({}), &serde_json::json!({"bot_token":"x"}))
            .is_err());
        assert!(r
            .validate_account("telegram_bot", Channel::Telegram, &serde_json::json!({}), &serde_json::json!({}))
            .is_err());
    }
}
