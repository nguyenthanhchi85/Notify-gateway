use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use sqlx::FromRow;
use std::fmt;
use std::str::FromStr;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Channel {
    Telegram,
    Zalo,
    Viber,
    Email,
    Sms,
}

impl Channel {
    pub const ALL: [Channel; 5] = [
        Channel::Telegram,
        Channel::Zalo,
        Channel::Viber,
        Channel::Email,
        Channel::Sms,
    ];
    pub fn as_str(&self) -> &'static str {
        match self {
            Channel::Telegram => "telegram",
            Channel::Zalo => "zalo",
            Channel::Viber => "viber",
            Channel::Email => "email",
            Channel::Sms => "sms",
        }
    }
}

impl fmt::Display for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Channel {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "telegram" => Ok(Channel::Telegram),
            "zalo" => Ok(Channel::Zalo),
            "viber" => Ok(Channel::Viber),
            "email" | "mail" => Ok(Channel::Email),
            "sms" => Ok(Channel::Sms),
            other => Err(format!("unsupported channel '{other}'")),
        }
    }
}

// ---------------------------------------------------------------------------
// Inbound message (from Kafka / RabbitMQ / REST)
// ---------------------------------------------------------------------------

fn one_or_many<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        One(String),
        Many(Vec<String>),
    }
    Ok(match OneOrMany::deserialize(d)? {
        OneOrMany::One(s) => vec![s],
        OneOrMany::Many(v) => v,
    })
}

fn default_obj() -> Value {
    Value::Object(Default::default())
}

/// The message format producers send. See docs/03-dac-ta-api.md.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncomingMessage {
    /// Producer-side id; used for idempotency (same request_id + recipient = sent once).
    #[serde(default)]
    pub request_id: Option<String>,
    /// Client application code. Required for broker messages (REST derives it from the API key).
    #[serde(default)]
    pub client: Option<String>,
    pub channel: String,
    /// Channel account code; omitted = the channel's default account.
    #[serde(default)]
    pub account: Option<String>,
    /// Template code (recommended). If omitted, `body` is sent as-is.
    #[serde(default)]
    pub template: Option<String>,
    #[serde(alias = "to", alias = "recipient", deserialize_with = "one_or_many")]
    pub recipients: Vec<String>,
    #[serde(default = "default_obj")]
    pub data: Value,
    #[serde(default)]
    pub subject: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    /// text | html | markdown (only for raw body)
    #[serde(default)]
    pub format: Option<String>,
    /// 1 (highest) .. 9 (lowest), default 5
    #[serde(default)]
    pub priority: Option<i16>,
    /// Schedule the send for later (RFC3339)
    #[serde(default)]
    pub send_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub max_attempts: Option<i32>,
    #[serde(default = "default_obj")]
    pub metadata: Value,
}

// ---------------------------------------------------------------------------
// DB rows
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, FromRow, Serialize)]
pub struct AdminUser {
    pub id: i64,
    pub username: String,
    #[serde(skip)]
    pub password_hash: String,
    pub role: String,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
pub struct ClientApp {
    pub id: i64,
    pub code: String,
    pub name: String,
    pub description: Option<String>,
    pub api_key_prefix: Option<String>,
    #[serde(skip)]
    #[allow(dead_code)]
    pub api_key_hash: Option<String>,
    pub allowed_channels: Vec<String>,
    pub allowed_accounts: Vec<String>,
    pub allowed_templates: Vec<String>,
    pub allow_raw_content: bool,
    pub ip_allowlist: Vec<String>,
    pub rate_limit_per_min: Option<i32>,
    pub max_recipients: i32,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct ChannelAccount {
    pub id: i64,
    pub code: String,
    pub name: String,
    pub channel: String,
    pub provider: String,
    pub config: Value,
    pub secrets_enc: Option<String>,
    pub is_default: bool,
    pub enabled: bool,
    pub rate_limit_per_sec: Option<i32>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow, Serialize, Deserialize)]
pub struct Template {
    pub id: i64,
    pub code: String,
    pub channel: String,
    pub name: String,
    pub subject: Option<String>,
    pub body: String,
    pub format: String,
    pub provider_template_id: Option<String>,
    pub sample_data: Value,
    pub enabled: bool,
    pub version: i32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
pub struct Notification {
    pub id: Uuid,
    pub request_id: String,
    pub idempotency_key: String,
    pub client_code: Option<String>,
    pub source: String,
    pub source_ip: Option<String>,
    pub channel: String,
    pub account_code: Option<String>,
    pub account_id: Option<i64>,
    pub template_code: Option<String>,
    pub recipient: String,
    pub subject: Option<String>,
    pub body: Option<String>,
    pub format: String,
    pub data: Value,
    pub metadata: Value,
    pub priority: i16,
    pub status: String,
    pub attempts: i32,
    pub max_attempts: i32,
    pub send_at: Option<DateTime<Utc>>,
    pub next_attempt_at: DateTime<Utc>,
    pub locked_until: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub provider_message_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub sent_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
pub struct NotificationAttempt {
    pub id: i64,
    pub notification_id: Uuid,
    pub attempt_no: i32,
    pub account_id: Option<i64>,
    pub success: bool,
    pub retryable: bool,
    pub error: Option<String>,
    pub response: Option<String>,
    pub duration_ms: i32,
    pub created_at: DateTime<Utc>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_incoming_single_recipient() {
        let m: IncomingMessage = serde_json::from_str(
            r#"{"channel":"telegram","to":"12345","template":"otp","data":{"code":"9999"}}"#,
        )
        .unwrap();
        assert_eq!(m.recipients, vec!["12345"]);
        assert_eq!(m.data["code"], "9999");
        assert!(m.metadata.is_object());
    }

    #[test]
    fn parse_incoming_many() {
        let m: IncomingMessage = serde_json::from_str(
            r#"{"channel":"email","recipients":["a@x.vn","b@x.vn"],"subject":"Hi","body":"Hello","send_at":"2030-01-01T08:00:00+07:00"}"#,
        )
        .unwrap();
        assert_eq!(m.recipients.len(), 2);
        assert!(m.send_at.is_some());
        assert_eq!("EMAIL".parse::<Channel>().unwrap(), Channel::Email);
    }
}
