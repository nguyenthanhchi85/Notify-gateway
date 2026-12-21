//! Viber REST Bot API: https://developers.viber.com/docs/api/rest-bot-api/#send-message
//! The receiver must be subscribed to the bot (has started a conversation).

use super::*;
use serde_json::json;

pub struct ViberBot;

const BASE: &str = "https://chatapi.viber.com";

#[async_trait]
impl Provider for ViberBot {
    fn schema(&self) -> ProviderSchema {
        ProviderSchema {
            id: "viber_bot",
            name: "Viber Bot",
            channels: vec![Channel::Viber],
            description: "Gửi qua Viber REST Bot API. Người nhận phải đã subscribe bot. (Viber Business Messages qua nhà cung cấp: dùng provider 'HTTP API').",
            recipient_hint: "Viber user id (receiver)",
            config_fields: vec![
                Field::text("api_base", "API base URL", false).default(BASE),
                Field::text("sender_name", "Tên người gửi", true),
                Field::text("sender_avatar", "Avatar URL", false),
            ],
            secret_fields: vec![Field::secret("auth_token", "Auth token", true)],
        }
    }

    async fn send(&self, deps: &ProviderDeps, acc: &AccountCtx, msg: &OutMessage) -> Result<SendOk, SendError> {
        let token = acc.require_secret("auth_token")?;
        let base = acc.cfg_str("api_base").unwrap_or_else(|| BASE.into());
        let mut sender = json!({ "name": acc.cfg_str("sender_name").unwrap_or_else(|| "Notify".into()) });
        if let Some(a) = acc.cfg_str("sender_avatar") {
            sender["avatar"] = json!(a);
        }
        let mut text = msg.body.clone();
        if let Some(s) = &msg.subject {
            text = format!("{s}\n{text}");
        }
        let payload = json!({
            "receiver": msg.recipient,
            "min_api_version": 1,
            "sender": sender,
            "tracking_data": msg.notification_id.to_string(),
            "type": "text",
            "text": truncate(&text, 7000),
        });
        let resp = deps
            .http
            .post(format!("{}/pa/send_message", base.trim_end_matches('/')))
            .header("X-Viber-Auth-Token", token)
            .json(&payload)
            .send()
            .await?;
        let (status, body, j) = read_json(resp).await?;
        if !status.is_success() {
            return Err(SendError::from_status(status, &body));
        }
        match j["status"].as_i64() {
            Some(0) => Ok(SendOk {
                provider_message_id: j["message_token"].as_i64().map(|t| t.to_string()),
                response: Some(truncate(&body, 2000)),
            }),
            Some(code) => {
                let m = j["status_message"].as_str().unwrap_or("error");
                // 12 = too many requests, 13 = internal error
                let retryable = matches!(code, 12 | 13);
                Err(SendError { retryable, message: format!("viber {code}: {m}"), response: None, retry_after: None }
                    .with_response(body))
            }
            None => Err(SendError::retryable("viber: unexpected response").with_response(body)),
        }
    }
}
