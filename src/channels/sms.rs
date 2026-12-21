//! SMS providers. Vietnamese brandname SMS gateways (Viettel, VNPT, FPT, eSMS,
//! SpeedSMS...) all have different HTTP APIs: configure them with the generic
//! `http_api` provider. Twilio is provided here as a ready-made example.

use super::*;

pub struct Twilio;

#[async_trait]
impl Provider for Twilio {
    fn schema(&self) -> ProviderSchema {
        ProviderSchema {
            id: "twilio",
            name: "Twilio SMS",
            channels: vec![Channel::Sms],
            description: "Gửi SMS qua Twilio Programmable Messaging.",
            recipient_hint: "Số điện thoại định dạng E.164, ví dụ +84912345678",
            config_fields: vec![
                Field::text("api_base", "API base URL", false).default("https://api.twilio.com"),
                Field::text("account_sid", "Account SID", true),
                Field::text("from", "From (số gửi / sender id)", false),
                Field::text("messaging_service_sid", "Messaging Service SID", false),
            ],
            secret_fields: vec![Field::secret("auth_token", "Auth token", true)],
        }
    }

    async fn send(&self, deps: &ProviderDeps, acc: &AccountCtx, msg: &OutMessage) -> Result<SendOk, SendError> {
        let sid = acc.require_cfg("account_sid")?;
        let token = acc.require_secret("auth_token")?;
        let base = acc.cfg_str("api_base").unwrap_or_else(|| "https://api.twilio.com".into());
        let mut to = msg.recipient.trim().to_string();
        if to.starts_with('0') {
            to = format!("+{}", normalize_vn_phone(&to));
        }
        let mut form = vec![("To".to_string(), to), ("Body".to_string(), msg.body.clone())];
        if let Some(ms) = acc.cfg_str("messaging_service_sid") {
            form.push(("MessagingServiceSid".into(), ms));
        } else {
            form.push(("From".into(), acc.require_cfg("from")?));
        }
        if let Some(cb) = &acc.webhook_url {
            form.push(("StatusCallback".into(), cb.clone()));
        }
        let resp = deps
            .http
            .post(format!("{}/2010-04-01/Accounts/{}/Messages.json", base.trim_end_matches('/'), sid))
            .basic_auth(&sid, Some(token))
            .form(&form)
            .send()
            .await?;
        let (status, body, j) = read_json(resp).await?;
        if status.is_success() {
            return Ok(SendOk {
                provider_message_id: j["sid"].as_str().map(str::to_string),
                response: Some(truncate(&body, 2000)),
            });
        }
        let mut e = SendError::from_status(status, &body);
        if let Some(m) = j["message"].as_str() {
            e.message = format!("twilio {}: {m}", j["code"]);
        }
        Err(e)
    }
}
