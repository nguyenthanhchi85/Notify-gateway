//! SMTP email (lettre). Transports are pooled and cached per account version.

use super::*;
use lettre::message::{Mailbox, MultiPart, SinglePart, header::ContentType};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};
use std::sync::Mutex;

type Transport = AsyncSmtpTransport<Tokio1Executor>;

#[derive(Default)]
pub struct Smtp {
    cache: Mutex<HashMap<i64, (String, Transport)>>,
}

impl Smtp {
    fn transport(&self, acc: &AccountCtx) -> Result<Transport, SendError> {
        let fingerprint = crate::crypto::sha256_hex(&format!("{}|{}", acc.config, acc.secrets));
        if let Some((fp, t)) = self.cache.lock().unwrap().get(&acc.id)
            && *fp == fingerprint {
                return Ok(t.clone());
            }
        let host = acc.require_cfg("host")?;
        let security = acc.cfg_str("security").unwrap_or_else(|| "starttls".into());
        let mut builder = match security.as_str() {
            "tls" => Transport::relay(&host),
            "none" => Ok(Transport::builder_dangerous(&host)),
            _ => Transport::starttls_relay(&host),
        }
        .map_err(|e| SendError::permanent(format!("smtp config: {e}")))?;
        if let Some(port) = acc.cfg_str("port").and_then(|p| p.parse::<u16>().ok()) {
            builder = builder.port(port);
        }
        if let (Some(u), Some(p)) = (acc.cfg_str("username"), acc.secret_str("password")) {
            builder = builder.credentials(Credentials::new(u, p));
        }
        let t = builder.timeout(Some(std::time::Duration::from_secs(30))).build();
        self.cache.lock().unwrap().insert(acc.id, (fingerprint, t.clone()));
        Ok(t)
    }
}

fn mailbox(email: &str, name: Option<String>) -> Result<Mailbox, SendError> {
    let addr = email
        .trim()
        .parse()
        .map_err(|e| SendError::permanent(format!("invalid email '{email}': {e}")))?;
    Ok(Mailbox::new(name, addr))
}

fn html_to_text(html: &str) -> String {
    let mut out = String::new();
    let mut in_tag = false;
    for c in html.chars() {
        match c {
            '<' => in_tag = true,
            '>' => in_tag = false,
            _ if !in_tag => out.push(c),
            _ => {}
        }
    }
    out
}

#[async_trait]
impl Provider for Smtp {
    fn schema(&self) -> ProviderSchema {
        ProviderSchema {
            id: "smtp",
            name: "Email SMTP",
            channels: vec![Channel::Email],
            description: "Gửi email qua SMTP (Gmail/Office365/Mail server nội bộ...). Có thể là tài khoản người dùng hoặc tài khoản dịch vụ.",
            recipient_hint: "Địa chỉ email",
            config_fields: vec![
                Field::text("host", "SMTP host", true),
                Field::text("port", "Port", false).kind("number").help("Mặc định: 587 (starttls), 465 (tls), 25 (none)"),
                Field::text("security", "Bảo mật", false).options(&["starttls", "tls", "none"]).default("starttls"),
                Field::text("username", "Username", false),
                Field::text("from_email", "From email", true),
                Field::text("from_name", "From name", false),
                Field::text("reply_to", "Reply-To", false),
            ],
            secret_fields: vec![Field::secret("password", "Password / App password", false)],
        }
    }

    async fn send(&self, _deps: &ProviderDeps, acc: &AccountCtx, msg: &OutMessage) -> Result<SendOk, SendError> {
        let from = mailbox(&acc.require_cfg("from_email")?, acc.cfg_str("from_name"))?;
        let to = mailbox(&msg.recipient, None)?;
        let mut builder = Message::builder()
            .from(from)
            .to(to)
            .subject(msg.subject.clone().unwrap_or_default())
            .message_id(Some(format!("<{}@notify-gateway>", msg.notification_id)));
        if let Some(r) = acc.cfg_str("reply_to") {
            builder = builder.reply_to(mailbox(&r, None)?);
        }
        let email = if msg.format == "html" {
            builder.multipart(MultiPart::alternative_plain_html(html_to_text(&msg.body), msg.body.clone()))
        } else {
            builder.singlepart(SinglePart::builder().header(ContentType::TEXT_PLAIN).body(msg.body.clone()))
        }
        .map_err(|e| SendError::permanent(format!("build email: {e}")))?;

        let transport = self.transport(acc)?;
        match transport.send(email).await {
            Ok(resp) => Ok(SendOk {
                provider_message_id: Some(format!("{}@notify-gateway", msg.notification_id)),
                response: Some(format!("{} {}", resp.code(), resp.message().collect::<Vec<_>>().join(" "))),
            }),
            Err(e) => {
                let retryable = !e.is_permanent();
                Err(SendError { retryable, message: format!("smtp: {e}"), response: None, retry_after: None })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn strip_html() {
        assert_eq!(super::html_to_text("<p>Hi <b>An</b></p>"), "Hi An");
    }
}
