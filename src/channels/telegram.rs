//! Telegram Bot API: https://core.telegram.org/bots/api#sendmessage

use super::*;
use serde_json::json;

pub struct TelegramBot;

const MAX_LEN: usize = 4096;

pub(crate) fn split_chunks(text: &str, max_chars: usize) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= max_chars {
        return vec![text.to_string()];
    }
    let mut out = Vec::new();
    let mut start = 0;
    while start < chars.len() {
        let mut end = (start + max_chars).min(chars.len());
        if end < chars.len() {
            // Prefer to cut at the last newline in the chunk
            if let Some(pos) = chars[start..end].iter().rposition(|c| *c == '\n')
                && pos > max_chars / 2 {
                    end = start + pos + 1;
                }
        }
        out.push(chars[start..end].iter().collect());
        start = end;
    }
    out
}

#[async_trait]
impl Provider for TelegramBot {
    fn schema(&self) -> ProviderSchema {
        ProviderSchema {
            id: "telegram_bot",
            name: "Telegram Bot",
            channels: vec![Channel::Telegram],
            description: "Gửi qua Telegram Bot API (tạo bot bằng @BotFather). Người nhận phải /start bot trước, hoặc bot được thêm vào group/channel.",
            recipient_hint: "chat_id (số, ví dụ 123456789 hoặc -100123... cho group/channel) hoặc @channel_username",
            config_fields: vec![
                Field::text("api_base", "API base URL", false)
                    .default("https://api.telegram.org")
                    .help("Đổi nếu dùng Local Bot API server / reverse proxy nội bộ"),
                Field::text("parse_mode", "Parse mode (ghi đè)", false)
                    .options(&["", "HTML", "Markdown", "MarkdownV2"]),
                Field::text("disable_web_page_preview", "Tắt preview link", false).kind("bool"),
                Field::text("message_thread_id", "Topic id (forum group)", false),
            ],
            secret_fields: vec![Field::secret("bot_token", "Bot token", true)],
        }
    }

    fn supports_attachments(&self) -> bool {
        true
    }

    async fn send(&self, deps: &ProviderDeps, acc: &AccountCtx, msg: &OutMessage) -> Result<SendOk, SendError> {
        let token = acc.require_secret("bot_token")?;
        let base = acc.cfg_str("api_base").unwrap_or_else(|| "https://api.telegram.org".into());
        let base = format!("{}/bot{}", base.trim_end_matches('/'), token);
        let parse_mode = acc.cfg_str("parse_mode").or_else(|| match msg.format.as_str() {
            "html" => Some("HTML".into()),
            "markdown" => Some("Markdown".into()),
            _ => None,
        });
        let thread_id = acc.cfg_str("message_thread_id").and_then(|t| t.parse::<i64>().ok());

        let mut text = msg.body.clone();
        if let Some(s) = &msg.subject {
            text = format!("{s}\n\n{text}");
        }

        let mut ids = Vec::new();
        let mut last_resp = String::new();
        let chunks = if text.trim().is_empty() && !msg.attachments.is_empty() { vec![] } else { split_chunks(&text, MAX_LEN) };
        let total_parts = chunks.len() + msg.attachments.len();

        for part in 0..total_parts {
            let req = if part < chunks.len() {
                let mut payload = json!({ "chat_id": msg.recipient, "text": chunks[part] });
                if let Some(pm) = &parse_mode {
                    payload["parse_mode"] = json!(pm);
                }
                if acc.cfg_bool("disable_web_page_preview") {
                    payload["link_preview_options"] = json!({ "is_disabled": true });
                }
                if let Some(t) = thread_id {
                    payload["message_thread_id"] = json!(t);
                }
                deps.http.post(format!("{base}/sendMessage")).json(&payload)
            } else {
                let a = &msg.attachments[part - chunks.len()];
                // Photos (<10MB, common formats) are shown inline; everything else as a document.
                let is_photo = matches!(a.content_type.as_str(), "image/jpeg" | "image/png" | "image/webp") && a.data.len() < 10_000_000;
                let (method, field) = if is_photo { ("sendPhoto", "photo") } else { ("sendDocument", "document") };
                let file = reqwest::multipart::Part::bytes(a.data.clone())
                    .file_name(a.name.clone())
                    .mime_str(&a.content_type)
                    .map_err(|e| SendError::permanent(format!("attachment content type: {e}")))?;
                let mut form = reqwest::multipart::Form::new().text("chat_id", msg.recipient.clone()).part(field, file);
                if let Some(t) = thread_id {
                    form = form.text("message_thread_id", t.to_string());
                }
                deps.http.post(format!("{base}/{method}")).multipart(form)
            };
            let resp = req.send().await.map_err(|e| {
                // Never leak the bot token (it is part of the URL) into logs/DB.
                SendError::retryable(format!("http error: {}", e.without_url()))
            })?;
            let (status, body, json) = read_json(resp).await?;
            last_resp = body.clone();
            if json["ok"].as_bool() == Some(true) {
                if let Some(id) = json["result"]["message_id"].as_i64() {
                    ids.push(id.to_string());
                }
                continue;
            }
            let code = json["error_code"].as_u64().unwrap_or(status.as_u16() as u64);
            let desc = json["description"].as_str().unwrap_or("unknown error");
            let mut err = SendError {
                retryable: code == 429 || code >= 500,
                message: format!("telegram {code}: {desc}"),
                response: None,
                retry_after: json["parameters"]["retry_after"].as_u64(),
            }
            .with_response(body);
            if !ids.is_empty() {
                // Partially delivered: do not retry (would duplicate the first parts)
                err.retryable = false;
                err.message = format!("{} (partially sent: {} part(s))", err.message, ids.len());
            }
            return Err(err);
        }
        Ok(SendOk { provider_message_id: Some(ids.join(",")), response: Some(truncate(&last_resp, 2000)) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks() {
        let s = "a".repeat(10000);
        let c = split_chunks(&s, 4096);
        assert_eq!(c.len(), 3);
        assert_eq!(c.iter().map(|x| x.len()).sum::<usize>(), 10000);
        assert_eq!(split_chunks("hi", 4096), vec!["hi"]);
    }
}
