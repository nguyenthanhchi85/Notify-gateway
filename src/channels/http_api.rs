//! Generic HTTP API provider: integrate any SMS brandname gateway, Viber Business
//! Messages provider, email API, internal service... without writing code.
//!
//! url / headers / body are minijinja templates with variables:
//!   to, subject, text, format, data, id, config, secrets, attachments, webhook_url
//! Example body (JSON):
//!   {"phone": {{ to|tojson }}, "message": {{ text|tojson }}, "brandname": "MYBRAND", "apikey": {{ secrets.api_key|tojson }}}

use super::*;
use serde_json::json;

pub struct HttpApi;

fn json_pointer_str(v: &Value, path: &str) -> Option<String> {
    let p = if path.starts_with('/') { path.to_string() } else { format!("/{}", path.replace('.', "/")) };
    v.pointer(&p).map(|x| match x {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    })
}

#[async_trait]
impl Provider for HttpApi {
    fn supports_attachments(&self) -> bool {
        true
    }

    fn schema(&self) -> ProviderSchema {
        ProviderSchema {
            id: "http_api",
            name: "HTTP API (tuỳ biến)",
            channels: Channel::ALL.to_vec(),
            description: "Kết nối API bất kỳ (SMS brandname Viettel/VNPT/FPT/eSMS/SpeedSMS, Viber Business, email API, ...). URL, header và body là template; biến: to, subject, text, format, data, id, config, secrets.",
            recipient_hint: "Tuỳ nhà cung cấp (thường là số điện thoại)",
            config_fields: vec![
                Field::text("url", "URL", true),
                Field::text("method", "Method", false).options(&["POST", "GET", "PUT"]).default("POST"),
                Field::text("content_type", "Content type", false).options(&["json", "form"]).default("json"),
                Field::text("headers", "Headers (JSON object)", false)
                    .kind("textarea")
                    .help(r#"Ví dụ: {"Authorization": "Bearer {{ secrets.api_key }}"}"#),
                Field::text("body_template", "Body template (JSON)", false)
                    .kind("textarea")
                    .help(r#"Ví dụ: {"to": {{ to|tojson }}, "content": {{ text|tojson }}}"#),
                Field::text("success_path", "Success JSON path", false)
                    .help("Ví dụ: /code hoặc status. Bỏ trống = chỉ kiểm tra HTTP 2xx"),
                Field::text("success_value", "Success value", false).help("Ví dụ: 100, 0, success"),
                Field::text("message_id_path", "Message id JSON path", false),
                Field::text("dlr_id_path", "DLR: đường dẫn message id", false)
                    .help("Báo cáo giao tin (delivery report) gửi về /webhooks/<mã tài khoản>?token=... Ví dụ: /msgid hoặc id"),
                Field::text("dlr_status_path", "DLR: đường dẫn trạng thái", false).help("Ví dụ: /status"),
                Field::text("dlr_delivered_values", "DLR: giá trị = đã giao", false).help("Phân tách dấu phẩy, ví dụ: DELIVRD,1,delivered"),
                Field::text("dlr_failed_values", "DLR: giá trị = không giao được", false).help("Ví dụ: UNDELIV,FAILED,REJECTD,2"),
            ],
            secret_fields: vec![
                Field::secret("api_key", "API key", false),
                Field::secret("api_secret", "API secret", false),
                Field::secret("username", "Username", false),
                Field::secret("password", "Password", false),
            ],
        }
    }

    async fn send(&self, deps: &ProviderDeps, acc: &AccountCtx, msg: &OutMessage) -> Result<SendOk, SendError> {
        let ctx = json!({
            "to": msg.recipient,
            "subject": msg.subject,
            "text": msg.body,
            "format": msg.format,
            "data": msg.data,
            "id": msg.notification_id.to_string(),
            "config": acc.config,
            "secrets": acc.secrets,
            "attachments": msg.attachments.iter().map(|a| json!({
                "name": a.name,
                "content_type": a.content_type,
                "size": a.data.len(),
                "base64": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &a.data),
            })).collect::<Vec<_>>(),
            "webhook_url": acc.webhook_url,
        });
        let render = |src: &str| {
            crate::template::render_str(src, &ctx, false).map_err(|e| SendError::permanent(format!("http_api template: {e}")))
        };

        let url = render(&acc.require_cfg("url")?)?;
        let method = acc.cfg_str("method").unwrap_or_else(|| "POST".into()).to_uppercase();
        let method = reqwest::Method::from_bytes(method.as_bytes()).map_err(|_| SendError::permanent("invalid method"))?;
        let mut req = deps.http.request(method.clone(), &url);

        if let Some(h) = acc.cfg_str("headers") {
            let rendered = render(&h)?;
            let map: serde_json::Map<String, Value> = serde_json::from_str(&rendered)
                .map_err(|e| SendError::permanent(format!("headers must be a JSON object: {e}")))?;
            for (k, v) in map {
                req = req.header(k, v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string()));
            }
        }

        let body_src = acc
            .cfg_str("body_template")
            .unwrap_or_else(|| r#"{"to": {{ to|tojson }}, "subject": {{ subject|tojson }}, "text": {{ text|tojson }}}"#.into());
        let body = render(&body_src)?;
        let body_json: Value = serde_json::from_str(&body)
            .map_err(|e| SendError::permanent(format!("body_template did not produce valid JSON: {e}")))?;
        let as_form = acc.cfg_str("content_type").as_deref() == Some("form");
        req = if method == reqwest::Method::GET {
            let pairs: Vec<(String, String)> = body_json
                .as_object()
                .map(|m| m.iter().map(|(k, v)| (k.clone(), v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string()))).collect())
                .unwrap_or_default();
            req.query(&pairs)
        } else if as_form {
            let pairs: Vec<(String, String)> = body_json
                .as_object()
                .map(|m| m.iter().map(|(k, v)| (k.clone(), v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string()))).collect())
                .unwrap_or_default();
            req.form(&pairs)
        } else {
            req.json(&body_json)
        };

        let resp = req.send().await.map_err(|e| SendError::retryable(format!("http error: {}", e.without_url())))?;
        let (status, text, j) = read_json(resp).await?;
        if !status.is_success() {
            return Err(SendError::from_status(status, &text));
        }
        if let Some(path) = acc.cfg_str("success_path") {
            let actual = json_pointer_str(&j, &path);
            let expected = acc.cfg_str("success_value");
            let ok = match (&actual, &expected) {
                (Some(a), Some(e)) => a == e,
                (Some(a), None) => !a.is_empty() && a != "false" && a != "null",
                (None, _) => false,
            };
            if !ok {
                return Err(SendError::permanent(format!(
                    "provider rejected: {path}={}",
                    actual.unwrap_or_else(|| "<missing>".into())
                ))
                .with_response(text));
            }
        }
        Ok(SendOk {
            provider_message_id: acc.cfg_str("message_id_path").and_then(|p| json_pointer_str(&j, &p)),
            response: Some(truncate(&text, 2000)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pointer() {
        let v = json!({"a":{"b":100},"c":"x"});
        assert_eq!(json_pointer_str(&v, "/a/b").unwrap(), "100");
        assert_eq!(json_pointer_str(&v, "a.b").unwrap(), "100");
        assert_eq!(json_pointer_str(&v, "c").unwrap(), "x");
    }
}
