//! Result events (outbox pattern): when a notification reaches a final state
//! (sent / failed / suppressed / cancelled) or a delivery report arrives
//! (delivered / seen / undelivered), an event row is written in the same
//! transaction. The publisher delivers it to:
//!   * the client's callback URL (HTTP POST, HMAC-SHA256 signed), and/or
//!   * the results Kafka topic / RabbitMQ queue (RESULTS_KAFKA_TOPIC / RESULTS_RABBITMQ_QUEUE).

use crate::state::AppState;
use chrono::Utc;
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use sqlx::{PgConnection, Postgres, Transaction};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_EVENT_ATTEMPTS: i32 = 12;

pub struct EventInfo {
    pub id: Uuid,
    pub request_id: String,
    pub client_code: Option<String>,
    pub channel: String,
    pub recipient: String,
    pub account_code: Option<String>,
    pub template_code: Option<String>,
    pub attempts: i32,
    pub error: Option<String>,
    pub provider_message_id: Option<String>,
    pub metadata: Value,
    pub parent_id: Option<Uuid>,
}

impl From<&crate::models::Notification> for EventInfo {
    fn from(n: &crate::models::Notification) -> Self {
        Self {
            id: n.id,
            request_id: n.request_id.clone(),
            client_code: n.client_code.clone(),
            channel: n.channel.clone(),
            recipient: n.recipient.clone(),
            account_code: n.account_code.clone(),
            template_code: n.template_code.clone(),
            attempts: n.attempts,
            error: n.last_error.clone(),
            provider_message_id: n.provider_message_id.clone(),
            metadata: n.metadata.clone(),
            parent_id: n.parent_id,
        }
    }
}

fn brokers_configured(state: &AppState) -> bool {
    state.cfg.results_kafka_topic.is_some() || state.cfg.results_rabbitmq_queue.is_some()
}

/// Write a result event in the caller's transaction (only if someone consumes it).
pub async fn emit(tx: &mut Transaction<'_, Postgres>, state: &AppState, info: &EventInfo, event: &str) -> sqlx::Result<()> {
    emit_conn(tx, state, info, event, json!({})).await
}

pub async fn emit_conn(conn: &mut PgConnection, state: &AppState, info: &EventInfo, event: &str, extra: Value) -> sqlx::Result<()> {
    let wants_webhook: bool = match &info.client_code {
        Some(code) => sqlx::query_scalar(
            "SELECT callback_url IS NOT NULL AND callback_url <> '' AND $2 = ANY(callback_events) FROM clients WHERE code = $1",
        )
        .bind(code)
        .bind(event)
        .fetch_optional(&mut *conn)
        .await?
        .unwrap_or(false),
        None => false,
    };
    if !wants_webhook && !brokers_configured(state) {
        return Ok(());
    }
    let mut payload = json!({
        "event": event,
        "notification_id": info.id,
        "request_id": info.request_id,
        "client": info.client_code,
        "channel": info.channel,
        "recipient": info.recipient,
        "account": info.account_code,
        "template": info.template_code,
        "attempts": info.attempts,
        "error": info.error,
        "provider_message_id": info.provider_message_id,
        "metadata": info.metadata,
        "parent_id": info.parent_id,
        "timestamp": Utc::now(),
    });
    if let (Some(p), Some(e)) = (payload.as_object_mut(), extra.as_object()) {
        for (k, v) in e {
            p.insert(k.clone(), v.clone());
        }
    }
    sqlx::query("INSERT INTO result_events (notification_id, client_code, event, payload) VALUES ($1, $2, $3, $4)")
        .bind(info.id)
        .bind(&info.client_code)
        .bind(event)
        .bind(payload)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub fn sign(secret: &str, timestamp: i64, body: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("hmac key");
    mac.update(format!("{timestamp}.{body}").as_bytes());
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

#[derive(sqlx::FromRow)]
struct EventRow {
    id: i64,
    client_code: Option<String>,
    event: String,
    payload: Value,
    attempts: i32,
}

struct Publisher {
    http: reqwest::Client,
    #[cfg(feature = "kafka")]
    kafka: Option<rdkafka::producer::FutureProducer>,
    #[cfg(feature = "rabbitmq")]
    rabbit: Option<(lapin::Connection, lapin::Channel)>,
}

impl Publisher {
    fn new(state: &AppState) -> Self {
        // Callbacks go to internal systems: never through the outbound proxy.
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(15))
            .user_agent(concat!("notify-gateway/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("http client");
        #[cfg(feature = "kafka")]
        let kafka = match (&state.cfg.results_kafka_topic, &state.cfg.kafka) {
            (Some(_), Some(k)) => {
                let mut cc = rdkafka::ClientConfig::new();
                cc.set("bootstrap.servers", &k.brokers).set("message.timeout.ms", "10000");
                for (key, v) in &k.extra {
                    cc.set(key, v);
                }
                match cc.create() {
                    Ok(p) => Some(p),
                    Err(e) => {
                        tracing::error!(error = %e, "cannot create Kafka producer for results");
                        None
                    }
                }
            }
            _ => None,
        };
        let _ = state;
        Self {
            http,
            #[cfg(feature = "kafka")]
            kafka,
            #[cfg(feature = "rabbitmq")]
            rabbit: None,
        }
    }

    async fn webhook(&self, state: &AppState, client_code: &str, event: &str, payload: &Value) -> Result<(), String> {
        let row: Option<(Option<String>, Option<String>, Vec<String>)> =
            sqlx::query_as("SELECT callback_url, callback_secret_enc, callback_events FROM clients WHERE code = $1")
                .bind(client_code)
                .fetch_optional(&state.db)
                .await
                .map_err(|e| format!("db: {e}"))?;
        let Some((Some(url), secret_enc, events)) = row else { return Ok(()) };
        if url.is_empty() || !events.iter().any(|e| e == event) {
            return Ok(());
        }
        let body = payload.to_string();
        let ts = Utc::now().timestamp();
        let mut req = self
            .http
            .post(&url)
            .header("content-type", "application/json")
            .header("x-notify-event", event)
            .header("x-notify-timestamp", ts.to_string());
        if let Some(enc) = secret_enc {
            let secret = state.secrets.decrypt_json(&enc).map_err(|e| e.to_string())?;
            if let Some(s) = secret.as_str() {
                req = req.header("x-notify-signature", sign(s, ts, &body));
            }
        }
        let resp = req.body(body).send().await.map_err(|e| format!("webhook: {e}"))?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(format!("webhook HTTP {}", resp.status()))
        }
    }

    #[allow(unused_variables)]
    async fn broker(&mut self, state: &AppState, payload: &Value) -> Result<(), String> {
        let key = payload["request_id"].as_str().unwrap_or_default().to_string();
        let body = payload.to_string();
        #[cfg(feature = "kafka")]
        if let (Some(topic), Some(p)) = (&state.cfg.results_kafka_topic, &self.kafka) {
            let rec = rdkafka::producer::FutureRecord::to(topic).key(&key).payload(&body);
            p.send(rec, Duration::from_secs(10)).await.map_err(|(e, _)| format!("kafka: {e}"))?;
        }
        #[cfg(feature = "rabbitmq")]
        if let (Some(queue), Some(r)) = (&state.cfg.results_rabbitmq_queue, &state.cfg.rabbitmq) {
            use lapin::options::{BasicPublishOptions, QueueDeclareOptions};
            if self.rabbit.as_ref().is_none_or(|(_, c)| !c.status().connected()) {
                let conn = lapin::Connection::connect(&r.url, lapin::ConnectionProperties::default())
                    .await
                    .map_err(|e| format!("rabbitmq: {e}"))?;
                let ch = conn.create_channel().await.map_err(|e| format!("rabbitmq: {e}"))?;
                ch.queue_declare(queue, QueueDeclareOptions { durable: true, ..Default::default() }, Default::default())
                    .await
                    .map_err(|e| format!("rabbitmq: {e}"))?;
                ch.confirm_select(Default::default()).await.map_err(|e| format!("rabbitmq: {e}"))?;
                self.rabbit = Some((conn, ch));
            }
            let (_, ch) = self.rabbit.as_ref().unwrap();
            let props = lapin::BasicProperties::default()
                .with_content_type("application/json".into())
                .with_delivery_mode(2);
            let confirm = ch
                .basic_publish("", queue, BasicPublishOptions::default(), body.as_bytes(), props)
                .await
                .map_err(|e| format!("rabbitmq: {e}"))?;
            confirm.await.map_err(|e| format!("rabbitmq: {e}"))?;
        }
        Ok(())
    }
}

pub async fn run(state: AppState, shutdown: CancellationToken) {
    let mut publisher = Publisher::new(&state);
    loop {
        let batch: Vec<EventRow> = match sqlx::query_as(
            "UPDATE result_events SET attempts = attempts + 1, next_attempt_at = now() + interval '60 seconds'
             WHERE id IN (SELECT id FROM result_events WHERE status = 'pending' AND next_attempt_at <= now()
                          ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED)
             RETURNING id, client_code, event, payload, attempts",
        )
        .fetch_all(&state.db)
        .await
        {
            Ok(b) => b,
            Err(e) => {
                tracing::error!(error = %e, "events: claim failed");
                vec![]
            }
        };
        let idle = batch.is_empty();
        for ev in batch {
            let mut result = Ok(());
            if let Some(code) = &ev.client_code {
                result = publisher.webhook(&state, code, &ev.event, &ev.payload).await;
            }
            // Broker publication is retried together with the webhook (at-least-once).
            if result.is_ok() {
                result = publisher.broker(&state, &ev.payload).await;
            }
            let q = match &result {
                Ok(()) => sqlx::query("UPDATE result_events SET status = 'done', last_error = NULL WHERE id = $1").bind(ev.id),
                Err(e) if ev.attempts >= MAX_EVENT_ATTEMPTS => {
                    tracing::warn!(id = ev.id, error = %e, "result event dropped after max attempts");
                    sqlx::query("UPDATE result_events SET status = 'failed', last_error = $2 WHERE id = $1").bind(ev.id).bind(e.clone())
                }
                Err(e) => {
                    let delay = crate::dispatcher::backoff_secs(ev.attempts, 5, 3600);
                    sqlx::query(
                        "UPDATE result_events SET last_error = $2, next_attempt_at = now() + make_interval(secs => $3) WHERE id = $1",
                    )
                    .bind(ev.id)
                    .bind(e.clone())
                    .bind(delay as f64)
                }
            };
            if let Err(e) = q.execute(&state.db).await {
                tracing::error!(error = %e, "events: update failed");
            }
            crate::metrics::METRICS.event(result.is_ok());
        }
        if idle {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                _ = shutdown.cancelled() => return,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn signature() {
        let s = super::sign("secret", 1700000000, "{}");
        assert!(s.starts_with("sha256="));
        assert_eq!(s.len(), 7 + 64);
        assert_eq!(s, super::sign("secret", 1700000000, "{}"));
        assert_ne!(s, super::sign("secret", 1700000001, "{}"));
    }
}
