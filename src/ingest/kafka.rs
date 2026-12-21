//! Kafka consumer (librdkafka). At-least-once: offsets are committed only after
//! the message has been persisted (or rejected and recorded).

use crate::config::KafkaConfig;
use crate::state::AppState;
use rdkafka::Message;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Headers;
use std::time::Duration;

pub async fn run(state: AppState, cfg: KafkaConfig, shutdown: tokio_util::sync::CancellationToken) {
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        if let Err(e) = consume(&state, &cfg, &shutdown).await {
            tracing::error!(error = %e, "kafka consumer error, reconnecting in 5s");
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                _ = shutdown.cancelled() => return,
            }
        }
    }
}

async fn consume(state: &AppState, cfg: &KafkaConfig, shutdown: &tokio_util::sync::CancellationToken) -> anyhow::Result<()> {
    let mut cc = ClientConfig::new();
    cc.set("bootstrap.servers", &cfg.brokers)
        .set("group.id", &cfg.group_id)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "30000");
    for (k, v) in &cfg.extra {
        cc.set(k, v);
    }
    let consumer: StreamConsumer = cc.create()?;
    let topics: Vec<&str> = cfg.topics.iter().map(String::as_str).collect();
    consumer.subscribe(&topics)?;
    tracing::info!(brokers = %cfg.brokers, topics = ?cfg.topics, "kafka consumer started");

    loop {
        let msg = tokio::select! {
            m = consumer.recv() => m?,
            _ = shutdown.cancelled() => return Ok(()),
        };
        let source = format!("kafka:{}", msg.topic());
        let payload = msg.payload().unwrap_or_default();
        let header_client = msg.headers().and_then(|h| {
            h.iter()
                .find(|x| x.key == "client")
                .and_then(|x| x.value)
                .map(|v| String::from_utf8_lossy(v).to_string())
        });
        // Retry the same message until it is persisted (keeps ordering & at-least-once).
        let mut delay = Duration::from_millis(500);
        loop {
            match crate::ingest::ingest_broker_message(state, &source, payload, header_client.clone()).await {
                Ok(()) => break,
                Err(e) => {
                    tracing::warn!(error = %e, "kafka: cannot ingest, retrying in {:?}", delay);
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = shutdown.cancelled() => return Ok(()),
                    }
                    delay = (delay * 2).min(Duration::from_secs(30));
                }
            }
        }
        consumer.commit_message(&msg, CommitMode::Async)?;
    }
}
