//! RabbitMQ consumer (lapin). Manual ack after the message is persisted.

use crate::config::RabbitConfig;
use crate::state::AppState;
use futures::StreamExt;
use lapin::options::{BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicQosOptions, QueueDeclareOptions};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{Connection, ConnectionProperties};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub async fn run(state: AppState, cfg: RabbitConfig, shutdown: CancellationToken) {
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        if let Err(e) = consume(&state, &cfg, &shutdown).await {
            tracing::error!(error = %e, "rabbitmq consumer error, reconnecting in 5s");
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                _ = shutdown.cancelled() => return,
            }
        }
    }
}

async fn consume(state: &AppState, cfg: &RabbitConfig, shutdown: &CancellationToken) -> anyhow::Result<()> {
    let conn = Connection::connect(&cfg.url, ConnectionProperties::default()).await?;
    let channel = conn.create_channel().await?;
    channel.basic_qos(cfg.prefetch, BasicQosOptions::default()).await?;

    let mut streams = Vec::new();
    for q in &cfg.queues {
        if cfg.declare_queues {
            channel
                .queue_declare(q, QueueDeclareOptions { durable: true, ..Default::default() }, FieldTable::default())
                .await?;
        }
        let consumer = channel
            .basic_consume(q, &format!("notify-gateway-{q}"), BasicConsumeOptions::default(), FieldTable::default())
            .await?;
        streams.push(consumer.map(move |d| (q.clone(), d)).boxed());
    }
    tracing::info!(queues = ?cfg.queues, "rabbitmq consumer started");
    let mut merged = futures::stream::select_all(streams);

    loop {
        let next = tokio::select! {
            n = merged.next() => n,
            _ = shutdown.cancelled() => return Ok(()),
        };
        let Some((queue, delivery)) = next else {
            anyhow::bail!("rabbitmq consumer stream ended");
        };
        let delivery = delivery?;
        let source = format!("rabbitmq:{queue}");
        let header_client = delivery
            .properties
            .headers()
            .as_ref()
            .and_then(|h| h.inner().get("client").cloned())
            .and_then(|v| match v {
                AMQPValue::LongString(s) => Some(s.to_string()),
                AMQPValue::ShortString(s) => Some(s.to_string()),
                _ => None,
            })
            .or_else(|| delivery.properties.app_id().as_ref().map(|s| s.to_string()));

        match crate::ingest::ingest_broker_message(state, &source, &delivery.data, header_client).await {
            Ok(()) => delivery.acker.ack(BasicAckOptions::default()).await?,
            Err(e) => {
                tracing::warn!(error = %e, "rabbitmq: cannot ingest, requeue");
                tokio::time::sleep(Duration::from_secs(2)).await;
                delivery.acker.nack(BasicNackOptions { requeue: true, ..Default::default() }).await?;
            }
        }
    }
}
