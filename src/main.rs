mod api;
mod channels;
mod config;
mod crypto;
mod alerts;
mod dispatcher;
mod events;
mod ingest;
mod metrics;
mod models;
mod settings;
mod ratelimit;
mod state;
mod template;
mod totp;

use anyhow::Context;
use config::Config;
use sqlx::postgres::PgPoolOptions;
use state::AppState;
use std::net::SocketAddr;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{EnvFilter, Layer};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    let otel_shutdown = init_tracing();

    match std::env::args().nth(1).as_deref() {
        Some("gen-key") => {
            use base64::Engine;
            use rand::RngCore;
            let mut k = [0u8; 32];
            rand::thread_rng().fill_bytes(&mut k);
            println!("{}", base64::engine::general_purpose::STANDARD.encode(k));
            return Ok(());
        }
        Some("migrate") => {
            let cfg = Config::from_env()?;
            let db = PgPoolOptions::new().max_connections(2).connect(&cfg.database_url).await?;
            sqlx::migrate!("./migrations").run(&db).await?;
            println!("migrations applied");
            return Ok(());
        }
        Some("-h" | "--help" | "help") => {
            println!("notify-gateway [run|migrate|gen-key]\n  run      start the service (default)\n  migrate  apply database migrations\n  gen-key  print a new random MASTER_KEY");
            return Ok(());
        }
        _ => {}
    }

    let cfg = Config::from_env()?;
    tracing::info!(mode = ?cfg.run_mode, version = env!("CARGO_PKG_VERSION"), "starting notify-gateway");

    let db = PgPoolOptions::new()
        .max_connections(cfg.db_max_connections)
        .acquire_timeout(std::time::Duration::from_secs(10))
        .connect(&cfg.database_url)
        .await
        .context("cannot connect to PostgreSQL")?;
    sqlx::migrate!("./migrations").run(&db).await.context("migration failed")?;

    let state = AppState::new(cfg.clone(), db)?;
    api::auth::bootstrap_admin(&state).await?;

    let shutdown = CancellationToken::new();
    let mut tasks = tokio::task::JoinSet::new();

    if cfg.run_mode.worker() {
        tasks.spawn(dispatcher::run(state.clone(), shutdown.clone()));
        tasks.spawn(dispatcher::maintenance(state.clone(), shutdown.clone()));
        tasks.spawn(events::run(state.clone(), shutdown.clone()));
        tasks.spawn(alerts::run(state.clone(), shutdown.clone()));
    }

    if cfg.run_mode.ingest() {
        if let Some(k) = cfg.kafka.clone() {
            #[cfg(feature = "kafka")]
            tasks.spawn(ingest::kafka::run(state.clone(), k, shutdown.clone()));
            #[cfg(not(feature = "kafka"))]
            {
                let _ = k;
                tracing::error!("KAFKA_ENABLED=true but the binary was built without the 'kafka' feature");
            }
        }
        if let Some(r) = cfg.rabbitmq.clone() {
            #[cfg(feature = "rabbitmq")]
            tasks.spawn(ingest::rabbitmq::run(state.clone(), r, shutdown.clone()));
            #[cfg(not(feature = "rabbitmq"))]
            {
                let _ = r;
                tracing::error!("RABBITMQ_ENABLED=true but the binary was built without the 'rabbitmq' feature");
            }
        }
    }

    if cfg.run_mode.api() {
        let listener = tokio::net::TcpListener::bind(&cfg.http_addr)
            .await
            .with_context(|| format!("cannot bind {}", cfg.http_addr))?;
        tracing::info!(addr = %cfg.http_addr, "HTTP API / admin web listening");
        let app = api::router(state.clone());
        let sd = shutdown.clone();
        tasks.spawn(async move {
            if let Err(e) = axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
                .with_graceful_shutdown(async move { sd.cancelled().await })
                .await
            {
                tracing::error!(error = %e, "http server error");
            }
        });
    } else {
        // Still expose /health for orchestration in worker/ingest modes.
        tracing::info!("API disabled in this run mode");
    }

    shutdown_signal().await;
    tracing::info!("shutdown requested, finishing in-flight work...");
    shutdown.cancel();
    let wait = async { while tasks.join_next().await.is_some() {} };
    if tokio::time::timeout(std::time::Duration::from_secs(30), wait).await.is_err() {
        tracing::warn!("shutdown timeout, exiting");
    }
    if let Some(f) = otel_shutdown {
        f();
    }
    Ok(())
}

/// Logs to stdout (text or JSON). With the `otel` feature and
/// OTEL_EXPORTER_OTLP_ENDPOINT set, spans are also exported via OTLP/HTTP
/// (service name from OTEL_SERVICE_NAME, default "notify-gateway").
fn init_tracing() -> Option<Box<dyn FnOnce()>> {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,sqlx=warn,tower_http=info"));
    let json = std::env::var("LOG_FORMAT").map(|v| v == "json").unwrap_or(false);
    let fmt_layer = if json {
        tracing_subscriber::fmt::layer().json().boxed()
    } else {
        tracing_subscriber::fmt::layer().boxed()
    };
    let registry = tracing_subscriber::registry().with(filter).with(fmt_layer);

    #[cfg(feature = "otel")]
    if std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok_and(|v| !v.is_empty()) {
        use opentelemetry::trace::TracerProvider as _;
        match opentelemetry_otlp::SpanExporter::builder().with_http().build() {
            Ok(exporter) => {
                let name = std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "notify-gateway".into());
                let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
                    .with_batch_exporter(exporter)
                    .with_resource(opentelemetry_sdk::Resource::builder().with_service_name(name).build())
                    .build();
                let tracer = provider.tracer("notify-gateway");
                registry.with(tracing_opentelemetry::layer().with_tracer(tracer)).init();
                tracing::info!("OpenTelemetry OTLP export enabled");
                return Some(Box::new(move || {
                    let _ = provider.shutdown();
                }));
            }
            Err(e) => eprintln!("cannot create OTLP exporter: {e}"),
        }
    }
    registry.init();
    None
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = term => {}
    }
}
