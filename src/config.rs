use anyhow::{Context, Result, bail};
use std::env;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunMode {
    /// API + admin web + broker consumers + dispatcher in one process
    All,
    /// Only REST API / admin web
    Api,
    /// Only broker consumers (ingest)
    Ingest,
    /// Only dispatcher (sending workers)
    Worker,
}

impl RunMode {
    pub fn api(self) -> bool {
        matches!(self, RunMode::All | RunMode::Api)
    }
    pub fn ingest(self) -> bool {
        matches!(self, RunMode::All | RunMode::Ingest)
    }
    pub fn worker(self) -> bool {
        matches!(self, RunMode::All | RunMode::Worker)
    }
}

impl FromStr for RunMode {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        Ok(match s.to_ascii_lowercase().as_str() {
            "all" => RunMode::All,
            "api" => RunMode::Api,
            "ingest" => RunMode::Ingest,
            "worker" => RunMode::Worker,
            other => bail!("invalid RUN_MODE '{other}' (all|api|ingest|worker)"),
        })
    }
}

#[derive(Debug, Clone)]
pub struct KafkaConfig {
    pub brokers: String,
    pub topics: Vec<String>,
    pub group_id: String,
    /// Extra librdkafka properties: "security.protocol=SASL_SSL,sasl.mechanism=PLAIN,..."
    pub extra: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct RabbitConfig {
    pub url: String,
    pub queues: Vec<String>,
    pub prefetch: u16,
    pub declare_queues: bool,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub run_mode: RunMode,
    pub database_url: String,
    pub db_max_connections: u32,
    pub http_addr: String,
    pub master_key: [u8; 32],
    pub jwt_secret: String,
    pub jwt_ttl_hours: i64,
    pub admin_username: String,
    pub admin_password: Option<String>,

    pub kafka: Option<KafkaConfig>,
    pub rabbitmq: Option<RabbitConfig>,
    /// If true, broker messages must carry a known, enabled `client` code.
    pub broker_require_client: bool,

    pub worker_concurrency: usize,
    pub worker_batch_size: i64,
    pub poll_interval_ms: u64,
    pub lock_timeout_secs: i64,
    pub default_max_attempts: i32,
    pub retry_base_secs: i64,
    pub retry_max_secs: i64,
    pub retention_days: i64,

    /// Optional outbound proxy for all provider HTTP calls (egress control).
    pub outbound_proxy: Option<String>,
    pub http_timeout_secs: u64,
    /// Trust X-Forwarded-For / X-Real-IP (only when behind your own reverse proxy).
    pub trust_proxy_headers: bool,
}

fn var(name: &str) -> Option<String> {
    env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn var_or(name: &str, default: &str) -> String {
    var(name).unwrap_or_else(|| default.to_string())
}

fn parse_or<T: FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    match var(name) {
        Some(v) => v
            .parse::<T>()
            .map_err(|e| anyhow::anyhow!("invalid value for {name}: {e}")),
        None => Ok(default),
    }
}

fn bool_or(name: &str, default: bool) -> bool {
    match var(name) {
        Some(v) => matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"),
        None => default,
    }
}

fn list(name: &str) -> Vec<String> {
    var(name)
        .map(|v| {
            v.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

impl Config {
    pub fn from_env() -> Result<Self> {
        use base64::Engine;
        let master_key_b64 = var("MASTER_KEY").context(
            "MASTER_KEY is required (base64 of 32 random bytes, e.g. `openssl rand -base64 32`)",
        )?;
        let raw = base64::engine::general_purpose::STANDARD
            .decode(master_key_b64.trim())
            .context("MASTER_KEY must be base64")?;
        if raw.len() != 32 {
            bail!("MASTER_KEY must decode to exactly 32 bytes (got {})", raw.len());
        }
        let mut master_key = [0u8; 32];
        master_key.copy_from_slice(&raw);

        let jwt_secret = var("JWT_SECRET").context("JWT_SECRET is required")?;
        if jwt_secret.len() < 16 {
            bail!("JWT_SECRET must be at least 16 characters");
        }

        let kafka = if bool_or("KAFKA_ENABLED", false) {
            let extra = list("KAFKA_EXTRA_CONFIG")
                .into_iter()
                .filter_map(|kv| {
                    kv.split_once('=')
                        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                })
                .collect();
            Some(KafkaConfig {
                brokers: var_or("KAFKA_BROKERS", "localhost:9092"),
                topics: {
                    let t = list("KAFKA_TOPICS");
                    if t.is_empty() { vec!["notify.requests".into()] } else { t }
                },
                group_id: var_or("KAFKA_GROUP_ID", "notify-gateway"),
                extra,
            })
        } else {
            None
        };

        let rabbitmq = if bool_or("RABBITMQ_ENABLED", false) {
            Some(RabbitConfig {
                url: var_or("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/%2f"),
                queues: {
                    let q = list("RABBITMQ_QUEUES");
                    if q.is_empty() { vec!["notify.requests".into()] } else { q }
                },
                prefetch: parse_or("RABBITMQ_PREFETCH", 50)?,
                declare_queues: bool_or("RABBITMQ_DECLARE_QUEUES", true),
            })
        } else {
            None
        };

        Ok(Config {
            run_mode: parse_or("RUN_MODE", RunMode::All)?,
            database_url: var("DATABASE_URL").context("DATABASE_URL is required")?,
            db_max_connections: parse_or("DB_MAX_CONNECTIONS", 20)?,
            http_addr: var_or("HTTP_ADDR", "0.0.0.0:8080"),
            master_key,
            jwt_secret,
            jwt_ttl_hours: parse_or("JWT_TTL_HOURS", 12)?,
            admin_username: var_or("ADMIN_USERNAME", "admin"),
            admin_password: var("ADMIN_PASSWORD"),
            kafka,
            rabbitmq,
            broker_require_client: bool_or("BROKER_REQUIRE_CLIENT", true),
            worker_concurrency: parse_or("WORKER_CONCURRENCY", 32)?,
            worker_batch_size: parse_or("WORKER_BATCH_SIZE", 50)?,
            poll_interval_ms: parse_or("POLL_INTERVAL_MS", 1000)?,
            lock_timeout_secs: parse_or("LOCK_TIMEOUT_SECONDS", 120)?,
            default_max_attempts: parse_or("DEFAULT_MAX_ATTEMPTS", 5)?,
            retry_base_secs: parse_or("RETRY_BASE_SECONDS", 10)?,
            retry_max_secs: parse_or("RETRY_MAX_SECONDS", 3600)?,
            retention_days: parse_or("RETENTION_DAYS", 180)?,
            outbound_proxy: var("OUTBOUND_PROXY"),
            http_timeout_secs: parse_or("HTTP_TIMEOUT_SECONDS", 30)?,
            trust_proxy_headers: bool_or("TRUST_PROXY_HEADERS", false),
        })
    }
}
