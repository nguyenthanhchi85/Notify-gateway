use crate::channels::{ProviderDeps, Registry};
use crate::config::Config;
use crate::crypto::SecretBox;
use crate::settings::Settings;
use crate::ratelimit::{AccountLimiter, ClientLimiter};
use sqlx::PgPool;
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Clone)]
pub struct AppState {
    pub cfg: Arc<Config>,
    pub db: PgPool,
    pub secrets: SecretBox,
    pub registry: Arc<Registry>,
    pub deps: ProviderDeps,
    /// Wakes the dispatcher when new work is inserted (same process).
    pub wake: Arc<Notify>,
    pub client_limiter: Arc<ClientLimiter>,
    pub account_limiter: Arc<AccountLimiter>,
    pub settings: Arc<Settings>,
}

impl AppState {
    pub fn new(cfg: Config, db: PgPool) -> anyhow::Result<Self> {
        let secrets = SecretBox::new(&cfg.master_key);
        let mut http = reqwest::Client::builder()
            .user_agent(concat!("notify-gateway/", env!("CARGO_PKG_VERSION")))
            .timeout(std::time::Duration::from_secs(cfg.http_timeout_secs))
            .connect_timeout(std::time::Duration::from_secs(10));
        if let Some(p) = &cfg.outbound_proxy {
            http = http.proxy(reqwest::Proxy::all(p)?);
        }
        let deps = ProviderDeps { http: http.build()?, db: db.clone(), secrets: secrets.clone() };
        Ok(Self {
            cfg: Arc::new(cfg),
            db,
            secrets,
            registry: Arc::new(Registry::new()),
            deps,
            wake: Arc::new(Notify::new()),
            client_limiter: Arc::new(ClientLimiter::default()),
            account_limiter: Arc::new(AccountLimiter::default()),
            settings: Arc::new(Settings::default()),
        })
    }
}
