//! Telegram *user* account (MTProto, via the grammers library).
//!
//! Unlike the Bot API, a user account can message anyone by phone number or
//! username (subject to their privacy settings), so it must be used carefully:
//! Telegram limits unsolicited messages and may restrict the account.
//!
//! Login is interactive (phone -> code -> optional 2FA password) and is driven
//! from the admin web (see `api::admin` telegram_* endpoints). The session
//! (auth keys) is stored encrypted in `telegram_sessions`.
//!
//! Network: MTProto uses TCP directly to Telegram data centers (not HTTP), so
//! the egress firewall must allow the Telegram DC addresses, or the account can
//! be configured with a SOCKS5 proxy (`socks5_proxy`).

use super::{AccountCtx, OutMessage, Provider, ProviderDeps, ProviderSchema, SendError, SendOk};
use super::Field;
use crate::models::Channel;
use async_trait::async_trait;
use grammers_client::client::LoginToken;
use grammers_client::client::PasswordToken;
use grammers_client::sender::ConnectionParams;
use grammers_client::session::storages::MemorySession;
use grammers_client::session::types::{DcOption, PeerId, PeerInfo, UpdateState, UpdatesState};
use grammers_client::session::{BoxFuture, Session, SessionData};
use grammers_client::{Client, InvocationError, SenderPool, SignInError, tl};
use grammers_client::message::InputMessage;
use grammers_client::session::types::PeerRef;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

// ---------------------------------------------------------------------------
// Session persisted in PostgreSQL (encrypted)
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct Snapshot {
    home_dc: i32,
    dc_options: Vec<DcOption>,
}

/// In-memory session that remembers whether the auth keys / home DC changed.
struct DbSession {
    inner: MemorySession,
    dirty: AtomicBool,
    home_dc: std::sync::Mutex<i32>,
    dcs: std::sync::Mutex<HashMap<i32, DcOption>>,
}

impl DbSession {
    fn new(snapshot: Option<Snapshot>) -> Self {
        let mut data = SessionData::default();
        if let Some(s) = &snapshot {
            data.home_dc = s.home_dc;
            for o in &s.dc_options {
                data.dc_options.insert(o.id, o.clone());
            }
        }
        let home_dc = data.home_dc;
        let dcs = data.dc_options.clone();
        Self {
            inner: MemorySession::from(data),
            dirty: AtomicBool::new(false),
            home_dc: std::sync::Mutex::new(home_dc),
            dcs: std::sync::Mutex::new(dcs),
        }
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            home_dc: *self.home_dc.lock().unwrap(),
            dc_options: self.dcs.lock().unwrap().values().cloned().collect(),
        }
    }
}

impl Session for DbSession {
    type Error = grammers_client::session::storages::MemorySessionError;

    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        self.inner.home_dc_id()
    }
    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        *self.home_dc.lock().unwrap() = dc_id;
        self.dirty.store(true, Ordering::SeqCst);
        self.inner.set_home_dc_id(dc_id)
    }
    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, Self::Error> {
        self.inner.dc_option(dc_id)
    }
    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), Self::Error>> {
        self.dcs.lock().unwrap().insert(dc_option.id, dc_option.clone());
        self.dirty.store(true, Ordering::SeqCst);
        self.inner.set_dc_option(dc_option)
    }
    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, Self::Error>> {
        self.inner.peer(peer)
    }
    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), Self::Error>> {
        self.inner.cache_peer(peer)
    }
    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, Self::Error>> {
        self.inner.updates_state()
    }
    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, Result<(), Self::Error>> {
        self.inner.set_update_state(update)
    }
}

struct Conn {
    client: Client,
    session: Arc<DbSession>,
    runner: tokio::task::JoinHandle<()>,
    /// Signature of the settings used to open it (reconnect when changed)
    sig: String,
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.client.disconnect();
        self.runner.abort();
    }
}

struct PendingLogin {
    conn: Arc<Conn>,
    token: Option<LoginToken>,
    password: Option<PasswordToken>,
    started: Instant,
}

static CLIENTS: LazyLock<Mutex<HashMap<i64, Arc<Conn>>>> = LazyLock::new(Default::default);
static LOGINS: LazyLock<Mutex<HashMap<i64, PendingLogin>>> = LazyLock::new(Default::default);

fn settings(acc: &AccountCtx) -> Result<(i32, String, Option<String>), SendError> {
    let api_id: i32 = acc
        .require_cfg("api_id")?
        .parse()
        .map_err(|_| SendError::permanent("api_id must be a number"))?;
    let api_hash = acc.require_secret("api_hash")?;
    Ok((api_id, api_hash, acc.cfg_str("socks5_proxy")))
}

async fn load_snapshot(deps: &ProviderDeps, account_id: i64) -> anyhow::Result<Option<Snapshot>> {
    let enc: Option<String> = sqlx::query_scalar("SELECT session_enc FROM telegram_sessions WHERE account_id = $1")
        .bind(account_id)
        .fetch_optional(&deps.db)
        .await?;
    match enc {
        Some(e) => Ok(Some(serde_json::from_value(deps.secrets.decrypt_json(&e)?)?)),
        None => Ok(None),
    }
}

async fn save_session(deps: &ProviderDeps, account_id: i64, conn: &Conn, user_info: Option<Value>) -> anyhow::Result<()> {
    if !conn.session.dirty.swap(false, Ordering::SeqCst) && user_info.is_none() {
        return Ok(());
    }
    let enc = deps.secrets.encrypt_json(&serde_json::to_value(conn.session.snapshot())?)?;
    sqlx::query(
        "INSERT INTO telegram_sessions (account_id, session_enc, user_info) VALUES ($1, $2, COALESCE($3, '{}'::jsonb))
         ON CONFLICT (account_id) DO UPDATE SET session_enc = EXCLUDED.session_enc,
             user_info = COALESCE($3, telegram_sessions.user_info), updated_at = now()",
    )
    .bind(account_id)
    .bind(enc)
    .bind(user_info)
    .execute(&deps.db)
    .await?;
    Ok(())
}

async fn open(deps: &ProviderDeps, acc: &AccountCtx, fresh: bool) -> Result<Arc<Conn>, SendError> {
    let (api_id, _hash, proxy) = settings(acc)?;
    let sig = format!("{api_id}|{}", proxy.clone().unwrap_or_default());
    if !fresh {
        if let Some(c) = CLIENTS.lock().await.get(&acc.id) {
            if c.sig == sig && !c.runner.is_finished() {
                return Ok(c.clone());
            }
        }
    }
    let snapshot = if fresh {
        None
    } else {
        load_snapshot(deps, acc.id).await.map_err(|e| SendError::retryable(format!("telegram session: {e}")))?
    };
    let session = Arc::new(DbSession::new(snapshot));
    let params = ConnectionParams { proxy_url: proxy, ..Default::default() };
    let pool = SenderPool::with_configuration(session.clone(), api_id, params);
    let client = Client::new(pool.handle);
    drop(pool.updates); // updates are not used
    let runner = tokio::spawn(pool.runner.run());
    let conn = Arc::new(Conn { client, session, runner, sig });
    if !fresh {
        CLIENTS.lock().await.insert(acc.id, conn.clone());
    }
    Ok(conn)
}

fn map_err(e: InvocationError) -> SendError {
    match &e {
        InvocationError::Rpc(rpc) => {
            let msg = format!("telegram {}: {}", rpc.code, rpc.name);
            match rpc.name.as_str() {
                "FLOOD_WAIT" | "SLOWMODE_WAIT" | "FLOOD_PREMIUM_WAIT" => {
                    let mut err = SendError::retryable(msg);
                    err.retry_after = rpc.value.map(|v| v as u64);
                    err
                }
                "AUTH_KEY_UNREGISTERED" | "SESSION_REVOKED" | "USER_DEACTIVATED" | "USER_DEACTIVATED_BAN" | "AUTH_KEY_INVALID" => {
                    SendError::permanent(format!("{msg} (log in again from the admin web)"))
                }
                _ if rpc.code >= 500 => SendError::retryable(msg),
                _ => SendError::permanent(msg),
            }
        }
        _ => SendError::retryable(format!("telegram: {e}")),
    }
}

/// Resolve "@username", "+84..."/"0..." (imported as a contact) or a numeric id (cached peers only).
async fn resolve(client: &Client, session: &DbSession, recipient: &str) -> Result<PeerRef, SendError> {
    let r = recipient.trim();
    if let Some(u) = r.strip_prefix('@') {
        let peer = client
            .resolve_username(u)
            .await
            .map_err(map_err)?
            .ok_or_else(|| SendError::permanent(format!("username @{u} not found")))?;
        return peer
            .to_ref()
            .await
            .map_err(|e| SendError::retryable(format!("telegram: {e}")))?
            .ok_or_else(|| SendError::permanent(format!("@{u} cannot be messaged")));
    }
    let phone_like = r.starts_with('+') || (r.starts_with('0') && r.len() >= 9);
    if phone_like {
        let phone = format!("+{}", super::normalize_vn_phone(r));
        let res = client
            .invoke(&tl::functions::contacts::ImportContacts {
                contacts: vec![tl::enums::InputContact::InputPhoneContact(tl::types::InputPhoneContact {
                    client_id: rand::random::<i64>().abs(),
                    phone: phone.clone(),
                    first_name: phone.clone(),
                    last_name: String::new(),
                    note: None,
                })],
            })
            .await
            .map_err(map_err)?;
        let tl::enums::contacts::ImportedContacts::Contacts(c) = res;
        for u in c.users {
            if let tl::enums::User::User(u) = u {
                if let Some(hash) = u.access_hash {
                    return Ok(PeerRef::from(tl::types::InputPeerUser { user_id: u.id, access_hash: hash }));
                }
            }
        }
        return Err(SendError::permanent(format!("{phone} is not a Telegram user (or hides their number)")));
    }
    if let Ok(id) = r.parse::<i64>() {
        let peer_id = if id < 0 { PeerId::chat(-id) } else { PeerId::user(id) };
        if let Some(pid) = peer_id {
            if let Ok(Some(p)) = session.peer_ref(pid).await {
                return Ok(p);
            }
        }
        return Err(SendError::permanent(format!("unknown Telegram id {id}: use @username or a phone number")));
    }
    Err(SendError::permanent(format!("invalid recipient '{r}': use @username, phone number or id")))
}

#[derive(Default)]
pub struct TelegramUser;

#[async_trait]
impl Provider for TelegramUser {
    fn schema(&self) -> ProviderSchema {
        ProviderSchema {
            id: "telegram_user",
            name: "Telegram User (MTProto)",
            channels: vec![Channel::Telegram],
            description: "Gửi bằng tài khoản người dùng Telegram (không phải bot). Cần api_id/api_hash từ my.telegram.org; đăng nhập bằng mã OTP trên trang quản trị. Kết nối TCP tới DC Telegram hoặc qua SOCKS5.",
            recipient_hint: "@username, số điện thoại (+84...) hoặc id đã từng nhắn",
            config_fields: vec![
                Field::text("api_id", "API ID", true).kind("number").help("Lấy tại my.telegram.org > API development tools"),
                Field::text("phone", "Số điện thoại tài khoản", true).help("Định dạng quốc tế, ví dụ +84912345678"),
                Field::text("socks5_proxy", "SOCKS5 proxy", false).help("socks5://user:pass@host:port (nếu không mở firewall tới Telegram)"),
                Field::text("parse_mode", "Định dạng", false).options(&["", "markdown", "html"]),
            ],
            secret_fields: vec![Field::secret("api_hash", "API hash", true)],
        }
    }

    fn supports_attachments(&self) -> bool {
        true
    }

    async fn send(&self, deps: &ProviderDeps, acc: &AccountCtx, msg: &OutMessage) -> Result<SendOk, SendError> {
        let conn = open(deps, acc, false).await?;
        let client = &conn.client;
        if !client.is_authorized().await.map_err(map_err)? {
            return Err(SendError::permanent("telegram user account is not logged in (log in from the admin web)"));
        }
        let peer = resolve(client, &conn.session, &msg.recipient).await?;
        let mode = acc.cfg_str("parse_mode").unwrap_or_else(|| match msg.format.as_str() {
            "html" => "html".into(),
            "markdown" => "markdown".into(),
            _ => String::new(),
        });
        let text = |t: &str| match mode.as_str() {
            "html" => InputMessage::new().html(t),
            "markdown" => InputMessage::new().markdown(t),
            _ => InputMessage::new().text(t),
        };
        let mut ids = Vec::new();
        if msg.attachments.is_empty() || msg.body.chars().count() > 1024 {
            for chunk in super::telegram::split_chunks(&msg.body, 4000) {
                let m = client.send_message(peer, text(&chunk)).await.map_err(map_err)?;
                ids.push(m.id());
            }
        }
        for (i, a) in msg.attachments.iter().enumerate() {
            let mut cursor = std::io::Cursor::new(a.data.clone());
            let uploaded = client
                .upload_stream(&mut cursor, a.data.len(), a.name.clone())
                .await
                .map_err(|e| SendError::retryable(format!("telegram upload: {e}")))?;
            let caption = if i == 0 && msg.body.chars().count() <= 1024 { msg.body.as_str() } else { "" };
            let im = if a.content_type.starts_with("image/") && a.data.len() < 10 * 1024 * 1024 {
                text(caption).photo(uploaded)
            } else {
                text(caption).document(uploaded).mime_type(&a.content_type)
            };
            let m = client.send_message(peer, im).await.map_err(map_err)?;
            ids.push(m.id());
        }
        if let Err(e) = save_session(deps, acc.id, &conn, None).await {
            tracing::warn!(account = %acc.code, error = %e, "cannot persist telegram session");
        }
        Ok(SendOk {
            provider_message_id: ids.first().map(|i| i.to_string()),
            response: Some(json!({ "message_ids": ids }).to_string()),
        })
    }
}

// ---------------------------------------------------------------------------
// Interactive login (called from the admin API)
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
pub struct LoginStatus {
    /// code_sent | password_required | logged_in | logged_out
    pub state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

fn user_json(u: &grammers_client::peer::User) -> Value {
    json!({ "id": u.id().bare_id_unchecked(), "username": u.username(), "first_name": u.first_name(), "phone": u.phone() })
}

async fn finish_login(deps: &ProviderDeps, acc: &AccountCtx, conn: Arc<Conn>, user: grammers_client::peer::User) -> Result<LoginStatus, String> {
    let info = user_json(&user);
    conn.session.dirty.store(true, Ordering::SeqCst);
    save_session(deps, acc.id, &conn, Some(info.clone())).await.map_err(|e| e.to_string())?;
    CLIENTS.lock().await.insert(acc.id, conn);
    LOGINS.lock().await.remove(&acc.id);
    Ok(LoginStatus { state: "logged_in", user: Some(info), hint: None })
}

/// Step 1: send the login code to the account's phone (Telegram app / SMS).
pub async fn login_start(deps: &ProviderDeps, acc: &AccountCtx) -> Result<LoginStatus, String> {
    let (_, api_hash, _) = settings(acc).map_err(|e| e.message)?;
    let phone = acc.cfg_str("phone").ok_or("config 'phone' is missing")?;
    let conn = open(deps, acc, true).await.map_err(|e| e.message)?;
    let token = conn.client.request_login_code(&phone, &api_hash).await.map_err(|e| map_err(e).message)?;
    let mut logins = LOGINS.lock().await;
    logins.retain(|_, l| l.started.elapsed() < Duration::from_secs(900));
    logins.insert(acc.id, PendingLogin { conn, token: Some(token), password: None, started: Instant::now() });
    Ok(LoginStatus { state: "code_sent", user: None, hint: None })
}

/// Step 2: the code received; may answer `password_required` (2FA enabled).
pub async fn login_code(deps: &ProviderDeps, acc: &AccountCtx, code: &str) -> Result<LoginStatus, String> {
    let mut logins = LOGINS.lock().await;
    let pending = logins.get_mut(&acc.id).ok_or("no login in progress: start again")?;
    let token = pending.token.as_ref().ok_or("code already used")?;
    let conn = pending.conn.clone();
    match conn.client.sign_in(token, code.trim()).await {
        Ok(user) => {
            drop(logins);
            finish_login(deps, acc, conn, user).await
        }
        Err(SignInError::PasswordRequired(pt)) => {
            let hint = pt.hint().map(str::to_string);
            pending.token = None;
            pending.password = Some(pt);
            Ok(LoginStatus { state: "password_required", user: None, hint })
        }
        Err(SignInError::InvalidCode) => Err("invalid code".into()),
        Err(SignInError::SignUpRequired) => Err("this phone number has no Telegram account".into()),
        Err(e) => Err(format!("sign in failed: {e}")),
    }
}

/// Step 3 (2FA only): the cloud password.
pub async fn login_password(deps: &ProviderDeps, acc: &AccountCtx, password: &str) -> Result<LoginStatus, String> {
    let mut logins = LOGINS.lock().await;
    let pending = logins.get_mut(&acc.id).ok_or("no login in progress: start again")?;
    let pt = pending.password.take().ok_or("password not requested")?;
    let conn = pending.conn.clone();
    match conn.client.check_password(pt, password.as_bytes()).await {
        Ok(user) => {
            drop(logins);
            finish_login(deps, acc, conn, user).await
        }
        Err(SignInError::InvalidPassword(pt)) => {
            pending.password = Some(pt);
            Err("invalid password".into())
        }
        Err(e) => Err(format!("password check failed: {e}")),
    }
}

pub async fn status(deps: &ProviderDeps, acc: &AccountCtx) -> Result<LoginStatus, String> {
    let info: Option<Value> = sqlx::query_scalar("SELECT user_info FROM telegram_sessions WHERE account_id = $1")
        .bind(acc.id)
        .fetch_optional(&deps.db)
        .await
        .map_err(|e| e.to_string())?;
    if let Some(l) = LOGINS.lock().await.get(&acc.id) {
        let state = if l.password.is_some() { "password_required" } else { "code_sent" };
        return Ok(LoginStatus { state, user: None, hint: None });
    }
    Ok(match info {
        Some(u) => LoginStatus { state: "logged_in", user: Some(u), hint: None },
        None => LoginStatus { state: "logged_out", user: None, hint: None },
    })
}

pub async fn logout(deps: &ProviderDeps, acc: &AccountCtx) -> Result<LoginStatus, String> {
    LOGINS.lock().await.remove(&acc.id);
    if let Ok(conn) = open(deps, acc, false).await {
        if conn.client.is_authorized().await.unwrap_or(false) {
            let _ = conn.client.sign_out().await;
        }
    }
    CLIENTS.lock().await.remove(&acc.id);
    sqlx::query("DELETE FROM telegram_sessions WHERE account_id = $1")
        .bind(acc.id)
        .execute(&deps.db)
        .await
        .map_err(|e| e.to_string())?;
    Ok(LoginStatus { state: "logged_out", user: None, hint: None })
}
