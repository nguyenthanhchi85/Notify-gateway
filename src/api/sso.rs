//! External login: LDAP / Active Directory and OpenID Connect (Keycloak,
//! Azure AD / Entra ID, ADFS, Google Workspace...).

use super::auth::{issue_token, upsert_external_user};
use super::{ApiError, ApiResult, audit};
use crate::config::{LdapConfig, OidcConfig};
use crate::state::AppState;
use axum::extract::{Query, State};
use axum::response::{IntoResponse, Redirect, Response};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ldap3::{LdapConnAsync, LdapConnSettings, Scope, SearchEntry};
use rand::RngCore;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::LazyLock;
use std::time::Duration;
use tokio::sync::Mutex;

const ROLES: [&str; 3] = ["admin", "operator", "viewer"];

/// Pick the highest role whose group/claim value the user has.
pub fn map_role(user_groups: &[String], mapping: &[(String, String)], default: Option<&str>) -> Option<String> {
    let matches = |wanted: &str| {
        user_groups.iter().any(|g| {
            g.eq_ignore_ascii_case(wanted)
                // "CN=Admins,OU=..,DC=.." matches "Admins"
                || g.split(',').next().and_then(|cn| cn.split_once('=')).is_some_and(|(_, v)| v.eq_ignore_ascii_case(wanted))
        })
    };
    for role in ROLES {
        if mapping.iter().any(|(r, g)| r == role && matches(g)) {
            return Some(role.to_string());
        }
    }
    default.map(str::to_string)
}

// ---------------------------------------------------------------------------
// LDAP
// ---------------------------------------------------------------------------

pub async fn ldap_authenticate(cfg: &LdapConfig, username: &str, password: &str) -> anyhow::Result<String> {
    if password.is_empty() || username.is_empty() {
        anyhow::bail!("empty credentials"); // an empty password would be an anonymous bind
    }
    let settings = LdapConnSettings::new().set_conn_timeout(Duration::from_secs(10)).set_starttls(cfg.starttls);
    let (conn, mut ldap) = LdapConnAsync::with_settings(settings, &cfg.url).await?;
    ldap3::drive!(conn);
    if let (Some(dn), Some(pw)) = (&cfg.bind_dn, &cfg.bind_password) {
        ldap.simple_bind(dn, pw).await?.success()?;
    }
    let filter = cfg.user_filter.replace("{username}", &ldap3::ldap_escape(username));
    let (entries, _) = ldap.search(&cfg.base_dn, Scope::Subtree, &filter, vec!["memberOf", "cn"]).await?.success()?;
    if entries.len() != 1 {
        anyhow::bail!("user not found or not unique ({} entries)", entries.len());
    }
    let entry = SearchEntry::construct(entries.into_iter().next().unwrap());
    ldap.simple_bind(&entry.dn, password).await?.success()?;
    let _ = ldap.unbind().await;
    let groups = entry.attrs.get("memberOf").cloned().unwrap_or_default();
    map_role(&groups, &cfg.role_groups, cfg.default_role.as_deref())
        .ok_or_else(|| anyhow::anyhow!("user is in no group mapped to a role"))
}

// ---------------------------------------------------------------------------
// OpenID Connect (authorization code + PKCE)
// ---------------------------------------------------------------------------

#[derive(Clone, Deserialize)]
struct Discovery {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
}

static DISCOVERY: LazyLock<Mutex<Option<(Discovery, std::time::Instant)>>> = LazyLock::new(Default::default);

fn http() -> reqwest::Client {
    reqwest::Client::builder().timeout(Duration::from_secs(15)).build().expect("http client")
}

async fn discovery(cfg: &OidcConfig) -> anyhow::Result<Discovery> {
    let mut cache = DISCOVERY.lock().await;
    if let Some((d, at)) = cache.as_ref()
        && at.elapsed() < Duration::from_secs(3600) {
            return Ok(d.clone());
        }
    let url = format!("{}/.well-known/openid-configuration", cfg.issuer.trim_end_matches('/'));
    let d: Discovery = http().get(&url).send().await?.error_for_status()?.json().await?;
    *cache = Some((d.clone(), std::time::Instant::now()));
    Ok(d)
}

fn random_token() -> String {
    let mut b = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut b);
    URL_SAFE_NO_PAD.encode(b)
}

fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| if b.is_ascii_alphanumeric() || b"-._~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") })
        .collect()
}

pub async fn oidc_start(State(state): State<AppState>) -> ApiResult<Response> {
    let cfg = state.cfg.oidc.as_ref().ok_or_else(ApiError::not_found)?;
    let d = discovery(cfg).await.map_err(|e| ApiError(axum::http::StatusCode::BAD_GATEWAY, format!("OIDC discovery failed: {e}")))?;
    let (st, nonce, verifier) = (random_token(), random_token(), random_token());
    sqlx::query("INSERT INTO oidc_states (state, nonce, verifier) VALUES ($1, $2, $3)")
        .bind(&st)
        .bind(&nonce)
        .bind(&verifier)
        .execute(&state.db)
        .await?;
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    let sep = if d.authorization_endpoint.contains('?') { '&' } else { '?' };
    let url = format!(
        "{}{sep}response_type=code&client_id={}&redirect_uri={}&scope={}&state={}&nonce={}&code_challenge={}&code_challenge_method=S256",
        d.authorization_endpoint,
        enc(&cfg.client_id),
        enc(&cfg.redirect_url),
        enc(&cfg.scopes),
        st,
        nonce,
        challenge
    );
    Ok(Redirect::to(&url).into_response())
}

#[derive(Deserialize)]
pub struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
    error_description: Option<String>,
}

fn fail_page(msg: &str) -> Response {
    Redirect::to(&format!("/#sso_error={}", enc(msg))).into_response()
}

pub async fn oidc_callback(State(state): State<AppState>, Query(q): Query<CallbackQuery>) -> Response {
    match oidc_finish(&state, q).await {
        Ok(token) => Redirect::to(&format!("/#sso={token}")).into_response(),
        Err(e) => {
            tracing::warn!(error = %e, "OIDC login failed");
            fail_page(&e)
        }
    }
}

fn claim_strings(v: &Value) -> Vec<String> {
    match v {
        Value::String(s) => vec![s.clone()],
        Value::Array(a) => a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect(),
        _ => vec![],
    }
}

async fn oidc_finish(state: &AppState, q: CallbackQuery) -> Result<String, String> {
    let cfg = state.cfg.oidc.as_ref().ok_or("OIDC is not configured")?;
    if let Some(e) = q.error {
        return Err(format!("{e}: {}", q.error_description.unwrap_or_default()));
    }
    let (code, st) = q.code.zip(q.state).ok_or("missing code/state")?;
    let row: Option<(String, String)> = sqlx::query_as(
        "DELETE FROM oidc_states WHERE state = $1 AND created_at > now() - interval '10 minutes' RETURNING nonce, verifier",
    )
    .bind(&st)
    .fetch_optional(&state.db)
    .await
    .map_err(|e| e.to_string())?;
    let (nonce, verifier) = row.ok_or("login session expired, try again")?;
    let d = discovery(cfg).await.map_err(|e| e.to_string())?;

    let mut form = vec![
        ("grant_type", "authorization_code".to_string()),
        ("code", code),
        ("redirect_uri", cfg.redirect_url.clone()),
        ("client_id", cfg.client_id.clone()),
        ("code_verifier", verifier),
    ];
    if let Some(s) = &cfg.client_secret {
        form.push(("client_secret", s.clone()));
    }
    let resp = http().post(&d.token_endpoint).form(&form).send().await.map_err(|e| e.to_string())?;
    let status = resp.status();
    let tok: Value = resp.json().await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("token endpoint HTTP {status}: {}", tok["error"].as_str().unwrap_or("")));
    }
    let id_token = tok["id_token"].as_str().ok_or("no id_token in response")?;

    let header = jsonwebtoken::decode_header(id_token).map_err(|e| e.to_string())?;
    let jwks: jsonwebtoken::jwk::JwkSet =
        http().get(&d.jwks_uri).send().await.map_err(|e| e.to_string())?.json().await.map_err(|e| e.to_string())?;
    let jwk = match &header.kid {
        Some(kid) => jwks.find(kid),
        None => jwks.keys.first(),
    }
    .ok_or("signing key not found in JWKS")?;
    let key = jsonwebtoken::DecodingKey::from_jwk(jwk).map_err(|e| e.to_string())?;
    let mut v = jsonwebtoken::Validation::new(header.alg);
    v.set_audience(&[&cfg.client_id]);
    v.set_issuer(&[&d.issuer]);
    let claims = jsonwebtoken::decode::<Value>(id_token, &key, &v).map_err(|e| format!("invalid id_token: {e}"))?.claims;
    if claims["nonce"].as_str() != Some(nonce.as_str()) {
        return Err("nonce mismatch".into());
    }
    let username = claims[&cfg.username_claim]
        .as_str()
        .or(claims["email"].as_str())
        .or(claims["sub"].as_str())
        .ok_or("no username claim")?
        .to_string();
    let groups = claim_strings(&claims[&cfg.role_claim]);
    let role = map_role(&groups, &cfg.role_map, cfg.default_role.as_deref()).ok_or("your account is not allowed to use this application")?;
    let user = upsert_external_user(state, &username, &role, "oidc").await.map_err(|e: ApiError| e.1)?;
    let (token, _) = issue_token(state, &user).map_err(|e| e.1)?;
    let _ = sqlx::query("UPDATE admin_users SET last_login_at = now() WHERE id = $1").bind(user.id).execute(&state.db).await;
    audit(state, &user.username, "login", "admin_user", Some(user.id.to_string()), json!({ "source": "oidc" }), None).await;
    Ok(token)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roles() {
        let map = vec![("admin".to_string(), "Admins".to_string()), ("viewer".to_string(), "CN=Staff,DC=x".to_string())];
        let g = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(map_role(&g(&["CN=Admins,OU=G,DC=x"]), &map, None).as_deref(), Some("admin"));
        assert_eq!(map_role(&g(&["cn=staff,dc=x", "CN=Admins,DC=x"]), &map, None).as_deref(), Some("admin"));
        assert_eq!(map_role(&g(&["CN=Staff,DC=x"]), &map, None).as_deref(), Some("viewer"));
        assert_eq!(map_role(&g(&["Other"]), &map, None), None);
        assert_eq!(map_role(&g(&["Other"]), &map, Some("viewer")).as_deref(), Some("viewer"));
    }
}
