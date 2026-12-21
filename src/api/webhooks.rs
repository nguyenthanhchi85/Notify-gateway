//! Delivery reports (DLR) pushed by providers, and the Prometheus endpoint.
//!
//! `/webhooks/{account}?token=...` is the only path that needs to be reachable
//! from the Internet (put it behind the reverse proxy alone). Every account has
//! its own random token; signatures are verified when the provider signs.

use super::{ApiError, ApiResult};
use crate::metrics::METRICS;
use crate::models::{ChannelAccount, Notification};
use crate::state::AppState;
use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use base64::Engine;
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};

/// delivered | seen | undelivered
type Report = (String, &'static str);

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn hmac_sha256_hex(key: &[u8], data: &[u8]) -> String {
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("hmac");
    m.update(data);
    hex::encode(m.finalize().into_bytes())
}

pub async fn receive_get(
    state: State<AppState>,
    path: Path<String>,
    query: Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> ApiResult<impl IntoResponse> {
    receive(state, path, query, headers, Bytes::new()).await
}

pub async fn receive(
    State(state): State<AppState>,
    Path(code): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let acc: Option<ChannelAccount> =
        sqlx::query_as("SELECT * FROM channel_accounts WHERE code = $1").bind(&code).fetch_optional(&state.db).await?;
    let token = query.get("token").map(String::as_str).unwrap_or("");
    let Some(acc) = acc.filter(|a| ct_eq(a.webhook_token.as_bytes(), token.as_bytes())) else {
        tracing::warn!(account = %code, "webhook with invalid account/token");
        return Err(ApiError(StatusCode::NOT_FOUND, "not found".into()));
    };
    let ctx = crate::dispatcher::account_ctx(&state, &acc)?;
    let reports = parse(&acc, &ctx, &query, &headers, &body)?;
    let payload: Value = serde_json::from_slice(&body).unwrap_or_else(|_| {
        json!({ "raw": String::from_utf8_lossy(&body), "query": query.iter().filter(|(k, _)| *k != "token").collect::<BTreeMap<_, _>>() })
    });
    for (msg_id, event) in reports {
        if let Err(e) = apply(&state, &acc, &msg_id, event, &payload).await {
            tracing::error!(error = %e, "cannot record delivery report");
            return Err(ApiError(StatusCode::INTERNAL_SERVER_ERROR, "db error".into()));
        }
    }
    Ok(Json(json!({ "ok": true })))
}

fn parse(
    acc: &ChannelAccount,
    ctx: &crate::channels::AccountCtx,
    query: &HashMap<String, String>,
    headers: &HeaderMap,
    body: &[u8],
) -> ApiResult<Vec<Report>> {
    let hdr = |n: &str| headers.get(n).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let bad_sig = || ApiError::unauthorized("invalid signature");
    let json_body = || serde_json::from_slice::<Value>(body).unwrap_or(Value::Null);
    Ok(match acc.provider.as_str() {
        "viber_bot" => {
            let token = ctx.secret_str("auth_token").unwrap_or_default();
            let sig = hdr("x-viber-content-signature");
            if !ct_eq(hmac_sha256_hex(token.as_bytes(), body).as_bytes(), sig.to_lowercase().as_bytes()) {
                return Err(bad_sig());
            }
            let j = json_body();
            let id = match &j["message_token"] {
                Value::Number(n) => n.to_string(),
                Value::String(s) => s.clone(),
                _ => return Ok(vec![]),
            };
            match j["event"].as_str() {
                Some("delivered") => vec![(id, "delivered")],
                Some("seen") => vec![(id, "seen")],
                Some("failed") => vec![(id, "undelivered")],
                _ => vec![], // webhook verification, subscribed, ...
            }
        }
        "zalo_oa" | "zalo_zns" => {
            let j = json_body();
            if let Some(key) = ctx.secret_str("oa_secret_key") {
                // X-ZEvent-Signature: mac=sha256(appId + data + timeStamp + OAsecretKey)
                let app_id = ctx.cfg_str("app_id").unwrap_or_default();
                let ts = match &j["timestamp"] {
                    Value::String(s) => s.clone(),
                    v => v.to_string(),
                };
                let mut h = Sha256::new();
                h.update(app_id.as_bytes());
                h.update(body);
                h.update(ts.as_bytes());
                h.update(key.as_bytes());
                let expected = format!("mac={}", hex::encode(h.finalize()));
                if !ct_eq(expected.as_bytes(), hdr("x-zevent-signature").as_bytes()) {
                    return Err(bad_sig());
                }
            }
            let event = match j["event_name"].as_str() {
                Some("user_received_message") => "delivered",
                Some("user_seen_message") => "seen",
                _ => return Ok(vec![]),
            };
            let m = &j["message"];
            let mut ids: Vec<String> = m["msg_ids"].as_array().map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect()).unwrap_or_default();
            if let Some(id) = m["msg_id"].as_str() {
                ids.push(id.to_string());
            }
            ids.into_iter().map(|i| (i, event)).collect()
        }
        "twilio" => {
            let form: Vec<(String, String)> = serde_urlencoded_pairs(body);
            if let (Some(tok), Some(url)) = (ctx.secret_str("auth_token"), ctx.webhook_url.clone()) {
                // X-Twilio-Signature = base64(HMAC-SHA1(auth_token, url + sorted(key+value)))
                let mut sorted = form.clone();
                sorted.sort();
                let mut data = url;
                for (k, v) in &sorted {
                    data.push_str(k);
                    data.push_str(v);
                }
                let mut m = Hmac::<sha1::Sha1>::new_from_slice(tok.as_bytes()).expect("hmac");
                m.update(data.as_bytes());
                let expected = base64::engine::general_purpose::STANDARD.encode(m.finalize().into_bytes());
                if !ct_eq(expected.as_bytes(), hdr("x-twilio-signature").as_bytes()) {
                    return Err(bad_sig());
                }
            }
            let get = |k: &str| form.iter().find(|(a, _)| a == k).map(|(_, v)| v.clone());
            let (Some(sid), Some(st)) = (get("MessageSid"), get("MessageStatus")) else { return Ok(vec![]) };
            match st.as_str() {
                "delivered" => vec![(sid, "delivered")],
                "read" => vec![(sid, "seen")],
                "undelivered" | "failed" => vec![(sid, "undelivered")],
                _ => vec![],
            }
        }
        "http_api" => {
            let id_path = ctx.cfg_str("dlr_id_path").ok_or_else(|| ApiError::bad_request("DLR is not configured for this account"))?;
            let st_path = ctx.cfg_str("dlr_status_path").unwrap_or_default();
            let j = json_body();
            let form = serde_urlencoded_pairs(body);
            let lookup = |path: &str| -> Option<String> {
                if path.is_empty() {
                    return None;
                }
                let v = if path.starts_with('/') { j.pointer(path) } else { j.get(path) };
                match v {
                    Some(Value::String(s)) => return Some(s.clone()),
                    Some(Value::Number(n)) => return Some(n.to_string()),
                    Some(Value::Bool(b)) => return Some(b.to_string()),
                    _ => {}
                }
                let key = path.trim_start_matches('/');
                form.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone()).or_else(|| query.get(key).cloned())
            };
            let Some(id) = lookup(&id_path) else { return Ok(vec![]) };
            let status = lookup(&st_path).unwrap_or_default();
            let list = |k: &str| ctx.cfg_str(k).map(|v| v.split(',').map(|s| s.trim().to_lowercase()).collect::<Vec<_>>()).unwrap_or_default();
            let s = status.to_lowercase();
            if list("dlr_delivered_values").contains(&s) {
                vec![(id, "delivered")]
            } else if list("dlr_failed_values").contains(&s) {
                vec![(id, "undelivered")]
            } else {
                vec![]
            }
        }
        _ => vec![],
    })
}

fn serde_urlencoded_pairs(body: &[u8]) -> Vec<(String, String)> {
    let s = String::from_utf8_lossy(body);
    if s.trim_start().starts_with('{') {
        return vec![];
    }
    s.split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (url_decode(k), url_decode(v))
        })
        .collect()
}

fn url_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < b.len() => {
                if let Some(v) = std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok()) {
                    out.push(v);
                    i += 2;
                } else {
                    out.push(b'%');
                }
            }
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

async fn apply(state: &AppState, acc: &ChannelAccount, msg_id: &str, event: &'static str, payload: &Value) -> sqlx::Result<()> {
    METRICS.delivery_report(&acc.provider, event);
    let mut tx = state.db.begin().await?;
    let n: Option<Notification> = sqlx::query_as(
        "UPDATE notifications SET
             delivery_status = CASE
                 WHEN $3 = 'seen' THEN 'seen'
                 WHEN $3 = 'delivered' AND delivery_status IS DISTINCT FROM 'seen' THEN 'delivered'
                 WHEN $3 = 'undelivered' AND delivery_status NOT IN ('delivered', 'seen') THEN 'undelivered'
                 ELSE delivery_status END,
             delivered_at = CASE WHEN $3 IN ('delivered', 'seen') THEN COALESCE(delivered_at, now()) ELSE delivered_at END,
             seen_at = CASE WHEN $3 = 'seen' THEN COALESCE(seen_at, now()) ELSE seen_at END,
             updated_at = now()
         WHERE id = (SELECT id FROM notifications WHERE provider_message_id = $1 AND account_id = $2
                     ORDER BY created_at DESC LIMIT 1)
         RETURNING *",
    )
    .bind(msg_id)
    .bind(acc.id)
    .bind(event)
    .fetch_optional(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO delivery_events (account_code, provider, event, provider_message_id, notification_id, payload)
         VALUES ($1,$2,$3,$4,$5,$6)",
    )
    .bind(&acc.code)
    .bind(&acc.provider)
    .bind(event)
    .bind(msg_id)
    .bind(n.as_ref().map(|n| n.id))
    .bind(payload)
    .execute(&mut *tx)
    .await?;
    if let Some(n) = &n {
        let info = crate::events::EventInfo::from(n);
        crate::events::emit(&mut tx, state, &info, event).await?;
    } else {
        tracing::info!(account = %acc.code, msg_id, event, "delivery report for unknown message");
    }
    tx.commit().await
}

/// GET /metrics (Prometheus text format). Protected by METRICS_TOKEN when set.
pub async fn metrics(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<HashMap<String, String>>) -> ApiResult<impl IntoResponse> {
    if let Some(t) = &state.cfg.metrics_token {
        let got = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(str::to_string)
            .or_else(|| q.get("token").cloned())
            .unwrap_or_default();
        if !ct_eq(t.as_bytes(), got.as_bytes()) {
            return Err(ApiError::unauthorized("invalid metrics token"));
        }
    }
    let mut gauges: Vec<(String, String, f64)> = Vec::new();
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT status, channel, count(*) FROM notifications WHERE status IN ('pending','retrying','processing') GROUP BY 1, 2",
    )
    .fetch_all(&state.db)
    .await?;
    for (status, channel, c) in rows {
        gauges.push(("notify_queue_depth".into(), format!("status=\"{status}\",channel=\"{channel}\""), c as f64));
    }
    let oldest: Option<f64> = sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM now() - min(next_attempt_at))::float8 FROM notifications
         WHERE status IN ('pending','retrying') AND next_attempt_at <= now()",
    )
    .fetch_one(&state.db)
    .await?;
    gauges.push(("notify_queue_oldest_due_seconds".into(), String::new(), oldest.unwrap_or(0.0)));
    let ev: i64 = sqlx::query_scalar("SELECT count(*) FROM result_events WHERE status = 'pending'").fetch_one(&state.db).await?;
    gauges.push(("notify_result_events_pending".into(), String::new(), ev as f64));
    let up: Vec<(String, bool)> = sqlx::query_as("SELECT code, enabled FROM channel_accounts").fetch_all(&state.db).await?;
    for (code, en) in up {
        gauges.push(("notify_account_enabled".into(), format!("account=\"{code}\""), if en { 1.0 } else { 0.0 }));
    }
    let refs: Vec<(&str, &str, f64)> = gauges.iter().map(|(n, l, v)| (n.as_str(), l.as_str(), *v)).collect();
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], METRICS.render(&refs)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode() {
        assert_eq!(url_decode("a+b%20c%3D"), "a b c=");
        assert_eq!(url_decode("100%"), "100%");
        let p = serde_urlencoded_pairs(b"MessageSid=SM1&MessageStatus=delivered");
        assert_eq!(p[1], ("MessageStatus".into(), "delivered".into()));
        assert!(ct_eq(b"abc", b"abc") && !ct_eq(b"abc", b"abd") && !ct_eq(b"ab", b"abc"));
    }
}
