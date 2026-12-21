//! Runtime settings stored in the `settings` table, editable from the admin web.
//! Values are cached for a few seconds so hot paths don't hit the DB each time.

use chrono::{DateTime, Duration, FixedOffset, NaiveTime, TimeZone, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

pub const QUIET_HOURS: &str = "quiet_hours";
pub const ALERTS: &str = "alerts";
pub const TEMPLATE_APPROVAL: &str = "template_approval";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct QuietHours {
    pub enabled: bool,
    /// "HH:MM" local time
    pub start: String,
    pub end: String,
    /// Offset from UTC in minutes (Vietnam = 420)
    pub utc_offset_minutes: i32,
    /// Channels it applies to (empty = all)
    pub channels: Vec<String>,
    /// Template categories it applies to
    pub categories: Vec<String>,
}

impl Default for QuietHours {
    fn default() -> Self {
        Self {
            enabled: false,
            start: "21:00".into(),
            end: "08:00".into(),
            utc_offset_minutes: 420,
            channels: vec![],
            categories: vec!["marketing".into()],
        }
    }
}

impl QuietHours {
    pub fn applies(&self, channel: &str, category: &str) -> bool {
        self.enabled
            && (self.channels.is_empty() || self.channels.iter().any(|c| c == channel))
            && self.categories.iter().any(|c| c == category)
    }

    pub fn validate(&self) -> Result<(), String> {
        for t in [&self.start, &self.end] {
            NaiveTime::parse_from_str(t, "%H:%M").map_err(|_| format!("invalid time '{t}' (HH:MM)"))?;
        }
        if !(-720..=840).contains(&self.utc_offset_minutes) {
            return Err("utc_offset_minutes out of range".into());
        }
        Ok(())
    }

    /// If `now` is inside the quiet window, returns when the window ends.
    pub fn window_end(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let tz = FixedOffset::east_opt(self.utc_offset_minutes * 60)?;
        let start = NaiveTime::parse_from_str(&self.start, "%H:%M").ok()?;
        let end = NaiveTime::parse_from_str(&self.end, "%H:%M").ok()?;
        if start == end {
            return None;
        }
        let local = now.with_timezone(&tz);
        let t = local.time();
        let inside = if start < end { t >= start && t < end } else { t >= start || t < end };
        if !inside {
            return None;
        }
        let mut end_date = local.date_naive();
        if start > end && t >= start {
            end_date += Duration::days(1);
        }
        tz.from_local_datetime(&end_date.and_time(end)).single().map(|d| d.with_timezone(&Utc))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Alerts {
    pub enabled: bool,
    /// Channel account used to send alerts (code)
    pub account: String,
    pub recipients: Vec<String>,
    /// Alert when failure rate over the window exceeds this percentage
    pub failure_rate_pct: f64,
    /// ... and at least this many final results in the window
    pub min_volume: i64,
    pub window_minutes: i64,
    /// Alert when more than this many notifications are due but not sent
    pub backlog_threshold: i64,
    /// Alert when result-event webhooks pile up
    pub events_backlog_threshold: i64,
    /// Warn when a Zalo access token cannot be refreshed and expires within N hours
    pub token_expiry_hours: i64,
    /// Do not repeat the same alert within N minutes
    pub cooldown_minutes: i64,
}

impl Default for Alerts {
    fn default() -> Self {
        Self {
            enabled: false,
            account: String::new(),
            recipients: vec![],
            failure_rate_pct: 20.0,
            min_volume: 20,
            window_minutes: 15,
            backlog_threshold: 1000,
            events_backlog_threshold: 1000,
            token_expiry_hours: 12,
            cooldown_minutes: 30,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TemplateApproval {
    /// Template changes need approval by a second admin (maker-checker)
    pub required: bool,
}

#[derive(Default)]
pub struct Settings {
    cache: Mutex<HashMap<String, (Instant, Value)>>,
}

impl Settings {
    pub async fn get_raw(&self, db: &PgPool, key: &str) -> Value {
        if let Some((at, v)) = self.cache.lock().unwrap().get(key)
            && at.elapsed().as_secs() < 10 {
                return v.clone();
            }
        let v: Value = sqlx::query_scalar("SELECT value FROM settings WHERE key = $1")
            .bind(key)
            .fetch_optional(db)
            .await
            .ok()
            .flatten()
            .unwrap_or(Value::Null);
        self.cache.lock().unwrap().insert(key.to_string(), (Instant::now(), v.clone()));
        v
    }

    pub async fn get<T: DeserializeOwned + Default>(&self, db: &PgPool, key: &str) -> T {
        let v = self.get_raw(db, key).await;
        if v.is_null() {
            return T::default();
        }
        serde_json::from_value(v).unwrap_or_default()
    }

    pub async fn set(&self, db: &PgPool, key: &str, value: &Value, by: &str) -> sqlx::Result<()> {
        sqlx::query(
            "INSERT INTO settings (key, value, updated_by) VALUES ($1, $2, $3)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_by = EXCLUDED.updated_by, updated_at = now()",
        )
        .bind(key)
        .bind(value)
        .bind(by)
        .execute(db)
        .await?;
        self.cache.lock().unwrap().remove(key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    #[test]
    fn quiet_overnight() {
        let q = QuietHours { enabled: true, ..Default::default() }; // 21:00-08:00 +07
        // 22:30 +07 -> ends next day 08:00 +07 (= 01:00Z)
        assert_eq!(q.window_end(at("2027-01-05T22:30:00+07:00")), Some(at("2027-01-06T01:00:00Z")));
        // 06:00 +07 -> ends same day 08:00
        assert_eq!(q.window_end(at("2027-01-05T06:00:00+07:00")), Some(at("2027-01-05T01:00:00Z")));
        assert_eq!(q.window_end(at("2027-01-05T12:00:00+07:00")), None);
        assert!(q.applies("sms", "marketing"));
        assert!(!q.applies("sms", "transactional"));
    }

    #[test]
    fn quiet_same_day() {
        let q = QuietHours { enabled: true, start: "12:00".into(), end: "13:30".into(), ..Default::default() };
        assert_eq!(q.window_end(at("2027-01-05T12:10:00+07:00")), Some(at("2027-01-05T06:30:00Z")));
        assert_eq!(q.window_end(at("2027-01-05T13:30:00+07:00")), None);
    }
}
