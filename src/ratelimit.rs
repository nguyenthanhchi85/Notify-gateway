use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Spaces sends per channel account to at most `rate` per second (per process).
#[derive(Default)]
pub struct AccountLimiter {
    next_slot: Mutex<HashMap<i64, Instant>>,
}

impl AccountLimiter {
    pub async fn wait(&self, account_id: i64, rate_per_sec: Option<i32>) {
        let Some(rate) = rate_per_sec.filter(|r| *r > 0) else { return };
        let interval = Duration::from_secs_f64(1.0 / rate as f64);
        let wait = {
            let mut map = self.next_slot.lock().unwrap();
            let now = Instant::now();
            let slot = map.get(&account_id).copied().unwrap_or(now).max(now);
            map.insert(account_id, slot + interval);
            slot - now
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
}

/// Fixed-window per-minute counter for client applications (per process).
#[derive(Default)]
pub struct ClientLimiter {
    windows: Mutex<HashMap<String, (u64, u32)>>,
}

impl ClientLimiter {
    /// Try to consume `n` units. Returns false if the limit would be exceeded.
    pub fn try_acquire(&self, client: &str, limit_per_min: Option<i32>, n: u32) -> bool {
        let Some(limit) = limit_per_min.filter(|l| *l > 0) else { return true };
        let minute = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() / 60)
            .unwrap_or(0);
        let mut map = self.windows.lock().unwrap();
        let entry = map.entry(client.to_string()).or_insert((minute, 0));
        if entry.0 != minute {
            *entry = (minute, 0);
        }
        if entry.1 + n > limit as u32 {
            return false;
        }
        entry.1 += n;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_limit() {
        let l = ClientLimiter::default();
        assert!(l.try_acquire("a", Some(3), 2));
        assert!(!l.try_acquire("a", Some(3), 2));
        assert!(l.try_acquire("a", Some(3), 1));
        assert!(l.try_acquire("b", None, 1000));
    }

    #[tokio::test]
    async fn account_spacing() {
        let l = AccountLimiter::default();
        let start = Instant::now();
        for _ in 0..3 {
            l.wait(1, Some(20)).await; // 50ms spacing
        }
        assert!(start.elapsed() >= Duration::from_millis(95));
    }
}
