//! Prometheus metrics (text exposition format) without external dependencies.
//! Counters/histograms live in memory (per process); queue gauges are read
//! from PostgreSQL at scrape time.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::{LazyLock, Mutex};

const BUCKETS: [f64; 11] = [0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0, 60.0];

#[derive(Default)]
struct Histogram {
    buckets: [u64; BUCKETS.len()],
    sum: f64,
    count: u64,
}

#[derive(Default)]
pub struct Metrics {
    counters: Mutex<BTreeMap<(String, String), u64>>, // (name, labels) -> value
    histograms: Mutex<BTreeMap<String, Histogram>>,  // labels -> histogram
}

pub static METRICS: LazyLock<Metrics> = LazyLock::new(Metrics::default);

fn esc(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', " ")
}

/// Keep label cardinality low: "admin:alice" -> "admin", "kafka:topic" stays.
fn source_label(source: &str) -> &str {
    match source.split_once(':') {
        Some((kind @ ("kafka" | "rabbitmq"), _)) => {
            let _ = kind;
            source
        }
        Some((kind, _)) => kind,
        None => source,
    }
}

impl Metrics {
    fn inc(&self, name: &str, labels: String, n: u64) {
        if n == 0 {
            return;
        }
        *self.counters.lock().unwrap().entry((name.to_string(), labels)).or_default() += n;
    }

    pub fn ingested(&self, source: &str, channel: &str, n: u64) {
        self.inc(
            "notify_ingested_total",
            format!("source=\"{}\",channel=\"{}\"", esc(source_label(source)), esc(channel)),
            n,
        );
    }

    pub fn rejected(&self, source: &str) {
        self.inc("notify_rejected_total", format!("source=\"{}\"", esc(source_label(source))), 1);
    }

    /// result: success | retry | failed
    pub fn send(&self, channel: &str, provider: &str, result: &str, seconds: f64) {
        self.inc(
            "notify_send_total",
            format!("channel=\"{}\",provider=\"{}\",result=\"{}\"", esc(channel), esc(provider), result),
            1,
        );
        let mut h = self.histograms.lock().unwrap();
        let e = h.entry(format!("channel=\"{}\"", esc(channel))).or_default();
        for (i, b) in BUCKETS.iter().enumerate() {
            if seconds <= *b {
                e.buckets[i] += 1;
            }
        }
        e.sum += seconds;
        e.count += 1;
    }

    pub fn event(&self, ok: bool) {
        self.inc("notify_result_events_total", format!("result=\"{}\"", if ok { "ok" } else { "error" }), 1);
    }

    pub fn delivery_report(&self, provider: &str, event: &str) {
        self.inc(
            "notify_delivery_reports_total",
            format!("provider=\"{}\",event=\"{}\"", esc(provider), esc(event)),
            1,
        );
    }

    pub fn alert(&self, kind: &str) {
        self.inc("notify_alerts_total", format!("kind=\"{}\"", esc(kind)), 1);
    }

    pub fn render(&self, gauges: &[(&str, &str, f64)]) -> String {
        let mut out = String::new();
        let counters = self.counters.lock().unwrap();
        let mut last = "";
        for ((name, labels), v) in counters.iter() {
            if name != last {
                let _ = writeln!(out, "# TYPE {name} counter");
                last = name;
            }
            let _ = writeln!(out, "{name}{{{labels}}} {v}");
        }
        drop(counters);
        let hist = self.histograms.lock().unwrap();
        if !hist.is_empty() {
            let _ = writeln!(out, "# TYPE notify_send_duration_seconds histogram");
        }
        for (labels, h) in hist.iter() {
            for (i, b) in BUCKETS.iter().enumerate() {
                let _ = writeln!(out, "notify_send_duration_seconds_bucket{{{labels},le=\"{b}\"}} {}", h.buckets[i]);
            }
            let _ = writeln!(out, "notify_send_duration_seconds_bucket{{{labels},le=\"+Inf\"}} {}", h.count);
            let _ = writeln!(out, "notify_send_duration_seconds_sum{{{labels}}} {}", h.sum);
            let _ = writeln!(out, "notify_send_duration_seconds_count{{{labels}}} {}", h.count);
        }
        // gauges: (name, labels, value); labels may be empty
        let mut last = "";
        for (name, labels, v) in gauges {
            if *name != last {
                let _ = writeln!(out, "# TYPE {name} gauge");
                last = name;
            }
            if labels.is_empty() {
                let _ = writeln!(out, "{name} {v}");
            } else {
                let _ = writeln!(out, "{name}{{{labels}}} {v}");
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render() {
        let m = Metrics::default();
        m.ingested("admin:alice", "sms", 2);
        m.ingested("kafka:notify.requests", "sms", 1);
        m.send("sms", "http_api", "success", 0.3);
        let out = m.render(&[("notify_queue_due", "", 3.0), ("notify_x", "a=\"b\"", 1.0)]);
        assert!(out.contains("notify_ingested_total{source=\"admin\",channel=\"sms\"} 2"));
        assert!(out.contains("source=\"kafka:notify.requests\""));
        assert!(out.contains("notify_send_duration_seconds_bucket{channel=\"sms\",le=\"0.5\"} 1"));
        assert!(out.contains("notify_send_duration_seconds_bucket{channel=\"sms\",le=\"0.25\"} 0"));
        assert!(out.contains("notify_queue_due 3"));
        assert!(out.contains("notify_x{a=\"b\"} 1"));
    }
}
