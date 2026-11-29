//! 网关指标（GW-12/M6 观测面）：有界本地计数器 + 首包延迟直方图，零外部依赖。
//!
//! 纪律（任务书 M6）：
//! - 全部来自真实请求执行路径，不做前端推算；
//! - 读取不阻塞热路径：原子计数器 + 短临界区 Mutex（持锁期间无 .await）；
//! - 延迟样本用固定上限环形队列（Instant 计时，落盘时间戳才用 wall clock）；
//! - 不引入 Prometheus 监听端口，仅 status_view 输出 JSON 快照。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;

const LATENCY_SAMPLES_MAX: usize = 1024;

#[derive(Default)]
pub struct Metrics {
    pub requests_total: AtomicU64,
    pub requests_ok: AtomicU64,
    pub rejected_overload: AtomicU64,
    pub rejected_no_account: AtomicU64,
    pub rejected_egress_hold: AtomicU64,
    pub upstream_connect_errors: AtomicU64,
    pub upstream_header_timeouts: AtomicU64,
    pub upstream_idle_timeouts: AtomicU64,
    pub upstream_body_errors: AtomicU64,
    pub upstream_5xx: AtomicU64,
    pub failovers: AtomicU64,
    pub retries_total: AtomicU64,
    pub stream_cancelled: AtomicU64,
    pub streams_active: AtomicI64,
    pub response_too_large: AtomicU64,
    pub invalid_upstream_response: AtomicU64,
    first_byte_samples: Mutex<VecDeque<u64>>,
    request_duration_samples: Mutex<VecDeque<u64>>,
}

fn push_bounded(q: &mut VecDeque<u64>, v: u64) {
    if q.len() >= LATENCY_SAMPLES_MAX {
        q.pop_front();
    }
    q.push_back(v);
}

fn percentile(q: &VecDeque<u64>, p: f64) -> u64 {
    if q.is_empty() {
        return 0;
    }
    let mut v: Vec<u64> = q.iter().copied().collect();
    v.sort_unstable();
    let idx = ((v.len() as f64 - 1.0) * p).round() as usize;
    v[idx.min(v.len() - 1)]
}

impl Metrics {
    pub fn new() -> Metrics {
        Metrics::default()
    }

    pub fn record_first_byte_ms(&self, ms: u64) {
        if let Ok(mut q) = self.first_byte_samples.lock() {
            push_bounded(&mut q, ms);
        }
    }

    pub fn record_duration_ms(&self, ms: u64) {
        if let Ok(mut q) = self.request_duration_samples.lock() {
            push_bounded(&mut q, ms);
        }
    }

    pub fn stream_started(&self) {
        self.streams_active.fetch_add(1, Ordering::Relaxed);
    }

    pub fn stream_ended(&self, cancelled: bool) {
        self.streams_active.fetch_sub(1, Ordering::Relaxed);
        if cancelled {
            self.stream_cancelled.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// 快照（status_view 用；含 p50/p95，毫秒）
    pub fn snapshot(&self) -> serde_json::Value {
        let fb = self.first_byte_samples.lock().ok();
        let rd = self.request_duration_samples.lock().ok();
        let (fb_avg, fb_p50, fb_p95, fb_n) = fb
            .as_ref()
            .map(|q| {
                let n = q.len();
                let sum: u64 = q.iter().sum();
                (
                    if n > 0 { sum / n as u64 } else { 0 },
                    percentile(q, 0.5),
                    percentile(q, 0.95),
                    n,
                )
            })
            .unwrap_or((0, 0, 0, 0));
        let (rd_avg, rd_p95) = rd
            .as_ref()
            .map(|q| {
                let n = q.len();
                let sum: u64 = q.iter().sum();
                (if n > 0 { sum / n as u64 } else { 0 }, percentile(q, 0.95))
            })
            .unwrap_or((0, 0));
        serde_json::json!({
            "requests_total": self.requests_total.load(Ordering::Relaxed),
            "requests_ok": self.requests_ok.load(Ordering::Relaxed),
            "requests_rejected": {
                "overload": self.rejected_overload.load(Ordering::Relaxed),
                "no_account": self.rejected_no_account.load(Ordering::Relaxed),
                "egress_hold": self.rejected_egress_hold.load(Ordering::Relaxed),
            },
            "upstream_connect_errors": self.upstream_connect_errors.load(Ordering::Relaxed),
            "upstream_header_timeout": self.upstream_header_timeouts.load(Ordering::Relaxed),
            "upstream_idle_timeout": self.upstream_idle_timeouts.load(Ordering::Relaxed),
            "upstream_body_errors": self.upstream_body_errors.load(Ordering::Relaxed),
            "upstream_5xx": self.upstream_5xx.load(Ordering::Relaxed),
            "response_too_large": self.response_too_large.load(Ordering::Relaxed),
            "invalid_upstream_response": self.invalid_upstream_response.load(Ordering::Relaxed),
            "failover_total": self.failovers.load(Ordering::Relaxed),
            "retries_total": self.retries_total.load(Ordering::Relaxed),
            "stream_active": self.streams_active.load(Ordering::Relaxed),
            "stream_cancelled_total": self.stream_cancelled.load(Ordering::Relaxed),
            "first_byte_ms": { "avg": fb_avg, "p50": fb_p50, "p95": fb_p95, "samples": fb_n },
            "duration_ms": { "avg": rd_avg, "p95": rd_p95 },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_and_bounds() {
        let m = Metrics::new();
        for v in 0..1500u64 {
            m.record_first_byte_ms(v);
        }
        let snap = m.snapshot();
        assert_eq!(
            snap["first_byte_ms"]["samples"], LATENCY_SAMPLES_MAX,
            "样本有界"
        );
        let p50 = snap["first_byte_ms"]["p50"].as_u64().unwrap();
        assert!((476..=1500).contains(&p50), "p50 合理区间: {p50}");
        let p95 = snap["first_byte_ms"]["p95"].as_u64().unwrap();
        assert!(p95 > p50, "p95 > p50");
    }

    #[test]
    fn stream_counters_balance() {
        let m = Metrics::new();
        m.stream_started();
        m.stream_started();
        assert_eq!(m.streams_active.load(Ordering::Relaxed), 2);
        m.stream_ended(false);
        m.stream_ended(true);
        assert_eq!(m.streams_active.load(Ordering::Relaxed), 0);
        assert_eq!(m.stream_cancelled.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn empty_percentiles_zero() {
        let m = Metrics::new();
        let snap = m.snapshot();
        assert_eq!(snap["first_byte_ms"]["p50"], 0);
    }
}
