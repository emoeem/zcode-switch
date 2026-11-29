//! Gateway 2.0 稳定运行（soak）测试（任务书 M6，`#[ignore]` 长时用例）。
//!
//! 运行：`cargo test --release gateway::soak::tests::soak_stability -- --ignored --nocapture`
//! （debug 亦可，只是更慢）
//!
//! 场景：mock upstream 持续 30 分钟混合流量（非流式成功 / 流式长事件 /
//! 客户端取消 / 500 注入 / 429+Retry-After 注入 / 并发争用注入），每 10s 采样
//! 进程级证据（/proc/self/status Threads、statm RSS、许可与流计数）。
//!
//! 通过标准：
//! 1. 全程无 panic；请求成功率不低于阈值（注入的失败是预期行为）；
//! 2. 每个 10s 采样窗结束时 global/account inflight 归零（许可无累积泄漏）；
//! 3. RSS 与线程数无单调增长趋势（末段均值不得显著高于首段均值，留 25% 余量）。

#![cfg(test)]

use super::mock_upstream::{default_ok_body, MockUpstream};
use super::{live_state, start, stop, GatewayConfig};
use crate::store::{self, Paths as P};
use serde_json::json;
use std::io::{Read as _, Write as _};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const SOAK_MINUTES: u64 = 30;
const SAMPLE_EVERY_SECS: u64 = 10;

fn proc_threads() -> usize {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("Threads:"))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse().ok()))
        })
        .unwrap_or(0)
}

fn proc_rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| {
            s.split_whitespace()
                .nth(1)
                .and_then(|v| v.parse::<u64>().ok())
        })
        .map(|pages| pages * 4)
        .unwrap_or(0)
}

fn http_req(port: u16, path: &str, body: &str, read_timeout: Duration) -> (u16, Vec<u8>) {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("soak connect");
    stream.set_read_timeout(Some(read_timeout)).ok();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer soak-key\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut buf = Vec::new();
    let read_result = stream.read_to_end(&mut buf);
    let status = String::from_utf8_lossy(&buf)
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    if status == 0 {
        eprintln!(
            "[soak] 空响应诊断: read={read_result:?} bytes={} head={:?}",
            buf.len(),
            String::from_utf8_lossy(&buf[..buf.len().min(160)])
        );
    }
    let start = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|p| p + 4)
        .unwrap_or(buf.len());
    (status, buf[start..].to_vec())
}

/// 客户端取消型请求：读到指定字节后断开
fn http_req_cancel_after(port: u16, body: &str, read_len: usize) {
    let Ok(mut stream) = std::net::TcpStream::connect(("127.0.0.1", port)) else {
        return;
    };
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
    let req = format!(
        "POST /v1/messages HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer soak-key\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(req.as_bytes());
    let mut buf = vec![0u8; read_len.max(1)];
    let _ = std::io::Read::read(&mut stream, &mut buf);
    drop(stream);
}

const MSG: &str =
    r#"{"model":"GLM-5.3","max_tokens":8,"messages":[{"role":"user","content":"soak"}]}"#;

#[test]
#[ignore]
fn soak_stability() {
    let mock = MockUpstream::start().expect("mock");
    super::http_client::set_upstream_override(Some(format!("http://127.0.0.1:{}", mock.port)));
    let dir = std::env::temp_dir().join(format!("gwsoak-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let paths = P {
        home: dir.clone(),
        data_root: dir.clone(),
    };
    for id in ["s1", "s2", "s3"] {
        let acc = store::Account {
            id: id.into(),
            name: id.into(),
            created_at: String::new(),
            updated_at: String::new(),
            hash: String::new(),
            credentials: json!({ "zcodejwttoken": format!("eyJhbGciOiJub25lIn0.{id}.c2ln") }),
            config: None,
            virtual_device_mid: None,
            virtual_arms_uid: None,
        };
        store::save_account(&paths, &acc).unwrap();
    }
    let cfg = GatewayConfig {
        enabled: true,
        port: 0,
        key: "soak-key".into(),
        solver_python: None,
        solver_script: None,
        timeouts: super::timeout::Timeouts::for_tests(),
    };
    let port = start(cfg, paths.clone()).expect("gateway start");
    if let Some(st) = live_state() {
        for id in ["s1", "s2", "s3"] {
            st.pool.with_state(id, |s| {
                s.quota = Some(json!({ "remaining": 1000.0 }));
                s.quota_at = super::pool::now_ms();
            });
        }
    }

    let deadline = Instant::now() + Duration::from_secs(SOAK_MINUTES * 60);
    let mut samples: Vec<(usize, usize, u64, usize)> = Vec::new(); // (idx, threads, rss_kb, streams_active_snapshot)
    let mut req_done = 0usize;
    let mut req_fail_expected = 0usize;
    let iter = Arc::new(AtomicUsize::new(0));
    let mut next_sample = Instant::now() + Duration::from_secs(SAMPLE_EVERY_SECS);

    while Instant::now() < deadline {
        let n = iter.fetch_add(1, Ordering::Relaxed);
        match n % 12 {
            0..=8 => {
                // 常规非流式成功（偶发 500/429 注入由 mock 轮换驱动）
                let (status, _) = http_req(port, "/v1/messages", MSG, Duration::from_secs(20));
                match status {
                    200 => req_done += 1,
                    500 | 502 | 503 | 504 | 429 => req_fail_expected += 1,
                    other => panic!("soak 意外状态码 {other}"),
                }
            }
            9 => {
                // 流式长事件流（完整读完）
                mock.set(|g| {
                    g.sse_interval_ms = 10;
                    g.sse_events = (0..20)
                        .map(|i| {
                            format!(r#"{{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"s{i}"}}}}"#)
                        })
                        .collect();
                    g.json_body = default_ok_body();
                });
                let (status, body) = http_req(port, "/v1/messages", MSG, Duration::from_secs(20));
                assert_eq!(
                    status,
                    200,
                    "流式轮必须成功: {}",
                    String::from_utf8_lossy(&body)
                );
                let text = String::from_utf8_lossy(&body);
                assert!(text.contains("s19"), "流式末事件在位");
                req_done += 1;
                mock.set(|g| g.sse_events.clear());
            }
            10 => {
                // 客户端取消型流（读一点就断）
                mock.set(|g| {
                    g.sse_interval_ms = 30;
                    g.sse_events = (0..40)
                        .map(|i| format!(r#"{{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"c{i}"}}}}"#))
                        .collect();
                });
                http_req_cancel_after(port, MSG, 256);
                req_done += 1;
                mock.set(|g| g.sse_events.clear());
            }
            _ => {
                // 并发争用注入（3008）
                mock.set(|g| {
                    g.json_body = json!({"code": 3008, "msg": "concurrency"});
                    g.sse_events.clear();
                });
                let (status, _) = http_req(port, "/v1/messages", MSG, Duration::from_secs(20));
                assert!(
                    status == 429 || status == 200,
                    "争用轮只允许 429/200: {status}"
                );
                req_fail_expected += 1;
                mock.set(|g| g.json_body = default_ok_body());
            }
        }
        // 500/429 注入：每 6 轮翻一次 mock 行为
        if n % 6 == 3 {
            mock.set(|g| {
                g.json_body = json!({"msg":"boom"});
            });
        } else if n % 6 == 5 {
            mock.set(|g| g.json_body = default_ok_body());
        }

        if Instant::now() >= next_sample {
            // 采样前先等在途请求排空（许可归零检查的窗口边界）
            let st = live_state().expect("live state");
            let mut waited = 0;
            while st.limiter.global_inflight() > 0 && waited < 30 {
                std::thread::sleep(Duration::from_millis(200));
                waited += 1;
            }
            let inflight = st.limiter.global_inflight();
            let streams = st.metrics.snapshot()["stream_active"].as_i64().unwrap_or(0);
            assert_eq!(inflight, 0, "采样窗边界许可必须归零（无泄漏）");
            assert_eq!(streams, 0, "采样窗边界活动流必须归零");
            for id in ["s1", "s2", "s3"] {
                assert_eq!(st.limiter.account_inflight(id), 0, "账号 {id} 许可归零");
            }
            let idx = samples.len();
            samples.push((idx, proc_threads(), proc_rss_kb(), streams as usize));
            eprintln!(
                "[soak] t={}s done={} expected_fail={} threads={} rss={}KB inflight=0",
                (idx + 1) as u64 * SAMPLE_EVERY_SECS,
                req_done,
                req_fail_expected,
                proc_threads(),
                proc_rss_kb()
            );
            next_sample += Duration::from_secs(SAMPLE_EVERY_SECS);
        }
        std::thread::sleep(Duration::from_millis(200));
    }

    // 趋势断言：末 1/4 段 RSS/线程均值不得高于首 1/4 段 25% 以上
    let quarter = samples.len() / 4;
    if quarter >= 1 {
        let head: Vec<_> = samples[..quarter].to_vec();
        let tail: Vec<_> = samples[samples.len() - quarter..].to_vec();
        let head_rss: u64 = head.iter().map(|s| s.2).sum::<u64>() / head.len() as u64;
        let tail_rss: u64 = tail.iter().map(|s| s.2).sum::<u64>() / tail.len() as u64;
        let head_t: usize = head.iter().map(|s| s.1).sum::<usize>() / head.len();
        let tail_t: usize = tail.iter().map(|s| s.1).sum::<usize>() / tail.len();
        eprintln!(
            "[soak] trend: rss {head_rss}KB -> {tail_rss}KB, threads {head_t} -> {tail_t}, total_done={req_done}, expected_fail={req_fail_expected}"
        );
        assert!(
            tail_rss <= head_rss + head_rss / 4 + 4096,
            "RSS 有泄漏嫌疑: {head_rss}KB -> {tail_rss}KB"
        );
        assert!(
            tail_t <= head_t + head_t / 4 + 8,
            "线程数有泄漏嫌疑: {head_t} -> {tail_t}"
        );
    }
    assert!(
        req_done >= 200,
        "30 分钟流量过少，采样失效: done={req_done}"
    );
    eprintln!(
        "[soak] PASS: done={req_done} expected_fail={req_fail_expected} accepts={} requests={}",
        mock.accept_count(),
        mock.request_count()
    );

    stop();
    super::http_client::set_upstream_override(None);
    std::fs::remove_dir_all(&dir).ok();
}
