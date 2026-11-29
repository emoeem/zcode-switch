//! mock upstream（任务书 M0-7，仅测试面）：进程内 tokio 异步 HTTP/1.1 服务器，
//! 覆盖关键失败形态：固定状态码、延迟响应头、慢速 SSE、SSE 中断、HTTP 200
//! 业务错误、连接重置、超大响应。自建 accept 循环以统计 TCP accept 数
//!（T01 连接复用验收面），行为由共享 MockConfig 驱动，支持按请求序号轮换
//! 行为（sequence）。全异步 IO：并发连接互不阻塞（T04/T05 并发观察面前提）。

#![cfg(test)]

use std::io::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// mock 行为配置（每次测试启动前设定）
#[derive(Clone, Debug, Default)]
pub struct MockConfig {
    /// 非 SSE：返回该 JSON body
    pub json_body: serde_json::Value,
    /// 非 SSE：HTTP 状态码
    pub status: u16,
    /// SSE data 载荷序列（逐条 "data: X\n\n"）；非空且 status=200 且无 pad 时按 SSE 形态响应
    pub sse_events: Vec<String>,
    /// 每个事件之间的间隔（毫秒，0 = 连发）
    pub sse_interval_ms: u64,
    /// 响应头之前的延迟（首包超时测试）
    pub header_delay_ms: u64,
    /// 发出前 N 个 SSE 事件后停止输出但不关闭（静默超时测试）
    pub stall_after_events: Option<usize>,
    /// 发出前 N 个 SSE 事件后硬断连接（流中断测试）
    pub close_after_events: Option<usize>,
    /// 非 SSE body 额外填充字节数（超大响应测试）
    pub pad_bytes: usize,
    /// 附加 Retry-After 头
    pub retry_after: Option<u64>,
    /// 读取请求后直接断连（请求阶段连接重置）
    pub reset_on_request: bool,
    /// 按请求序号轮换行为（第 i 个请求用 sequence[min(i, n-1)]）；空 = 恒定行为
    pub sequence: Vec<MockConfig>,
    /// 每个 SSE 事件拆成两次 write（尾部 2 字节延迟），强制跨块 UTF-8/事件切分
    pub split_writes: bool,
}

impl MockConfig {
    pub fn sensible_default() -> MockConfig {
        MockConfig {
            json_body: default_ok_body(),
            sse_events: default_sse_events(),
            status: 200,
            ..Default::default()
        }
    }
}

/// mock 默认成功 JSON（Anthropic messages 形态）
pub fn default_ok_body() -> serde_json::Value {
    serde_json::json!({ "id": "msg_mock", "type": "message", "role": "assistant",
        "model": "GLM-5.3", "content": [{ "type": "text", "text": "mock ok" }],
        "stop_reason": "end_turn", "usage": { "input_tokens": 1, "output_tokens": 2 } })
}

/// 默认 SSE 事件序列（完整 Anthropic 事件流）
pub fn default_sse_events() -> Vec<String> {
    vec![
        r#"{"type":"message_start","message":{"id":"msg_m","usage":{"input_tokens":1}}}"#.into(),
        r#"{"type":"content_block_start","index":0,"content_block":{"type":"text"}}"#.into(),
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"你好"}}"#.into(),
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"世界"}}"#.into(),
        r#"{"type":"content_block_stop","index":0}"#.into(),
        r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}"#.into(),
        r#"{"type":"message_stop"}"#.into(),
    ]
}

/// 请求头快照集合（(小写名, 值) 列表，按请求序）
pub type HeaderSnapshots = Arc<Mutex<Vec<Vec<(String, String)>>>>;

pub struct MockUpstream {
    pub port: u16,
    pub cfg: Arc<Mutex<MockConfig>>,
    pub accepts: Arc<AtomicUsize>,
    pub requests: Arc<AtomicUsize>,
    /// 收到的 Authorization 头（T02 认证不串号）
    pub auth_seen: Arc<Mutex<Vec<String>>>,
    /// 每个请求的完整头快照（T19 会话 id 稳定性）
    pub headers_seen: HeaderSnapshots,
    /// 在飞的请求处理协程数（并发上限验证）
    pub handlers_active: Arc<AtomicUsize>,
    /// 在飞峰值（并发上限验证）
    pub handlers_max: Arc<AtomicUsize>,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl MockUpstream {
    /// 在独立线程 + 独立 tokio runtime 拉起 mock；返回句柄（drop 即关停）
    pub fn start() -> std::io::Result<MockUpstream> {
        let std_listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
        std_listener.set_nonblocking(true)?;
        let port = std_listener.local_addr()?.port();
        let cfg = Arc::new(Mutex::new(MockConfig::sensible_default()));
        let accepts = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let auth_seen = Arc::new(Mutex::new(Vec::new()));
        let headers_seen = Arc::new(Mutex::new(Vec::new()));
        let handlers_active = Arc::new(AtomicUsize::new(0));
        let handlers_max = Arc::new(AtomicUsize::new(0));
        let shutdown = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let (c2, a2, r2, au2, hs2, h2, hm2, s2) = (
            cfg.clone(),
            accepts.clone(),
            requests.clone(),
            auth_seen.clone(),
            headers_seen.clone(),
            handlers_active.clone(),
            handlers_max.clone(),
            shutdown.clone(),
        );
        let thread = std::thread::Builder::new()
            .name("zsw-gw-mock".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("mock runtime");
                rt.block_on(async move {
                    let listener = match TcpListener::from_std(std_listener) {
                        Ok(l) => l,
                        Err(_) => return,
                    };
                    loop {
                        if s2.load(Ordering::Relaxed) {
                            break;
                        }
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                            r = listener.accept() => if let Ok((stream, _addr)) = r {
                                    a2.fetch_add(1, Ordering::Relaxed);
                                    let _ = stream.set_nodelay(true);
                                    let (cfg, req, au, hs, h, hm) = (
                                        c2.clone(),
                                        r2.clone(),
                                        au2.clone(),
                                        hs2.clone(),
                                        h2.clone(),
                                        hm2.clone(),
                                    );
                                tokio::spawn(async move {
                                    handle_conn(stream, cfg, req, au, hs, h, hm).await;
                                });
                            }
                        }
                    }
                });
                // runtime drop：未完成的 handler 任务随 runtime 关停
            })
            .expect("mock thread");
        Ok(MockUpstream {
            port,
            cfg,
            accepts,
            requests,
            auth_seen,
            headers_seen,
            handlers_active,
            handlers_max,
            shutdown,
            thread: Some(thread),
        })
    }

    pub fn set(&self, f: impl FnOnce(&mut MockConfig)) {
        if let Ok(mut g) = self.cfg.lock() {
            f(&mut g);
        }
    }

    pub fn accept_count(&self) -> usize {
        self.accepts.load(Ordering::Relaxed)
    }

    pub fn request_count(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }

    pub fn auths(&self) -> Vec<String> {
        self.auth_seen.lock().map(|g| g.clone()).unwrap_or_default()
    }

    pub fn all_headers(&self) -> Vec<Vec<(String, String)>> {
        self.headers_seen
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub fn handler_peak(&self) -> usize {
        self.handlers_max.load(Ordering::Relaxed)
    }
}

impl Drop for MockUpstream {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// 读取一个完整 HTTP 请求（按 Content-Length）；返回 (method, path, headers, body)
async fn read_request(
    stream: &mut TcpStream,
) -> Option<(String, String, Vec<(String, String)>, Vec<u8>)> {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        if let Some(pos) = find_double_crlf(&buf) {
            let head = String::from_utf8_lossy(&buf[..pos]).to_string();
            let mut lines = head.split("\r\n");
            let request_line = lines.next().unwrap_or("").to_string();
            let headers: Vec<(String, String)> = lines
                .filter_map(|l| l.split_once(':'))
                .map(|(k, v)| (k.trim().to_lowercase(), v.trim().to_string()))
                .collect();
            let content_length = headers
                .iter()
                .find(|(k, _)| k == "content-length")
                .and_then(|(_, v)| v.parse::<usize>().ok())
                .unwrap_or(0);
            let body_start = pos + 4;
            while buf.len() < body_start + content_length {
                let n = stream.read(&mut tmp).await.ok()?;
                if n == 0 {
                    return None;
                }
                buf.extend_from_slice(&tmp[..n]);
            }
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or("").to_string();
            let path = parts.next().unwrap_or("").to_string();
            let body = buf[body_start..body_start + content_length].to_vec();
            return Some((method, path, headers, body));
        }
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn write_headers(
    buf: &mut Vec<u8>,
    status: u16,
    content_type: &str,
    retry_after: Option<u64>,
    content_length: Option<usize>,
) {
    let reason = match status {
        200 => "OK",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Status",
    };
    let ra = retry_after
        .map(|s| format!("Retry-After: {s}\r\n"))
        .unwrap_or_default();
    let cl = content_length
        .map(|n| format!("Content-Length: {n}\r\n"))
        .unwrap_or_default();
    let _ = write!(
        buf,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\n{ra}{cl}Connection: keep-alive\r\n\r\n"
    );
}

async fn handle_conn(
    mut stream: TcpStream,
    cfg: Arc<Mutex<MockConfig>>,
    requests: Arc<AtomicUsize>,
    auth_seen: Arc<Mutex<Vec<String>>>,
    headers_seen: HeaderSnapshots,
    handlers_active: Arc<AtomicUsize>,
    handlers_max: Arc<AtomicUsize>,
) {
    // keep-alive：循环处理同连接请求（T01 连接复用观察面）；SSE 响应后关闭
    loop {
        let Some((_method, _path, headers, _body)) = read_request(&mut stream).await else {
            return;
        };
        requests.fetch_add(1, Ordering::Relaxed);
        let active = handlers_active.fetch_add(1, Ordering::Relaxed) + 1;
        handlers_max.fetch_max(active, Ordering::Relaxed);
        if let Some(auth) = headers.iter().find(|(k, _)| k == "authorization") {
            auth_seen.lock().unwrap().push(auth.1.clone());
        }
        headers_seen.lock().unwrap().push(headers.clone());
        let snapshot = pick_behavior(&cfg, requests.load(Ordering::Relaxed));
        let outcome = if snapshot.reset_on_request {
            // 硬断（请求阶段连接重置）
            Err(())
        } else {
            respond(&mut stream, &snapshot).await
        };
        handlers_active.fetch_sub(1, Ordering::Relaxed);
        match outcome {
            Ok(true) => {
                // SSE 完成：关闭连接（网关侧 EOF = 正常流结束）
                let _ = stream.shutdown().await;
                return;
            }
            Ok(false) => {} // keep-alive 继续
            Err(()) => {
                let _ = stream.shutdown().await;
                return;
            }
        }
    }
}

/// 行为选择：sequence 非空时按请求序号轮换（第 i 个请求用 sequence[min(i, n-1)]）
fn pick_behavior(cfg: &Mutex<MockConfig>, request_index_1based: usize) -> MockConfig {
    let g = cfg.lock().unwrap();
    if g.sequence.is_empty() {
        return g.clone();
    }
    let idx = request_index_1based
        .saturating_sub(1)
        .min(g.sequence.len() - 1);
    g.sequence[idx].clone()
}

/// 响应一个请求；Ok(true) = 响应后应关闭连接
async fn respond(stream: &mut TcpStream, cfg: &MockConfig) -> Result<bool, ()> {
    if cfg.header_delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(cfg.header_delay_ms)).await;
    }
    if !cfg.sse_events.is_empty() && cfg.pad_bytes == 0 && cfg.status == 200 {
        // SSE 形态（无 Content-Length：流式直到关闭）
        let mut head = Vec::new();
        write_headers(&mut head, 200, "text/event-stream", cfg.retry_after, None);
        if stream.write_all(&head).await.is_err() {
            return Err(());
        }
        let _ = stream.flush().await;
        for (i, evt) in cfg.sse_events.iter().enumerate() {
            if let Some(after) = cfg.stall_after_events {
                if i >= after {
                    // 静默挂住（由网关静默超时或关停收尾）
                    tokio::time::sleep(Duration::from_secs(120)).await;
                    return Ok(true);
                }
            }
            if let Some(after) = cfg.close_after_events {
                if i >= after {
                    // 硬断（流中断）
                    return Err(());
                }
            }
            if cfg.sse_interval_ms > 0 && i > 0 {
                tokio::time::sleep(Duration::from_millis(cfg.sse_interval_ms)).await;
            }
            let wire = format!("data: {evt}\n\n");
            let ok = if cfg.split_writes && wire.len() > 6 {
                // 字节级拆分（可能拦腰切断 UTF-8/事件），中间 flush
                let cut = wire.len() - 2;
                stream.write_all(&wire.as_bytes()[..cut]).await.is_ok()
                    && stream.flush().await.is_ok()
                    && {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        stream.write_all(&wire.as_bytes()[cut..]).await.is_ok()
                    }
            } else {
                stream.write_all(wire.as_bytes()).await.is_ok()
            };
            if !ok || stream.flush().await.is_err() {
                return Err(());
            }
        }
        // 正常收尾：关闭连接（SSE 无分帧结尾，网关以 EOF 判定正常结束）
        return Ok(true);
    }
    // 非 SSE JSON 形态（Content-Length 使 keep-alive 下客户端可判定 body 结尾）
    let mut body = serde_json::to_vec(&cfg.json_body).unwrap_or_default();
    if cfg.pad_bytes > 0 {
        body.extend(std::iter::repeat_n(b'x', cfg.pad_bytes));
    }
    let len = body.len();
    let mut head = Vec::new();
    write_headers(
        &mut head,
        cfg.status,
        "application/json",
        cfg.retry_after,
        Some(len),
    );
    body.splice(..0, head);
    if stream.write_all(&body).await.is_err() || stream.flush().await.is_err() {
        return Err(());
    }
    Ok(false) // keep-alive
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_serves_json_and_sse() {
        let m = MockUpstream::start().unwrap();
        m.set(|g| g.sse_events.clear());
        // JSON keep-alive 两次复用
        let mut s = TcpStream::connect(("127.0.0.1", m.port)).await.unwrap();
        for _ in 0..2 {
            s.write_all(b"POST /x HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\n{}")
                .await
                .unwrap();
            let mut buf = Vec::new();
            let n = read_one_response(&mut s, &mut buf).await;
            assert!(n > 0);
            let text = String::from_utf8_lossy(&buf[..n]).to_string();
            assert!(
                text.contains("mock ok"),
                "resp1 not ok: {}",
                text.escape_default()
            );
        }
        m.set(|g| {
            g.json_body = serde_json::Value::Null;
            g.sse_events = vec!["hello".into()];
        });
        // SSE 后服务器主动关闭
        s.write_all(b"POST /x HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\n{}")
            .await
            .unwrap();
        let mut all = Vec::new();
        let _ = s.read_to_end(&mut all).await;
        let text = String::from_utf8_lossy(&all).to_string();
        assert!(text.contains("data: hello\n\n"), "{text}");
        assert_eq!(m.request_count(), 3);
        assert!(
            m.accept_count() == 1,
            "keep-alive 两次 JSON 复用同一连接: {}",
            m.accept_count()
        );
    }

    async fn read_one_response(s: &mut TcpStream, buf: &mut Vec<u8>) -> usize {
        let mut got = 0;
        let mut tmp = [0u8; 4096];
        loop {
            let n = s.read(&mut tmp).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            got += n;
            // JSON 响应以 Content-Length 结束；此处简化：读到双事件足够即返回
            if let Some(pos) = find_double_crlf(buf) {
                let head = String::from_utf8_lossy(&buf[..pos]).to_string();
                let cl = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                if buf.len() >= pos + 4 + cl {
                    break;
                }
            }
        }
        got
    }
}
