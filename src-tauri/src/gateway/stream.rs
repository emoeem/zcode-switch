//! 异步流式管道（GW-03 修复面，任务书 M3）。
//!
//! - 上游流由 `bytes_stream()` 异步接管，替换 std::thread 阻塞泵；
//! - SseDecoder 字节级输入原样保留（跨块 UTF-8 / LF-CRLF / 多行 data 不回归）；
//! - 首事件 priming：响应提交前有界缓冲（字节/时间双上限）读取首个成型事件，
//!   命中 error 事件可在提交前换号；priming 失败即传输失败（未提交任何内容）；
//! - 每收到一个 chunk 重置静默计时（timeout.rs 的 stream_idle_secs）；
//! - 背压：有界 mpsc(16)，客户端慢不无限累积；客户端断开 → send 失败 → 停读
//!   上游 → 许可 Drop 归还 → 上游连接随之关闭；
//! - 网关关停：CancellationToken 触发同样路径；
//! - `[DONE]` 只在正常 EOF 后发送；静默超时/读错误/取消不得伪装成成功完成。

use super::openai;
use super::sse;
use super::timeout::Timeouts;
use axum::body::Body;
use axum::response::Response;
use futures_util::StreamExt;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub type PinnedStream =
    Pin<Box<dyn futures_util::Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>;

/// 首事件 priming 结果：buffered 是已消费的原始字节（含成型事件），pump 先喂
/// 这些字节再继续读 stream；ended=true 表示上游已 EOF（缓冲即全部内容）。
pub struct PrimedSse {
    pub buffered: Vec<u8>,
    pub first_data: Option<String>,
    pub stream: PinnedStream,
    pub ended: bool,
}

/// 有界 priming：读到首个带 data 的成型事件（或 EOF / 上限）即返回。
/// 无 data 的注释/心跳事件保留在 buffered 中（透传保真，不丢字节）。
/// 超限按传输失败处理（未提交响应，可安全换号）。
pub async fn prime_sse(
    stream: PinnedStream,
    t: &Timeouts,
) -> Result<PrimedSse, super::http_client::UpstreamError> {
    let mut stream = stream;
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut scan = 0usize; // 已扫过（成型且无 data）的事件之前的字节偏移
    let deadline = tokio::time::Instant::now() + t.prime_wait();
    loop {
        if let Some(end) = sse::find_event_end(&buf[scan..]) {
            let end_abs = scan + end;
            let block: Vec<u8> = buf[scan..end_abs].to_vec();
            if let Some(data) = sse::parse_event_data(&block) {
                return Ok(PrimedSse {
                    buffered: buf,
                    first_data: Some(data),
                    stream,
                    ended: false,
                });
            }
            // 无 data 的事件（注释/心跳行）：保留字节，跳到下一个成型事件
            let term = if buf[end_abs..].starts_with(b"\r\n\r\n") {
                4
            } else {
                2
            };
            scan = end_abs + term;
            continue;
        }
        if buf.len() >= t.prime_max_bytes {
            return Err(super::http_client::UpstreamError::PrimeTimeout);
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(super::http_client::UpstreamError::PrimeTimeout);
        }
        match tokio::time::timeout(deadline - now, stream.next()).await {
            Err(_) => return Err(super::http_client::UpstreamError::PrimeTimeout),
            Ok(None) => {
                // EOF：残留块按成型事件处理（SseDecoder::finish 语义）
                if buf.is_empty() {
                    return Err(super::http_client::UpstreamError::InvalidResponse(
                        "上游在 SSE 首事件前关闭连接".into(),
                    ));
                }
                let data = sse::parse_event_data(&buf[scan..]);
                return Ok(PrimedSse {
                    buffered: buf,
                    first_data: data,
                    stream,
                    ended: true,
                });
            }
            Ok(Some(chunk)) => {
                let bytes = chunk
                    .map_err(|e| super::http_client::UpstreamError::BodyError(e.to_string()))?;
                buf.extend_from_slice(&bytes);
            }
        }
    }
}

/// 单个 SSE data 载荷 → OpenAI chunk 字节（[DONE] 由泵正常结束统一发送）
fn convert_event_data(
    data: &str,
    conv: &mut openai::StreamConverter,
    client_model: &str,
) -> Vec<u8> {
    if data.trim() == "[DONE]" {
        return vec![];
    }
    let Ok(evt) = serde_json::from_str::<serde_json::Value>(data) else {
        return vec![]; // 非 JSON data 载荷：忽略，不让坏数据毁流
    };
    match conv.feed(client_model, &evt) {
        Ok(chunks) => chunks.iter().flat_map(|c| c.as_bytes().to_vec()).collect(),
        Err(msg) => {
            let err = openai::sse(&serde_json::json!({
                "id": conv.chunk_id,
                "object": "chat.completion.chunk",
                "created": conv.created,
                "model": client_model,
                "choices": [{ "index": 0, "delta": {}, "finish_reason": null }],
                "error": { "message": msg, "type": "server_error" },
            }));
            err.into_bytes()
        }
    }
}

/// 逐字节管道：OpenAI 端点事件成型后转换；Anthropic 端点原样透传
struct Pipeline {
    dec: sse::SseDecoder,
    conv: Option<openai::StreamConverter>,
    client_model: String,
    is_openai: bool,
}

impl Pipeline {
    fn new(is_openai: bool, client_model: &str) -> Pipeline {
        Pipeline {
            dec: sse::SseDecoder::new(),
            conv: is_openai.then(|| openai::StreamConverter::new(client_model)),
            client_model: client_model.to_string(),
            is_openai,
        }
    }

    fn feed(&mut self, bytes: &[u8]) -> Vec<u8> {
        if !self.is_openai {
            return bytes.to_vec(); // Anthropic 原样透传（不重新编码，保留 event/id/retry）
        }
        let conv = self.conv.as_mut().expect("openai converter");
        let mut out = Vec::new();
        for data in self.dec.feed(bytes) {
            out.extend_from_slice(&convert_event_data(&data, conv, &self.client_model));
        }
        out
    }

    fn finish(&mut self) -> Vec<u8> {
        if !self.is_openai {
            return vec![];
        }
        let conv = self.conv.as_mut().expect("openai converter");
        let mut out = Vec::new();
        for data in self.dec.finish() {
            out.extend_from_slice(&convert_event_data(&data, conv, &self.client_model));
        }
        out
    }

    fn done_marker(&self) -> Vec<u8> {
        self.conv
            .as_ref()
            .map(|c| c.done().as_bytes().to_vec())
            .unwrap_or_default()
    }
}

/// 泵任务输入：许可 RAII 随任务移动（结束/取消/panic 都由 Drop 归还）
pub struct PumpInput {
    pub stream: PinnedStream,
    pub buffered: Vec<u8>,
    pub ended: bool,
    pub is_openai: bool,
    pub client_model: String,
    /// 流存续期间持有的全部许可（global + account），任务结束 Drop 归还
    pub _permits: Vec<Box<dyn std::any::Any + Send>>,
}

/// 构建流式响应并 spawn 泵任务（登记到 TaskTracker，受 CancellationToken 约束）
pub fn spawn_pump(
    st: &Arc<super::GatewayState>,
    input: PumpInput,
    status: u16,
    content_type: String,
    token: CancellationToken,
) -> Response {
    let metrics = st.metrics.clone();
    let idle = st.config_timeouts().stream_idle();
    metrics.stream_started();
    let (tx, rx) = mpsc::channel::<Result<Vec<u8>, std::io::Error>>(16);
    let st2 = st.clone();

    let fut = async move {
        let PumpInput {
            stream,
            buffered,
            ended,
            is_openai,
            client_model,
            _permits,
        } = input;
        let mut pipeline = Pipeline::new(is_openai, &client_model);
        if is_openai {
            if let Some(c) = pipeline.conv.as_ref() {
                let _ = tx
                    .send(Ok(openai::sse(&c.start_event()).into_bytes()))
                    .await;
            }
        }
        // priming 缓冲先喂（首个成型事件在此成型/转换）
        let first_out = pipeline.feed(&buffered);
        if !first_out.is_empty() && tx.send(Ok(first_out)).await.is_err() {
            metrics.stream_ended(true);
            drop(pipeline);
            return;
        }

        let mut stream = if ended { None } else { Some(stream) };
        let mut normal_eof = ended;
        let mut cancelled = false;
        #[allow(clippy::while_let_loop)]
        loop {
            let Some(s) = stream.as_mut() else { break };
            tokio::select! {
                _ = token.cancelled() => {
                    cancelled = true;
                    break;
                }
                r = tokio::time::timeout(idle, s.next()) => match r {
                    Err(_) => {
                        // 静默超时：终止读取，不伪装成功完成
                        st2.metrics.upstream_idle_timeouts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        eprintln!("[zsw-gw] 流式静默超时（{idle:?} 无数据），终止上游读取");
                        break;
                    }
                    Ok(None) => {
                        normal_eof = true;
                        break;
                    }
                    Ok(Some(Err(e))) => {
                        st2.metrics.upstream_body_errors.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let _ = tx.send(Err(std::io::Error::other(e.to_string()))).await;
                        break;
                    }
                    Ok(Some(Ok(chunk))) => {
                        let out = pipeline.feed(&chunk);
                        if !out.is_empty() && tx.send(Ok(out)).await.is_err() {
                            cancelled = true; // 客户端断开：立即停止消耗上游
                            break;
                        }
                    }
                }
            }
        }
        if normal_eof && !cancelled {
            let tail = pipeline.finish();
            if !tail.is_empty() {
                let _ = tx.send(Ok(tail)).await;
            }
            if is_openai {
                let _ = tx.send(Ok(pipeline.done_marker())).await;
            }
        }
        drop(tx); // 关闭流：异常终止（静默超时/读错误/取消）不下发 [DONE]
        metrics.stream_ended(cancelled);
        st2.pool.persist();
        // pipeline / _permits（许可组合）在此 Drop：许可归还、上游流关闭
        drop(pipeline);
    };
    let tracked = st.tracker.track_future(fut);
    tokio::spawn(tracked);

    let mut resp = Response::new(Body::from_stream(
        tokio_stream::wrappers::ReceiverStream::new(rx),
    ));
    let sc =
        axum::http::StatusCode::from_u16(status).unwrap_or(axum::http::StatusCode::BAD_GATEWAY);
    *resp.status_mut() = sc;
    if let Ok(v) = content_type.parse() {
        resp.headers_mut().insert("content-type", v);
    }
    resp.headers_mut()
        .insert("cache-control", "no-cache".parse().unwrap());
    resp
}

/// 首个成型 SSE 事件是否为上游错误事件（{"type":"error",...}）
pub fn first_event_is_error(first_data: &Option<String>) -> Option<String> {
    let data = first_data.as_ref()?;
    let Ok(v) = serde_json::from_str::<serde_json::Value>(data) else {
        return None;
    };
    if v.get("type").and_then(serde_json::Value::as_str) != Some("error") {
        // 兼容未带 type 名的错误事件
        v.get("error").filter(|e| e.is_object())?;
    }
    let err = v.get("error").cloned().unwrap_or(serde_json::Value::Null);
    Some(
        err.get("message")
            .and_then(serde_json::Value::as_str)
            .or_else(|| err.get("type").and_then(serde_json::Value::as_str))
            .unwrap_or("上游流式错误")
            .to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream_of(chunks: Vec<&[u8]>) -> PinnedStream {
        let items: Vec<reqwest::Result<bytes::Bytes>> = chunks
            .into_iter()
            .map(|c| Ok(bytes::Bytes::copy_from_slice(c)))
            .collect();
        Box::pin(futures_util::stream::iter(items))
    }

    #[tokio::test]
    async fn prime_finds_first_event_across_chunks() {
        let t = Timeouts::for_tests();
        let s = stream_of(vec![
            b"data: {\"ty",
            b"pe\":\"message_start\"}\n",
            b"\ndata: next\n\n",
        ]);
        let p = prime_sse(s, &t).await.unwrap();
        assert_eq!(
            p.first_data.as_deref(),
            Some("{\"type\":\"message_start\"}")
        );
        assert!(!p.ended);
        // buffered 含首个事件 + 终止符；剩余流里还有第二个事件
        assert!(p.buffered.ends_with(b"\n\n"));
    }

    #[tokio::test]
    async fn prime_skips_comment_events() {
        let t = Timeouts::for_tests();
        let s = stream_of(vec![b": keep-alive\n\ndata: hello\n\n"]);
        let p = prime_sse(s, &t).await.unwrap();
        assert_eq!(p.first_data.as_deref(), Some("hello"));
        assert!(
            p.buffered.starts_with(b": keep-alive"),
            "注释事件原样保留在缓冲"
        );
    }

    #[tokio::test]
    async fn prime_eof_flushes_tail() {
        let t = Timeouts::for_tests();
        let s = stream_of(vec![b"data: tail-only\n"]);
        let p = prime_sse(s, &t).await.unwrap();
        assert_eq!(p.first_data.as_deref(), Some("tail-only"));
        assert!(p.ended);
    }

    #[tokio::test]
    async fn prime_eof_without_any_event_is_invalid() {
        let t = Timeouts::for_tests();
        let s = stream_of(vec![b""]);
        let r = prime_sse(s, &t).await;
        assert!(matches!(
            r,
            Err(super::super::http_client::UpstreamError::InvalidResponse(_))
        ));
    }

    #[tokio::test]
    async fn prime_timeout_on_silence() {
        let t = Timeouts {
            prime_max_wait_ms: 50,
            prime_max_bytes: 1024,
            ..Timeouts::for_tests()
        };
        // 挂住的流：永不产出
        let s: PinnedStream = Box::pin(futures_util::stream::pending());
        let r = prime_sse(s, &t).await;
        assert!(matches!(
            r,
            Err(super::super::http_client::UpstreamError::PrimeTimeout)
        ));
    }

    #[test]
    fn error_event_detected() {
        assert_eq!(
            first_event_is_error(&Some(
                r#"{"type":"error","error":{"type":"api_error","message":"boom"}}"#.into()
            )),
            Some("boom".into())
        );
        assert!(first_event_is_error(&Some(r#"{"type":"message_start"}"#.into())).is_none());
        assert!(first_event_is_error(&None).is_none());
    }

    #[test]
    fn anthropic_passthrough_not_reencoded() {
        // passthrough 语义：原始字节即时转发（不做事件缓冲，保留 CRLF/注释/event/id）
        let mut p = Pipeline::new(false, "m");
        let out = p.feed(b": ping\r\n\r\ndata: a\r\n\r\n");
        assert_eq!(out, b": ping\r\n\r\ndata: a\r\n\r\n");
        let out2 = p.feed(b"data: ");
        assert_eq!(out2, b"data: ", "passthrough 不缓冲，逐 chunk 原样转发");
        let out3 = p.feed(b"b\r\n\r\n");
        assert_eq!(out3, b"b\r\n\r\n");
    }
}
