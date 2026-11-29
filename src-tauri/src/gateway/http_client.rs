//! 共享上游 HTTP 层（GW-01/02 修复面）：GatewayState 生命周期内唯一
//! `reqwest::Client`，多请求 Clone 共享底层连接池，绝不在请求/重试路径重建。
//!
//! Client 只承载不含账号秘密的通用传输配置（connect timeout、连接池参数、
//! redirect 上限）；Authorization/x-api-key 逐请求在 RequestBuilder 上设置。
//! 无 Client 级总超时（长流保护）；首包超时包住 `.send()`（语义 = 等响应头）。
//!
//! 代理：reqwest 默认读取 HTTP_PROXY/HTTPS_PROXY 环境变量，与旧 ureq 行为一致，
//! 不调用 no_proxy()（任务书 M1-8）。
//! redirect：限 4 跳；reqwest 不会把 Authorization 转发到跨主机目标
//!（std 实现按 cross-host 剥离敏感头），并在 M1 验收记录该结论。

use super::timeout::Timeouts;
use std::time::Duration;

/// 上游传输层错误（GW-06/任务书 M4.1 传输子集）。
/// `is_transport()` 命中的类别计入账号健康熔断；业务类（耗尽/风控/验证码）
/// 由 error.rs 的 Verdict 体系处理，不进本枚举。
#[derive(Debug, Clone, PartialEq)]
pub enum UpstreamError {
    /// 建连阶段超时
    ConnectTimeout,
    /// DNS 解析失败
    DnsFailure,
    /// TLS 握手失败
    TlsFailure,
    /// 其它连接失败（拒连/网络不可达等）
    ConnectFailed,
    /// 首包（响应头）等待超时
    HeaderTimeout,
    /// 流式静默超时（每 chunk 重置计时后仍无数据）
    StreamIdleTimeout,
    /// 流式首事件 priming 超时
    PrimeTimeout,
    /// 响应体读取错误（网络中断等）
    BodyError(String),
    /// 响应超限（明确失败，绝不静默截断，GW-10）
    ResponseTooLarge,
    /// 上游响应协议非法（EOF 无事件、非预期形态）
    InvalidResponse(String),
    /// 客户端取消 / 网关关停（不惩罚账号）
    ClientCancelled,
}

impl UpstreamError {
    /// reqwest 错误 → 类别。优先用 reqwest 类型化判定（is_connect/is_timeout/
    /// is_body/is_decode，任务书 M4-15"不以字符串为唯一依据"）；DNS 与 TLS 的
    /// 细分在 reqwest 无类型接口，回退到 source 链文案识别，未命中归 ConnectFailed。
    pub fn from_reqwest(e: &reqwest::Error) -> UpstreamError {
        if e.is_timeout() && e.is_connect() {
            return UpstreamError::ConnectTimeout;
        }
        if e.is_connect() {
            let text = error_chain_text(e);
            if text.contains("dns error")
                || text.contains("failed to lookup")
                || text.contains("name or service not known")
            {
                return UpstreamError::DnsFailure;
            }
            if text.contains("certificate") || text.contains("tls") || text.contains("alert") {
                return UpstreamError::TlsFailure;
            }
            return UpstreamError::ConnectFailed;
        }
        if e.is_timeout() {
            // Client 无读超时，走到这里说明是底层连接级超时
            return UpstreamError::HeaderTimeout;
        }
        if e.is_body() || e.is_decode() {
            return UpstreamError::BodyError(e.to_string());
        }
        UpstreamError::InvalidResponse(e.to_string())
    }

    /// 计入账号传输熔断的类别（任务书 2.4：持续连接失败/DNS/TLS/5xx/首包超时）
    pub fn is_transport(&self) -> bool {
        matches!(
            self,
            UpstreamError::ConnectTimeout
                | UpstreamError::DnsFailure
                | UpstreamError::TlsFailure
                | UpstreamError::ConnectFailed
                | UpstreamError::HeaderTimeout
                | UpstreamError::StreamIdleTimeout
                | UpstreamError::PrimeTimeout
        )
    }

    /// 诊断标签（进 reqlog 与指标，不含凭据）
    pub fn label(&self) -> &'static str {
        match self {
            UpstreamError::ConnectTimeout => "connect_timeout",
            UpstreamError::DnsFailure => "dns_failure",
            UpstreamError::TlsFailure => "tls_failure",
            UpstreamError::ConnectFailed => "connect_failed",
            UpstreamError::HeaderTimeout => "header_timeout",
            UpstreamError::StreamIdleTimeout => "stream_idle_timeout",
            UpstreamError::PrimeTimeout => "prime_timeout",
            UpstreamError::BodyError(_) => "body_error",
            UpstreamError::ResponseTooLarge => "response_too_large",
            UpstreamError::InvalidResponse(_) => "invalid_response",
            UpstreamError::ClientCancelled => "client_cancelled",
        }
    }
}

fn error_chain_text(e: &reqwest::Error) -> String {
    let mut text = e.to_string().to_lowercase();
    let mut src: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(e);
    while let Some(s) = src {
        text.push_str("; ");
        text.push_str(&s.to_string().to_lowercase());
        src = s.source();
    }
    text
}

/// 共享上游客户端：构建一次，整个网关运行周期持有（任务书 5.1）。
pub struct UpstreamHttp {
    client: reqwest::Client,
}

impl UpstreamHttp {
    /// 构建失败必须返回 Err（阻止网关进入"运行中"），不得 expect 崩溃桌面应用。
    pub fn new(t: &Timeouts) -> Result<UpstreamHttp, String> {
        let client = reqwest::Client::builder()
            .connect_timeout(t.connect())
            .pool_idle_timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(4)
            .redirect(reqwest::redirect::Policy::limited(4))
            // 不设总超时：流式响应持续生成期间不得被短总超时切断（任务书 2.2）
            .build()
            .map_err(|e| format!("上游 HTTP 客户端构建失败: {e}"))?;
        Ok(UpstreamHttp { client })
    }

    pub fn client(&self) -> &reqwest::Client {
        &self.client
    }

    /// POST JSON 并等待响应头（首包超时包住 send）。
    /// 认证头由调用方逐 rung 构建传入，绝不缓存到共享 Client 默认头。
    pub async fn send_json(
        &self,
        url: &str,
        headers: &[(String, String)],
        payload: &str,
        first_byte: Duration,
    ) -> Result<reqwest::Response, UpstreamError> {
        let mut rb = self.client.post(url);
        for (k, v) in headers {
            rb = rb.header(k.as_str(), v.as_str());
        }
        let fut = rb.body(payload.to_owned()).send();
        match tokio::time::timeout(first_byte, fut).await {
            Err(_) => Err(UpstreamError::HeaderTimeout),
            Ok(Err(e)) => Err(UpstreamError::from_reqwest(&e)),
            Ok(Ok(resp)) => Ok(resp),
        }
    }
}

/// 读净响应体：超限明确报错（GW-10 修复面），不静默截断；总时长受
/// `total` 约束（非流式总超时覆盖响应头之后的完整 body 阶段）。
pub async fn read_body_bounded(
    resp: reqwest::Response,
    cap: u64,
    total: Duration,
) -> Result<Vec<u8>, UpstreamError> {
    let fut = async {
        let mut out: Vec<u8> = Vec::with_capacity(8192);
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = futures_util::StreamExt::next(&mut stream).await {
            let bytes = chunk.map_err(|e| UpstreamError::BodyError(e.to_string()))?;
            if out.len() as u64 + bytes.len() as u64 > cap {
                return Err(UpstreamError::ResponseTooLarge);
            }
            out.extend_from_slice(&bytes);
        }
        Ok(out)
    };
    match tokio::time::timeout(total, fut).await {
        Err(_) => Err(UpstreamError::HeaderTimeout),
        Ok(r) => r,
    }
}

/// 测试面：把上游 URL 指到本进程 mock（生产路径恒为 None，零开销）。
#[cfg(test)]
static UPSTREAM_OVERRIDE: std::sync::OnceLock<std::sync::RwLock<Option<String>>> =
    std::sync::OnceLock::new();

#[cfg(test)]
pub fn set_upstream_override(url: Option<String>) {
    let cell = UPSTREAM_OVERRIDE.get_or_init(|| std::sync::RwLock::new(None));
    if let Ok(mut g) = cell.write() {
        *g = url;
    }
}

/// resolve_rungs 应用 override：测试时全通道指向 mock；None 时原样返回。
pub fn apply_upstream_override(url: &str) -> String {
    #[cfg(test)]
    {
        if let Some(cell) = UPSTREAM_OVERRIDE.get() {
            if let Ok(g) = cell.read() {
                if let Some(base) = g.as_ref() {
                    // 保留原 path（mock 按 path 无差别响应）
                    let path = url
                        .split_once("://")
                        .and_then(|(_, rest)| rest.split_once('/'))
                        .map(|(_, p)| format!("/{p}"))
                        .unwrap_or_else(|| "/".to_string());
                    return format!("{}{}", base.trim_end_matches('/'), path);
                }
            }
        }
    }
    url.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_builds_with_defaults() {
        let t = Timeouts::default();
        let up = UpstreamHttp::new(&t);
        assert!(up.is_ok(), "共享 Client 构建必须成功: {:?}", up.err());
    }

    #[test]
    fn reqwest_error_classification() {
        // 拒连（本机未监听端口）→ 传输类可辨识错误。
        // 平台差异（Windows CI 实测）：拒连的 RST 可能不快于首包超时浮出，
        // 此时按首包超时分类（HeaderTimeout 亦属传输族）；Unix 上为连接类。
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let up = UpstreamHttp::new(&Timeouts::for_tests()).unwrap();
            // 127.0.0.1 上未监听的端口：绑定一个 listener 拿端口再关掉，稳定拒连
            let l = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let port = l.local_addr().unwrap().port();
            drop(l);
            let err = up
                .send_json(
                    &format!("http://127.0.0.1:{port}/x"),
                    &[],
                    "{}",
                    Duration::from_secs(2),
                )
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    UpstreamError::ConnectFailed
                        | UpstreamError::ConnectTimeout
                        | UpstreamError::DnsFailure
                        | UpstreamError::HeaderTimeout
                ),
                "拒连应归传输类（连接/超时族）: {err:?}"
            );
            assert!(err.is_transport());
        });
    }

    #[test]
    fn transport_labels_distinct() {
        let labels: Vec<&str> = vec![
            UpstreamError::ConnectTimeout.label(),
            UpstreamError::DnsFailure.label(),
            UpstreamError::TlsFailure.label(),
            UpstreamError::ConnectFailed.label(),
            UpstreamError::HeaderTimeout.label(),
            UpstreamError::StreamIdleTimeout.label(),
            UpstreamError::PrimeTimeout.label(),
            UpstreamError::BodyError("x".into()).label(),
            UpstreamError::ResponseTooLarge.label(),
            UpstreamError::InvalidResponse("x".into()).label(),
            UpstreamError::ClientCancelled.label(),
        ];
        let uniq = labels.iter().collect::<std::collections::HashSet<_>>();
        assert_eq!(uniq.len(), labels.len(), "诊断标签必须可区分");
    }

    #[test]
    fn override_keeps_path() {
        set_upstream_override(Some("http://127.0.0.1:9/".into()));
        assert_eq!(
            apply_upstream_override("https://zcode.z.ai/api/v1/zcode-plan/anthropic/v1/messages"),
            "http://127.0.0.1:9/api/v1/zcode-plan/anthropic/v1/messages"
        );
        set_upstream_override(None);
    }
}
