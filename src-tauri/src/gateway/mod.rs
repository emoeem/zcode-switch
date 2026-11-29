//! 本地聚合网关：axum 入站 + 账号池调度 + 上游状态机 + 异步流式透传。
//!
//! 生命周期（P0-01/P0-03）：`GatewayRuntime` 统一持有当前实例（state/端口/
//! shutdown 信号/服务线程完成信号/刷新句柄），`RUNTIME` 是唯一持有者，
//! `LIVE_STATE` 是可替换的活跃状态快照（RwLock）。配置切换事务：先验证新
//! 监听器可创建，再停旧换新；失败保留旧服务，配置不落盘由调用方保证。
//!
//! Gateway 2.0 稳定性改造（docs/gateway-2.0/）：
//! - 上游走共享 `reqwest::Client`（http_client.rs，GatewayState 生命周期唯一），
//!   不再 spawn_blocking + 每尝试新建 ureq Agent（GW-01/02 修复面）；
//! - 并发许可 RAII 化（limiter.rs）：全局 Semaphore(64) → 账号 Semaphore(3)，
//!   获取顺序固定，Future 取消/panic/客户端断开/网关关停由 Drop 归还
//!   （GW-04/05 修复面）；inflight 权威数据只在许可管理器一份；
//! - 分层超时（timeout.rs）：首包包住 send、流式逐 chunk 静默计时、非流式
//!   总超时覆盖完整 body（GW-06 修复面）；响应体超限明确报错（GW-10）；
//! - 流式为异步泵（stream.rs）：SSE 字节级解码保留、首事件 priming 提交前
//!   校验、[DONE] 只在正常 EOF 下发（GW-03 修复面）；
//! - 错误分类与最终出口映射（error.rs ClientFailure）：不再一律 429
//!   （GW-08 修复面）；2xx 承载业务错误提交前识别（GW-09 修复面）；
//! - 账号级熔断（health.rs）与出口级 EgressGuard 分离：单账号并发争用不再
//!   触发全池暂停（GW-12 修复面）；
//! - 指标（metrics.rs）来自真实执行路径；关停经 CancellationToken + TaskTracker
//!   取消并等待存量任务（GW-11 修复面）。

pub mod affinity;
pub mod captcha;
pub mod error;
pub mod health;
pub mod http_client;
pub mod limiter;
pub mod metrics;
#[cfg(test)]
pub mod mock_upstream;
pub mod openai;
pub mod pool;
pub mod refresh;
#[cfg(test)]
pub mod soak;
pub mod sse;
pub mod stream;
pub mod timeout;
pub mod transform;

use crate::store::{self, Paths};
use axum::extract::{ConnectInfo, DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use error::ClientFailure;
use http_client::UpstreamError;
use pool::{now_ms, Pool, PoolStatus, MAX_ACCOUNT_ATTEMPTS};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const DEFAULT_PORT: u16 = 8718;
const EDGE_HOLD_MS: i64 = 180_000;
const MODEL_COOLDOWN_MS: i64 = 1_800_000;
const REQLOG_MAX: usize = 500;
/// 请求体上限（显式声明，P0-07）
const REQUEST_BODY_LIMIT: usize = 32 * 1024 * 1024;
/// 优雅关闭死限：shutdown 后存量连接最多再活 3s，防止旧实例长期占端口/状态文件
const GRACEFUL_DEADLINE_SECS: u64 = 3;
/// 单次客户端请求整体 deadline（账号尝试/原地重试总耗时受其约束）
const REQUEST_DEADLINE_SECS: u64 = 900;
/// 全局并发上限（limiter 全局 Semaphore 容量；与 pool::MAX_TOTAL_INFLIGHT 同值）
const GLOBAL_CONCURRENCY: usize = pool::MAX_TOTAL_INFLIGHT;

// ── 配置与状态 ───────────────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct GatewayConfig {
    pub enabled: bool,
    pub port: u16,
    pub key: String,
    pub solver_python: Option<String>,
    pub solver_script: Option<String>,
    /// 分层超时参数（内部默认配置；暂不进设置 UI，任务书 M5-4）
    pub timeouts: timeout::Timeouts,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        GatewayConfig {
            enabled: false,
            port: DEFAULT_PORT,
            key: String::new(),
            solver_python: None,
            solver_script: None,
            timeouts: timeout::Timeouts::default(),
        }
    }
}

/// 出口级保护（GW-12 修复面：仅可靠识别的 IP/出口级 edge block 触发；
/// 状态可见：原因、剩余时间、触发次数；账号级争用不再进入本状态）
struct EgressGuard {
    until: AtomicI64,
    reason: Mutex<String>,
    trips: AtomicU64,
}

impl EgressGuard {
    fn new() -> EgressGuard {
        EgressGuard {
            until: AtomicI64::new(0),
            reason: Mutex::new(String::new()),
            trips: AtomicU64::new(0),
        }
    }

    fn trip(&self, secs: i64, reason: &str) {
        self.until.store(now_ms() + secs * 1000, Ordering::Relaxed);
        if let Ok(mut g) = self.reason.lock() {
            *g = reason.to_string();
        }
        self.trips.fetch_add(1, Ordering::Relaxed);
    }

    /// Some((原因, 剩余毫秒, 触发次数))
    fn active(&self) -> Option<(String, i64, u64)> {
        let now = now_ms();
        let until = self.until.load(Ordering::Relaxed);
        if until > now {
            let reason = self.reason.lock().map(|g| g.clone()).unwrap_or_default();
            Some((reason, until - now, self.trips.load(Ordering::Relaxed)))
        } else {
            None
        }
    }
}

pub struct GatewayState {
    cfg: RwLock<GatewayConfig>,
    pub pool: Arc<Pool>,
    pub limiter: limiter::Limiter,
    pub health: Arc<health::HealthManager>,
    pub http: Arc<http_client::UpstreamHttp>,
    pub metrics: Arc<metrics::Metrics>,
    /// 网关关停令牌：取消全部在途请求与流（GW-11）
    pub token: CancellationToken,
    /// 在途任务追踪：关停时 close + wait（GW-11）
    pub tracker: TaskTracker,
    pub affinity: affinity::Affinity,
    pub paths: Paths,
    solver: RwLock<Option<Arc<captcha::CaptchaSolver>>>,
    captcha_cfg: Mutex<Option<(crate::claim::CaptchaConfig, i64)>>, // (config, fetched_at)
    egress: EgressGuard,
    model_cooldown: Mutex<HashMap<String, i64>>,
    reqlog: Mutex<VecDeque<Value>>,
    started_at: i64,
}

impl GatewayState {
    /// 构建失败（如共享 Client 初始化异常）必须返回 Err，阻止进入"运行中"，
    /// 不得 expect 崩溃桌面应用（任务书 M1-2）。
    fn new(cfg: GatewayConfig, paths: Paths) -> Result<GatewayState, String> {
        let solver = captcha::SolverConfig::resolve(
            cfg.solver_python.as_deref(),
            cfg.solver_script.as_deref(),
        )
        .map(captcha::CaptchaSolver::new)
        .map(Arc::new);
        let http = http_client::UpstreamHttp::new(&cfg.timeouts)?;
        Ok(GatewayState {
            cfg: RwLock::new(cfg),
            pool: Arc::new(Pool::new(paths.store_dir().join("gateway-state.json"))),
            limiter: limiter::Limiter::new(GLOBAL_CONCURRENCY, pool::ACCOUNT_CONCURRENCY),
            health: Arc::new(health::HealthManager::new()),
            http: Arc::new(http),
            metrics: Arc::new(metrics::Metrics::new()),
            token: CancellationToken::new(),
            tracker: TaskTracker::new(),
            affinity: affinity::Affinity::new(),
            paths,
            solver: RwLock::new(solver),
            captcha_cfg: Mutex::new(None),
            egress: EgressGuard::new(),
            model_cooldown: Mutex::new(HashMap::new()),
            reqlog: Mutex::new(VecDeque::new()),
            started_at: now_ms(),
        })
    }

    fn config(&self) -> GatewayConfig {
        self.cfg.read().map(|c| c.clone()).unwrap_or_default()
    }

    fn config_timeouts(&self) -> timeout::Timeouts {
        self.cfg.read().map(|c| c.timeouts).unwrap_or_default()
    }

    fn gateway_key(&self) -> String {
        self.cfg.read().map(|c| c.key.clone()).unwrap_or_default()
    }

    fn log_req(&self, mut entry: Value) {
        if let Ok(mut g) = self.reqlog.lock() {
            if g.len() >= REQLOG_MAX {
                g.pop_front();
            }
            entry["ts"] = json!(chrono::Local::now().format("%m-%d %H:%M:%S").to_string());
            g.push_back(entry);
        }
    }

    fn cached_captcha_param(&self) -> Option<String> {
        let guard = self.solver.read().ok()?;
        guard.as_ref().and_then(|s| s.peek())
    }

    fn recent_requests(&self, limit: usize) -> Vec<Value> {
        self.reqlog
            .lock()
            .map(|g| g.iter().rev().take(limit).cloned().collect())
            .unwrap_or_default()
    }

    pub fn uptime_secs(&self) -> i64 {
        (now_ms() - self.started_at) / 1000
    }
}

// ── 请求许可（RAII 组合，任务书 2.3）────────────────────────────────────────

/// 一次客户端请求持有的许可组合：global 在整个请求期（含流式交付期）持有；
/// account 仅在当前账号尝试期持有（原地重试等待期与换号间隙自动释放）。
/// 泵任务接收 `std::mem::take` 后的整体（含 global），流结束 Drop 归还。
#[derive(Default)]
struct RequestPermits {
    global: Option<limiter::GlobalPermit>,
    account: Option<limiter::AccountPermit>,
}

// ── 生命周期（GatewayRuntime：唯一运行时持有者）─────────────────────────────

static RUNTIME: OnceLock<Mutex<Option<GatewayRuntime>>> = OnceLock::new();
static LIVE_STATE: RwLock<Option<Arc<GatewayState>>> = RwLock::new(None);

pub struct GatewayRuntime {
    /// 当前生效配置（回滚恢复用）
    cfg: GatewayConfig,
    state: Arc<GatewayState>,
    port: u16,
    shutdown_graceful: Option<tokio::sync::oneshot::Sender<()>>,
    shutdown_deadline: Option<tokio::sync::oneshot::Sender<()>>,
    /// 服务线程完成信号（join 带超时的等待面）
    serve_done: Option<std::sync::mpsc::Receiver<()>>,
    refresh: refresh::RefreshHandle,
}

/// 优雅停止一个 runtime：发关闭信号 → 取消存量请求令牌 → 等服务线程退出
/// （5s 超时兜底）→ 停刷新循环
fn shutdown_runtime(rt: &mut GatewayRuntime) {
    if let Some(tx) = rt.shutdown_graceful.take() {
        let _ = tx.send(());
    }
    if let Some(tx) = rt.shutdown_deadline.take() {
        let _ = tx.send(());
    }
    if let Some(rx) = rt.serve_done.take() {
        let _ = rx.recv_timeout(Duration::from_secs(5));
    }
    rt.refresh.stop();
}

/// 启动网关（配置切换事务）：
/// 异端口：先绑定新端口（旧服务继续服务），失败不影响旧实例；
/// 同端口：先优雅停旧再绑定，绑定失败尝试用旧配置恢复。
/// 成功后原子替换 RUNTIME / LIVE_STATE。
pub fn start(cfg: GatewayConfig, paths: Paths) -> Result<u16, String> {
    if !cfg.enabled {
        stop();
        return Ok(0);
    }
    // 共享 Client 先建（失败即失败，不进入绑定/运行态）
    let state = Arc::new(GatewayState::new(cfg.clone(), paths)?);
    let cell = RUNTIME.get_or_init(|| Mutex::new(None));
    let mut old = cell.lock().ok().and_then(|mut g| g.take());
    let same_port = old.as_ref().is_some_and(|o| o.port == cfg.port);
    if same_port {
        // 同端口必须先让旧监听退位；绑定失败时回滚恢复旧服务
        if let Some(o) = old.as_mut() {
            shutdown_runtime(o);
        }
    }

    let std_listener = match std::net::TcpListener::bind(("127.0.0.1", cfg.port)) {
        Ok(l) => l,
        Err(e) => {
            let msg = format!("绑定 127.0.0.1:{} 失败: {e}", cfg.port);
            if same_port {
                if let Some(o) = old.take() {
                    if let Err(e2) = start(o.cfg.clone(), o.state.paths.clone()) {
                        return Err(format!("{msg}；旧服务恢复失败: {e2}"));
                    }
                }
            } else if let Some(o) = old {
                // 新端口绑定失败：旧服务原样放回，配置未应用
                if let Ok(mut g) = cell.lock() {
                    *g = Some(o);
                }
            }
            return Err(msg);
        }
    };
    let port = std_listener
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(cfg.port);
    // 实际绑定端口写回 state 配置（ephemeral 场景 cfg.port=0 与真实端口不一致）
    if let Ok(mut c) = state.cfg.write() {
        c.port = port;
    }

    let (grace_tx, grace_rx) = tokio::sync::oneshot::channel::<()>();
    let (dead_tx, dead_rx) = tokio::sync::oneshot::channel::<()>();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let st = state.clone();
    let serve = std::thread::Builder::new()
        .name("zsw-gw-serve".into())
        .spawn(move || {
            // std→tokio 的转换必须在 runtime 上下文内做（from_std 要注册 IO driver）
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("gateway tokio runtime");
            rt.block_on(async move {
                std_listener.set_nonblocking(true).ok();
                let Ok(tokio_listener) = tokio::net::TcpListener::from_std(std_listener) else {
                    eprintln!("[zsw-gw] listener 转换失败，网关退出");
                    return;
                };
                let app = build_router(st.clone());
                let st_grace = st.clone();
                let st_dead = st.clone();
                let st_post = st.clone();
                let server = axum::serve(
                    tokio_listener,
                    app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .with_graceful_shutdown(async move {
                    let _ = grace_rx.await;
                    // 先取消存量请求/流的令牌，再收 tracker（GW-11：任务必须响应取消）
                    st_grace.token.cancel();
                    st_grace.tracker.close();
                    eprintln!("[zsw-gw] 关停信号：存量请求令牌已取消");
                });
                tokio::select! {
                    _ = server => {}
                    _ = async {
                        let _ = dead_rx.await;
                        tokio::time::sleep(Duration::from_secs(GRACEFUL_DEADLINE_SECS)).await;
                    } => {
                        eprintln!("[zsw-gw] 优雅关闭死限（{GRACEFUL_DEADLINE_SECS}s）到，强制切断存量连接");
                        st_dead.token.cancel();
                    }
                }
                // 存量泵任务收尾：close 后等待退出（取消已在上面触发）
                st_post.tracker.close();
                let _ = tokio::time::timeout(Duration::from_secs(2), st_post.tracker.wait()).await;
            });
            drop(rt); // 先停 IO driver，再发完成信号
            let _ = done_tx.send(());
        })
        .map_err(|e| format!("网关线程启动失败: {e}"));
    let Ok(_serve_thread) = serve else {
        let e = serve.unwrap_err();
        // 线程没起来：监听器已随作用域释放；同端口场景回滚旧服务
        if same_port {
            if let Some(o) = old.take() {
                let _ = start(o.cfg.clone(), o.state.paths.clone());
            }
        } else if let Some(o) = old {
            if let Ok(mut g) = cell.lock() {
                *g = Some(o);
            }
        }
        return Err(e);
    };
    // 启动额度刷新循环（可取消、可回收）
    let refresh = refresh::spawn_loop(state.paths.clone(), state.pool.clone());
    let runtime = GatewayRuntime {
        cfg: cfg.clone(),
        state: state.clone(),
        port,
        shutdown_graceful: Some(grace_tx),
        shutdown_deadline: Some(dead_tx),
        serve_done: Some(done_rx),
        refresh,
    };
    if let Ok(mut g) = cell.lock() {
        *g = Some(runtime);
    }
    if let Ok(mut lv) = LIVE_STATE.write() {
        *lv = Some(state);
    }
    eprintln!(
        "[zsw-gw] 网关已启动 http://127.0.0.1:{port}（key {}）",
        if cfg.key.is_empty() {
            "未设置=拒绝一切请求"
        } else {
            "已设置"
        }
    );
    Ok(port)
}

pub fn stop() {
    let Some(cell) = RUNTIME.get() else { return };
    let mut old = cell.lock().ok().and_then(|mut g| g.take());
    if let Some(rt) = old.as_mut() {
        shutdown_runtime(rt);
    }
    if let Ok(mut lv) = LIVE_STATE.write() {
        *lv = None;
    }
    if let Some(rt) = old {
        eprintln!("[zsw-gw] 网关已停止（原端口 {}）", rt.port);
    }
}

pub fn running_port() -> Option<u16> {
    RUNTIME
        .get()
        .and_then(|c| c.lock().ok())
        .and_then(|g| g.as_ref().map(|r| r.port))
}

/// 活跃状态快照（供测试与状态视图）
pub fn live_state() -> Option<Arc<GatewayState>> {
    LIVE_STATE.read().ok().and_then(|g| g.clone())
}

/// 设置变更后按新配置重启（enabled=false 即停）；失败保留旧服务
pub fn apply_config(cfg: GatewayConfig, paths: Paths) -> Result<u16, String> {
    start(cfg, paths)
}

// ── 路由 ─────────────────────────────────────────────────────────────────────

fn build_router(state: Arc<GatewayState>) -> Router {
    Router::new()
        .route("/", get(root_page))
        .route("/health", get(health))
        .route("/v1/models", get(list_models))
        .route("/v1/messages", post(messages))
        .route("/v1/chat/completions", post(chat_completions))
        .layer(DefaultBodyLimit::max(REQUEST_BODY_LIMIT))
        .with_state(state)
}

async fn root_page(State(st): State<Arc<GatewayState>>, headers: HeaderMap) -> Response {
    if !authorized(&st, &headers) {
        // 未鉴权只给极简说明，不泄露池信息
        return (
            StatusCode::OK,
            [("content-type", "text/html; charset=utf-8")],
            "<!doctype html><meta charset=\"utf-8\"><title>zcode-switch gateway</title><body style=\"font-family:sans-serif;background:#0a0a0c;color:#ddd;display:grid;place-items:center;height:100vh;margin:0\"><div style=\"text-align:center\"><h1>Z·SWITCH 聚合网关</h1><p>本服务是纯 API 网关（/v1/messages · /v1/chat/completions · /v1/models），无网页后台。</p><p>管理界面在 zcode-switch 应用里：设置页配置开关/端口/密钥，主窗查看账号池。</p><p>客户端接入：Authorization: Bearer &lt;访问密钥&gt;，密钥在 zcode-switch 设置页生成。</p></div></body>",
        ).into_response();
    }
    health().await
}

/// /health：无鉴权仅返回存活信号（P0-07：不暴露池规模/端口/账号信息）
async fn health() -> Response {
    (StatusCode::OK, axum::Json(json!({ "ok": true }))).into_response()
}

async fn list_models(State(st): State<Arc<GatewayState>>, headers: HeaderMap) -> Response {
    if !host_allowed(&headers, st.config().port) {
        return host_rejected(&Endpoint::Messages);
    }
    if !authorized(&st, &headers) {
        return auth_fail();
    }
    (StatusCode::OK, axum::Json(models_payload())).into_response()
}

/// /v1/models 双形态（P0-08）：同时满足 Anthropic 客户端（type/display_name/
/// has_more/first_id/last_id）与 OpenAI 客户端（object:"list" + 对象级
/// object:"model"/created/owned_by）
fn models_payload() -> Value {
    let created = chrono::Utc::now().timestamp();
    let data: Vec<Value> = transform::AVAILABLE_MODELS
        .iter()
        .map(|m| {
            json!({
                "id": m,
                "type": "model",
                "display_name": m,
                "object": "model",
                "created": created,
                "owned_by": "zai",
            })
        })
        .collect();
    let first = data
        .first()
        .and_then(|v| v.get("id").cloned())
        .unwrap_or(Value::Null);
    let last = data
        .last()
        .and_then(|v| v.get("id").cloned())
        .unwrap_or(Value::Null);
    json!({ "object": "list", "data": data, "has_more": false, "first_id": first, "last_id": last })
}

async fn messages(
    State(st): State<Arc<GatewayState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    handle_endpoint(st, addr, headers, body, Endpoint::Messages).await
}

async fn chat_completions(
    State(st): State<Arc<GatewayState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    handle_endpoint(st, addr, headers, body, Endpoint::OpenAIChat).await
}

#[derive(Clone, Copy, PartialEq)]
enum Endpoint {
    Messages,
    OpenAIChat,
}

impl Endpoint {
    fn path(&self) -> &'static str {
        match self {
            Endpoint::Messages => "/v1/messages",
            Endpoint::OpenAIChat => "/v1/chat/completions",
        }
    }
}

// ── 鉴权 ─────────────────────────────────────────────────────────────────────

/// 常数时间比较（不引入新依赖；长度差异也计入累计异或，不提前返回）
fn ct_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut diff: u64 = (a.len() ^ b.len()) as u64;
    let n = a.len().max(b.len());
    for i in 0..n {
        diff |= (*a.get(i).unwrap_or(&0) ^ *b.get(i).unwrap_or(&0)) as u64;
    }
    diff == 0
}

fn authorized(st: &GatewayState, headers: &HeaderMap) -> bool {
    let key = st.gateway_key();
    if key.is_empty() {
        return false; // fail-closed
    }
    let presented = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    presented.is_some_and(|p| ct_eq(p, &key))
}

/// Host 校验（P0-07 防 DNS rebinding）：/v1/* 仅接受本机回环 Host
fn host_allowed(headers: &HeaderMap, port: u16) -> bool {
    let Some(h) = headers.get("host").and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let h = h.trim().to_lowercase();
    h == format!("127.0.0.1:{port}")
        || h == format!("localhost:{port}")
        || h == format!("[::1]:{port}")
}

fn auth_fail() -> Response {
    failure_response(&Endpoint::Messages, &ClientFailure::Auth)
}

fn anthropic_error(status: StatusCode, etype: &str, msg: &str) -> Response {
    (
        status,
        axum::Json(json!({ "type": "error", "error": { "type": etype, "message": msg } })),
    )
        .into_response()
}

fn openai_error(status: StatusCode, etype: &str, msg: &str) -> Response {
    (
        status,
        axum::Json(json!({ "error": { "message": msg, "type": etype } })),
    )
        .into_response()
}

/// 最终失败出口（GW-08 修复面）：按 ClientFailure 映射状态码/形态/Retry-After，
/// 端点形态感知；映射表由 error.rs 的表驱动测试锁定。
fn failure_response(ep: &Endpoint, f: &ClientFailure) -> Response {
    let status =
        StatusCode::from_u16(error::failure_status(f)).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let msg = error::failure_msg(f);
    let mut resp = match ep {
        Endpoint::Messages => {
            let etype = match status {
                StatusCode::BAD_REQUEST => "invalid_request_error",
                StatusCode::FORBIDDEN => "authentication_error",
                StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
                s if s.is_server_error() => "api_error",
                _ => "api_error",
            };
            anthropic_error(status, etype, &msg)
        }
        Endpoint::OpenAIChat => {
            let etype = match status {
                StatusCode::BAD_REQUEST => "invalid_request_error",
                StatusCode::FORBIDDEN => "authentication_error",
                StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
                s if s.is_server_error() => "server_error",
                _ => "server_error",
            };
            openai_error(status, etype, &msg)
        }
    };
    if let Some(ra) = error::failure_retry_after(f) {
        resp.headers_mut()
            .insert("retry-after", ra.to_string().parse().unwrap());
    }
    resp
}

fn bad_request(ep: &Endpoint, msg: &str) -> Response {
    match ep {
        Endpoint::Messages => {
            anthropic_error(StatusCode::BAD_REQUEST, "invalid_request_error", msg)
        }
        Endpoint::OpenAIChat => openai_error(StatusCode::BAD_REQUEST, "invalid_request_error", msg),
    }
}

fn host_rejected(ep: &Endpoint) -> Response {
    let msg = "请求 Host 不合法（本服务仅接受 127.0.0.1/localhost）";
    match ep {
        Endpoint::Messages => anthropic_error(StatusCode::FORBIDDEN, "authentication_error", msg),
        Endpoint::OpenAIChat => openai_error(StatusCode::FORBIDDEN, "authentication_error", msg),
    }
}

// ── 请求日志脱敏 ─────────────────────────────────────────────────────────────

/// 失败原因入库前脱敏（P0-06）：擦除 Bearer/JWT/API-Key 形态片段，截断 200 字符
fn sanitize_error(msg: &str) -> String {
    let mut out = String::new();
    let mut rest = msg;
    while let Some(pos) = rest.to_lowercase().find("bearer") {
        out.push_str(&rest[..pos]);
        let after = &rest[pos + "bearer".len()..];
        let lead = after.len() - after.trim_start().len();
        let tok = after.split_whitespace().next().unwrap_or("");
        out.push_str("Bearer [REDACTED]");
        rest = &after[(lead + tok.len()).min(after.len())..];
    }
    out.push_str(rest);
    let s = out
        .split_whitespace()
        .map(|tok| {
            if tok.len() > 20 && tok.starts_with("eyJ") {
                "[JWT]"
            } else if tok.starts_with("sk-") {
                "[KEY]"
            } else {
                tok
            }
        })
        .collect::<Vec<_>>()
        .join(" ");
    transform::truncate_chars(&s, 200)
}

// ── 端点主流程 ───────────────────────────────────────────────────────────────

async fn handle_endpoint(
    st: Arc<GatewayState>,
    addr: SocketAddr,
    headers: HeaderMap,
    raw: axum::body::Bytes,
    ep: Endpoint,
) -> Response {
    if !host_allowed(&headers, st.config().port) {
        return host_rejected(&ep);
    }
    if !authorized(&st, &headers) {
        return failure_response(&ep, &ClientFailure::Auth);
    }
    st.metrics.requests_total.fetch_add(1, Ordering::Relaxed);

    // 出口级暂停（GW-12 修复面：只有可靠的 edge block 才进此状态）
    if let Some((reason, remain_ms, trips)) = st.egress.active() {
        st.metrics
            .rejected_egress_hold
            .fetch_add(1, Ordering::Relaxed);
        eprintln!("[zsw-gw] 出口级暂停生效（第 {trips} 次）：{reason}，剩余 {remain_ms}ms");
        return failure_response(
            &ep,
            &ClientFailure::EgressHold {
                retry_after: ((remain_ms / 1000).max(1)) as u64,
            },
        );
    }

    // OpenAI 入口先翻译成 Anthropic body；/v1/messages 直接用
    let mut body: Value = match serde_json::from_slice(&raw) {
        Ok(v) => v,
        Err(e) => {
            return bad_request(&ep, &format!("请求体不是合法 JSON: {e}"));
        }
    };
    let client_model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let mut openai_stream = false;
    if ep == Endpoint::OpenAIChat {
        match openai::request_to_anthropic(&body) {
            Ok(v) => {
                openai_stream = v.get("stream").and_then(Value::as_bool) == Some(true);
                body = v;
            }
            Err(e) => return bad_request(&ep, &e),
        }
    }
    let _wants_stream =
        body.get("stream").and_then(Value::as_bool).unwrap_or(false) || openai_stream;
    transform::normalize_body(&mut body);
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    let req_id = uuid::Uuid::new_v4().simple().to_string();
    let t0 = Instant::now();
    // P0-06：日志只留运行元数据，不记用户 prompt
    st.log_req(
        json!({ "req_id": req_id, "endpoint": ep.path(), "model": model, "stream": _wants_stream }),
    );

    let ip = addr.ip().to_string();
    let hdr_list: Vec<(String, String)> = headers
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|s| (k.as_str().to_string(), s.to_string()))
        })
        .collect();
    let ctx = st.affinity.extract("zai", &hdr_list, &ip, &body);
    let mut pinned = st.affinity.pinned_account(&ctx, now_s());

    let ids = account_ids(&st.paths);
    // 账号删除后清理 limiter 中的孤儿信号量（任务书 M2-2）
    st.limiter
        .prune_absent(&ids.iter().cloned().collect::<HashSet<_>>());
    let mut tried: HashSet<String> = HashSet::new();
    let mut attempts = 0usize;
    let mut in_place_retries = 0u32;
    let mut concurrency_streak = 0u32;
    // 原地重试目标（Rate429/Concurrency 的同号重试）：绕过 tried 过滤与 select，
    // 直达同一账号（修复 1.7.3 起 pinned+tried 互斥导致原地重试失效的问题）
    let mut in_place: Option<String> = None;
    let mut last_failure = ClientFailure::NoAccount {
        msg: "无可用账号".into(),
    };
    let deadline = Instant::now() + Duration::from_secs(REQUEST_DEADLINE_SECS);

    // 全局许可（RAII）：过载快速拒绝（GW-04：获取即原子，无检查/占槽 TOCTOU）
    let mut permits = RequestPermits::default();
    match st.limiter.try_acquire_global() {
        Some(g) => permits.global = Some(g),
        None => {
            st.metrics.rejected_overload.fetch_add(1, Ordering::Relaxed);
            return failure_response(&ep, &ClientFailure::Overloaded);
        }
    }

    loop {
        if attempts >= MAX_ACCOUNT_ATTEMPTS {
            break;
        }
        if Instant::now() >= deadline {
            last_failure = ClientFailure::UpstreamTimeout;
            break;
        }
        let inflight = st.limiter.inflight_snapshot();
        let Some(acc_id) = in_place.take().or_else(|| {
            pinned
                .take()
                .filter(|p| !tried.contains(p))
                .or_else(|| st.pool.select(&ids, &tried, None, &inflight))
        }) else {
            break;
        };
        // (账号,模型) 冷却跳过不计入预算
        if model_cooled(&st, &acc_id, &model) {
            tried.insert(acc_id);
            continue;
        }
        // 健康熔断（GW-12/M5）：Open 跳过该号；HalfOpen 在请求即将开始时领取探测许可
        let _probe = match st.health.decide(&acc_id, now_ms()) {
            health::Decision::Skip => {
                tried.insert(acc_id);
                continue;
            }
            health::Decision::Allow => None,
            health::Decision::Probe(p) => Some(p),
        };
        // 账号许可（RAII，GW-05）：满载跳过不计入预算；全局许可随作用域保留
        let Some(ap) = st.limiter.try_acquire_account(&acc_id) else {
            tried.insert(acc_id);
            continue;
        };
        permits.account = Some(ap);
        attempts += 1;
        tried.insert(acc_id.clone());
        st.log_req(
            json!({ "req_id": req_id, "event": "try", "account": acc_id, "attempt": attempts }),
        );

        match try_account(&st, &acc_id, &body, &model).await {
            TryOutcome::Stream {
                status,
                content_type,
                primed,
                account,
            } => {
                let t_first = t0.elapsed().as_millis() as u64;
                st.metrics.record_first_byte_ms(t_first);
                st.metrics.requests_ok.fetch_add(1, Ordering::Relaxed);
                st.log_req(json!({ "req_id": req_id, "event": "ok", "account": account, "t_first": t_first, "stream": true, "status": status }));
                mark_success(&st, &account);
                st.affinity.bind(&ctx, &account);
                // 许可随泵任务移动：global+account 在整条流存续期持有（任务书 M2-7）
                let pump_permits = std::mem::take(&mut permits);
                return stream::spawn_pump(
                    &st,
                    stream::PumpInput {
                        stream: primed.stream,
                        buffered: primed.buffered,
                        ended: primed.ended,
                        is_openai: ep == Endpoint::OpenAIChat,
                        client_model: client_model.clone(),
                        _permits: vec![Box::new(pump_permits) as Box<dyn std::any::Any + Send>],
                    },
                    status,
                    content_type,
                    st.token.clone(),
                );
            }
            TryOutcome::Full {
                status,
                content_type,
                body: resp_body,
                account,
            } => {
                let t_total = t0.elapsed().as_millis() as u64;
                st.metrics.record_duration_ms(t_total);
                st.metrics.requests_ok.fetch_add(1, Ordering::Relaxed);
                st.log_req(json!({ "req_id": req_id, "event": "ok", "account": account, "t_total": t_total, "stream": false, "status": status }));
                mark_success(&st, &account);
                st.affinity.bind(&ctx, &account);
                permits.account = None; // RAII 归还账号许可
                return full_response(ep, &client_model, status, content_type, resp_body);
            }
            TryOutcome::RetryAfterWait { secs } => {
                permits.account = None; // 等待期不占账号许可
                in_place_retries += 1;
                st.metrics.retries_total.fetch_add(1, Ordering::Relaxed);
                if in_place_retries > error::RETRY_429_TIMES {
                    last_failure = ClientFailure::RateLimited {
                        retry_after: secs.min(120),
                    };
                    break;
                }
                tokio::time::sleep(Duration::from_secs(secs.min(120))).await;
                in_place = Some(acc_id); // 原地重试同号
                continue;
            }
            TryOutcome::ConcurrencyWait { wait } => {
                permits.account = None;
                concurrency_streak += 1;
                st.metrics.retries_total.fetch_add(1, Ordering::Relaxed);
                // GW-12 修复面：单账号并发争用不再触发全池暂停（busy 断路器已移除）
                if concurrency_streak >= error::CONCURRENCY_GIVEUP_AFTER {
                    concurrency_streak = 0;
                    last_failure = ClientFailure::RateLimited {
                        retry_after: error::CONCURRENCY_WAIT_BASE,
                    };
                    continue; // 止损换号
                }
                tokio::time::sleep(Duration::from_secs(wait.min(error::CONCURRENCY_WAIT_MAX)))
                    .await;
                in_place = Some(acc_id);
                continue;
            }
            TryOutcome::NextAccount {
                wait_secs,
                if_final,
            } => {
                permits.account = None;
                if let Some(f) = if_final {
                    last_failure = f;
                }
                if let Some(w) = wait_secs {
                    tokio::time::sleep(Duration::from_secs(w.min(30))).await;
                }
                continue;
            }
            TryOutcome::ClientPass {
                status,
                content_type,
                body: resp_body,
                account,
            } => {
                permits.account = None;
                st.log_req(json!({ "req_id": req_id, "event": "pass", "account": account, "status": status }));
                return full_response(ep, &client_model, status, content_type, resp_body);
            }
            TryOutcome::Fatal(kind) => {
                permits.account = None;
                last_failure = kind;
                break;
            }
        }
    }

    // 全部失败：按错误类别映射（GW-08 修复面，不再一律 429）
    let t_total = t0.elapsed().as_millis() as i64;
    let no_account = matches!(last_failure, ClientFailure::NoAccount { .. });
    if no_account {
        st.metrics
            .rejected_no_account
            .fetch_add(1, Ordering::Relaxed);
        eprintln!(
            "[zsw-gw] 调度空手：req={req_id} ids={ids:?} tried={tried:?} attempts={attempts} inflight={:?}",
            st.limiter.inflight_snapshot()
        );
    }
    st.log_req(json!({ "req_id": req_id, "event": "fail", "attempts": attempts, "t_total": t_total, "error": sanitize_error(&error::failure_msg(&last_failure)) }));
    failure_response(&ep, &last_failure)
}

fn account_ids(paths: &Paths) -> Vec<String> {
    store::list_accounts(paths)
        .map(|accs| accs.iter().map(|a| a.id.clone()).collect())
        .unwrap_or_default()
}

fn now_s() -> i64 {
    now_ms() / 1000
}

fn model_cooled(st: &GatewayState, acc: &str, model: &str) -> bool {
    let Ok(g) = st.model_cooldown.lock() else {
        return false;
    };
    g.get(&format!("{acc}\n{model}"))
        .is_some_and(|until| *until > now_ms())
}

fn mark_success(st: &Arc<GatewayState>, acc: &str) {
    let now = now_ms();
    let decay = |strikes: u32, last: i64| -> u32 {
        if last > 0 && now - last > error::RISK_STRIKE_DECAY_MS {
            0
        } else {
            strikes
        }
    };
    st.pool.with_state(acc, |s| {
        s.use_count += 1;
        s.last_used_at = now;
        let cur = s.status_or_active();
        // 守卫：INVALID/DISABLED/未到期冷却不被成功洗回 ACTIVE（业务状态优先于健康探测）
        if !matches!(cur, PoolStatus::Invalid | PoolStatus::Disabled) {
            if s.risk_strikes > 0 {
                s.risk_strikes = decay(s.risk_strikes, s.last_risk_at);
                if s.risk_strikes == 0 {
                    s.last_risk_at = 0;
                }
            }
            if s.risk_strikes == 0 && cur == PoolStatus::Cooling && s.cooling_until <= now {
                s.status = Some(PoolStatus::Active);
                s.cooling_until = 0;
            }
            s.last_error.clear();
        }
    });
    st.pool.persist();
    // 传输成功反馈给熔断器（Closed 复位 / HalfOpen 探测成功关闭）
    st.health.note_success(acc);
    // 成功后按需刷新额度（去抖 60s + 同账号去重；独立线程不阻塞响应）
    let paths = st.paths.clone();
    let pool = st.pool.clone();
    let id = acc.to_string();
    std::thread::Builder::new()
        .name("zsw-gw-ondemand".into())
        .spawn(move || refresh::maybe_refresh_on_success(&paths, &pool, &id))
        .ok();
}

// ── 上游通道 ─────────────────────────────────────────────────────────────────

struct Rung {
    url: String,
    is_plan: bool,
    token: String,
}

fn resolve_rungs(paths: &Paths, acc: &store::Account) -> Vec<Rung> {
    let home = &paths.home;
    let secret = crate::zcrypto::default_secret(home);
    let mut rungs = vec![];
    // 通道 1：Plan JWT（未过期）
    if let Some(jwt) = crate::store::cred_plain_opt(&acc.credentials, "zcodejwttoken", home) {
        let expired = crate::zcrypto::jwt_exp_ms(&jwt)
            .map(|exp| exp < now_ms() + 30_000)
            .unwrap_or(false);
        if !jwt.is_empty() && !expired {
            rungs.push(Rung {
                url: http_client::apply_upstream_override(transform::PLAN_MESSAGES_URL),
                is_plan: true,
                token: jwt,
            });
        }
    }
    // 通道 2：API Key 回退（凭据里 account-provider:*:api-key）
    if let Some(obj) = acc.credentials.as_object() {
        for (k, v) in obj {
            let Some(raw) = v.as_str() else { continue };
            if !(k.starts_with("account-provider:") && k.ends_with(":api-key")) {
                continue;
            }
            let key = crate::zcrypto::decrypt_with_secret(raw, &secret)
                .unwrap_or_else(|_| raw.to_string());
            if key.len() <= 20 {
                continue;
            }
            let bigmodel = k.contains("bigmodel") || k.contains("coding-plan");
            let _ = bigmodel; // 通道 url 已按前缀分流；标记保留在 key 前缀里
            rungs.push(Rung {
                url: http_client::apply_upstream_override(if bigmodel {
                    transform::BIGMODEL_MESSAGES_URL
                } else {
                    transform::FALLBACK_MESSAGES_URL
                }),
                is_plan: false,
                token: key,
            });
        }
    }
    rungs
}

enum TryOutcome {
    /// 成功流式（已 priming：buffered 原始字节 + 剩余流）；许可随泵任务移动
    Stream {
        status: u16,
        content_type: String,
        primed: stream::PrimedSse,
        account: String,
    },
    /// 成功非流式（body 已读净并验证 2xx 业务 envelope）
    Full {
        status: u16,
        content_type: String,
        body: Value,
        account: String,
    },
    /// 其它 429：等待 secs 后原地重试同号
    RetryAfterWait { secs: u64 },
    /// 并发族：短退避后原地重试
    ConcurrencyWait { wait: u64 },
    /// 换号（可选先等 wait_secs）；if_final 为"若就此终结"应向客户端呈现的类别
    NextAccount {
        wait_secs: Option<u64>,
        if_final: Option<ClientFailure>,
    },
    /// 4xx 原样回传客户端
    ClientPass {
        status: u16,
        content_type: String,
        body: Value,
        account: String,
    },
    /// 请求构造层/取消类终结（类别已映射）
    Fatal(ClientFailure),
}

async fn try_account(
    st: &Arc<GatewayState>,
    acc_id: &str,
    body: &Value,
    model: &str,
) -> TryOutcome {
    let Ok(acc) = store::load_account(&st.paths, acc_id) else {
        return TryOutcome::Fatal(ClientFailure::NoAccount {
            msg: format!("账号 {acc_id} 加载失败"),
        });
    };
    let mid = store::ensure_virtual_device_mid(&st.paths, acc_id).ok();
    let rungs = resolve_rungs(&st.paths, &acc);
    if rungs.is_empty() {
        return TryOutcome::Fatal(ClientFailure::NoAccount {
            msg: format!("账号 {acc_id} 无可用对话通道（JWT 过期且无 API Key）"),
        });
    }
    // 会话/轮次 id（变换前计算，确定性；重试/换号重复调用结果一致，任务书 M4-13）
    let session_id = transform::conversation_session_id(body, acc_id)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let query_id = transform::conversation_query_id(body, Some(&session_id));
    let mut body = body.clone();

    // P0-08：多通道回退。通道终结类结局（换号/连接失败/验证码兜底）继续尝试
    // 下一通道（JWT 失败 → API Key），全部通道耗尽才换号；成功/原地重试类结局
    // 仍直接返回。最后一个通道的终结类别（if_final）必须透传给调度器，
    // 否则最终失败出口会退回默认"无可用账号"（t15/t20 发现的回归）。
    let mut last_next: Option<(Option<u64>, Option<ClientFailure>)> = None;
    for rung in &rungs {
        if rung.is_plan {
            transform::transform_plan_body(&mut body, mid.as_deref(), Some(&session_id));
        }
        let payload = body.to_string();
        let base_headers =
            build_headers(st, rung, &session_id, query_id.as_deref(), mid.as_deref());

        // Plan 通道单号最多 3 次验证码重试（解出后 45s TTL 内立即发）
        let mut captcha_tries = 0u32;
        let mut extra_headers: Vec<(String, String)> = Vec::new();
        loop {
            let mut headers = base_headers.clone();
            headers.append(&mut extra_headers);
            let t = st.config_timeouts();
            match st
                .http
                .send_json(&rung.url, &headers, &payload, t.first_byte())
                .await
            {
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let hdrs: Vec<(String, String)> = resp
                        .headers()
                        .iter()
                        .filter_map(|(k, v)| {
                            v.to_str()
                                .ok()
                                .map(|s| (k.as_str().to_string(), s.to_string()))
                        })
                        .collect();
                    let content_type = resp
                        .headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("application/json")
                        .split(';')
                        .next()
                        .unwrap_or("application/json")
                        .to_string();
                    if (200..300).contains(&status) {
                        return finish_ok(st, resp, status, content_type, hdrs, acc_id, model)
                            .await;
                    }
                    // 错误体有界读取（GW-10：超限明确失败，不静默截断）
                    match http_client::read_body_bounded(
                        resp,
                        t.max_error_body_bytes,
                        t.nonstream_total(),
                    )
                    .await
                    {
                        Ok(bytes) => {
                            let parsed: Value = serde_json::from_slice(&bytes).unwrap_or(
                                Value::String(String::from_utf8_lossy(&bytes).to_string()),
                            );
                            let verdict = error::classify(status, Some(&parsed), &hdrs);
                            if verdict == error::Verdict::Captcha
                                && rung.is_plan
                                && captcha_tries < 3
                            {
                                captcha_tries += 1;
                                // 求解器子进程最长 90s：放 spawn_blocking，不卡异步执行器
                                let st2 = st.clone();
                                match tokio::task::spawn_blocking(move || solve_captcha(&st2)).await
                                {
                                    Ok(Ok(param)) => {
                                        extra_headers
                                            .push((captcha::ENV_VERIFY_PARAM.into(), param));
                                        if let Some(cc) = captcha_config_cached(st) {
                                            if !cc.region.is_empty() {
                                                extra_headers.push((
                                                    captcha::ENV_VERIFY_REGION.into(),
                                                    cc.region,
                                                ));
                                            }
                                        }
                                        continue; // 带 param 重发（TTL 内）
                                    }
                                    Ok(Err(e)) => {
                                        eprintln!("[zsw-gw] 验证码求解失败（降级冷却换号）: {e}");
                                    }
                                    Err(e) => {
                                        eprintln!("[zsw-gw] 验证码求解任务崩溃: {e}");
                                    }
                                }
                                cooldown(
                                    st,
                                    acc_id,
                                    error::CAPTCHA_COOLDOWN,
                                    "验证码挑战且求解不可用",
                                );
                                // 本通道终结 → 尝试下一通道（类别透传）
                                last_next = Some((
                                    None,
                                    Some(ClientFailure::NoAccount {
                                        msg: "验证码挑战且求解不可用".into(),
                                    }),
                                ));
                                break;
                            }
                            let outcome = handle_verdict(
                                st,
                                acc_id,
                                model,
                                verdict,
                                Some(parsed),
                                content_type,
                            );
                            match outcome {
                                TryOutcome::NextAccount {
                                    wait_secs,
                                    if_final,
                                } => {
                                    last_next = Some((wait_secs, if_final));
                                    break; // 本通道终结 → 下一通道
                                }
                                other => return other,
                            }
                        }
                        Err(UpstreamError::ResponseTooLarge) => {
                            st.metrics
                                .response_too_large
                                .fetch_add(1, Ordering::Relaxed);
                            st.pool.with_state(acc_id, |s| {
                                s.fail_count += 1;
                                s.last_error = "错误响应体超限".into();
                            });
                            last_next = Some((
                                None,
                                Some(ClientFailure::UpstreamBadGateway {
                                    msg: "错误响应体超限".into(),
                                }),
                            ));
                            break; // 本通道终结 → 下一通道
                        }
                        Err(e) => {
                            match on_transport(st, acc_id, e) {
                                TryOutcome::NextAccount {
                                    wait_secs,
                                    if_final,
                                } => {
                                    last_next = Some((wait_secs, if_final));
                                    break; // 本通道终结 → 下一通道
                                }
                                other => return other,
                            }
                        }
                    }
                }
                Err(e) => {
                    match on_transport(st, acc_id, e) {
                        TryOutcome::NextAccount {
                            wait_secs,
                            if_final,
                        } => {
                            last_next = Some((wait_secs, if_final));
                            break; // 本通道终结 → 下一通道
                        }
                        other => return other,
                    }
                }
            }
        }
    }
    let (wait_secs, if_final) = last_next.unwrap_or((None, None));
    TryOutcome::NextAccount {
        wait_secs,
        if_final,
    }
}

/// 传输层失败统一出口：指标分类 + 熔断记账 + 60s 出口瞬态冷却（账号不标 Invalid）
fn on_transport(st: &Arc<GatewayState>, acc_id: &str, e: UpstreamError) -> TryOutcome {
    if e == UpstreamError::ClientCancelled {
        return TryOutcome::Fatal(ClientFailure::Internal {
            msg: "客户端取消".into(),
        });
    }
    match &e {
        UpstreamError::ConnectTimeout
        | UpstreamError::DnsFailure
        | UpstreamError::TlsFailure
        | UpstreamError::ConnectFailed => {
            st.metrics
                .upstream_connect_errors
                .fetch_add(1, Ordering::Relaxed);
        }
        UpstreamError::HeaderTimeout | UpstreamError::PrimeTimeout => {
            st.metrics
                .upstream_header_timeouts
                .fetch_add(1, Ordering::Relaxed);
        }
        UpstreamError::StreamIdleTimeout => {
            st.metrics
                .upstream_idle_timeouts
                .fetch_add(1, Ordering::Relaxed);
        }
        UpstreamError::BodyError(_) => {
            st.metrics
                .upstream_body_errors
                .fetch_add(1, Ordering::Relaxed);
        }
        UpstreamError::ResponseTooLarge => {
            st.metrics
                .response_too_large
                .fetch_add(1, Ordering::Relaxed);
        }
        UpstreamError::InvalidResponse(_) => {
            st.metrics
                .invalid_upstream_response
                .fetch_add(1, Ordering::Relaxed);
        }
        UpstreamError::ClientCancelled => {}
    }
    if e.is_transport() {
        st.health.note_failure(acc_id, now_ms());
    }
    cooldown(
        st,
        acc_id,
        error::CONNECT_FAIL_COOLDOWN,
        &format!("连接失败: {}", e.label()),
    );
    TryOutcome::NextAccount {
        wait_secs: None,
        if_final: Some(transport_final(&e)),
    }
}

fn transport_final(e: &UpstreamError) -> ClientFailure {
    match e {
        UpstreamError::ConnectTimeout
        | UpstreamError::HeaderTimeout
        | UpstreamError::PrimeTimeout
        | UpstreamError::StreamIdleTimeout => ClientFailure::UpstreamTimeout,
        other => ClientFailure::UpstreamBadGateway {
            msg: other.label().to_string(),
        },
    }
}

/// 2xx 出口：流式做有界 priming（提交前可识别首事件错误），非流式读净并校验
/// 业务 envelope（GW-09 修复面：200 承载业务错误在提交前回到调度流程）
async fn finish_ok(
    st: &Arc<GatewayState>,
    resp: reqwest::Response,
    status: u16,
    content_type: String,
    hdrs: Vec<(String, String)>,
    acc_id: &str,
    model: &str,
) -> TryOutcome {
    let t = st.config_timeouts();
    let is_sse = content_type.contains("text/event-stream");
    if is_sse {
        let bs: stream::PinnedStream = Box::pin(resp.bytes_stream());
        return match stream::prime_sse(bs, &t).await {
            Ok(primed) => {
                if let Some(msg) = stream::first_event_is_error(&primed.first_data) {
                    // 提交前识别（任务书 M4-10）：额度耗尽按业务处理，否则按上游错误
                    if error::message_is_exhaust(&msg) {
                        mark_exhausted(st, acc_id, model);
                        return TryOutcome::NextAccount {
                            wait_secs: None,
                            if_final: Some(ClientFailure::NoAccount {
                                msg: "额度耗尽".into(),
                            }),
                        };
                    }
                    st.metrics
                        .invalid_upstream_response
                        .fetch_add(1, Ordering::Relaxed);
                    st.health.note_failure(acc_id, now_ms());
                    st.pool.with_state(acc_id, |s| {
                        s.fail_count += 1;
                        s.last_error = format!(
                            "流式首事件错误: {}",
                            transform::truncate_chars(&sanitize_error(&msg), 80)
                        );
                    });
                    return TryOutcome::NextAccount {
                        wait_secs: Some(error::RETRY_5XX_WAIT),
                        if_final: Some(ClientFailure::UpstreamBadGateway {
                            msg: "流式首事件错误".into(),
                        }),
                    };
                }
                TryOutcome::Stream {
                    status,
                    content_type,
                    primed,
                    account: acc_id.to_string(),
                }
            }
            Err(e) => on_transport(st, acc_id, e),
        };
    }
    // 非流式：读净（超限明确报错）→ 2xx 也过 classify（业务 envelope 校验）
    match http_client::read_body_bounded(resp, t.max_body_bytes, t.nonstream_total()).await {
        Ok(bytes) => {
            let parsed: Value = serde_json::from_slice(&bytes)
                .unwrap_or(Value::String(String::from_utf8_lossy(&bytes).to_string()));
            let verdict = error::classify(status, Some(&parsed), &hdrs);
            match verdict {
                error::Verdict::Ok => TryOutcome::Full {
                    status,
                    content_type,
                    body: parsed,
                    account: acc_id.to_string(),
                },
                other => handle_verdict(st, acc_id, model, other, Some(parsed), content_type),
            }
        }
        Err(UpstreamError::ResponseTooLarge) => {
            st.metrics
                .response_too_large
                .fetch_add(1, Ordering::Relaxed);
            st.pool.with_state(acc_id, |s| {
                s.fail_count += 1;
                s.last_error = "响应体超限".into();
            });
            TryOutcome::NextAccount {
                wait_secs: None,
                if_final: Some(ClientFailure::UpstreamBadGateway {
                    msg: "响应体超限".into(),
                }),
            }
        }
        Err(e) => on_transport(st, acc_id, e),
    }
}

fn mark_exhausted(st: &Arc<GatewayState>, acc_id: &str, model: &str) {
    let now = now_ms();
    st.pool.with_state(acc_id, |s| {
        s.status = Some(PoolStatus::Exhausted);
        s.fail_count += 1;
        s.last_error = format!("额度耗尽（{model}）");
    });
    if !model.is_empty() {
        if let Ok(mut g) = st.model_cooldown.lock() {
            g.insert(format!("{acc_id}\n{model}"), now + MODEL_COOLDOWN_MS);
        }
    }
    st.pool.persist();
}

fn build_headers(
    st: &Arc<GatewayState>,
    rung: &Rung,
    session_id: &str,
    query_id: Option<&str>,
    mid: Option<&str>,
) -> Vec<(String, String)> {
    let mut h: Vec<(String, String)> = vec![
        ("content-type".into(), "application/json".into()),
        (
            "anthropic-version".into(),
            transform::ANTHROPIC_VERSION.into(),
        ),
    ];
    if rung.is_plan {
        h.push(("Authorization".into(), format!("Bearer {}", rung.token)));
        h.extend(transform::plan_identity_headers(mid));
        h.extend(transform::trace_headers(session_id, query_id));
        // 已解出的验证码 param 直接带上（45s TTL 内）
        if let Some(param) = st.cached_captcha_param() {
            h.push((captcha::ENV_VERIFY_PARAM.into(), param));
            if let Some(cc) = captcha_config_cached(st) {
                if !cc.region.is_empty() {
                    h.push((captcha::ENV_VERIFY_REGION.into(), cc.region));
                }
            }
        }
    } else {
        h.push(("x-api-key".into(), rung.token.clone()));
        h.push((
            "User-Agent".into(),
            format!("ZCode/{}", transform::CHAT_APP_VERSION),
        ));
        h.push((
            "X-ZCode-App-Version".into(),
            transform::CHAT_APP_VERSION.into(),
        ));
        h.push(("X-ZCode-Agent".into(), "glm".into()));
        h.push(("HTTP-Referer".into(), transform::HTTP_REFERER.into()));
    }
    h
}

fn captcha_config_cached(st: &Arc<GatewayState>) -> Option<crate::claim::CaptchaConfig> {
    let now = now_ms();
    if let Ok(g) = st.captcha_cfg.lock() {
        if let Some((cc, at)) = g.as_ref() {
            if now - *at < 3_600_000 {
                return Some(cc.clone());
            }
        }
    }
    let cc = crate::claim::fetch_captcha_config().ok()?;
    if let Ok(mut g) = st.captcha_cfg.lock() {
        *g = Some((cc.clone(), now));
    }
    Some(cc)
}

fn solve_captcha(st: &Arc<GatewayState>) -> Result<String, String> {
    // Arc 克隆后立刻放锁：90s 求解期间不阻塞 invalidate/peek
    let solver = {
        let guard = st.solver.read().map_err(|_| "求解器锁不可用")?;
        guard.as_ref().cloned()
    };
    let Some(solver) = solver else {
        return Err("求解器未配置".into());
    };
    let cc = captcha_config_cached(st).ok_or("验证码配置获取失败")?;
    if !cc.enabled {
        return Err("上游未启用验证码".into());
    }
    solver.solve(&cc.scene_id, &cc.region, &cc.prefix)
}

/// 非成功判定 → 池状态落地 + 调度决策（业务状态优先级保持 P0 语义）
fn handle_verdict(
    st: &Arc<GatewayState>,
    acc_id: &str,
    model: &str,
    verdict: error::Verdict,
    body: Option<Value>,
    content_type: String,
) -> TryOutcome {
    use error::Verdict as V;
    let now = now_ms();
    match verdict {
        V::Ok => TryOutcome::NextAccount {
            wait_secs: None,
            if_final: None,
        }, // 不应到达（2xx 已在 finish_ok 处理）
        V::Captcha => {
            // 调用方已处理重试；兜底冷却换号
            cooldown(st, acc_id, error::CAPTCHA_COOLDOWN, "验证码挑战");
            TryOutcome::NextAccount {
                wait_secs: None,
                if_final: Some(ClientFailure::NoAccount {
                    msg: "验证码挑战".into(),
                }),
            }
        }
        V::Exhausted => {
            mark_exhausted(st, acc_id, model);
            TryOutcome::NextAccount {
                wait_secs: None,
                if_final: Some(ClientFailure::NoAccount {
                    msg: format!("额度耗尽（{model}）"),
                }),
            }
        }
        V::RateLimited => {
            cooldown(
                st,
                acc_id,
                error::RATE_LIMIT_COOLDOWN,
                "上游真限流（1302/1303）",
            );
            TryOutcome::NextAccount {
                wait_secs: None,
                if_final: Some(ClientFailure::RateLimited {
                    retry_after: error::RATE_LIMIT_COOLDOWN as u64,
                }),
            }
        }
        V::Concurrency => {
            // 不冷却账号；短退避 + 止损换号（不再触发全池 busy 暂停，GW-12）
            st.pool.with_state(acc_id, |s| {
                s.fail_count += 1;
                s.last_error = "并发争用".into();
            });
            TryOutcome::ConcurrencyWait {
                wait: error::CONCURRENCY_WAIT_BASE,
            }
        }
        V::Rate429 { retry_after } => {
            let secs = retry_after.unwrap_or(error::RATE_LIMIT_COOLDOWN as u64);
            TryOutcome::RetryAfterWait { secs }
        }
        V::Risk => {
            let strikes = st
                .pool
                .with_state(acc_id, |s| {
                    s.risk_strikes += 1;
                    s.last_risk_at = now;
                    s.last_error = "上游风控（3012/405）".into();
                    s.risk_strikes
                })
                .unwrap_or(1);
            if strikes >= error::RISK_BAN_STRIKES {
                st.pool
                    .with_state(acc_id, |s| s.status = Some(PoolStatus::Disabled));
            } else {
                cooldown(st, acc_id, error::risk_cooldown_secs(strikes), "上游风控");
            }
            st.pool.persist();
            eprintln!(
                "[zsw-gw] 账号 {acc_id} 风控第 {strikes} 次，退避 {}s",
                error::risk_cooldown_secs(strikes)
            );
            TryOutcome::NextAccount {
                wait_secs: None,
                if_final: Some(ClientFailure::NoAccount {
                    msg: "上游风控暂停".into(),
                }),
            }
        }
        V::EdgeBlock => {
            // 出口级保护（GW-12/M5-8）：账号不惩罚，状态可见（原因/剩余/次数）
            st.egress
                .trip(EDGE_HOLD_MS / 1000, "上游边缘封禁（405 封 IP 页面）");
            eprintln!(
                "[zsw-gw] 边缘封禁（405 封 IP 页面），出口级暂停 plan 渠道 180s（账号不惩罚）"
            );
            TryOutcome::NextAccount {
                wait_secs: None,
                if_final: Some(ClientFailure::EgressHold {
                    retry_after: (EDGE_HOLD_MS / 1000) as u64,
                }),
            }
        }
        V::Auth => {
            st.pool.with_state(acc_id, |s| {
                s.status = Some(PoolStatus::Invalid);
                s.fail_count += 1;
                s.last_error = "凭据失效（401/403）".into();
            });
            st.pool.persist();
            TryOutcome::NextAccount {
                wait_secs: None,
                if_final: Some(ClientFailure::NoAccount {
                    msg: "凭据失效".into(),
                }),
            }
        }
        V::ServerErr { status } => {
            st.pool.with_state(acc_id, |s| {
                s.fail_count += 1;
                s.last_error = format!("上游 {status}");
            });
            st.metrics.upstream_5xx.fetch_add(1, Ordering::Relaxed);
            st.health.note_failure(acc_id, now_ms()); // 5xx 计入传输熔断（任务书 2.4）
            TryOutcome::NextAccount {
                wait_secs: Some(error::RETRY_5XX_WAIT),
                if_final: Some(ClientFailure::UpstreamBadGateway {
                    msg: format!("上游 {status}"),
                }),
            }
        }
        V::ConnectFail => {
            cooldown(st, acc_id, error::CONNECT_FAIL_COOLDOWN, "连接失败");
            st.health.note_failure(acc_id, now_ms());
            TryOutcome::NextAccount {
                wait_secs: None,
                if_final: Some(ClientFailure::UpstreamBadGateway {
                    msg: "连接失败".into(),
                }),
            }
        }
        V::ClientError { status } => {
            st.pool.with_state(acc_id, |s| {
                s.fail_count += 1;
            });
            TryOutcome::ClientPass {
                status,
                content_type,
                body: body.unwrap_or(Value::Null),
                account: acc_id.to_string(),
            }
        }
    }
}

fn cooldown(st: &Arc<GatewayState>, acc_id: &str, secs: i64, reason: &str) {
    st.pool.with_state(acc_id, |s| {
        let cur = s.status_or_active();
        if !matches!(
            cur,
            PoolStatus::Invalid | PoolStatus::Disabled | PoolStatus::Exhausted
        ) {
            s.status = Some(PoolStatus::Cooling);
            s.cooling_until = now_ms() + secs * 1000;
        }
        s.last_error = reason.to_string();
    });
    st.pool.persist();
}

// ── 响应出口 ─────────────────────────────────────────────────────────────────

fn full_response(
    ep: Endpoint,
    client_model: &str,
    status: u16,
    content_type: String,
    body: Value,
) -> Response {
    let _ = (content_type, client_model);
    let sc = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
    // 兜底形态（正常路径已在 finish_ok 校验业务 envelope）：
    // 200 承载业务错误的 body 仍映射 5xx，不把业务错误伪装成功
    let code = body.get("code").and_then(Value::as_i64);
    let eff_status = if (200u16..300).contains(&status) && code.is_some_and(|c| c != 0 && c != 200)
    {
        StatusCode::BAD_GATEWAY
    } else {
        sc
    };
    match ep {
        Endpoint::Messages => (eff_status, axum::Json(body)).into_response(),
        Endpoint::OpenAIChat => {
            if (200u16..300).contains(&status) && !code.is_some_and(|c| c != 0 && c != 200) {
                let converted = openai::response_to_openai(&body, client_model);
                (StatusCode::OK, axum::Json(converted)).into_response()
            } else {
                let etype = if eff_status == StatusCode::TOO_MANY_REQUESTS {
                    "rate_limit_error"
                } else if eff_status.is_client_error() {
                    "invalid_request_error"
                } else {
                    "server_error"
                };
                openai_error(
                    eff_status,
                    etype,
                    &format!("上游错误 {}", code.unwrap_or_default()),
                )
            }
        }
    }
}

// ── 状态视图（Tauri 命令 / CLI 共用）────────────────────────────────────────

pub fn status_view(paths: &Paths) -> Value {
    // CLI 等独立进程没有本进程 RUNTIME，用 TCP 探活兜底
    let port = running_port().or_else(|| {
        let want = crate::store::load_settings(paths).gateway_port();
        std::net::TcpStream::connect_timeout(
            &std::net::SocketAddr::from(([127, 0, 0, 1], want)),
            Duration::from_millis(500),
        )
        .is_ok()
        .then_some(want)
    });
    // 活网关直接用内存池（在飞计数来自许可管理器）；未运行时读持久化快照
    let live = live_state();
    let (pool, recent, uptime): (Arc<Pool>, Vec<Value>, i64) = match live.as_ref() {
        Some(st) => (st.pool.clone(), st.recent_requests(20), st.uptime_secs()),
        None => (
            Arc::new(Pool::new(paths.store_dir().join("gateway-state.json"))),
            vec![],
            0,
        ),
    };
    let accounts: Vec<String> = store::list_accounts(paths)
        .map(|accs| accs.iter().map(|a| a.id.clone()).collect())
        .unwrap_or_default();
    let names: HashMap<String, String> = store::list_accounts(paths)
        .map(|accs| {
            accs.iter()
                .map(|a| (a.id.clone(), a.name.clone()))
                .collect()
        })
        .unwrap_or_default();
    let inflight_snap = live
        .as_ref()
        .map(|st| st.limiter.inflight_snapshot())
        .unwrap_or_default();
    let view = pool.view(&accounts, &names, &inflight_snap);
    let schedulable = view.iter().filter(|v| v["status"] == "active").count();
    let cooling = view.iter().filter(|v| v["status"] == "cooling").count();
    let exhausted = view
        .iter()
        .filter(|v| {
            v["status"] == "exhausted" || v["status"] == "invalid" || v["status"] == "disabled"
        })
        .count();
    let inflight_total = live
        .as_ref()
        .map(|st| st.limiter.global_inflight())
        .unwrap_or(0);
    // 出口级保护状态（GW-12：原因/剩余/次数可见）
    let egress = live.as_ref().and_then(|st| {
        st.egress.active().map(|(reason, remain_ms, trips)| {
            json!({
                "active": true,
                "reason": reason,
                "remaining_ms": remain_ms,
                "trips": trips,
            })
        })
    });
    // 每账号熔断状态快照（M6 指标面）
    let breakers: Value = live
        .as_ref()
        .map(|st| {
            let snap = st.health.snapshot();
            Value::Object(
                snap.into_iter()
                    .map(|(id, (state, remain))| {
                        (id, json!({ "state": state, "remaining_ms": remain }))
                    })
                    .collect(),
            )
        })
        .unwrap_or(Value::Object(Default::default()));
    let metrics = live
        .as_ref()
        .map(|st| st.metrics.snapshot())
        .unwrap_or_else(|| metrics::Metrics::new().snapshot());
    json!({
        "ok": true,
        "running": port.is_some(),
        "port": port,
        "uptime_secs": uptime,
        "accounts": view,
        "schedulable": schedulable,
        "cooling": cooling,
        "exhausted": exhausted,
        "inflight": inflight_total,
        "models": transform::AVAILABLE_MODELS,
        "recent_requests": recent,
        "metrics": metrics,
        "egress": egress,
        "breakers": breakers,
    })
}

/// 供 Tauri 命令组装 GatewayConfig
pub fn config_from_settings(settings: &store::Settings) -> GatewayConfig {
    GatewayConfig {
        enabled: settings.gateway_enabled(),
        port: settings.gateway_port(),
        key: settings.gateway_key.clone().unwrap_or_default(),
        solver_python: settings
            .captcha_solver_python
            .clone()
            .filter(|s| !s.trim().is_empty()),
        solver_script: settings
            .captcha_solver_script
            .clone()
            .filter(|s| !s.trim().is_empty()),
        timeouts: timeout::Timeouts::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// 网关全局态（RUNTIME/LIVE_STATE/上游 override）的测试互斥：生命周期与
    /// 全链路 mock 用例串行执行
    static GATEWAY_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("gwmod-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn cfg_at(port: u16, key: &str) -> GatewayConfig {
        GatewayConfig {
            enabled: true,
            port,
            key: key.into(),
            solver_python: None,
            solver_script: None,
            timeouts: timeout::Timeouts::default(),
        }
    }

    /// mock 全链路用例的公共底座：mock upstream + 临时账号 + 网关启动。
    /// 返回 (端口, mock, paths)；Drop 顺序由调用方显式 stop 网关保证。
    struct MockBench {
        port: u16,
        mock: mock_upstream::MockUpstream,
        tag: String,
    }

    fn start_mock_bench(tag: &str, accounts: &[&str]) -> MockBench {
        start_mock_bench_to(tag, accounts, timeout::Timeouts::for_tests())
    }

    fn start_mock_bench_to(tag: &str, accounts: &[&str], timeouts: timeout::Timeouts) -> MockBench {
        let mock = mock_upstream::MockUpstream::start().expect("mock upstream");
        http_client::set_upstream_override(Some(format!("http://127.0.0.1:{}", mock.port)));
        let dir = temp_dir(tag);
        let paths = Paths {
            home: dir.clone(),
            data_root: dir.clone(),
        };
        for id in accounts {
            // 每账号独立假 JWT（可从 Authorization 辨识账号来源，T02）
            let jwt = format!("eyJhbGciOiJub25lIn0.{id}.c2ln");
            let acc = store::Account {
                id: id.to_string(),
                name: id.to_string(),
                created_at: String::new(),
                updated_at: String::new(),
                hash: String::new(),
                credentials: json!({ "zcodejwttoken": jwt }),
                config: None,
                virtual_device_mid: None,
                virtual_arms_uid: None,
            };
            store::save_account(&paths, &acc).expect("save mock account");
        }
        let cfg = GatewayConfig {
            timeouts,
            ..cfg_at(0, "mock-key")
        };
        let port = start(cfg, paths.clone()).expect("gateway start");
        // 预置额度快照并压住按需刷新（60s 节流窗内不触发真实网络）
        if let Some(st) = live_state() {
            for id in accounts {
                st.pool.with_state(id, |s| {
                    s.quota = Some(json!({ "remaining": 100.0 }));
                    s.quota_at = now_ms();
                });
            }
        }
        MockBench {
            port,
            mock,
            tag: tag.to_string(),
        }
    }

    impl Drop for MockBench {
        fn drop(&mut self) {
            stop();
            http_client::set_upstream_override(None);
            std::fs::remove_dir_all(temp_dir(&self.tag)).ok();
        }
    }

    #[test]
    fn constant_time_compare() {
        assert!(ct_eq("abc", "abc"));
        assert!(!ct_eq("abc", "abd"));
        assert!(!ct_eq("abc", "ab"));
        assert!(ct_eq("", ""));
        assert!(!ct_eq("", "a"));
        assert!(!ct_eq("abcdefgh", "abcdefghX"));
        assert!(!ct_eq("abcdefghX", "abcdefgh"));
    }

    #[test]
    fn resolve_rungs_prefers_jwt_then_keys() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = temp_dir("rungs");
        let paths = Paths {
            home: dir.clone(),
            data_root: dir.clone(),
        };
        let creds = json!({
            "zcodejwttoken": "x.y.z",
            "account-provider:builtin:bigmodel-coding-plan:api-key": "k",
        });
        let acc = store::Account {
            id: "t".into(),
            name: "t".into(),
            created_at: String::new(),
            updated_at: String::new(),
            hash: String::new(),
            credentials: creds,
            config: None,
            virtual_device_mid: None,
            virtual_arms_uid: None,
        };
        // JWT "x.y.z" 解不出 exp → 不判过期 → 通道 1 存在；api-key "k" 长度不足 → 不入梯
        let rungs = resolve_rungs(&paths, &acc);
        assert_eq!(rungs.len(), 1);
        assert!(rungs[0].is_plan);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn model_cooldown_key_shape() {
        let dir = temp_dir("mc");
        let st = Arc::new(
            GatewayState::new(
                GatewayConfig::default(),
                Paths {
                    home: dir.clone(),
                    data_root: dir.clone(),
                },
            )
            .unwrap(),
        );
        st.model_cooldown
            .lock()
            .unwrap()
            .insert("acc1\nGLM-5.3".into(), now_ms() + 60_000);
        assert!(model_cooled(&st, "acc1", "GLM-5.3"));
        assert!(!model_cooled(&st, "acc1", "GLM-5.3-Flash"));
        assert!(!model_cooled(&st, "acc2", "GLM-5.3"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn sanitize_error_redacts_credentials() {
        let out = sanitize_error("连接失败: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig token end");
        assert!(out.contains("Bearer [REDACTED]"), "Bearer 凭据擦除: {out}");
        assert!(!out.contains("eyJ"), "JWT 片段不残留: {out}");
        let out2 = sanitize_error("key sk-abcdef1234567890 leaked");
        assert!(out2.contains("[KEY]"), "{out2}");
        assert!(!out2.contains("sk-abcdef"), "{out2}");
        let out3 = sanitize_error(&"x".repeat(500));
        assert!(
            out3.chars().count() <= 201,
            "截断 200 字符（含省略号）: {}",
            out3.chars().count()
        );
    }

    #[test]
    fn request_log_never_contains_prompt() {
        // P0-06：log_req 只收元数据；给一条带敏感串的"潜在来源"验证 recent
        // 视图不会带出 prompt 字段（preview 字段已在管线中移除）
        let dir = temp_dir("reqlog");
        let st = Arc::new(
            GatewayState::new(
                GatewayConfig::default(),
                Paths {
                    home: dir.clone(),
                    data_root: dir.clone(),
                },
            )
            .unwrap(),
        );
        st.log_req(json!({
            "req_id": "r1", "endpoint": "/v1/messages", "model": "GLM-5.3",
            "stream": false, "event": "fail", "attempts": 1,
            "error": sanitize_error("Authorization: Bearer eyJsecret-token-value-123456"),
        }));
        let recent = st.recent_requests(10);
        assert_eq!(recent.len(), 1);
        assert!(recent[0].get("preview").is_none(), "preview 字段已移除");
        let dumped = serde_json::to_string(&recent).unwrap();
        assert!(
            !dumped.contains("secret-token-value"),
            "凭据不落日志: {dumped}"
        );
        assert!(
            dumped.contains("[REDACTED]") || dumped.contains("[JWT]"),
            "{dumped}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn models_payload_dual_shape() {
        let v = models_payload();
        assert_eq!(v["object"], "list", "OpenAI 顶层形态");
        assert_eq!(v["has_more"], false, "Anthropic 顶层形态");
        let first = &v["data"][0];
        assert_eq!(first["type"], "model", "Anthropic 对象形态");
        assert_eq!(first["display_name"], first["id"], "Anthropic display_name");
        assert_eq!(first["object"], "model", "OpenAI 对象形态");
        assert!(first["created"].is_i64(), "OpenAI created");
        assert_eq!(first["owned_by"], "zai", "OpenAI owned_by");
    }

    #[test]
    fn host_allowed_local_only() {
        let mut h = HeaderMap::new();
        h.insert("host", "127.0.0.1:8718".parse().unwrap());
        assert!(host_allowed(&h, 8718));
        h.clear();
        h.insert("host", "LocalHost:8718".parse().unwrap());
        assert!(host_allowed(&h, 8718));
        h.clear();
        h.insert("host", "[::1]:8718".parse().unwrap());
        assert!(host_allowed(&h, 8718));
        h.clear();
        h.insert("host", "evil.example.com:8718".parse().unwrap());
        assert!(!host_allowed(&h, 8718), "DNS rebinding Host 拒绝");
        h.clear();
        assert!(!host_allowed(&h, 8718), "无 Host 拒绝");
    }

    #[test]
    fn gateway_start_stop_cycles_state_consistent() {
        // 任务书 P0-01 验收：连续启停状态必须与真实服务一致
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = temp_dir("cycle");
        let paths = Paths {
            home: dir.clone(),
            data_root: dir.clone(),
        };
        for i in 0..10 {
            let port = start(cfg_at(0, "test-key"), paths.clone())
                .unwrap_or_else(|_| panic!("cycle {i} 启动"));
            assert!(port > 0, "ephemeral 端口");
            assert_eq!(running_port(), Some(port), "cycle {i}: 端口一致");
            let live = live_state().expect("LIVE_STATE 已发布");
            assert_eq!(live.config().port, port, "cycle {i}: 状态端口一致");
            assert_eq!(live.paths.home, paths.home);
            stop();
            assert_eq!(running_port(), None, "cycle {i}: 停止后无端口");
            assert!(live_state().is_none(), "cycle {i}: 停止后无活跃状态");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn gateway_restart_replaces_state_instance() {
        // 重启后 LIVE_STATE 必须指向新实例（旧 OnceLock 缺陷回归）
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = temp_dir("repl");
        let paths = Paths {
            home: dir.clone(),
            data_root: dir.clone(),
        };
        start(cfg_at(0, "k1"), paths.clone()).unwrap();
        let first_ptr = Arc::as_ptr(&live_state().unwrap());
        let first_key = live_state().unwrap().config().key;
        start(cfg_at(0, "k2"), paths.clone()).unwrap();
        let second = live_state().unwrap();
        assert_ne!(Arc::as_ptr(&second), first_ptr, "重启后状态实例必须替换");
        assert_eq!(first_key, "k1");
        assert_eq!(second.config().key, "k2", "新实例携带新配置");
        stop();
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn apply_failure_keeps_old_service() {
        // 任务书 P0-03 验收：端口被占时配置事务失败，旧服务保持运行
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = temp_dir("rb");
        let paths = Paths {
            home: dir.clone(),
            data_root: dir.clone(),
        };
        let port_a = start(cfg_at(0, "ka"), paths.clone()).unwrap();
        let pool_ptr_before = Arc::as_ptr(&live_state().unwrap().pool);
        // 占用一个新端口
        let blocker = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let blocked_port = blocker.local_addr().unwrap().port();
        let err = start(cfg_at(blocked_port, "kb"), paths.clone()).unwrap_err();
        assert!(err.contains("绑定"), "报端口绑定错误: {err}");
        assert_eq!(running_port(), Some(port_a), "旧服务仍在原端口");
        let cur = live_state().unwrap();
        assert_eq!(Arc::as_ptr(&cur.pool), pool_ptr_before, "状态实例未替换");
        assert_eq!(cur.config().key, "ka", "旧配置未变");
        // 正常切回（enabled=false 停止）
        stop();
        assert_eq!(running_port(), None);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn disable_stops_service() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = temp_dir("dis");
        let paths = Paths {
            home: dir.clone(),
            data_root: dir.clone(),
        };
        start(cfg_at(0, "k"), paths.clone()).unwrap();
        let port = apply_config(
            GatewayConfig {
                enabled: false,
                port: 0,
                key: String::new(),
                solver_python: None,
                solver_script: None,
                timeouts: timeout::Timeouts::default(),
            },
            paths.clone(),
        )
        .unwrap();
        assert_eq!(port, 0);
        assert_eq!(running_port(), None);
        assert!(live_state().is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 极简 HTTP 客户端（裸 TcpStream，不引依赖）：返回 (status, body)
    fn http_request(
        port: u16,
        method: &str,
        path: &str,
        host: &str,
        auth: Option<&str>,
        body: &str,
    ) -> (u16, String) {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect");
        stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
        let auth_line = auth
            .map(|k| format!("Authorization: Bearer {k}\r\n"))
            .unwrap_or_default();
        let req = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{auth_line}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(req.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let _ = stream.read_to_end(&mut buf);
        let text = String::from_utf8_lossy(&buf).to_string();
        let status = text
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        let body_start = text.find("\r\n\r\n").map(|p| p + 4).unwrap_or(text.len());
        (status, text[body_start..].to_string())
    }

    /// 读取部分响应后断开（客户端取消路径测试面）：返回已读字节
    fn http_request_then_drop_after(
        port: u16,
        path: &str,
        auth: &str,
        body: &str,
        read_len: usize,
    ) -> Vec<u8> {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect");
        stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
        let req = format!(
            "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {auth}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(req.as_bytes()).unwrap();
        let mut buf = vec![0u8; read_len];
        let mut got = 0;
        while got < read_len {
            match stream.read(&mut buf[got..]) {
                Ok(0) => break,
                Ok(n) => got += n,
                Err(_) => break,
            }
        }
        buf.truncate(got);
        drop(stream); // 客户端断开
        buf
    }

    #[test]
    fn gateway_http_smoke_endpoints() {
        // 任务书 P0-07/P0-08 验收：真实 HTTP 层的鉴权、Host、协议形态
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = temp_dir("http");
        let paths = Paths {
            home: dir.clone(),
            data_root: dir.clone(),
        };
        let port = start(cfg_at(0, "smoke-key"), paths.clone()).unwrap();

        // /health 无鉴权仅存活信号
        let (status, body) = http_request(
            port,
            "GET",
            "/health",
            &format!("127.0.0.1:{port}"),
            None,
            "",
        );
        assert_eq!(status, 200);
        assert_eq!(body.trim(), "{\"ok\":true}", "health 最小信息: {body}");
        assert!(!body.contains("accounts"), "health 不暴露池规模");

        // 错误密钥 → 403
        let (status, _) = http_request(
            port,
            "GET",
            "/v1/models",
            &format!("127.0.0.1:{port}"),
            Some("wrong"),
            "",
        );
        assert_eq!(status, 403);

        // 无密钥 → 403
        let (status, _) = http_request(
            port,
            "POST",
            "/v1/messages",
            &format!("127.0.0.1:{port}"),
            None,
            "{}",
        );
        assert_eq!(status, 403);

        // 非本机 Host → 403（DNS rebinding 面）
        let (status, _) = http_request(
            port,
            "GET",
            "/v1/models",
            "evil.example.com:1",
            Some("smoke-key"),
            "",
        );
        assert_eq!(status, 403);

        // 正确密钥 → /v1/models 双形态
        let (status, body) = http_request(
            port,
            "GET",
            "/v1/models",
            &format!("127.0.0.1:{port}"),
            Some("smoke-key"),
            "",
        );
        assert_eq!(status, 200);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["object"], "list");
        assert_eq!(v["data"][0]["type"], "model");
        assert_eq!(v["data"][0]["object"], "model");

        // 非法 JSON body → 400 Anthropic 形态
        let (status, body) = http_request(
            port,
            "POST",
            "/v1/messages",
            &format!("127.0.0.1:{port}"),
            Some("smoke-key"),
            "not-json",
        );
        assert_eq!(status, 400);
        assert!(body.contains("invalid_request_error"), "{body}");

        // OpenAI 端点错误形态
        let (status, body) = http_request(
            port,
            "POST",
            "/v1/chat/completions",
            &format!("127.0.0.1:{port}"),
            Some("smoke-key"),
            "not-json",
        );
        assert_eq!(status, 400);
        assert!(body.contains("invalid_request_error"), "{body}");

        // 合法请求但无账号 → 503（GW-08 修复面：无可用账号不再伪装 429）
        let (status, body) = http_request(
            port,
            "POST",
            "/v1/messages",
            &format!("127.0.0.1:{port}"),
            Some("smoke-key"),
            r#"{"model":"GLM-5.3","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}"#,
        );
        assert_eq!(status, 503, "{body}");
        assert!(
            body.contains("无可用账号") || body.contains("api_error"),
            "{body}"
        );

        stop();
        std::fs::remove_dir_all(&dir).ok();
    }

    // ── Gateway 2.0 全链路 mock 回归（TEST_MATRIX T01~T24）────────────────────

    const MSG_BODY: &str =
        r#"{"model":"GLM-5.3","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}"#;

    fn msg_host(port: u16) -> String {
        format!("127.0.0.1:{port}")
    }

    /// T01 连接复用：连续 50 次非流式请求，accept 数 < 请求数；指标计数真实
    #[test]
    fn t01_connection_reuse_and_metrics() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t01", &["a1"]);
        bench.mock.set(|g| {
            g.sse_events.clear(); // 走非流式 JSON 形态
        });
        for _ in 0..50 {
            let (status, body) = http_request(
                bench.port,
                "POST",
                "/v1/messages",
                &msg_host(bench.port),
                Some("mock-key"),
                MSG_BODY,
            );
            assert_eq!(status, 200, "{body}");
        }
        assert!(bench.mock.request_count() >= 50);
        assert!(
            bench.mock.accept_count() < 50,
            "T01 连接复用：accepts={} 必须 < 请求数",
            bench.mock.accept_count()
        );
        let st = live_state().unwrap();
        let snap = st.metrics.snapshot();
        assert!(snap["requests_total"].as_u64().unwrap() >= 50, "{snap}");
        assert!(snap["requests_ok"].as_u64().unwrap() >= 50, "{snap}");
    }

    /// T02 认证不串号：不同账号并发请求，各请求携带各自凭据
    #[test]
    fn t02_auth_no_cross_account() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t02", &["a1", "a2"]);
        bench.mock.set(|g| g.sse_events.clear());
        let mut handles = vec![];
        for _ in 0..8 {
            let port = bench.port;
            handles.push(std::thread::spawn(move || {
                http_request(
                    port,
                    "POST",
                    "/v1/messages",
                    &msg_host(port),
                    Some("mock-key"),
                    MSG_BODY,
                )
            }));
        }
        let mut reached_mock = 0;
        for h in handles {
            let (status, _) = h.join().unwrap();
            // 2 账号 × 3 并发 = 6 槽位：8 并发下允许 2 个被快速拒绝（503）
            if status == 200 {
                reached_mock += 1;
            } else {
                assert_eq!(status, 503, "并发过载只允许 200/503: {status}");
            }
        }
        assert!(reached_mock >= 6, "至少 6 个请求到达上游: {reached_mock}");
        let t1 = "Bearer eyJhbGciOiJub25lIn0.a1.c2ln".to_string();
        let t2 = "Bearer eyJhbGciOiJub25lIn0.a2.c2ln".to_string();
        let auths = bench.mock.auths();
        assert!(auths.len() >= 6, "{auths:?}");
        assert!(
            auths.iter().all(|a| *a == t1 || *a == t2),
            "T02 出现未知凭据（串号嫌疑）: {auths:?}"
        );
    }

    /// T04 全局并发硬上限：100 并发入站，mock 观察到的并发峰值 ≤ 64
    #[test]
    fn t04_global_concurrency_cap() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let accounts: Vec<String> = (1..=25).map(|i| format!("a{i}")).collect();
        let refs: Vec<&str> = accounts.iter().map(|s| s.as_str()).collect();
        let bench = start_mock_bench("t04", &refs);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.header_delay_ms = 300; // 拖住请求，放大并发窗口
        });
        let mut handles = vec![];
        for _ in 0..100 {
            let port = bench.port;
            handles.push(std::thread::spawn(move || {
                http_request(
                    port,
                    "POST",
                    "/v1/messages",
                    &msg_host(port),
                    Some("mock-key"),
                    MSG_BODY,
                )
            }));
        }
        let mut ok = 0;
        let mut overload = 0;
        for h in handles {
            let (status, _) = h.join().unwrap();
            match status {
                200 => ok += 1,
                503 => overload += 1,
                other => panic!("意外状态码 {other}"),
            }
        }
        assert!(ok >= 1, "至少部分成功");
        let peak = bench.mock.handler_peak();
        assert!(peak <= 64, "T04 全局并发峰值 {peak} 超过硬上限 64");
        eprintln!("[t04] ok={ok} overload={overload} mock_peak={peak}");
    }

    /// T05 单账号硬上限：全部请求指向同号，mock 并发峰值 ≤ 3，其它号（若有）可服务
    #[test]
    fn t05_single_account_cap() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t05", &["only1"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.header_delay_ms = 300;
        });
        let mut handles = vec![];
        for _ in 0..20 {
            let port = bench.port;
            handles.push(std::thread::spawn(move || {
                http_request(
                    port,
                    "POST",
                    "/v1/messages",
                    &msg_host(port),
                    Some("mock-key"),
                    MSG_BODY,
                )
            }));
        }
        for h in handles {
            let (status, _) = h.join().unwrap();
            assert!(
                status == 200 || status == 503,
                "单账号过载只允许成功或快速拒绝: {status}"
            );
        }
        let peak = bench.mock.handler_peak();
        assert!(peak <= 3, "T05 单账号并发峰值 {peak} 超过硬上限 3");
        let st = live_state().unwrap();
        assert_eq!(st.limiter.global_inflight(), 0, "收尾后许可归零");
    }

    /// T06/T12 客户端中途断开：许可归还、取消计数、上游停止消耗
    #[test]
    fn t06_client_cancel_releases_permits() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t06", &["a1"]);
        bench.mock.set(|g| {
            g.sse_interval_ms = 40;
            g.split_writes = true;
        });
        let got =
            http_request_then_drop_after(bench.port, "/v1/messages", "mock-key", MSG_BODY, 300);
        assert!(!got.is_empty(), "取消前应收到部分 SSE");
        std::thread::sleep(Duration::from_millis(800)); // 泵退出窗口
        let st = live_state().unwrap();
        assert_eq!(st.limiter.global_inflight(), 0, "T06 取消后全局许可归还");
        assert_eq!(
            st.limiter.account_inflight("a1"),
            0,
            "T06 取消后账号许可归还"
        );
        assert!(
            st.metrics.stream_cancelled.load(Ordering::Relaxed) >= 1,
            "取消计数来自真实执行路径"
        );
    }

    /// T07/T08 SSE 中文跨块 + 事件边界：拆分写入下内容无乱码
    #[test]
    fn t07_sse_utf8_across_chunks() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t07", &["a1"]);
        bench.mock.set(|g| {
            g.split_writes = true;
            g.sse_events = vec![
                r#"{"type":"message_start","message":{"id":"m"}}"#.into(),
                r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"你好，世界"}}"#.into(),
                r#"{"type":"message_stop"}"#.into(),
            ];
        });
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 200);
        assert!(body.contains("你好，世界"), "T07 跨块 UTF-8 无乱码: {body}");
        assert!(body.contains("message_stop"), "事件完整");
    }

    /// T09 首包超时：延迟响应头超配置 → 504、指标 +1、许可释放
    #[test]
    fn t09_first_byte_timeout() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t09", &["a1"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.header_delay_ms = 4000; // > first_byte 2s
        });
        let t0 = Instant::now();
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        let elapsed = t0.elapsed();
        assert_eq!(status, 504, "T09 首包超时映射 UpstreamTimeout: {body}");
        assert!(
            elapsed < Duration::from_secs(4),
            "首包超时应在 2s 附近触发: {elapsed:?}"
        );
        let st = live_state().unwrap();
        assert!(st.metrics.upstream_header_timeouts.load(Ordering::Relaxed) >= 1);
        assert_eq!(st.limiter.global_inflight(), 0, "T09 许可释放");
        // 账号进入短冷却（连接类瞬态，不标 Invalid）
        let s = st.pool.snapshot_of("a1").unwrap();
        assert_eq!(
            s.status_or_active(),
            PoolStatus::Cooling,
            "瞬态冷却而非 Invalid"
        );
    }

    /// T10 流式静默超时：中途停输出 → 及时断流、指标 +1、许可释放、不伪装完成
    #[test]
    fn t10_stream_idle_timeout() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t10", &["a1"]);
        bench.mock.set(|g| {
            g.stall_after_events = Some(2);
        });
        let t0 = Instant::now();
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        let elapsed = t0.elapsed();
        assert_eq!(status, 200, "响应头已提交为 200: {body}");
        assert!(
            elapsed < Duration::from_millis(3500),
            "T10 静默超时（1s）应及时终止: {elapsed:?}"
        );
        assert!(!body.contains("[DONE]"), "passthrough 不发 [DONE]");
        std::thread::sleep(Duration::from_millis(500));
        let st = live_state().unwrap();
        assert!(st.metrics.upstream_idle_timeouts.load(Ordering::Relaxed) >= 1);
        assert_eq!(st.limiter.global_inflight(), 0, "T10 许可释放");
    }

    /// T11 长流不误杀：持续输出超过非流式总超时窗口（5s）仍完整送达
    #[test]
    fn t11_long_stream_not_killed() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t11", &["a1"]);
        bench.mock.set(|g| {
            g.sse_interval_ms = 120;
            g.sse_events = (0..50)
                .map(|i| {
                    format!(r#"{{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"t{i}"}}}}"#)
                })
                .collect();
        });
        let t0 = Instant::now();
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        let elapsed = t0.elapsed();
        assert_eq!(status, 200);
        assert!(
            elapsed > Duration::from_secs(5),
            "长流超过非流式总超时仍存活: {elapsed:?}"
        );
        assert!(body.contains("t49"), "T11 全部 50 事件送达（无总超时误杀）");
        assert!(body.contains("t0"), "首事件在位");
    }

    /// T13 活动流存在时关停：期限内回收任务与许可，客户端连接被切断
    #[test]
    fn t13_shutdown_with_active_stream() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t13", &["a1"]);
        bench.mock.set(|g| {
            g.sse_interval_ms = 100;
            g.sse_events = (0..100)
                .map(|i| format!(r#"{{"type":"content_block_delta","index":0,"delta":{{"type":"text_delta","text":"t{i}"}}}}"#))
                .collect();
        });
        let port = bench.port;
        let client = std::thread::spawn(move || {
            http_request(
                port,
                "POST",
                "/v1/messages",
                &msg_host(port),
                Some("mock-key"),
                MSG_BODY,
            )
        });
        std::thread::sleep(Duration::from_millis(400)); // 流已建立
        let t0 = Instant::now();
        stop();
        let stop_elapsed = t0.elapsed();
        assert!(
            stop_elapsed < Duration::from_secs(8),
            "T13 关停必须及时回收存量任务: {stop_elapsed:?}"
        );
        let (_, body) = client.join().unwrap();
        assert!(
            !body.contains("t90"),
            "流被切断，未送达全部事件: {}",
            body.len()
        );
        assert!(live_state().is_none(), "关停后无活跃状态");
        // drop(bench) 会再次 stop()（幂等）
    }

    /// T15 5xx 预算：两个账号各试一次，最终 502、5xx 指标按真实执行计数
    #[test]
    fn t15_upstream_5xx_budget() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t15", &["a1", "a2"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.status = 500;
            g.json_body = json!({"msg":"boom"});
        });
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 502, "T15 5xx 最终映射 502: {body}");
        let st = live_state().unwrap();
        assert_eq!(
            st.metrics.upstream_5xx.load(Ordering::Relaxed),
            2,
            "两账号各一次真实 5xx"
        );
        assert_eq!(
            bench.mock.request_count(),
            2,
            "5xx 直接换号，无同号重试放大"
        );
    }

    /// T16 429 + Retry-After：尊重 Retry-After 原地重试，恢复后成功
    #[test]
    fn t16_rate_limit_retry_after() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t16", &["a1"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.status = 429;
            g.json_body = json!({"msg":"slow down"});
            g.retry_after = Some(1);
        });
        // 2.5s 后翻转为成功
        let cfg_cell = bench.mock.cfg.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(2500));
            if let Ok(mut g) = cfg_cell.lock() {
                g.status = 200;
                g.json_body = mock_upstream::default_ok_body();
                g.retry_after = None;
            }
        });
        let t0 = Instant::now();
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 200, "T16 Retry-After 等待后重试成功: {body}");
        assert!(
            t0.elapsed() >= Duration::from_millis(2000),
            "必须实际等待 Retry-After"
        );
        let st = live_state().unwrap();
        assert!(st.metrics.retries_total.load(Ordering::Relaxed) >= 1);
        assert_eq!(
            st.pool.snapshot_of("a1").unwrap().status_or_active(),
            PoolStatus::Active,
            "通用 429 不标 Invalid"
        );
    }

    /// T16b 1302 真限流：冷却 60s 换号，不无界同号重试
    #[test]
    fn t16b_rate_limited_1302_switch() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t16b", &["a1", "a2"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.sequence = vec![
                mock_upstream::MockConfig {
                    status: 429,
                    json_body: json!({"code": 1302, "msg": "rate limited"}),
                    ..Default::default()
                },
                mock_upstream::MockConfig {
                    json_body: mock_upstream::default_ok_body(),
                    status: 200,
                    ..Default::default()
                },
            ];
        });
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 200, "T16b 第二账号接棒: {body}");
        let st = live_state().unwrap();
        assert_eq!(
            st.pool.snapshot_of("a1").unwrap().status_or_active(),
            PoolStatus::Cooling
        );
        assert_eq!(
            st.pool.snapshot_of("a2").unwrap().status_or_active(),
            PoolStatus::Active
        );
    }

    /// T17 2xx 业务错误：提交前识别（1005 耗尽）→ 换号 → 第二账号成功
    #[test]
    fn t17_2xx_business_error_failover() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t17", &["a1", "a2"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.sequence = vec![
                mock_upstream::MockConfig {
                    status: 200,
                    json_body: json!({"code": 1005, "msg": "insufficient balance"}),
                    ..Default::default()
                },
                mock_upstream::MockConfig {
                    status: 200,
                    json_body: mock_upstream::default_ok_body(),
                    ..Default::default()
                },
            ];
        });
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 200, "T17 提交前识别并换号: {body}");
        let st = live_state().unwrap();
        assert_eq!(
            st.pool.snapshot_of("a1").unwrap().status_or_active(),
            PoolStatus::Exhausted,
            "GW-09 修复面：200 业务错误落地账号状态"
        );
        // 客户端拿到的必须是完整成功响应，而不是半截错误
        assert!(body.contains("mock ok"));
    }

    /// T17b 单账号 + 200 业务错误：不伪装成功，最终 503
    #[test]
    fn t17b_2xx_business_error_single_account() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t17b", &["a1"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.status = 200;
            g.json_body = json!({"code": 1113, "msg": "no balance"});
        });
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 503, "T17b 耗尽映射 503（GW-08/09）: {body}");
        let st = live_state().unwrap();
        assert_eq!(
            st.pool.snapshot_of("a1").unwrap().status_or_active(),
            PoolStatus::Exhausted
        );
    }

    /// T18 超大响应：超限明确报错，不把截断 JSON 当成功
    #[test]
    fn t18_oversized_response() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut t = timeout::Timeouts::for_tests();
        t.max_body_bytes = 1024;
        let bench = start_mock_bench_to("t18", &["a1"], t);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.pad_bytes = 4096;
        });
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 502, "T18 超限映射 502: {body}");
        let st = live_state().unwrap();
        assert!(st.metrics.response_too_large.load(Ordering::Relaxed) >= 1);
        assert!(!body.contains("mock ok"), "截断内容不得透传");
    }

    /// T19 会话/轮次 id 稳定：换号重试期间 session/query id 不变
    #[test]
    fn t19_session_id_stable_across_failover() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t19", &["a1", "a2"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.sequence = vec![
                mock_upstream::MockConfig {
                    status: 500,
                    json_body: json!({"msg":"e"}),
                    ..Default::default()
                },
                mock_upstream::MockConfig {
                    status: 200,
                    json_body: mock_upstream::default_ok_body(),
                    ..Default::default()
                },
            ];
        });
        let (status, _) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 200);
        let hdrs = bench.mock.all_headers();
        assert!(hdrs.len() >= 2, "两次上游请求: {hdrs:?}");
        let get_hdr = |h: &[(String, String)], k: &str| {
            h.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone())
        };
        let sid0 = get_hdr(&hdrs[0], "x-session-id").expect("session id 头");
        let sid1 = get_hdr(&hdrs[1], "x-session-id").expect("session id 头");
        assert_eq!(sid0, sid1, "T19 换号后 session id 稳定");
        let qid0 = get_hdr(&hdrs[0], "x-query-id");
        let qid1 = get_hdr(&hdrs[1], "x-query-id");
        assert_eq!(qid0, qid1, "T19 换号后 query id 稳定");
    }

    /// T20 账号熔断：连续 5xx 达阈值后 Open，后续请求直接跳过（不再打上游）
    #[test]
    fn t20_breaker_opens_after_threshold() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t20", &["a1", "a2"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.status = 500;
            g.json_body = json!({"msg":"boom"});
        });
        // 每请求 2 次上游（a1、a2 各一次）→ 4 请求后两号各 4 次传输失败 → 全 Open
        for _ in 0..4 {
            let (status, _) = http_request(
                bench.port,
                "POST",
                "/v1/messages",
                &msg_host(bench.port),
                Some("mock-key"),
                MSG_BODY,
            );
            assert_eq!(status, 502);
        }
        let before = bench.mock.request_count();
        assert_eq!(before, 8);
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 503, "全 Open 后 503: {body}");
        assert_eq!(
            bench.mock.request_count(),
            before,
            "T20 熔断 Open 期间上游零请求"
        );
        let st = live_state().unwrap();
        let snap = st.health.snapshot();
        assert_eq!(
            snap.get("a1").map(|(state, _)| state.as_str()),
            Some("open"),
            "达阈值后熔断 Open（60s 恢复窗内）"
        );
        assert_eq!(
            snap.get("a2").map(|(state, _)| state.as_str()),
            Some("open")
        );
    }

    /// T22 状态优先级：Exhausted 不被健康探测/成功响应洗回
    #[test]
    fn t22_pool_status_priority() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t22", &["a1", "a2"]);
        bench.mock.set(|g| g.sse_events.clear());
        let st = live_state().unwrap();
        st.pool
            .with_state("a1", |s| s.status = Some(PoolStatus::Exhausted));
        let (status, _) = http_request(
            bench.port,
            "POST",
            "/v1/messages",
            &msg_host(bench.port),
            Some("mock-key"),
            MSG_BODY,
        );
        assert_eq!(status, 200, "a2 接棒成功");
        assert_eq!(
            st.pool.snapshot_of("a1").unwrap().status_or_active(),
            PoolStatus::Exhausted,
            "T22 Exhausted 不被洗回"
        );
    }

    /// T23 争用隔离：单账号并发争用不触发全池暂停（egress 不生效）
    #[test]
    fn t23_concurrency_no_global_pause() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("t23", &["a1"]);
        bench.mock.set(|g| {
            g.sse_events.clear();
            g.status = 200;
            g.json_body = json!({"code": 3008, "msg": "concurrency limit"});
        });
        for _ in 0..3 {
            let (status, _) = http_request(
                bench.port,
                "POST",
                "/v1/messages",
                &msg_host(bench.port),
                Some("mock-key"),
                MSG_BODY,
            );
            assert_eq!(status, 429, "并发争用止损后 429（GW-12 不再全池 503/180s）");
        }
        let st = live_state().unwrap();
        assert!(
            st.egress.active().is_none(),
            "T23 单账号争用不得触发出口级/全池暂停"
        );
    }

    /// OpenAI 双形态端到端：流式转换 + [DONE]、非流式转换
    #[test]
    fn t_openai_endpoint_roundtrip() {
        let _guard = GATEWAY_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let bench = start_mock_bench("toai", &["a1"]);
        // 流式
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/chat/completions",
            &msg_host(bench.port),
            Some("mock-key"),
            r#"{"model":"GLM-5.3","stream":true,"max_tokens":8,"messages":[{"role":"user","content":"hi"}]}"#,
        );
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("chat.completion.chunk"), "{body}");
        assert!(body.contains("你好"), "流式转换含中文内容");
        assert!(
            body.contains("data: [DONE]\n\n"),
            "正常 EOF 后有 [DONE]: {body}"
        );
        assert!(
            !body.contains("\"error\""),
            "正常流不携带 error chunk: {body}"
        );
        // 非流式
        bench.mock.set(|g| g.sse_events.clear());
        let (status, body) = http_request(
            bench.port,
            "POST",
            "/v1/chat/completions",
            &msg_host(bench.port),
            Some("mock-key"),
            r#"{"model":"GLM-5.3","max_tokens":8,"messages":[{"role":"user","content":"hi"}]}"#,
        );
        assert_eq!(status, 200);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["object"], "chat.completion");
        assert_eq!(v["choices"][0]["message"]["content"], "mock ok");
    }
}
