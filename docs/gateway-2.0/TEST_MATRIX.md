# Gateway 2.0 · 测试矩阵

## 1. 基线（M0，改造前实跑记录）

- `cargo test`：**73 通过 / 0 失败 / 0 忽略**（rustc 1.99.1，8s，Linux 本机）。
- 覆盖：网关生命周期（启停 10 轮 / 重启换实例 / 绑定失败保旧 / disable 停服）、HTTP 冒烟（health/models/403/400/429）、SSE 解码 11 例（跨块 UTF-8/CRLF/多行 data/注释行）、调度确定性（5 账号 1000 次随机顺序一致性）、冷却/耗尽状态机、风控指数退避、脱敏（Bearer/JWT/sk-）、OpenAI 请求/响应/流转换、亲和三形态。
- `cargo fmt --check` 基线：改造前格式符合（rustfmt 默认配置，无自定义 rustfmt.toml）。

## 2. 2.0 全量矩阵（每里程碑按行勾选，全部基于 mock upstream，不触真实账号）

| # | 场景 | 验证点 | 里程碑 | 状态 |
|---|---|---|---|---|
| T01 | 连接复用 | 同一 mock upstream 连续 50 次非流式请求，accept 数 < 请求数 | M1 | [x] t01_connection_reuse_and_metrics |
| T02 | 认证不串号 | 不同账号并发请求，各请求 Authorization 独立 | M1 | [x] t02_auth_no_cross_account |
| T03 | 传输错误分类 | 连接拒绝/DNS/超时/4xx/5xx 映射为可辨识内部错误 | M1/M4 | [x] http_client::reqwest_error_classification + label 唯一性单测 |
| T04 | 全局并发硬上限 | 100 并发入站，全局活跃 ≤64 | M2 | [x] t04_global_concurrency_cap（mock 峰值 ≤64） |
| T05 | 单账号硬上限 | 全部请求指定同号，同号活跃 ≤3，其它号可服务 | M2 | [x] t05_single_account_cap（mock 峰值 ≤3） |
| T06 | 许可 RAII | SSE 中段取消后全局/账号许可归零、取消计数 +1 | M2/M3 | [x] t06_client_cancel_releases_permits（连接/首包阶段取消由 limiter/health 单测覆盖） |
| T07 | SSE 中文跨块 | 中文字符被拆进多个网络 chunk，客户端无乱码 | M3 | [x] t07_sse_utf8_across_chunks（mock split_writes 字节级拆分） |
| T08 | SSE 事件边界 | LF/CRLF/无空格 data/多行 data/跨 chunk/注释行/无尾空行 | M3 | [x] sse.rs 11 例单测 + priming 6 例（含注释事件保留） |
| T09 | 首包超时 | mock 延迟响应头超配置值 → 触发、许可释放、指标 +1、瞬态冷却 | M3 | [x] t09_first_byte_timeout（504） |
| T10 | 流式静默超时 | SSE 中途停止输出超窗口 → 中断、许可释放、指标 +1、不发 [DONE] | M3 | [x] t10_stream_idle_timeout |
| T11 | 长流不误杀 | 持续输出 > 非流式总超时窗口（5s）→ 不被总超时切断 | M3 | [x] t11_long_stream_not_killed（6s 流完整送达） |
| T12 | 客户端取消 | SSE 中段断开 → 上游消费停止、许可归还 | M3 | [x] 同 T06（含 stream_cancelled 指标） |
| T13 | 网关关停 | 活动流存在时 stop → 期限内回收任务与许可 | M3 | [x] t13_shutdown_with_active_stream |
| T14 | 状态映射 | 每类内部错误 → HTTP 状态码表驱动断言（400/403/429/500/502/503/504） | M4 | [x] error::failure_status_table + smoke（503 无账号/400/403）+ t09（504）+ t15/t18（502） |
| T15 | 5xx 预算 | 500 按预算换号，不无限重试，指标按真实执行计数 | M4 | [x] t15_upstream_5xx_budget（2 账号各 1 次，502） |
| T16 | 429 策略 | Retry-After 原地重试 + 1302 冷却换号 + 并发码独立 | M4 | [x] t16_rate_limit_retry_after + t16b_rate_limited_1302_switch |
| T17 | 2xx 业务错误 | 200+code 提交前识别、换号、状态落地、不回传半截内容 | M4 | [x] t17_2xx_business_error_failover + t17b（单账号 503） |
| T18 | 超大响应 | 超出上限明确报错，不把截断 JSON 当成功 | M4 | [x] t18_oversized_response（502 + response_too_large 指标） |
| T19 | 会话 id 稳定 | 换号后 session/query id 不变（M4-13，命名空间已去账号化） | M4 | [x] t19_session_id_stable_across_failover + transform 单测 |
| T20 | 账号熔断 | 连续失败达阈值 Open；Open 期间上游零请求 | M5 | [x] t20_breaker_opens_after_threshold |
| T21 | 半开探测 | Open 到期仅 1 个探测；成功回 Closed；失败重新 Open；取消归还名额；旧轮次晚到不占新名额 | M5 | [x] health.rs 6 例单测（e2e 需等 60s 恢复窗，以单测覆盖为准） |
| T22 | 状态优先级 | Exhausted 不被成功响应/探测洗回 | M5 | [x] t22_pool_status_priority |
| T23 | 争用隔离 | 单账号并发争用不触发全池暂停；止损后 429 | M5 | [x] t23_concurrency_no_global_pause |
| T24 | 指标真实性 | 指标来自执行路径，reqlog 无凭据无 prompt | M6 | [x] t01 指标断言 + request_log_never_contains_prompt |
| T25 | 稳定运行 | mock 流量持续 30 分钟：许可/线程/RSS 无泄漏 | M6 | [x] soak::soak_stability（`--ignored` 长时用例，结果见 ACCEPTANCE_REPORT.md） |
| T26 | 启停循环 | 10 次启停/绑定失败回滚/disable | M6 | [x] gateway_start_stop_cycles_state_consistent 等 4 例（基线继承） |

## 3. 运行方式

- 单元 + mock 集成：`cargo test`（全部模块内测试，mock upstream 进程内拉起，127.0.0.1 随机端口）。
- 稳定运行（T25）：`cargo test --release gateway_stability_soak -- --ignored --nocapture`（长时用例标 `#[ignore]`）。
- 真实客户端端到端：验收阶段以本机 Claude Code 小流量冒烟，结果记录于 ACCEPTANCE_REPORT.md；未做则如实写"未验证"。
