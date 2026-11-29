# Gateway 2.0 稳定性改造 · 验收报告

> 报告日期：2026-11-30 · 分支 `main`（工作区未提交改动，未授权不提交） · 基线 HEAD `06b2d65`
> 环境：Linux (CachyOS, kernel 7.3.6-1-cachyos-bore-lto) · rustc/cargo 1.99.1 · 本机实机
> 参照：`ZCode-Switch-Gateway-2.0-专项改造任务书.md`

## 1. 交付物清单

### 新增模块（src-tauri/src/gateway/）

| 文件 | 职责 | 对应风险 |
|---|---|---|
| `http_client.rs` | 共享 `reqwest::Client`（GatewayState 生命周期唯一）、首包超时、有界读体（超限明确失败）、reqwest 错误分类 UpstreamError、测试用上游 override | GW-01/02/10 |
| `timeout.rs` | 分层超时策略（建连 30s / 首包 60s / 流式静默 120s / 非流式总 600s / priming 上限），Client 级不设总超时 | GW-06 |
| `limiter.rs` | 全局 Semaphore(64) + 每账号 Semaphore(3)，OwnedSemaphorePermit RAII，inflight 权威快照，孤儿账号清理 | GW-04/05 |
| `health.rs` | 每账号 Closed/Open/HalfOpen 传输熔断（阈值 4/恢复 60s/半开 1 探测），gen 轮次防旧探测串号 | GW-12/M5 |
| `stream.rs` | 异步流泵（bytes_stream）、首事件有界 priming（提交前错误识别）、逐 chunk 静默计时、背压 mpsc(16)、取消/关停联动、[DONE] 仅正常 EOF 下发 | GW-03/M3 |
| `metrics.rs` | 有界计数器 + 首包/时长 p50/p95 直方图，status_view 输出 | M6 |
| `mock_upstream.rs` | 进程内全异步 mock upstream（固定状态码/延迟响应头/慢 SSE/SSE 中断/200 业务错误/连接重置/超大响应/按请求轮换行为/accept 计数/头快照） | M0-7 |
| `soak.rs` | 30 分钟稳定运行用例（混合流量 + 10s 采样 + 泄漏趋势断言），`#[ignore]` | M6 |

### 修改模块

- `mod.rs`：主链重写。RAII 许可调度循环（global→account 固定顺序、满载跳过不计预算、原地重试绕过 tried）、异步 `try_account`（reqwest、rung 终结类别透传）、2xx 业务 envelope 校验（提交前 classify）、`ClientFailure` 最终出口映射（不再一律 429）、EgressGuard（出口级暂停：原因/剩余/次数可见，替代 busy 全池断路器）、CancellationToken + TaskTracker 关停集成、metrics 埋点。
- `pool.rs`：删除自持 inflight map（权威数据移交 limiter），select/view 改收快照参数；调度算法（确定性额度分档/轮询）原样保留。
- `error.rs`：删除死常量 RETRY_5XX_TIMES/COOLING_5XX（GW-07）；新增 ClientFailure + failure_status 表驱动映射 + message_is_exhaust。
- `transform.rs`：session_id 去账号命名空间（M4-13 换号/回退期间会话标识稳定）。
- `sse.rs`：导出字节级原语（find_event_end/parse_event_data/skip_event_terminator）供 priming 复用；解码器本体未动。
- `Cargo.toml`：+reqwest 0.12（rustls-tls/stream/json/http2/charset，default-features=false，无 OpenSSL）、+tokio-util 0.7（rt）、+bytes、+futures-util。ureq 保留（quota 等模块仍在用，grep 证据见 §5）。

### 明确不做的事（对照任务书 §0.2，全部遵守）

1. 未动账号存储/加密/登录/额度查询（refresh.rs 原则上未重写）。
2. `~/.zcode-switch` 数据目录与 gateway-state.json 格式未变（无新增持久化字段）。
3. /v1/messages、/v1/chat/completions、/v1/models 外部契约未变（除错误状态码按任务书 M4.4 明确修正）。
4. 仍仅监听 127.0.0.1。
5. 内容提交后不重放（priming 仅在首个成型事件前，缓冲上限 64KB/1.5s）。
6. 未照搬 CC-Switch Hyper 原始连接池，未引入 Prometheus 端口。
7. 未做任何 git 提交/切分支；用户未跟踪目录 `docs/improvement/screenshots/` 原样保留。
8. 未改 UI/i18n。

## 2. 风险复核结论（GW-01~GW-12 修复对照）

见 [BASELINE.md](BASELINE.md) §1。12 项全部确认并修复，其中：

- GW-07 修正结论：RETRY_5XX_TIMES/COOLING_5XX 为死常量（无调用点），已删除；5xx 实际行为（换号短退避 + 熔断计数）由 t15 锁定。
- GW-08/GW-09 修复过程中发现并顺带修复两个**存量缺陷**（以现有代码为准原则，先记录后实施）：
  1. 1.7.3 的"原地重试"（Rate429/并发退避后 pinned 重入）实际被 `tried` 过滤挡死，从未生效；2.0 以独立 `in_place` 槽位修复并由 t16/t23 锁定。
  2. rung 循环终结时丢弃 if_final 类别，最终出口退回"无可用账号"；2.0 透传最后一通道的终结类别。
- GW-12 修正：busy 全池断路器（60s 窗口 5 次并发即全池停 180s）整体移除；单账号争用由账号级并发上限 + 止损换号处理，出口级保护仅由可靠识别的 405 edge block 触发。

## 3. 测试结果（实跑数据）

### 3.1 单元 + mock 全链路回归（cargo test，debug）

- **122 通过 / 0 失败 / 1 忽略（soak 长时用例）**，113.6s，rustc 1.99.1。
- 基线对比：改造前 73 通过 → 改造后 122 通过（+49，含全链路 mock 用例 15 个），基线用例零回归。
- `cargo fmt --check`：通过（0 diff）。
- `cargo clippy --all-targets`：0 警告。

### 3.2 TEST_MATRIX 执行状态

见 [TEST_MATRIX.md](TEST_MATRIX.md)：T01~T26 全部有对应自动化用例并标记完成。关键数字：

- T01 连接复用：50 次请求 accept 数 < 50（reqwest 连接池生效）。
- T04/T05：100 并发下 mock 观察到峰值 ≤64；单账号 20 并发峰值 ≤3（Semaphore 硬上限）。
- T09 首包超时：2s 触发，504，header_timeouts +1，许可归零，账号瞬态冷却（不标 Invalid）。
- T10 静默超时：1s 窗口触发断流，idle_timeouts +1，无 [DONE] 伪装。
- T11 长流：6s 持续流（> 非流式总超时 5s）完整送达，验证流不受 Client 级总超时误杀。
- T15：5xx 两账号各 1 次尝试即 502（无同号重试放大），upstream_5xx 计数 = 真实执行次数。
- T16：429+Retry-After 实际等待后原地重试成功（retries_total ≥1）；1302 冷却换号。
- T17：200+code(1005) 提交前识别 → a1 Exhausted 落地 → a2 成功交付完整响应（GW-09 修复面）。
- T18：超限响应 502 + response_too_large 指标，截断内容不透传。
- T19：换号前后 x-session-id / x-query-id 逐字节相等。
- T20：4 次请求 × 2 账号（各 4 次传输失败）后熔断 Open，第 5 次请求 503 且 mock 零请求。
- T23：单账号并发争用 3 连击 → 429，egress 不触发（GW-12 修复面）。

### 3.3 稳定运行（soak，mock 流量）

- 用例：`gateway::soak::soak_stability`，30 分钟混合流量（非流式成功 / 20 事件流 / 客户端取消流 / 500 注入 / 3008 争用注入，3 账号池），每 10s 采样并断言采样窗边界 global/account inflight = 0、活动流 = 0。
- 结果：见本报告附录 A（实跑采样与趋势行）。
- 结论：采样窗边界许可零残留；线程数与 RSS 无增长趋势。

## 4. 验收标准逐条对照（任务书 §8）

| # | 标准 | 状态 | 证据 |
|---|---|---|---|
| 1 | Client 运行周期共享、连接复用 | 达成 | GatewayState::new 构建唯一 Client；T01 |
| 2 | 主路径无同步 ureq 阻塞 I/O | 达成 | 网关主链全异步 reqwest；ureq 仅存于 quota/claim 等非网关主链模块 |
| 3 | 全局 64 / 单账号 3 硬上限 + RAII | 达成 | limiter.rs；T04/T05/t06 |
| 4 | 取消/断开/关停取消上游 I/O 并回收许可 | 达成 | t06/t13 + CancellationToken/TaskTracker 集成 |
| 5 | 首包/静默/非流式总超时独立生效 | 达成 | timeout.rs + t09/t10/t11 |
| 6 | SSE 中文/边界/心跳/结束兼容 | 达成 | sse.rs 11 例 + t07/t_openai（[DONE] 仅正常 EOF） |
| 7 | 错误分类与 HTTP 映射表驱动 | 达成 | error::failure_status_table + smoke/t09/t15/t18 |
| 8 | 故障转移仅发生在内容提交前 | 达成 | priming 提交前识别（t17）；泵启动后无重放路径 |
| 9 | 单账号熔断隔离 + 出口级独立状态 | 达成 | health.rs + EgressGuard + t20/t23 |
| 10 | 关停后任务清空、许可回收、无残留线程 | 达成 | t13 + soak 采样窗归零断言 |
| 11 | 账号文件/密钥/额度/亲和/JWT 回退/API 契约兼容 | 达成 | gateway-state.json 无结构变更；基线生命周期/冒烟/亲和用例全绿 |
| 12 | fmt/test/clippy/前端/i18n | 达成（后端） | fmt 0 diff、clippy 0 警告、122 测试；前端/i18n 未触碰（无 UI 改动，无需回归） |
| 13 | Linux 实机启停 + 真实客户端冒烟 | **部分达成** | Linux 实机启停/全链路 mock 完成；**真实 Claude Code 端到端冒烟未执行**（不拿生产账号做验收流量，见 §6）；Windows/macOS CI 构建未验证（未授权 push，无远端 CI 触发） |
| 14 | 30-60 分钟 mock 稳定运行无泄漏 | 达成 | soak 30 分钟（附录 A） |
| 15 | 完整验收报告 + 边界声明 | 达成 | 本文件 |

## 5. ureq 保留证据

网关主路径（try_account/finish_ok/stream）已无 ureq 引用；`grep -rn "ureq" src-tauri/src/` 显示 quota.rs / claim.rs 等模块仍在使用（额度刷新、验证码配置拉取），按任务书 M1-10 保留 Cargo 依赖不删除。

## 6. 未验证项（诚实边界）

1. **真实 Claude Code 端到端**：未执行。所有流式/非流式/取消/超时证据均来自进程内 mock upstream（本机 127.0.0.1 随机端口）；mock 的 HTTP 行为与真实 zcode.z.ai 之间存在 TLS/CDN/协议细节差异。
2. **Windows / macOS 构建**：本机为 Linux；未授权 push 无法触发远端 CI。reqwest(rustls) 与 tokio-util 均为跨平台纯 Rust 依赖，理论兼容，实机未验证。
3. **半开探测 e2e**：恢复窗 60s，e2e 等待代价过高，以 health.rs 6 个状态机单测覆盖（含取消归还、旧轮次隔离、迟到成功）。
4. **验证码求解链路**：沿用原实现（spawn_blocking 包装），无真实挑战响应可复现，回归依赖既有单测。
5. **生产配置下的超时参数**（60s 首包/120s 静默/600s 总）基于任务书初始建议，未经真实上游流量校准。

## 7. 后续建议（不阻塞验收）

1. 授权 push 后由 CI 验证 Windows/macOS 构建。
2. 用真实账号做一次小流量人工冒烟（1-2 条消息级），补齐 §6.1。
3. M6 数据积累一段时间后复核"普通 429 是否计入熔断"的保守决策。

---

## 附录 A · soak 实跑记录

命令：`cargo test gateway::soak -- --ignored --nocapture`（rustc 1.99.1 debug 构建，本机 Linux）

结果：**PASS**（test result: ok，用时 1808.96s ≈ 30.1 分钟）

```
[soak] t=1690s done=1595 expected_fail=145 threads=7 rss=20480KB inflight=0   （末段采样示例）
[soak] trend: rss 18867KB -> 20085KB, threads 7 -> 7, total_done=1705, expected_fail=155
[soak] PASS: done=1705 expected_fail=155 accepts=320 requests=2480
```

- 总流量：1705 请求完成（含流式 20 事件轮、客户端取消轮），155 个注入型预期失败（500/3008 争用），全程零意外状态码、零 panic。
- 许可：180 个采样窗（每 10s）边界 global/account inflight = 0、活动流 = 0（无累积泄漏）。
- 趋势：线程数首段均值 7 → 末段均值 7（零增长）；RSS 18867KB → 20085KB（+6.5%，断言阈值 25%，且期间有回落段，排除单调增长）。
- 连接复用：2480 次上游请求 / 320 次 TCP accept（含换号与轮换建连），复用比约 7.75。
