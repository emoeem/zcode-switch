# Gateway 2.0 · M0 基线审计

> 审计日期：2026-11-29 · 分支 `main` · HEAD `06b2d65` · 工作区改动：仅未跟踪 `docs/improvement/screenshots/`（保留不动）
> 工具链：rustc 1.99.1 / cargo 1.99.1 · 平台 Linux (cachyos, kernel 7.3.6)

## 0. 仓库现状

- `git status --short`：`?? docs/improvement/screenshots/`（未跟踪目录，未覆盖）。
- 依赖：`ureq 2`（同步）、`axum 0.8`、`tokio 1`（rt-multi-thread/net/macros/time/sync）、`tokio-stream 0.1`。无 `reqwest`、无 `tokio-util`。
- 无 `src-tauri/tests/` 集成测试目录；测试全部为模块内 `#[cfg(test)]`。
- 网关模块行数（改造前）：mod.rs 1982 / transform.rs 697 / openai.rs 651 / pool.rs 527 / error.rs 299 / refresh.rs 256 / affinity.rs 245 / captcha.rs 199 / sse.rs 207。

## 1. GW-01 ~ GW-12 逐项复核结论（对照实机代码）

| 编号 | 结论 | 证据（文件:行，HEAD 06b2d65 实码） |
|---|---|---|
| GW-01 | 确认。每次账号尝试新建 ureq Agent，连接复用被限制在单次尝试内 | `mod.rs:905-911` `upstream_agent()`；`mod.rs:985` 在 `try_account_blocking` 内每轮调用 |
| GW-02 | 确认。上游 I/O 全部在 `spawn_blocking` 同步 ureq | `mod.rs:945-961` `try_account`；`mod.rs:963` 起阻塞实现 |
| GW-03 | 确认。`stream_response` 用独立 `std::thread` 泵读；`spawn().ok()` 吞掉线程创建失败，失败即槽位永久泄漏（槽位仅在泵线程内释放） | `mod.rs:1411-1464`；`mod.rs:1461` 泵线程内 `release_slot`；`mod.rs:1464` `.ok()` |
| GW-04 | 确认。`total_inflight()` 检查与 `acquire_slot()` 非原子，两把独立锁之间存在 TOCTOU | `mod.rs:601-604` 检查；`mod.rs:697` 占槽；`pool.rs:173-200` 两套计数 |
| GW-05 | 确认。手动 `release_slot` 共 6 处；Future 在 `try_account(...).await` / `sleep` 处被取消（客户端断开）时，`mod.rs:697` 已占槽位无任何路径释放 | 释放点：`mod.rs:738,742,765,777,783,1461`；占用点 `mod.rs:697` |
| GW-06 | 确认。超时三件套 connect 30s / read 600s / total 3600s 均挂在 Agent 上，无首包/静默/非流式总超时分层 | `mod.rs:905-911` |
| GW-07 | 确认。`RETRY_5XX_TIMES`（error.rs:55）与 `COOLING_5XX`（error.rs:57）无任何调用点（死常量）；5xx 实际行为 = `NextAccount{wait 5s}`，fail_count+1、无冷却、无同号重试 | `error.rs:55,57`；`mod.rs:1312-1320`；全库 grep 无其它调用 |
| GW-08 | 确认。`handle_endpoint` 最终失败出口一律 `rate_limited`（429），覆盖：busy/edge 暂停、无可用账号、账号加载失败、无可用通道、重试预算耗尽 | `mod.rs:789-792` |
| GW-09 | 确认。2xx 响应不经过 `error::classify`（ureq 2xx 走 `SendResult::Ok` 直接 `finish_ok`）；HTTP 200 承载 `{"code":1113}` 等业务错误时账号状态不变、不换号，仅在 `full_response` 出口把状态码改写为 502 交给客户端 | `mod.rs:1003-1021` Ok 分支直返；`mod.rs:1192-1216` `finish_ok`；`mod.rs:1364-1372` 仅改写状态码 |
| GW-10 | 确认。`read_bounded` 用 `.take(cap)` + `read_to_end(..).ok()`：截断数据当完整响应继续解析；读取错误被吞、部分 body 也当成功 | `mod.rs:1184-1189` |
| GW-11 | 确认（部分缓解）。已有 graceful shutdown + 3s 死限强切；但泵线程是裸 `std::thread`，不在任何 tracker 内：死限切连接后，泵线程需等下一次 `blocking_send` 失败才退出，期间持槽位；无统一 CancellationToken / TaskTracker | `mod.rs:265-273`；`mod.rs:1411-1464` |
| GW-12 | 确认。`note_busy` 统计的是 `ConcurrencyWait` 结果次数（含单账号争用），60s 窗口内 ≥5 次即全池暂停 180s，单账号争用可误伤全池 | `mod.rs:128-143`；触发点 `mod.rs:754`（每次并发判定 +1，无论账号）；放行检查 `mod.rs:606-621` |

## 2. 现有请求调用链（冻结，详见 REQUEST_FLOW.md）

客户端 → `build_router` → `handle_endpoint`（鉴权/Host/全局在飞检查/busy+edge 暂停检查）→ OpenAI 入口翻译 + `normalize_body` → affinity 提取 → 调度循环（≤5 账号尝试）：`pool.select`（亲和钉号 → 过滤 → 确定性额度分档排序）→ `acquire_slot`（手动槽位）→ `try_account`（spawn_blocking + ureq，每次新建 Agent；JWT→API Key 多 rung；Captcha 求解重试 ≤3）→ verdict 状态落地与调度决策 → 成功出口：流式（std::thread 泵 + mpsc）或非流式（full_response）→ 失败出口：一律 429。

## 3. 错误分类现状（error.rs Verdict 实际行为）

| Verdict | 状态落地 | 调度动作 | 客户端最终状态码 |
|---|---|---|---|
| Ok | 无（实际不可达，2xx 不过 classify） | (无) | 原样 |
| Exhausted | `Exhausted` + model_cooldown 30min | 换号 | 全池耗尽 → 429（GW-08） |
| RateLimited(1302/1303) | Cooling 60s | 换号 | 429 |
| Concurrency(3008/3009/3010) | fail_count+1 | 同号退避 ≤2 次后换号；并计入 busy 断路器（GW-12） | 429 |
| Rate429 | 无冷却 | 同号等待 Retry-After ≤120s，≤5 次 | 429 |
| Risk(3012/405 非边缘) | risk_strikes++ → ≥4 次 Disabled，否则指数冷却 | 换号 | 429 |
| EdgeBlock | 账号不惩罚 | edge_until=+180s 全进程暂停 | 429 |
| Captcha | 冷却 300s（求解失败/兜底） | Plan 通道先求解重试 ≤3 | 429 |
| Auth(401/403) | `Invalid`（不洗回） | 换号 | 429 |
| ServerErr | fail_count+1（无冷却） | 换号（wait 5s） | 429 |
| ConnectFail | 60s 冷却（Transport 分支） | 换号 | 429 |
| ClientError | fail_count+1 | 原样回传 | 原样 |

## 4. 体积与限制现状

- 请求体上限：32MB（`REQUEST_BODY_LIMIT`，axum DefaultBodyLimit）。
- 上游响应读上限：错误体 4MB、成功体 64MB（`MAX_STREAM_BODY`），但 `read_bounded` 截断即成功（GW-10）；SSE 流式转发无累计 buffer（mpsc 16 背压）。
- 压缩：ureq 不自动解压；reqwest 迁移需保持不开启解压 feature 或显式声明行为。
- 日志：`log_req` 仅元数据（req_id/endpoint/model/account/事件/耗时），`sanitize_error` 擦 Bearer/JWT/sk-，200 字符截断。

## 5. M0 验收核对

- [x] 分支/HEAD/工作区状态已记录（本文件 §0）。
- [x] GW-01~GW-12 逐项有结论（本文件 §1）。
- [x] 调用链成图（REQUEST_FLOW.md）。
- [x] error.rs 常量与调用点核对（§3，死常量确认）。
- [x] 请求/响应体限制、压缩、JSON 解析失败行为核对（§4）。
- [x] mock upstream：交付于 `src-tauri/src/gateway/mock_upstream.rs`（M0 阶段先立测试设施，供 M1 起全链路回归使用）。
- [x] 基线回归测试：`cargo test` 73 通过 / 0 失败（7.99s，rustc 1.99.1），含生命周期启停 10 轮、HTTP 冒烟、SSE 解码 11 例、调度确定性 1000 次顺序无关性、脱敏 3 例。
- [x] M0 期间未进行请求路径重构。
