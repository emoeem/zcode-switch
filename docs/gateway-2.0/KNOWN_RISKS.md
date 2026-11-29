# Gateway 2.0 · 已知风险与设计决策记录

## 1. 由 GW-01~GW-12 推出的改造期风险

| 风险 | 说明 | 处置 |
|---|---|---|
| R-迁移回归 | ureq→reqwest 换栈，Header 形态/代理行为/重定向语义可能变化 | Header 名称与值逐项保留（build_headers 不动）；redirect 设 limited(4)；不调 no_proxy()（reqwest 默认读环境代理，与 ureq 行为对齐）；迁移后 T01/T02/T19 全跑 |
| R-并发竞态 | RAII 化期间 select/acquire/release 语义变动 | 每步保持 cargo test 全绿；并发上限用例（T04/T05/T06）在 M2 内补齐后再动 M3 |
| R-流式语义 | 异步泵替换阻塞泵，背压/取消路径重写 | SseDecoder 原样保留（字节级）；mpsc 保持有界；T07/T08/T11/T12 全跑 |
| R-状态兼容 | gateway-state.json 新增字段 | 全部 serde default；不删旧字段；启动时兼容读取旧文件 |
| R-busy 断路器移除 | 原 busy_until 全池暂停被移除后，并发风暴路径变化 | 单账号并发仍受 Semaphore(3) + ConcurrencyGiveup 限制；edge block 仍是出口级熔断兜底；T23 锁定行为 |
| R-2xx 校验误伤 | 200 业务 envelope 校验可能把正常响应判错 | classify 精确解析 code 字段 + 定量短语白名单（既有纪律）；Anthropic 成功响应无 msg/message 字段不会误判；T17 用真实形态用例覆盖 |
| R-首包 priming | 流式 priming 缓冲不当引入新卡点 | priming 上限：64KB 字节 / 10s 等待，超限按原样放行不阻塞 |

## 1.5 实施中新发现的存量缺陷（先记录后修复，均有回归测试锁定）

1. **原地重试从未生效**：1.7.3 的 Rate429/并发退避重试用 `pinned = Some(acc_id)` 重入调度，但该账号已在 `tried` 集合内，`pinned.take().filter(!tried.contains)` 直接丢弃、`select` 亦跳过 tried，导致"原地重试"实际立即换号或失败。修复：独立 `in_place` 槽位绕过 tried/select 直达同号（t16/t23 锁定真实执行次数）。
2. **rung 终结类别丢失**：多通道回退循环里 `handle_verdict` 产生的 NextAccount{if_final} 在 break 时被丢弃，全部通道耗尽后最终出口退回默认"无可用账号"（503），上游 5xx/超时等真实原因不可见。修复：最后一通道的终结类别透传（t15/t20 锁定最终状态码）。
3. **429 Retry-After 从未被读取**：生产调用 `error::classify(status, body, &[])` 传空头列表，Retry-After 与验证码挑战响应头永远拿不到。2.0 传入真实响应头修复（t16 验证实际等待）。

## 2. 明确保留的现状行为（不"顺手优化"）

1. 验证码 headed Chromium 求解器子进程链路（captcha.rs 不动）。
2. 额度刷新循环线程模型（refresh.rs 原则上不重写）。
3. ureq 依赖保留：网关主路径迁出后，项目其它模块（如 quota）若仍在用 ureq，不删 Cargo 依赖（M1 结束时以 grep 证据记录）。
4. 模型名映射/AVAILABLE_MODELS/models 双形态负载（对外契约不变）。
5. 每成功请求派生独立线程做按需刷新（后续并入 tracker 观察，不阻塞热路径）。

## 3. 平台与 CI

- Linux 本机实机验收（本工作区）；Windows/macOS 依赖 CI：改造后必须跑 GitHub Actions 构建，若有平台性失败如实记录，不在本机伪造通过。
- reqwest 选型：0.12 稳定线（rustls-tls + stream + json + charset + http2），未追 0.13 新版，避免 toolchain/Tauri 兼容风险；tokio-util 启用 rt feature（CancellationToken/TaskTracker）。

## 4. 未决项（诚实记录）

1. 真实 Claude Code 端到端流量验证在 M6 前不会执行（不拿生产账号压测）；验收报告将明确标注 mock 与真机的边界。
2. 是否把"普通 429（非 Retry-After 类）"计入账号熔断：按任务书保守取"不计入"，仅记指标；M6 数据如有异常再议。
3. Windows CI 上 rustls + reqwest 的交叉编译结果未知，以 CI 实跑为准。
