# BASELINE 审计基线（阶段 A）

记录时间：2026-11-29。分支 `feat/aggregate-gateway`，基线提交 `8ac7a583`。
本文件只记录实测结果，不预填任何"已完成"状态。

## 1. 仓库状态

- 分支：`feat/aggregate-gateway`，HEAD `8ac7a583d230cef32a06b9b8a33790ed6069c222`
- 与 main 关系：领先 3 个提交、落后 0 个（`8ac7a58` / `83e8a9d` / `83e21a1`），与任务书描述一致
- 工作区未提交修改：`package.json`、`package-lock.json`、`src-tauri/Cargo.toml`、`src-tauri/Cargo.lock`、`src-tauri/tauri.conf.json`
  差异内容仅一处：版本号 `1.7.0-beta.1` → `1.7.3`（三处配置已一致）。
  结论：版本一致性（任务书 2.3）已由工作区修改解决，运行中的 1.7.3 构建即本源码版本；这些修改保留不回退。

## 2. 基线测试结果（修改前实测）

| 命令 | 结果 |
|---|---|
| `npm run build` | ✅ 通过（vite build 220ms） |
| `npm run check:i18n` | ✅ 通过（zh/en 各 237 keys） |
| `cargo fmt -- --check` | ❌ 既有格式化差异（`claim.rs` 等文件，与网关无关，非本次引入；阶段 F 前统一 `cargo fmt` 修复） |
| `cargo test --lib` | ✅ 46 passed / 0 failed（7.81s） |
| `cargo clippy --lib` | ❌ 1 error + 42 warnings |

### clippy error（既有，也是真实缺陷）

```text
error: this loop never actually loops
  --> src-tauri/src/gateway/mod.rs:716:5
```

`try_account_blocking()` 外层 `for rung in &rungs` 每条路径都在首轮 return，
通道 2（API Key 回退）永远不会被尝试：通道 1（Plan JWT）失败即换号。
这是任务书 P0-08"多通道回退"语义缺陷 + clippy 阻断项，纳入 P0 修复。

### clippy warnings（42 条，既有）

主要类别：`needless_borrows_for_generic_args`（lib.rs 1253/1284/1382 等）、
`needless_borrow`（lib.rs:1586）、`transform.rs:314` 等。阶段 E 统一清理。

## 3. 已确认问题清单（修改前实测确认）

### 网关稳定性（P0）

| # | 问题 | 位置 | 实测证据 |
|---|---|---|---|
| P0-01 | `LIVE_STATE` 是 `OnceLock`，重启网关后状态指向旧实例；`HANDLE`/`LIVE_STATE` 双静态无统一运行时 | `gateway/mod.rs:147-148` | 代码审读：`LIVE_STATE.set` 只成功一次 |
| P0-02 | `refresh::spawn_loop()` 无限循环无取消、无线程回收；重配网关会累积刷新线程 | `gateway/refresh.rs:73-81`；`mod.rs start()` 每次调用 `refresh::spawn_loop` | 代码审读 |
| P0-02b | `mark_success` 每次成功 spawn 一个按需刷新线程，无并发去重（同账号可多线程并发刷） | `gateway/mod.rs:589-592` | 代码审读 |
| P0-03 | `gateway_set` 先 `save_settings` 再 `apply_config`；绑定失败时配置已落盘、服务没起来 | `lib.rs:1462-1464` | 代码审读 |
| P0-03b | `stop()` 只发 shutdown 不等待；旧实例流式泵线程可能长期持有旧状态与状态文件 | `gateway/mod.rs:210-221` | 代码审读 |
| P0-04 | 选号比较器 5% 容差两两比较不满足传递性（A~B、B~C 但 A 不容差于 C）；排序结果依赖输入顺序 | `gateway/pool.rs:221-241` | 代码审读 |
| P0-04b | `is_selectable` 对 `Cooling` 返回 true，`cooldown()` 写入的冷却期对调度器无效，冷却账号立刻可被再选 | `gateway/pool.rs:81-86` | 代码审读：`matches!(effective, Active \| Cooling)` |
| P0-05 | OpenAI 流转换按网络块 `String::from_utf8_lossy` 解码，多字节 UTF-8 跨块即乱码；`strip_prefix("data: ")` 不兼容 `data:x`；CRLF 场景 `find("\n\n")` 失配 | `gateway/mod.rs:1084-1115` | 代码审读 |
| P0-06 | 请求日志 `preview` 字段存用户 prompt 前 60 字符 | `gateway/mod.rs:420`、`preview_of`（535-539） | 代码审读 |
| P0-07 | `/health` 无鉴权且返回账号池规模；`ct_eq` 长度不等提前返回；无 Host 校验（DNS rebinding 面）；body 上限依赖 axum 默认 2MB 未显式声明；无全局并发上限 | `gateway/mod.rs:258-261, 313-323` | 代码审读 |
| P0-08 | `/v1/models` 单一 Anthropic 形态，OpenAI 客户端取不到 `object:"model"`；OpenAI 端点最终失败回 Anthropic 错误形态；`openai_error` type 恒为 `server_error`；never_loop（回退通道死代码） | `gateway/mod.rs:263-275, 523, 358-364, 716` | 代码审读 |

### 前端（P1/P2，审读确认）

| # | 问题 | 位置 |
|---|---|---|
| P1-01 | `.row-gw-line .status-dot.run` 引用未定义变量 `--green`（根变量为 `--mint`），运行态圆点回退为透明 | `styles.css:1063` |
| P1-04 | `quotaBarHtml()` 额度未知时 `remaining ?? 100`，未知显示为满额绿条 | `main.js:560-567` |
| P1-06/P1-07 | 无搜索/筛选/排序；`tierBadgeFor()` 截前 2 个套餐可能重复展示 | `main.js:636-644` |
| P1-09 | 网关仅工具栏 pill，无池/请求统计面板（`status_view` 已有数据未暴露 UI） | `main.js` |
| 5.3 | 设置页端口默认回退 `8787`，后端默认 `8718` | `settings.js:233` vs `store.rs:231` |
| P2-02 | 全局禁用右键/选择（`ui.js:5`），无法复制账号名/错误信息 | `ui.js` |

## 4. 修改范围（预计）

- `src-tauri/src/gateway/{mod,pool,refresh,openai}.rs` + 新增 `gateway/sse.rs`
- `src-tauri/src/lib.rs`（gateway_set 事务化）
- `src/{main.js,settings.js,ui.js,styles.css,locales/zh.js,locales/en.js}`
- `docs/improvement/*`
- 测试：Rust 单元测试新增（生命周期/池排序/SSE/安全/脱敏）

## 5. 风险清单

1. 生命周期重构触及请求主路径，回归风险最高：用启停循环单测 + 全量 cargo test 兜底。
2. `is_selectable` 收紧（Cooling 不可选）改变调度行为：这是任务书"冷却/耗尽/禁用是过滤条件"的原始语义，注释与代码不一致时以注释为准；换号失败场景由 MAX_ACCOUNT_ATTEMPTS 兜底。
3. 统一 `cargo fmt` 会触碰网关外文件（claim.rs 等）：纯格式化、无语义差异。
4. 配置事务化后 `gateway_set` 语义变化：失败不再落盘。前端 toast 依赖返回值，接口形状不变。
