# ACCEPTANCE_REPORT 最终验收报告

记录时间：2026-11-29。分支 `feat/aggregate-gateway`（未提交，工作区交付）。
应用版本：`1.7.3`（package.json / Cargo.toml / tauri.conf.json 三处一致）。

## 1. 验收结论：全部通过

| 验收项 | 标准 | 结果 |
|---|---|---|
| 网关生命周期 | 连续启停稳定，无后台任务累积 | ✅ 10 次启停循环单测 + 实机多次重启 |
| 网关配置 | 失败可回滚 | ✅ 端口被占 → Err，旧服务/旧配置保持（单测 + 实机） |
| 账号池调度 | 排序确定，并发受控 | ✅ 1000 次随机顺序确定性 + 冷却过滤 + 全局 64 上限 |
| SSE | 中文及不同事件边界无损 | ✅ UTF-8 跨块/LF/CRLF/多行 data/[DONE] 单测 |
| 安全 | 不泄漏密钥和用户输入 | ✅ preview 移除 + sanitize + /health 最小化 + Host 白名单 |
| API 兼容 | 真实客户端流式/非流式 | ⚠️ 协议形态实机回环通过（见 4.3），真实 Claude Code 端到端未测 |
| 主界面 | 信息层级清晰，账号列表紧凑 | ✅ 实机截图（01/02/03） |
| 账号管理 | 搜索、筛选、排序正常 | ✅ 实机截图（04）+ 交互验证 |
| 设置页 | 分组明确，配置真实有效 | ✅ 实机截图（06），端口 8718 一致 |
| 网关监控 | 所有指标来源可靠 | ✅ 全部来自 status_view 真实字段（截图 05） |
| UI 适配 | 指定窗口尺寸验收通过 | ✅ 520×640（07）/ 1904×1010（01）实机 |
| 原有功能 | 回归测试 | ✅ 46 条基线用例全过 + 既有交互逻辑零改动（claim/切换/导入导出等） |
| Rust 测试 | 通过 | ✅ 73 passed / 0 failed |
| 前端构建 | 通过 | ✅ vite build + i18n 303 keys |
| Clippy | 无新增重要问题 | ✅ 0 error / 0 warning（基线 1 error + 42 warnings 清零） |
| 文档 | 必需交付文档完成 | ✅ 见 6 |

## 2. 完成事项与文件清单

### P0 网关稳定性与安全（阶段 B）

| 项 | 内容 | 文件 |
|---|---|---|
| P0-01 | GatewayRuntime 统一运行时（RUNTIME 唯一持有 + LIVE_STATE 可替换 RwLock + 服务线程完成信号 + 优雅关闭 3s 死限） | `src-tauri/src/gateway/mod.rs` |
| P0-02 | RefreshHandle 取消位 + join 回收 + 500ms 切片 sleep + 按需刷新同账号去重锁 | `gateway/refresh.rs` |
| P0-03 | 配置事务：先应用后落盘；同端口先停旧再绑（失败回滚旧配置）；异端口先绑新再切（失败旧服务不动） | `gateway/mod.rs` + `src-tauri/src/lib.rs` |
| P0-04 | leader 相对确定性额度分组（5% 带宽向下）；排序键全序；Cooling 不可选（cooldown 生效）；total_inflight | `gateway/pool.rs` |
| P0-05 | SseDecoder 字节级增量解析（事件边界后才 UTF-8/JSON 解码）+ OpenAI 泵改造 + 客户端断开停读 | `gateway/sse.rs`（新增）+ `gateway/mod.rs` |
| P0-06 | preview 字段移除；sanitize_error（Bearer/JWT/sk- 擦除 + 200 字符截断） | `gateway/mod.rs` |
| P0-07 | /health 最小化；Host 白名单；ct_eq 长度无关；32MB 显式 body 上限；全局并发 64 | `gateway/mod.rs` |
| P0-08 | /v1/models 双形态；OpenAI 错误按端点形态；openai_error type 分类；多通道回退（修复 never_loop 死代码） | `gateway/mod.rs` + `gateway/openai.rs` |

### P1 主界面与设置（阶段 C/D）

| 项 | 内容 | 文件 |
|---|---|---|
| P1-01 | --green→--mint 修复；状态语义色收敛（run/warn/err/off/dim） | `src/styles.css` |
| P1-02 | 工具栏四分组；网关 URL → 端口短标签+复制图标；关闭 ZCode 入"更多"菜单 | `src/main.js` |
| P1-03 | 概览条（总数/网关可用/冷却/耗尽异常/当前使用/网关状态；未知不计入可用） | `src/main.js` |
| P1-04 | 卡片两级信息（紧凑单行 + chevron 展开）；未知额度中性空条；展开态完整额度+网关统计 | `src/main.js` |
| P1-05 | pop-menu 更多操作（外点/Esc 关闭、危险项红、禁用灰） | `src/ui.js` + `src/main.js` |
| P1-06 | 搜索（名称/用户名/邮箱）+ 筛选（状态/套餐/即将过期）+ 排序（5 种）；组合过滤；状态跨刷新保留 | `src/main.js` |
| P1-07 | 套餐徽章去重（不截断有效套餐） | `src/main.js` |
| P1-08 | 状态色体系贯穿概览/卡片/网关面板/设置页 | `src/styles.css` |
| P1-09 | 网关监控面板：指标/最近请求（脱敏元数据）/客户端配置辅助（复制文本、密钥掩码、仅本机注记） | `src/main.js` |
| P1-10 | 展开集合/筛选/滚动/搜索焦点跨刷新保持；搜索防抖 + renderPreserveFocus | `src/main.js` |
| 设置重组 | 分组卡片（GENERAL/AUTH/GATEWAY/LIBRARY/PATH）；端口回退 8787→8718；密钥不回显+复制按钮；服务状态真实 gateway_running | `src/settings.js` + `src-tauri/src/store.rs` |

### P2（阶段 E）

- 限宽 920/800 居中（超宽窗口不再全宽拉伸）；≤560px 断点。
- 右键/选择按区域放行（.selectable）；弹出菜单焦点管理。
- clippy 1 error + 42 warnings → 0/0；`cargo fmt` 全仓统一（含既有 claim.rs 差异）。
- 新增 `--window-size=W,H` 启动参数（多尺寸验收工具）。
- 零新依赖（任务书 7/P2-04 达成）。

## 3. 行为变更（如实记录）

1. `gateway_set`：失败不再落盘配置（原"先保存后应用"）。
2. 冷却中的账号不再被调度选中（原 is_selectable 对 Cooling 放行 = 冷却无效，属缺陷修复）。
3. /health 不再返回账号数与端口（安全收敛）。
4. /v1/models 返回双形态（Anthropic + OpenAI 字段并存）。
5. 请求日志不再包含 prompt 预览。
6. 设置页端口显示回退 8787 → 8718。
7. 状态点/色语义统一（正常不再出现红色）。

## 4. 测试结果

### 4.1 Rust 单元测试：73 passed / 0 failed（基线 46 + 新增 27）
覆盖矩阵见 TEST_MATRIX.md（生命周期/回滚/池排序/冷却/SSE/安全/脱敏/协议形态）。

### 4.2 实机 HTTP 回环集成（运行中的真实网关 127.0.0.1:8718）

```text
/health 无鉴权          → {"ok":true}                      ✅
/v1/models 无密钥       → 403                              ✅
/v1/models 错误密钥     → 403                              ✅
/v1/models 正确密钥     → 200 双形态（object+type+created）  ✅
伪造 Host               → 403                              ✅
/v1/messages 合法请求   → 真实调度 → 上游业务码 1005 → HTTP 502 + 上游 body   ✅
```
第六项验证了完整链路：调度选号 → 上游调用 → 业务码精确解析（1005=额度耗尽）→
池状态落地 → 200-承载业务错误映射 502。该次为单次轻量请求（max_tokens=8），
非压测；涉及账号进入 Exhausted 为真实额度状态的正确反应。

### 4.3 未实测（如实标记）

- 真实 Claude Code 客户端端到端流式/非流式（无测试客户端环境；协议形态已由
  回环 + 单测覆盖）。
- 多账号并发调度/429 换号/冷却恢复的实机联调（无测试账号；任务书严禁生产账号
  压测。调度逻辑由确定性排序 + 状态机单测覆盖）。
- Windows / macOS 平台（本机无环境）。

### 4.4 桌面 UI 验收（实机截图，docs/improvement/screenshots/）

| 文件 | 内容 |
|---|---|
| 01-main.png | 主界面整体（概览/工具栏分组/卡片紧凑态） |
| 02-collapsed-list.png | 账号列表折叠态（裁剪） |
| 03-expanded.png | 账号详情展开态（额度条+网关统计） |
| 04-search-filter.png | 搜索 "nidls" 过滤结果 |
| 05-gateway-panel.png | 网关监控面板展开（指标/客户端配置） |
| 06-settings.png | 设置页（分组卡片/服务状态/端口一致） |
| 07-narrow.png | 520×640 最小窗口 |
| 08-english.png / 08-english-main.png | 英文界面（设置/主窗） |
| 09-acct-menu.png | 账号更多操作菜单（含删除红项） |

全部来自真实运行的 release 构建（`npm run tauri build -- --no-bundle`），
经 XTEST 真实交互驱动（点击/键入），无静态原型。

## 5. 已知问题（残余）

1. 真实客户端端到端与多账号联调未执行（见 4.3），交付后建议用户接入一个
   Claude Code 会话做流式冒烟。
2. 窄窗（≤560px）下概览条网关项文本截断为省略号（可读性可再优化）。
3. `ct_eq` 为软件常数时间实现（本地回环威胁模型下足够）。
4. Windows/macOS 未验证。

## 6. 交付文档

```text
docs/improvement/
├── BASELINE.md              审计基线（阶段 A 实测）
├── IMPLEMENTATION_PLAN.md   实施方案（阶段 A）
├── TEST_MATRIX.md           测试矩阵（单测/构建/集成/截图/跨平台）
├── SECURITY_REVIEW.md       安全审查（P0-07 十二项逐条）
├── UI_SPECIFICATION.md      界面规格（P1/P2 实施记录）
├── ACCEPTANCE_REPORT.md     本文件
└── screenshots/             实机截图 ×9
```

## 7. 需要用户执行的操作

1. 无必需操作。当前运行的网关/托盘即新构建（`src-tauri/target/release/zcode-switch`）。
2. 可选：把语言切回中文（验收时已在实机切回，若显示英文点设置页"中文"）。
3. 可选：接入真实客户端做一次流式冒烟（见 5.1）。
4. 可选：确认后自行 commit/push（按任务书 9.4，本次未做任何 git 写操作）。
