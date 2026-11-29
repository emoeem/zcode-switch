# IMPLEMENTATION_PLAN 实施方案（阶段 A 交付）

对应 BASELINE.md 的问题清单，按依赖顺序实施。原则：最小风险、不引入新依赖、
不改变凭据与数据格式、不改动上游协议字段。

## 阶段 B：P0 网关稳定性

### P0-01 GatewayRuntime 生命周期（mod.rs）

- 新增统一运行时结构 `GatewayRuntime`：`cfg`（回滚用）+ `state: Arc<GatewayState>`
  + `port` + `shutdown: oneshot::Sender` + `serve: Option<JoinHandle>` +
  `refresh: refresh::RefreshHandle`。
- 静态：`RUNTIME: OnceLock<Mutex<Option<GatewayRuntime>>>`（唯一持有者），
  `LIVE_STATE: RwLock<Option<Arc<GatewayState>>>`（可替换）。
- `start()`：先建新 state；绑定监听（同端口场景先优雅停旧再绑，异端口场景先绑新
  再停旧，保证"先验证新监听器，再切换"）；成功后原子替换 RUNTIME/LIVE_STATE；
  失败时旧服务保持不动（同端口回滚：用 runtime 里的旧 cfg 重绑）。
- `stop()`：发 shutdown → 等待 serve 线程完成信号（带 5s 超时，超时则脱离线程）→
  取消刷新循环并回收 → 清空 LIVE_STATE/RUNTIME。优雅关闭带 3s 死限：
  shutdown 后服务停收新连接，存量流 3s 内未自然结束则强制切断（避免旧实例
  长期占用端口与旧状态文件）。
- `running_port()`/`status_view()` 从 RUNTIME/LIVE_STATE 读取。

### P0-02 刷新任务生命周期（refresh.rs）

- `spawn_loop` 返回 `RefreshHandle`（`Arc<AtomicBool>` 取消位 + `JoinHandle`），
  周期 sleep 改为 500ms 切片检查取消位；stop 时 join（2s 超时兜底）。
- 按需刷新（mark_success）加账号级去重锁：同账号同时只允许一个刷新线程。
- `refresh_all` 去掉最后一个账号后的多余 sleep。

### P0-03 配置事务化（mod.rs start + lib.rs gateway_set）

- `gateway_set` 改为：校验 → 组 cfg → `apply_config` → 成功才 `save_settings`。
  失败时配置不落盘，旧服务保持。
- 启动失败回滚：同端口重绑失败时尝试用旧 cfg 恢复服务，错误信息合并返回。

### P0-04 账号池确定性排序（pool.rs）

- 快照排序：收集 (id, inflight, remaining, position) 快照，按 remaining 降序做
  leader 相对分组（新组条件 `rem > leader * 1.05`），得到确定性额度档；
  排序键 `(inflight 升序, 档 leader remaining 降序, 轮询偏移)`，全序、可传递。
- `is_selectable` 收紧为仅 `Active`（到期冷却经 `effective_status` 已归 Active），
  使 cooldown 真正对调度生效。
- 新增 `total_inflight()` 供全局并发保护。
- 测试覆盖：等额、5% 边界、跨档、A/B/C 递增、零额度、未知额度、冷却、满载、
  1000 次随机顺序结果一致性。

### P0-05 SSE/UTF-8（新增 gateway/sse.rs + mod.rs 泵改造）

- `SseDecoder`：字节级增量缓冲，仅在事件边界（空行）后做 UTF-8 解码与 JSON 解析；
  兼容 LF/CRLF、`data:`/`data: `/`data:x`、多行 data（`\n` 连接）、一行多事件、
  一事件跨多块、`[DONE]`、注释行；`finish()` 冲刷无终止空行的尾事件。
- OpenAI 泵线程改用 SseDecoder；客户端断开（tx 关闭）即停读上游并释放槽位。

### P0-06 日志脱敏（mod.rs）

- 删除 `preview` 字段与 `preview_of()`；reqlog 只留元数据（req_id/时间/端点/
  模型/账号/耗时/事件/尝试数/状态）。
- 新增 `sanitize_error()`：失败原因入库前截断 200 字符并擦除 `Bearer …`、
  `eyJ…`（JWT 形态）、`sk-…` 片段。

### P0-07 接口安全（mod.rs）

- `/health` 无鉴权仅返回 `{"ok":true}`（不暴露池规模/端口）。
- Host 校验：`/v1/*` 仅接受 `127.0.0.1:port`、`localhost:port`、`[::1]:port`，
  防 DNS rebinding；不设 CORS 头（浏览器跨源不可读响应）。
- 显式 body 上限 32MB（`DefaultBodyLimit`）；全局并发上限 64（超限 429）。
- `ct_eq` 改为长度无关累计异或（不因长度差异提前返回）。
- 监听地址保持 `127.0.0.1`（代码断言 + 测试覆盖）。

### P0-08 协议兼容（mod.rs / openai.rs）

- `/v1/models` 双形态：每项同时带 Anthropic（`type/display_name`）与 OpenAI
  （`object:"model"/created/owned_by`）字段；顶层带 `object:"list"` +
  `has_more/first_id/last_id`。
- OpenAI 端点最终失败按 OpenAI 错误形态返回；`openai_error` 按 status 选
  `invalid_request_error`（4xx）/ `rate_limit_error`（429）/ `server_error`。
- 修复 never_loop：rung 循环在 `NextAccount` 类结局时继续尝试下一通道
  （JWT 失败 → API Key 回退），全部通道耗尽才换号。

## 阶段 C：P1 主界面（main.js / styles.css / locales）

1. 设计系统：`--green` → `--mint` 修复；状态色收敛（正常绿/警告橙/错误红/禁用灰/未知中性）。
2. 工具栏重组：账号管理（保存当前登录/添加账号）+ 自动化（自动领取/刷新资格/备份）
   + 网关控制（状态/复制地址/进入管理）+ ZCode 进程（启动/关闭）；次要操作收纳。
3. 统计概览条：总数/可用/冷却/耗尽/当前使用/网关状态（口径来自 `get_state` +
   `gateway_status`，未知额度不计入可用）。
4. 账号卡片两级展示：默认紧凑（名称/套餐/使用状态/有效期/主额度/网关状态/切换/更多），
   展开完整额度与网关统计；展开状态跨刷新保留；未知额度显示中性空条
   （修复 `quotaBarHtml` 未知=100% 问题）。
5. 更多操作菜单：查看额度/改名/更新/导出/删除（二次确认保留），Esc/外点关闭。
6. 搜索 + 筛选（状态/套餐/即将过期）+ 排序（最近使用/剩余额度/有效期/网关健康/名称），
   组合过滤、刷新后保留。
7. 套餐徽章去重 + 颜色统一；详情区完整展示全部套餐。
8. 网关信息区：服务状态/端口/池规模/可调度数/冷却数/耗尽数/在途/成功失败计数
   （数据来自 status_view 真实字段）。
9. 刷新局部化：保留展开/筛选/滚动/焦点，避免整页替换（沿用现有 scroll 捕获并扩展）。

## 阶段 D：设置页重组 + 网关监控（settings.js / main.js）

- 设置页分组卡片：常规 / 登录与代理 / 聚合网关（服务、密钥、验证码与高级）/
  数据管理 / 系统与诊断。
- 端口默认回退 `8787` → 与后端一致的 `8718`。
- 网关管理区并入主窗口：请求记录（脱敏字段）、账号池监控、客户端配置辅助
  （Base URL/API Key 掩码/模型名，复制文本）。

## 阶段 E：P2 体验与工程

- 窄窗口（520×640）适配断点；操作菜单防裁切。
- 右键/选择按区域放行（允许复制账号名/错误/地址/密钥，敏感字段仍保护）。
- clippy warnings 清理；`cargo fmt` 统一（含既有 claim.rs 差异）。
- 依赖核查：不新增依赖（本方案零新依赖）。

## 阶段 F：验收

- 全量：`npm run build` / `check:i18n` / `cargo fmt --check` / `cargo test --lib`
  / `cargo clippy --lib`（0 error，warnings 清零或仅剩不可修复项并说明）。
- 实际桌面 UI 验收（截图）+ 网关集成测试（真实客户端流式/非流式）。
- 交付文档：TEST_MATRIX / SECURITY_REVIEW / UI_SPECIFICATION /
  ACCEPTANCE_REPORT。
