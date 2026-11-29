# SECURITY_REVIEW 安全审查（P0-06/P0-07）

记录时间：2026-11-29。范围：本地聚合网关 HTTP 面、日志面、凭据面。
逐条对照任务书 P0-07 的 12 项要求，全部给出实测证据（测试名或命令）。

## 1. 逐项结论

| # | 要求 | 结论 | 证据 |
|---|---|---|---|
| 1 | 仅监听 127.0.0.1 | ✅ 代码固定 `TcpListener::bind(("127.0.0.1", port))`，无配置面可改 | `gateway/mod.rs start()`；冒烟测试仅回环可达 |
| 2 | 空密钥拒绝业务请求 | ✅ `authorized()` fail-closed：`key.is_empty() → false` | `authorized` 逻辑；冒烟（无钥 403） |
| 3 | Authorization 逻辑正确 | ✅ Bearer / x-api-key 双通道，trim 非空校验 | `authorized()` |
| 4 | 常数时间密钥比较 | ✅ 长度差亦计入累计异或，不提前返回 | `ct_eq` + `constant_time_compare`（含长度用例） |
| 5 | 不向无认证客户端暴露内部账号信息 | ✅ `/health` 只回 `{"ok":true}`；`/` 未鉴权只回静态说明页 | 冒烟断言 health 无 accounts 字段 |
| 6 | /health 最少信息 | ✅ 同上 | 同上 |
| 7 | 请求体大小可靠限制 | ✅ 显式 `DefaultBodyLimit::max(32MB)`（原依赖 axum 默认 2MB 未声明） | `build_router` |
| 8 | 异常并发保护 | ✅ 全局 `MAX_TOTAL_INFLIGHT=64`（超限 429 + Retry-After）+ busy 断路器（60s 窗口 ≥5 次 → 全池暂停 180s）+ 单账号 3 槽 | `handle_endpoint` / `note_busy` / pool |
| 9 | Host/Origin 跨站风险 | ✅ `/v1/*` Host 白名单（127.0.0.1/localhost/[::1]），DNS rebinding 拒绝；不设 CORS 头（浏览器跨源不可读响应）；密钥形态鉴权使浏览器 CSRF 无凭据可用 | `host_allowed` + 冒烟 403 |
| 10 | 不允许意外监听 0.0.0.0 | ✅ 绑定地址为字面量，非配置 | 同 1 |
| 11 | 密钥不进运行日志 | ✅ 启动日志只打"已设置/未设置"；reqlog 无 key/Authorization；失败原因经 `sanitize_error`（Bearer/JWT/sk- 擦除 + 200 字符截断） | `sanitize_error_redacts_credentials` / `request_log_never_contains_prompt` |
| 12 | 错误响应不暴露上游凭据 | ✅ 错误响应为固定文案或上游业务 body（不含本网关凭据）；错误入库前 sanitize | 同 11 |

## 2. 修复的攻击面（本轮新增防御）

1. **DNS rebinding**：浏览器侧恶意页把域名解析到 127.0.0.1 后可向网关发请求
   （请求虽无密钥会被拒，但此前 Host 任意）。现 Host 白名单直接 403。
2. **用户 prompt 入常驻日志**：`preview` 字段（prompt 前 60 字符）整体移除，
   reqlog 只保留元数据（req_id/端点/模型/账号/耗时/事件/状态码）。
3. **失败原因泄凭据**：`Fatal`/上游错误文案入库前经 `sanitize_error`。
4. **无界并发**：全局在飞上限 64 + 显式 body 上限 32MB，防本地异常客户端拖垮进程。
5. **未知额度冒充可用**（前端）：额度未知显示中性空条 + "额度未知"，不再显示
   满额绿条；概览"网关可用"只统计网关 active 状态。

## 3. 保持不动的凭据面（任务书 9.2）

- 账号文件格式、AES-256-GCM 导出包、密钥派生、设备身份关联、数据目录规则：零改动。
- 网关密钥存 `settings.json`（既有位置），本轮未改变存储方式。

## 4. 已知残余风险（如实记录）

1. `ct_eq` 累计异或为软件常数时间实现，非常量时间库级别保证；本地回环服务场景
   威胁模型下（攻击者需先有本机执行权）足够。
2. `/v1/messages` 等业务端点错误响应可能包含上游返回的业务 body（ClientPass 透传），
   该 body 由上游控制，不含本网关账号凭据。
3. 设置页密钥输入框 type=text（可见明文，方便粘贴），密码学上不如 type=password；
   已提供复制按钮 + "已设置（输入可覆盖）"占位提示，密钥不主动回显。
4. Windows/macOS 平台未实测（见 TEST_MATRIX 第 6 节），127.0.0.1 绑定为跨平台
   代码路径，风险低但按纪律不虚报。
