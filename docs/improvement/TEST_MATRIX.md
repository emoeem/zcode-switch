# TEST_MATRIX 测试矩阵

记录时间：2026-11-29。标注 ✅ = 本次实测通过；⚠️ = 部分/受限实测；❌ = 未实测（说明原因）。

## 1. Rust 单元测试（cargo test --lib）

结果：**73 passed / 0 failed**（基线 46 + 新增 27）。

| 任务书要求 | 覆盖用例 | 状态 |
|---|---|---|
| 生命周期：启停/重启/改端口/改密钥 | `gateway_start_stop_cycles_state_consistent`（10 次启停循环，每次校验 running_port/LIVE_STATE/端口一致）、`gateway_restart_replaces_state_instance`（实例指针必须替换）、`disable_stops_service` | ✅ |
| 生命周期：端口冲突 / 启动失败回滚 | `apply_failure_keeps_old_service`（新端口被占 → Err，旧服务同端口+同实例保持，旧配置未变） | ✅ |
| 账号池：可选性过滤 | `select_skips_saturated_and_cooling`、`cooling_until_expiry_not_selectable`（冷却期内不可选，到期惰性恢复）、`exhausted_never_selectable_but_cooling_recovers` | ✅ |
| 账号池：额度档 | `select_prefers_richer_within_tolerance_band`（5% 带内同档 / 显著更富优先）、`zero_and_unknown_quota_rank_last` | ✅ |
| 账号池：确定性/传递性 | `ordering_is_deterministic_and_transitive`（5 账号混合档位 × 1000 次随机输入顺序，首选择恒定） | ✅ |
| 账号池：轮询均摊 | `round_robin_within_same_tier`（同档同负载连续选择轮换，周期 2） | ✅ |
| 账号池：全局并发计数 | `total_inflight_counts_all_accounts` | ✅ |
| SSE：中文/UTF-8 跨块 | `utf8_multibyte_across_chunks`、`utf8_split_inside_event_boundary_chunk` | ✅ |
| SSE：事件边界 | `event_split_across_chunks`、`multi_events_in_one_chunk`、`single_event_basic` | ✅ |
| SSE：换行形态 | `crlf_line_endings`、`crlf_terminator_split_across_chunks`（LF/CRLF/跨块终止符） | ✅ |
| SSE：data 形态 | `data_without_space_and_multiline_data`（data:无空格 + 多行 data）、`comment_lines_ignored`、`done_marker_passthrough` | ✅ |
| SSE：边界鲁棒 | `trailing_event_without_terminator_flushed`、`non_utf8_lossy_does_not_panic` | ✅ |
| OpenAI 流转换 | `stream_converter_full_pass`（text/tool_calls/finish/usage）、`stream_converter_error_event` | ✅（基线已有） |
| 安全：鉴权 | `constant_time_compare`（含长度差异）、HTTP 冒烟 `gateway_http_smoke_endpoints`（错钥 403/无钥 403） | ✅ |
| 安全：Host | `host_allowed_local_only` + 冒烟（evil.example.com → 403） | ✅ |
| 安全：/health 最小信息 | 冒烟断言 `{"ok":true}` 且不含 accounts | ✅ |
| 安全：敏感日志 | `sanitize_error_redacts_credentials`（Bearer/JWT/sk- 擦除 + 截断）、`request_log_never_contains_prompt`（preview 移除 + 凭据不入 recent） | ✅ |
| 协议：/v1/models 双形态 | `models_payload_dual_shape` + 冒烟（object:list + type:model + object:model） | ✅ |
| 协议：错误形态 | 冒烟（Anthropic 400 invalid_request_error / OpenAI 400 invalid_request_error / 无账号 429） | ✅ |
| 刷新：取消回收 | `refresh_handle_cancels_promptly`（取消 < 2s） | ✅ |
| 既有回归 | 状态机/分类器/风控退避/变换幂等 等 46 条基线用例全部保持通过 | ✅ |

## 2. 前端构建

| 项 | 结果 |
|---|---|
| `npm run build`（vite） | ✅ 通过 |
| `npm run check:i18n` | ✅ zh/en 各 303 keys，静态调用点全覆盖 |
| 语法加载（node import 语言包） | ✅ 299→303 对齐 |

## 3. 真实 HTTP 集成（进程内冒烟）

`gateway_http_smoke_endpoints` 在测试进程内启动真实 axum 服务，用裸 TcpStream 发真实 HTTP 请求：
/health、鉴权失败、Host 伪造、/v1/models 双形态、非法 JSON、空池 429。✅

## 3.1 实机 HTTP 回环集成（运行中的真实网关 127.0.0.1:8718，2026-11-29 实测）

```text
/health 无鉴权        → {"ok":true} 最小信息                     ✅
/v1/models 无密钥     → 403                                     ✅
/v1/models 错误密钥   → 403                                     ✅
/v1/models 正确密钥   → 200 双形态（type:model + object:model）   ✅
伪造 Host             → 403                                     ✅
/v1/messages 合法请求 → 真实调度 → 上游业务码 1005 → HTTP 502     ✅
```
第六项为单次轻量请求（max_tokens=8，非压测），验证完整链路：调度选号 →
上游调用 → 业务码精确解析 → 池状态落地（Exhausted）→ 错误映射。

## 4. 待真实上游集成（未实测，说明原因）

任务书 8.3 要求"使用测试账号和独立测试环境"执行多账号调度/429/凭据失效/冷却等场景。
本机无测试账号，任务书同时严禁用生产账号做危险压测，因此以下各项 **❌ 未实测**：
1. ≥3 账号参与调度、多并发请求。
2. 账号 429 / 凭据失效 / 冷却 → 换号切换。
3. 全部账号不可用的错误路径（协议形态已由空池 429 冒烟覆盖 ✅）。
4. 真实客户端（Claude Code 等）流式与非流式端到端。

已覆盖的替代验证：上游判定→调度决策的状态机单测（error.rs 分类器 6 条）、SSE 转换
有状态单测、HTTP 层协议形态冒烟。

## 5. 桌面 UI 验收（截图）

见 ACCEPTANCE_REPORT.md 第 4.4 节。9 张实机截图（01 主界面 / 02 折叠列表 /
03 展开态 / 04 搜索过滤 / 05 网关面板 / 06 设置页 / 07 窄窗 520×640 /
08 英文设置+主窗 / 09 更多操作菜单），全部来自真实 release 构建经 XTEST
交互驱动实拍。窗口尺寸覆盖：520×640（最小）与 1904×1010（本机平铺满幅）。

## 6. 跨平台

| 平台 | 结果 |
|---|---|
| Linux（本机 CachyOS，wayland+xwayland） | ✅ 构建、73 单测、桌面运行、截图 |
| Windows | ❌ 未验证（本机无 Windows 环境；CI 侧已有 windows job 未在本次触发验证） |
| macOS | ❌ 未验证（本机无 macOS 环境） |

按任务书 8.5 要求如实标记未验证，不虚报通过。
