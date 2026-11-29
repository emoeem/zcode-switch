# Gateway 2.0 · 请求调用链（M0 冻结基线 + 2.0 目标形态）

## 1. 1.7.3 基线调用链（改造前，逐行核对于 HEAD 06b2d65）

```text
Client
  → build_router (mod.rs build_router)
      GET  /            root_page（未鉴权：静态说明页；已鉴权：health）
      GET  /health      health（无鉴权，仅 {"ok":true}）
      GET  /v1/models   list_models（host_allowed → authorized → models_payload 双形态）
      POST /v1/messages          → handle_endpoint(Endpoint::Messages)
      POST /v1/chat/completions  → handle_endpoint(Endpoint::OpenAIChat)
  → handle_endpoint (mod.rs:588)
      1. host_allowed（仅 127.0.0.1/localhost/[::1]:port，防 DNS rebinding）
      2. authorized（Bearer 或 x-api-key，常数时间 ct_eq；key 空 = fail-closed）
      3. pool.total_inflight() >= 64 → 429            [GW-04：与占槽非原子]
      4. busy_until / edge_until > now → 429 + Retry-After
      5. JSON 解析失败 → 400；OpenAIChat 先 openai::request_to_anthropic
      6. transform::normalize_body（模型名映射/max_tokens 钳制/字符串 content 转 block）
      7. affinity.extract（显式会话头 → metadata.session_id → 首条 user 文本指纹+IP）
         pinned_account（延续判定才钉号）
      8. 调度循环 attempts < MAX_ACCOUNT_ATTEMPTS(5)：
         a. pinned.take() 或 pool.select(ids, tried, None)
            select 内部：亲和号优先 → 过滤（is_selectable/不在 tried/槽位未满）
            → 确定性额度分档（leader 相对 5% 带宽）→ 排序（在飞升序 → 档组长剩余降序 → 轮询偏移）
         b. model_cooled(acc, model) → 跳过（不计入 attempts）
         c. pool.acquire_slot(acc) 失败 → 跳过（不计入 attempts）   [GW-05：手动槽]
         d. try_account → spawn_blocking → try_account_blocking：
            load_account → ensure_virtual_device_mid → resolve_rungs
              rung1: zcodejwttoken（JWT 未过期）→ PLAN_MESSAGES_URL
              rung2+: account-provider:*:api-key → BIGMODEL/FALLBACK_MESSAGES_URL
            session_id = uuid5(首条 user 文本 sha256[:32], 账号命名空间)   [重试/换号稳定]
            query_id   = uuid5(session_id, 提问轮数)
            for rung in rungs:
              transform_plan_body（官方 system 三块/缓存标记/日期轮/attribution）
              build_headers（Plan: Bearer+身份头族+trace 头族+已解验证码 param；
                             Key: x-api-key+UA 族）
              loop {
                send_upstream(每次新建 ureq Agent[GW-01])：
                  2xx → finish_ok：SSE → TryOutcome::Stream{reader}；否则读净(64MB take 截断[GW-10]) → Full
                  4xx/5xx → read_bounded(4MB take 截断[GW-10]) → error::classify → handle_verdict
                     Captcha + Plan + tries<3 → solve_captcha（headed Chromium 子进程，≤90s）
                        成功 → extra_headers 带 param 重发（45s TTL）
                        失败 → 冷却 300s → 下一 rung
                     NextAccount → break（下一 rung）；其它 → 直接返回
                  Transport → 冷却 60s → break（下一 rung）
              }
         e. handle_verdict 落地（见 BASELINE.md §3）→ TryOutcome 分派：
            Stream/Full → mark_success（use_count++/风控衰减/冷却到期回 Active）
                          + affinity.bind + 按需刷新额度（独立线程 60s 去抖）
            RetryAfterWait → 释放槽 → sleep ≤120s → 同号重试（≤5 次）
            ConcurrencyWait → 释放槽 → note_busy[GW-12] → 退避 ≤30s → 同号（≤2 次后换号）
            NextAccount → 释放槽 →（可选 sleep ≤30s）→ continue
            ClientPass → 释放槽 → 原样回传
            Fatal → 释放槽 → 记录 → break
      9. 成功流式：stream_response
         std::thread 泵[GW-03]：reader.read(8KB) → (OpenAI: SseDecoder→StreamConverter 逐事件转换;
         Anthropic: 原样) → mpsc(16) → ReceiverStream → axum Body
         blocking_send 失败（客户端断开）→ 停读上游 → release_slot
         OpenAI 流尾：dec.finish() 冲刷 + [DONE]
      10. 成功非流式：full_response（OpenAI: response_to_openai；200 承载业务 code → 改写 502[GW-09]）
      11. 全部失败 → rate_limited(429)[GW-08]
```

## 2. 关键不变式（改造必须保持）

1. 鉴权：gateway key 空 = 拒绝一切；常数时间比较；Host 仅回环。
2. 会话/轮次 id 稳定性：session_id/query_id 由请求内容确定性派生，JWT→API Key 回退、同号重试、换号均不变。
3. 客户端 system 并入官方三块末块（严格三块，多块即 3012 风险）。
4. INVALID/DISABLED 永不被成功响应洗回 ACTIVE；冷却到期惰性恢复。
5. Anthropic SSE 原样透传（不重新编码）；OpenAI 端点逐事件转换；[DONE] 只在正常结束时发送。
6. 日志/状态永不落凭据与 prompt（sanitize_error + log_req 元数据）。
7. gateway-state.json 兼容读写（tmp+rename 原子落盘）。
8. 网关仅监听 127.0.0.1；配置切换事务（先验证新监听，失败保旧）。

## 3. 2.0 目标调用链（按任务书 §2.1）

```text
Client
  → Axum Inbound（同基线：auth / Host guard / body limit / routes）
  → Request Lifecycle Manager
      req_id · CancellationToken（网关关停/客户端断开联动）
      RequestPermits（RAII：global Semaphore(64) → account Semaphore(3)，try_acquire）
      TaskTracker（泵任务/后台任务登记）
  → Quota Scheduler（pool.select 原算法；inflight 快照改由 Limiter 提供）
       + Health Manager（health.rs：每账号 Closed/Open/HalfOpen 熔断，业务状态优先）
  → Shared Upstream HTTP Layer（http_client.rs：GatewayState 持有唯一 reqwest::Client）
      connect_timeout 30s · pool_idle_timeout 30s · pool_max_idle_per_host 4
      无 Client 级总超时；per-request 首包/静默/非流式总超时由 timeout.rs 施加
      redirect 策略有限制（防凭据跨主机泄露）
  → per-rung 请求构建（transform.rs 原样：URL/Header/body 变换不变）
  → Response Validation & Adapter
      非流式：读净（超限明确报错，不静默截断）→ 2xx 也过 classify（业务 envelope 校验）
              未提交前可换号；提交后不再重放
      流式：首事件 priming（有界字节/时间上限）→ 提交响应 → 异步泵（背压 mpsc）
            静默超时逐 chunk 重置 · 客户端断开/网关关停 → 取消上游
      错误映射：error.rs 统一枚举 → client_status() 表驱动（400/403/429/500/502/503/504）
  → Client response
```

横向能力：metrics.rs 计数器/直方图（requests_total / inflight / 超时分类 / failover / breaker 状态 / 首包延迟 p50/p95）、脱敏 reqlog（原样保留）、EgressGuard（edge block 出口级暂停：原因/剩余/次数可见）。
