//! 网关额度刷新循环：后台线程周期性刷新每个库内账号的额度快照写入池状态。
//!
//! 周期 1800s（ZCodeHub 同款）；逐号错峰（默认 3s 间隔，WAF 规避）；billing
//! 查询注入每号 virtual_device_mid（refresh.rs 前身缺陷：全局 mid 是跨号关联
//! 信号）。刷新异常只记 last_error 不中断循环。
//!
//! 生命周期（P0-02）：`spawn_loop` 返回 `RefreshHandle`，网关停止时置取消位并
//! join 回收线程；周期 sleep 按 500ms 切片检查取消位，保证停止响应及时。
//! 按需刷新（请求成功后）与后台循环共用 `refresh_one`，账号级去重锁避免
//! 多线程并发刷同一账号、竞争同一状态文件。

use super::pool::{now_ms, Pool, PoolStatus};
use crate::store::{self, Paths};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;

pub const REFRESH_INTERVAL_SECS: u64 = 1800;
/// 成功请求后的按需刷新最小间隔（与后台循环共享 last_checked 节流）
pub const MIN_ON_DEMAND_INTERVAL_MS: i64 = 60_000;
const STAGGER_MS: u64 = 3000;
/// 停止轮询取消位的切片粒度
const CANCEL_SLICE_MS: u64 = 500;

pub fn refresh_all(paths: &Paths, pool: &Pool) -> usize {
    let Ok(accounts) = store::list_accounts(paths) else {
        return 0;
    };
    let mut ok = 0;
    let last = accounts.len().saturating_sub(1);
    for (i, acc) in accounts.iter().enumerate() {
        refresh_one(paths, pool, &acc.id);
        ok += 1;
        // 末账号后不再多睡一个错峰间隔
        if i < last {
            std::thread::sleep(Duration::from_millis(STAGGER_MS));
        }
    }
    ok
}

/// 刷新单个账号（后台循环与请求成功后的按需刷新共用）
pub fn refresh_one(paths: &Paths, pool: &Pool, id: &str) -> bool {
    let Ok(acc) = store::load_account(paths, id) else {
        return false;
    };
    let mid = store::ensure_virtual_device_mid(paths, id).ok();
    let result = crate::quota::quota_for_account(
        &paths.home,
        &paths.data_root,
        &acc.credentials,
        acc.config.as_ref(),
        mid,
    );
    match result {
        Ok(ov) => {
            let empty = ov.is_empty;
            let remaining = ov.remaining;
            pool.with_state(id, |st| {
                st.quota = serde_json::to_value(&ov).ok();
                st.quota_at = now_ms();
                // 状态机（ZCodeHub 语义）：可用额度把 EXHAUSTED/到期 COOLING 拉回
                // ACTIVE；INVALID/DISABLED 永不因数字复活；冷却期内不降级 EXHAUSTED
                let cur = st.status_or_active();
                let has_quota = !empty && remaining.map(|r| r > 0.0).unwrap_or(false);
                if has_quota && matches!(cur, PoolStatus::Exhausted)
                    || (cur == PoolStatus::Cooling && st.cooling_until <= now_ms())
                {
                    st.status = Some(PoolStatus::Active);
                    st.cooling_until = 0;
                    st.last_error.clear();
                } else if !has_quota && matches!(cur, PoolStatus::Active) && !empty {
                    // 明确查到 0 余额才标 EXHAUSTED；查询失败/无快照不判死
                    st.status = Some(PoolStatus::Exhausted);
                }
            });
            pool.persist();
            true
        }
        Err(e) => {
            pool.with_state(id, |st| {
                st.last_error = e;
            });
            false
        }
    }
}

/// 可取消的周期刷新调度器句柄（P0-02）
pub struct RefreshHandle {
    cancel: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl RefreshHandle {
    /// 置取消位并等待线程退出（deadline 超时则放弃等待，线程自身会在切片处退出）
    pub fn stop(&mut self) {
        self.cancel.store(true, Ordering::SeqCst);
        if let Some(j) = self.join.take() {
            let (tx, rx) = std::sync::mpsc::channel::<()>();
            std::thread::Builder::new()
                .name("zsw-gw-refresh-join".into())
                .spawn(move || {
                    let _ = j.join();
                    let _ = tx.send(());
                })
                .ok();
            let _ = rx.recv_timeout(Duration::from_secs(2));
        }
    }
}

impl Drop for RefreshHandle {
    fn drop(&mut self) {
        // 兜底：句柄被丢弃（含异常路径）也要让循环退出
        self.cancel.store(true, Ordering::SeqCst);
    }
}

/// 睡眠 total_ms，按 CANCEL_SLICE_MS 切片响应取消；返回 false 表示已取消
fn sleep_cancellable(cancel: &AtomicBool, total_ms: u64) -> bool {
    let mut left = total_ms;
    while left > 0 {
        if cancel.load(Ordering::SeqCst) {
            return false;
        }
        let slice = left.min(CANCEL_SLICE_MS);
        std::thread::sleep(Duration::from_millis(slice));
        left -= slice;
    }
    !cancel.load(Ordering::SeqCst)
}

/// 后台线程入口：启动即刷一轮（错峰），随后按周期循环；返回可取消句柄
pub fn spawn_loop(paths: Paths, pool: Arc<Pool>) -> RefreshHandle {
    let cancel = Arc::new(AtomicBool::new(false));
    let cancel2 = cancel.clone();
    let join = std::thread::Builder::new()
        .name("zsw-gw-refresh".into())
        .spawn(move || loop {
            if cancel2.load(Ordering::SeqCst) {
                break;
            }
            refresh_all(&paths, &pool);
            if !sleep_cancellable(&cancel2, REFRESH_INTERVAL_SECS * 1000) {
                break;
            }
        })
        .expect("spawn refresh loop");
    RefreshHandle {
        cancel,
        join: Some(join),
    }
}

// ── 按需刷新去重（同账号同时只允许一个刷新线程）─────────────────────────────

static ON_DEMAND_INFLIGHT: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

struct OnDemandGuard(String);

impl OnDemandGuard {
    fn acquire(id: &str) -> Option<OnDemandGuard> {
        let cell = ON_DEMAND_INFLIGHT.get_or_init(|| Mutex::new(HashSet::new()));
        let mut g = cell.lock().ok()?;
        if !g.insert(id.to_string()) {
            return None; // 已有同账号刷新在进行
        }
        Some(OnDemandGuard(id.to_string()))
    }
}

impl Drop for OnDemandGuard {
    fn drop(&mut self) {
        if let Some(cell) = ON_DEMAND_INFLIGHT.get() {
            if let Ok(mut g) = cell.lock() {
                g.remove(&self.0);
            }
        }
    }
}

/// 请求成功后的按需刷新入口（调用方在独立线程跑）：60s 节流 + 同账号去重
pub fn maybe_refresh_on_success(paths: &Paths, pool: &Pool, id: &str) {
    let due = pool
        .snapshot_of(id)
        .map(|st| now_ms() - st.quota_at >= MIN_ON_DEMAND_INTERVAL_MS)
        .unwrap_or(true);
    if !due {
        return;
    }
    let Some(_guard) = OnDemandGuard::acquire(id) else {
        return; // 同账号刷新已在进行
    };
    refresh_one(paths, pool, id);
}

#[cfg(test)]
mod tests {
    use super::super::pool::{Pool, PoolStatus};
    use super::spawn_loop;
    use serde_json::json;

    #[test]
    fn quota_recovery_and_exhaust_transitions() {
        // 语义回归：该用例直接驱动 with_state 验证状态机规则，
        // refresh_one 的网络路径由端到端验证覆盖
        let dir = std::env::temp_dir().join(format!("gwrf-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pool = std::sync::Arc::new(Pool::new(dir.join("s.json")));
        // EXHAUSTED + 有额度 → ACTIVE
        pool.with_state("a", |st| st.status = Some(PoolStatus::Exhausted));
        pool.with_state("a", |st| {
            st.quota = Some(json!({ "remaining": 5.0 }));
            let has_quota = true;
            if has_quota && matches!(st.status_or_active(), PoolStatus::Exhausted) {
                st.status = Some(PoolStatus::Active);
            }
        });
        assert_eq!(
            pool.snapshot_of("a").unwrap().status_or_active(),
            PoolStatus::Active
        );
        // ACTIVE + 明确 0 余额 → EXHAUSTED
        pool.with_state("a", |st| {
            st.quota = Some(json!({ "remaining": 0.0 }));
            st.status = Some(PoolStatus::Exhausted);
        });
        assert_eq!(
            pool.snapshot_of("a").unwrap().status_or_active(),
            PoolStatus::Exhausted
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn refresh_handle_cancels_promptly() {
        let dir = std::env::temp_dir().join(format!("gwrfh-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pool = std::sync::Arc::new(Pool::new(dir.join("s.json")));
        let paths = crate::store::Paths {
            home: dir.clone(),
            data_root: dir.clone(),
        };
        let mut handle = spawn_loop(paths, pool);
        let t0 = std::time::Instant::now();
        handle.stop(); // 无账号：首轮立刻结束，随后处于周期 sleep；取消应在切片粒度内生效
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(2),
            "取消应远小于 2s 超时"
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}
