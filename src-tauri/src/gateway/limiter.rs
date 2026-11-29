//! 并发许可 RAII 化（GW-04/05 修复面，任务书 2.3）。
//!
//! - 全局 `Semaphore(64)`：网关同时处理的上游请求数硬上限；
//! - 每账号 `Semaphore(3)`：同账号并发硬上限（沿用 ACCOUNT_CONCURRENCY 语义）；
//! - 获取顺序固定 global → account；账号许可失败时全局许可随作用域自动释放；
//! - 全部 `try_acquire`（过载快速拒绝，不无界排队）；
//! - 许可是 OwnedSemaphorePermit 的 RAII 包装：请求 Future 取消、panic、客户端
//!   断开、网关关停均由 Drop 归还，不存在手动释放路径；
//! - inflight 权威数据只有这一份（pool 的旧 inflight map 已删）；调度排序与
//!   UI 展示统一读本模块快照。
//!
//! 泵任务生命周期内的许可传递由调用方把 permit 移入任务 Future 完成。

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub struct Limiter {
    global: Arc<Semaphore>,
    accounts: Mutex<HashMap<String, Arc<Semaphore>>>,
    global_cap: usize,
    account_cap: usize,
}

/// 全局许可 RAII 包装：Drop 归还（字段不需读取，仅持有）
pub struct GlobalPermit(#[allow(dead_code)] OwnedSemaphorePermit);

pub struct AccountPermit {
    _permit: OwnedSemaphorePermit,
}

impl Limiter {
    pub fn new(global_cap: usize, account_cap: usize) -> Limiter {
        Limiter {
            global: Arc::new(Semaphore::new(global_cap)),
            accounts: Mutex::new(HashMap::new()),
            global_cap,
            account_cap,
        }
    }

    /// 全局许可：None = 过载（调用方 503 快速拒绝）
    pub fn try_acquire_global(&self) -> Option<GlobalPermit> {
        self.global
            .clone()
            .try_acquire_owned()
            .ok()
            .map(GlobalPermit)
    }

    /// 账号许可：None = 该账号满载（调度器跳过该号，不计入尝试预算）
    pub fn try_acquire_account(&self, id: &str) -> Option<AccountPermit> {
        let sem = {
            let mut g = self.accounts.lock().ok()?;
            g.entry(id.to_string())
                .or_insert_with(|| Arc::new(Semaphore::new(self.account_cap)))
                .clone()
        };
        sem.try_acquire_owned()
            .ok()
            .map(|p| AccountPermit { _permit: p })
    }

    /// 全局在飞 = 总容量 - 可用许可（与 Semaphore 一致的单一口径）
    pub fn global_inflight(&self) -> usize {
        self.global_cap
            .saturating_sub(self.global.available_permits())
    }

    pub fn global_available(&self) -> usize {
        self.global.available_permits()
    }

    /// 账号在飞快照：调度排序与 UI 共用（权威来源）
    pub fn inflight_snapshot(&self) -> HashMap<String, usize> {
        self.accounts
            .lock()
            .map(|g| {
                g.iter()
                    .map(|(id, sem)| {
                        (
                            id.clone(),
                            self.account_cap.saturating_sub(sem.available_permits()),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn account_inflight(&self, id: &str) -> usize {
        self.accounts
            .lock()
            .ok()
            .and_then(|g| {
                g.get(id)
                    .map(|s| self.account_cap.saturating_sub(s.available_permits()))
            })
            .unwrap_or(0)
    }

    /// 账号删除/清理：仅当其许可全部归还（无在飞）时移除条目，避免长期积累
    /// 无效账号的信号量。有在飞的条目留待下次清理（Drop 语义保证终会释放）。
    pub fn prune_absent(&self, live: &HashSet<String>) {
        let Ok(mut g) = self.accounts.lock() else {
            return;
        };
        g.retain(|id, sem| live.contains(id) || sem.available_permits() < self.account_cap);
    }

    #[cfg(test)]
    pub fn account_entry_count(&self) -> usize {
        self.accounts.lock().map(|g| g.len()).unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn global_cap_hard_limit() {
        let l = Limiter::new(3, 10);
        let mut permits = vec![];
        for _ in 0..3 {
            permits.push(l.try_acquire_global().expect("前 3 个必须拿到"));
        }
        assert!(l.try_acquire_global().is_none(), "第 4 个必须过载拒绝");
        assert_eq!(l.global_inflight(), 3);
        drop(permits);
        assert_eq!(l.global_inflight(), 0, "RAII 归还");
        assert!(l.try_acquire_global().is_some());
    }

    #[tokio::test]
    async fn account_cap_and_skip_others() {
        let l = Limiter::new(64, 2);
        let a1 = l.try_acquire_account("a").unwrap();
        let a2 = l.try_acquire_account("a").unwrap();
        assert!(l.try_acquire_account("a").is_none(), "同号第 3 个必须满载");
        assert!(l.try_acquire_account("b").is_some(), "其它号不受影响");
        assert_eq!(l.account_inflight("a"), 2);
        drop((a1, a2));
        assert_eq!(l.account_inflight("a"), 0);
    }

    #[tokio::test]
    async fn global_released_when_account_full() {
        // 获取顺序 global → account；账号满载时全局许可必须可被立即回收
        let l = Limiter::new(1, 1);
        let _a = l.try_acquire_account("a").unwrap(); // a 已满载
        let g = l.try_acquire_global().unwrap();
        assert!(l.try_acquire_account("a").is_none(), "a 满载");
        drop(g);
        assert_eq!(l.global_available(), 1, "账号许可失败后全局许可自动归还");
    }

    #[tokio::test]
    async fn snapshot_reflects_inflight() {
        let l = Limiter::new(64, 3);
        let _p = l.try_acquire_account("x").unwrap();
        let snap = l.inflight_snapshot();
        assert_eq!(snap.get("x"), Some(&1));
        assert!(!snap.contains_key("nope"));
    }

    #[tokio::test]
    async fn prune_only_when_idle() {
        let l = Limiter::new(64, 2);
        let _p = l.try_acquire_account("gone").unwrap();
        l.prune_absent(&HashSet::new());
        assert_eq!(l.account_entry_count(), 1, "有在飞不清理");
        drop(_p);
        l.prune_absent(&HashSet::new());
        assert_eq!(l.account_entry_count(), 0, "空闲且不在账号列表才清理");
        let _q = l.try_acquire_account("live").unwrap();
        drop(_q);
        let mut live = HashSet::new();
        live.insert("live".to_string());
        l.prune_absent(&live);
        assert_eq!(l.account_entry_count(), 1, "在账号列表保留");
    }
}
