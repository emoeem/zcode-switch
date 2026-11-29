//! 网关账号池：每个库内账号的运行态（状态机/冷却/风控/额度快照）与选号算法。
//!
//! 选号（P0-04 确定性重构）：先取 (在飞数, 剩余额度, 原始位置) 快照，再按
//! leader 相对规则做确定性额度分组（新组条件：`rem > 组长 * (1 + 5%)`），
//! 排序键为 `(在飞升序, 档组长剩余降序, 轮询偏移升序)`：全序、可传递、与
//! 输入顺序无关。冷却/耗尽/禁用是过滤条件，不参与排序。
//!
//! 运行态持久化在 `~/.zcode-switch/gateway-state.json`，重启后冷却/风控计数
//! 不丢；在飞计数是纯内存（重启清零，短暂可能超上游单号并发，可接受）。

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

/// 账号状态机（语义对齐 ZCodeHub：INVALID/DISABLED 永不被成功响应洗回 ACTIVE）
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum PoolStatus {
    Active,
    Exhausted,
    Cooling,
    Invalid,
    Disabled,
}

impl PoolStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            PoolStatus::Active => "active",
            PoolStatus::Exhausted => "exhausted",
            PoolStatus::Cooling => "cooling",
            PoolStatus::Invalid => "invalid",
            PoolStatus::Disabled => "disabled",
        }
    }
}

/// 单账号运行态
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct AccountState {
    pub status: Option<PoolStatus>,
    /// 冷却截止（epoch ms）；0 = 未冷却
    #[serde(default)]
    pub cooling_until: i64,
    /// 风控连击数（3012/405），指数退避基数见 error.rs
    #[serde(default)]
    pub risk_strikes: u32,
    #[serde(default)]
    pub last_risk_at: i64,
    #[serde(default)]
    pub use_count: u64,
    #[serde(default)]
    pub fail_count: u64,
    #[serde(default)]
    pub last_used_at: i64,
    #[serde(default)]
    pub last_error: String,
    /// 最近一次额度快照（quota.rs 的 QuotaOverview 原样缓存）
    #[serde(default)]
    pub quota: Option<Value>,
    #[serde(default)]
    pub quota_at: i64,
}

impl AccountState {
    pub fn status_or_active(&self) -> PoolStatus {
        self.status.unwrap_or(PoolStatus::Active)
    }

    fn effective_status(&self, now_ms: i64) -> PoolStatus {
        let st = self.status_or_active();
        // 冷却惰性恢复：到期即视为 active（状态字段下次落盘时校正）
        if st == PoolStatus::Cooling && self.cooling_until <= now_ms {
            return PoolStatus::Active;
        }
        st
    }

    /// 可被调度：仅 ACTIVE。冷却中（未到期）不可选（P0-04b：冷却必须对调度
    /// 生效，否则 cooldown() 形同虚设）；到期后经 effective_status 归 ACTIVE。
    pub fn is_selectable(&self, now_ms: i64) -> bool {
        self.effective_status(now_ms) == PoolStatus::Active
    }

    /// 额度剩余：取 QuotaOverview.remaining，缺失回退 total-used；再缺失视为 0（未知劣于已知正余额）
    pub fn remaining(&self) -> f64 {
        let Some(q) = &self.quota else { return 0.0 };
        let rem = q.get("remaining").and_then(|v| v.as_f64());
        if let Some(r) = rem {
            return r.max(0.0);
        }
        match (
            q.get("total").and_then(|v| v.as_f64()),
            q.get("used").and_then(|v| v.as_f64()),
        ) {
            (Some(t), Some(u)) => (t - u).max(0.0),
            _ => 0.0,
        }
    }
}

pub const ACCOUNT_CONCURRENCY: usize = 3;
/// 单请求最多尝试的账号数（满载跳过不计入）
pub const MAX_ACCOUNT_ATTEMPTS: usize = 5;
/// 同档判定的相对容差
const SELECT_TIE_TOLERANCE: f64 = 0.05;
/// 全局并发上限（P0-07：异常并发保护；单账号另有 ACCOUNT_CONCURRENCY）
pub const MAX_TOTAL_INFLIGHT: usize = 64;

pub struct Pool {
    states: Mutex<HashMap<String, AccountState>>,
    cursor: AtomicUsize,
    state_file: PathBuf,
}

impl Pool {
    pub fn new(state_file: PathBuf) -> Pool {
        let p = Pool {
            states: Mutex::new(HashMap::new()),
            cursor: AtomicUsize::new(0),
            state_file,
        };
        p.load_disk();
        p
    }

    fn load_disk(&self) {
        let Ok(raw) = std::fs::read_to_string(&self.state_file) else {
            return;
        };
        let Ok(map) = serde_json::from_str::<HashMap<String, AccountState>>(&raw) else {
            return;
        };
        if let Ok(mut g) = self.states.lock() {
            *g = map;
        }
    }

    pub fn persist(&self) {
        let Ok(g) = self.states.lock() else { return };
        let Ok(body) = serde_json::to_string_pretty(&*g) else {
            return;
        };
        let tmp = self.state_file.with_extension("json.tmp");
        if std::fs::write(&tmp, body).is_ok() {
            let _ = std::fs::rename(&tmp, &self.state_file);
        }
    }

    pub fn snapshot_of(&self, id: &str) -> Option<AccountState> {
        self.states.lock().ok()?.get(id).cloned()
    }

    pub fn with_state<R>(&self, id: &str, f: impl FnOnce(&mut AccountState) -> R) -> Option<R> {
        let mut g = self.states.lock().ok()?;
        let st = g.entry(id.to_string()).or_default();
        Some(f(st))
    }

    /// 选号：亲和号优先 → 过滤（可选、不在 skip、槽位未满）→
    /// 确定性排序（在飞升序 → 额度档更富优先 → 轮询偏移）。
    /// `inflight` 为 limiter 的账号在飞快照（缺失视为 0）。
    pub fn select(
        &self,
        ids: &[String],
        skip: &std::collections::HashSet<String>,
        pinned: Option<&str>,
        inflight: &HashMap<String, usize>,
    ) -> Option<String> {
        let now_ms = now_ms();
        let inf_of = |id: &str| inflight.get(id).copied().unwrap_or(0);
        if let Some(p) = pinned {
            if !skip.contains(p)
                && self.snapshot_of(p).is_some_and(|s| s.is_selectable(now_ms))
                && inf_of(p) < ACCOUNT_CONCURRENCY
                && ids.iter().any(|i| i == p)
            {
                return Some(p.to_string());
            }
        }
        // 1) 快照候选：一次性取出，避免比较器内反复拿锁（且保证输入无关）
        let mut candidates: Vec<Cand> = ids
            .iter()
            .enumerate()
            .filter(|(_, id)| {
                !skip.contains(*id)
                    && self
                        .snapshot_of(id)
                        .is_some_and(|s| s.is_selectable(now_ms))
                    && inf_of(id) < ACCOUNT_CONCURRENCY
            })
            .map(|(pos, id)| Cand {
                id: (*id).clone(),
                pos,
                inflight: inf_of(id),
                remaining: self.snapshot_of(id).map(|s| s.remaining()).unwrap_or(0.0),
            })
            .collect();
        if candidates.is_empty() {
            return None;
        }
        // 2) leader 相对确定性分组：按剩余降序扫一遍，候选低于组长 5% 带宽即开新档
        //    （组长 = 档内最富者；两两容差比较不满足传递性，组长相对规则与输入顺序无关）
        let mut by_rich = candidates.clone();
        by_rich.sort_by(|a, b| {
            b.remaining
                .partial_cmp(&a.remaining)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(a.pos.cmp(&b.pos))
        });
        let mut leader_of: HashMap<String, f64> = HashMap::new();
        let mut cur_leader = f64::NAN;
        for c in &by_rich {
            if !cur_leader.is_finite() || c.remaining < cur_leader * (1.0 - SELECT_TIE_TOLERANCE) {
                cur_leader = c.remaining;
            }
            leader_of.insert(c.id.clone(), cur_leader);
        }
        let n = candidates.len();
        let cur = self.cursor.load(Ordering::Relaxed);
        // 3) 全序排序键：在飞升序 → 档组长剩余降序 → 轮询偏移升序 → 位置（绝对兜底）
        candidates.sort_by(|a, b| {
            a.inflight
                .cmp(&b.inflight)
                .then(
                    leader_of
                        .get(&b.id)
                        .copied()
                        .unwrap_or(0.0)
                        .partial_cmp(&leader_of.get(&a.id).copied().unwrap_or(0.0))
                        .unwrap_or(std::cmp::Ordering::Equal),
                )
                .then(
                    ((a.pos as isize - cur as isize).rem_euclid(n as isize))
                        .cmp(&((b.pos as isize - cur as isize).rem_euclid(n as isize))),
                )
                .then(a.pos.cmp(&b.pos))
        });
        let best = candidates.remove(0);
        self.cursor.store(best.pos + 1, Ordering::Relaxed);
        Some(best.id)
    }

    /// UI/CLI 的池视图（从未调度过的账号按默认状态渲染，不丢行）
    /// `inflight` 为 limiter 快照
    pub fn view(
        &self,
        ids: &[String],
        names: &HashMap<String, String>,
        inflight: &HashMap<String, usize>,
    ) -> Vec<Value> {
        let now_ms = now_ms();
        ids.iter()
            .map(|id| {
                let st = self.snapshot_of(id).unwrap_or_default();
                let st_eff = st.effective_status(now_ms);
                serde_json::json!({
                    "id": id,
                    "name": names.get(id).cloned().unwrap_or_else(|| id.clone()),
                    "status": st_eff.as_str(),
                    "cooling_until": if st_eff == PoolStatus::Cooling { st.cooling_until } else { 0 },
                    "risk_strikes": st.risk_strikes,
                    "remaining": st.remaining(),
                    "quota_at": st.quota_at,
                    "use_count": st.use_count,
                    "fail_count": st.fail_count,
                    "last_used_at": st.last_used_at,
                    "last_error": st.last_error,
                    "inflight": inflight.get(id).copied().unwrap_or(0),
                })
            })
            .collect()
    }
}

#[derive(Clone)]
struct Cand {
    id: String,
    pos: usize,
    inflight: usize,
    remaining: f64,
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pool_with(ids: &[(&str, f64, usize)], dir: &std::path::Path) -> Pool {
        let p = Pool::new(dir.join("gw-state.json"));
        for (id, rem, inf) in ids {
            p.with_state(id, |st| {
                st.quota = Some(json!({ "remaining": rem }));
            });
            INF.with(|g| {
                g.borrow_mut().insert(id.to_string(), *inf);
            });
        }
        p
    }

    // 测试面：模拟 limiter 在飞快照（权威数据已移至 limiter.rs）
    thread_local! {
        static INF: std::cell::RefCell<HashMap<String, usize>> = std::cell::RefCell::new(HashMap::new());
    }
    fn inf() -> HashMap<String, usize> {
        INF.with(|g| g.borrow().clone())
    }
    fn set_inf(k: &str, v: usize) {
        INF.with(|g| g.borrow_mut().insert(k.to_string(), v));
    }

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("gwpool-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn select_skips_saturated_and_cooling() {
        let dir = temp_dir("a");
        let p = pool_with(&[("a", 100.0, ACCOUNT_CONCURRENCY), ("b", 10.0, 0)], &dir);
        let got = p.select(
            &ids(&["a", "b"]),
            &std::collections::HashSet::new(),
            None,
            &inf(),
        );
        assert_eq!(got, Some("b".into()));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn cooling_until_expiry_not_selectable() {
        // P0-04b：冷却中的账号不可被调度；到期后惰性恢复可选
        let dir = temp_dir("cool");
        let p = Pool::new(dir.join("gw-state.json"));
        p.with_state("c", |st| {
            st.status = Some(PoolStatus::Cooling);
            st.cooling_until = now_ms() + 60_000;
        });
        assert!(
            !p.snapshot_of("c").unwrap().is_selectable(now_ms()),
            "冷却期内不可选（cooldown 必须对调度生效）"
        );
        p.with_state("c", |st| st.cooling_until = now_ms() - 1);
        assert!(
            p.snapshot_of("c").unwrap().is_selectable(now_ms()),
            "到期惰性恢复"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn select_prefers_richer_within_tolerance_band() {
        let dir = temp_dir("b");
        // 100 vs 103 在 5% 容差带内 → 同档，轮询均摊；101 vs 200 → 明显更富者胜
        let p = pool_with(&[("a", 100.0, 0), ("b", 103.0, 0)], &dir);
        let first = p.select(
            &ids(&["a", "b"]),
            &std::collections::HashSet::new(),
            None,
            &inf(),
        );
        assert!(first.is_some());
        let p2 = pool_with(&[("a", 101.0, 1), ("b", 200.0, 1)], &dir);
        let got = p2.select(
            &ids(&["a", "b"]),
            &std::collections::HashSet::new(),
            None,
            &inf(),
        );
        assert_eq!(got, Some("b".into()), "同负载下显著更富者优先");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn zero_and_unknown_quota_rank_last() {
        // 零额度与未知额度都视为 0（劣于已知正余额），但已知 0 不再优于未知
        let dir = temp_dir("c");
        let p = Pool::new(dir.join("gw-state.json"));
        p.with_state("rich", |st| st.quota = Some(json!({ "remaining": 50.0 })));
        p.with_state("zero", |st| st.quota = Some(json!({ "remaining": 0.0 })));
        p.with_state("unknown", |st| st.quota = None);
        let got = p.select(
            &ids(&["unknown", "zero", "rich"]),
            &std::collections::HashSet::new(),
            None,
            &inf(),
        );
        assert_eq!(got, Some("rich".into()));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn ordering_is_deterministic_and_transitive() {
        // 任务书 P0-04：等额 / 5% / >5% / A<B<C 递增 / 大量账号，输入顺序随机化
        // 后结果必须一致
        let dir = temp_dir("d");
        let quads = [
            ("a1", 100.0, 0usize),
            ("b1", 103.0, 0),
            ("c1", 107.0, 0),
            ("d1", 120.0, 0),
            ("e1", 0.0, 0),
        ];
        let base = ids(&["a1", "b1", "c1", "d1", "e1"]);
        // 分组预期：{d1:120} 独立档（>107*1.05），{c1,b1:107} 同档（103≥107*0.95），
        // {a1:100} 独立档（100<101.65），{e1:0} 独立档 → 首选最富档组长 d1
        let p = pool_with(&quads, &dir);
        let first = p
            .select(&base, &std::collections::HashSet::new(), None, &inf())
            .unwrap();
        assert_eq!(first, "d1", "跨档时显著更富档（120）优先");
        // 随机化输入顺序，首选择必须仍是 d1（与顺序无关）
        let mut rng_state = 0x9e3779b9u64;
        for _ in 0..1000 {
            rng_state = rng_state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let mut order = base.clone();
            // Fisher-Yates（确定性伪随机）
            for i in (1..order.len()).rev() {
                rng_state = rng_state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let j = ((rng_state >> 33) as usize) % (i + 1);
                order.swap(i, j);
            }
            let p2 = pool_with(&quads, &dir);
            let got = p2
                .select(&order, &std::collections::HashSet::new(), None, &inf())
                .unwrap();
            assert_eq!(got, "d1", "输入顺序无关（顺序 {:?}）", order);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn exhausted_never_selectable_but_cooling_recovers() {
        let dir = temp_dir("e");
        let p = Pool::new(dir.join("gw-state.json"));
        p.with_state("x", |st| st.status = Some(PoolStatus::Exhausted));
        assert!(!p.snapshot_of("x").unwrap().is_selectable(now_ms()));
        p.with_state("y", |st| {
            st.status = Some(PoolStatus::Cooling);
            st.cooling_until = now_ms() - 1;
        });
        assert!(
            p.snapshot_of("y").unwrap().is_selectable(now_ms()),
            "冷却到期惰性恢复"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn state_persists_across_instances() {
        let dir = temp_dir("f");
        {
            let p = Pool::new(dir.join("gw-state.json"));
            p.with_state("k", |st| {
                st.status = Some(PoolStatus::Invalid);
                st.risk_strikes = 3;
            });
            p.persist();
        }
        let p2 = Pool::new(dir.join("gw-state.json"));
        let st = p2.snapshot_of("k").unwrap();
        assert_eq!(st.status_or_active(), PoolStatus::Invalid);
        assert_eq!(st.risk_strikes, 3);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn inflight_snapshot_filters_saturated() {
        // limiter 快照口径：满载账号（inflight >= ACCOUNT_CONCURRENCY）不可选
        let dir = temp_dir("g");
        let p = Pool::new(dir.join("gw-state.json"));
        p.with_state("a", |st| st.quota = Some(json!({ "remaining": 10.0 })));
        p.with_state("b", |st| st.quota = Some(json!({ "remaining": 10.0 })));
        set_inf("a", ACCOUNT_CONCURRENCY);
        let got = p.select(
            &ids(&["a", "b"]),
            &std::collections::HashSet::new(),
            None,
            &inf(),
        );
        assert_eq!(got, Some("b".into()), "满载账号跳过");
        set_inf("b", ACCOUNT_CONCURRENCY);
        let none = p.select(
            &ids(&["a", "b"]),
            &std::collections::HashSet::new(),
            None,
            &inf(),
        );
        assert_eq!(none, None, "全部满载时无可选");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn round_robin_within_same_tier() {
        // 同档同负载 → 轮询均摊：连续选择应轮换账号
        let dir = temp_dir("h");
        let p = pool_with(&[("a", 100.0, 0), ("b", 100.0, 0)], &dir);
        let empty = std::collections::HashSet::new();
        let ids_v = ids(&["a", "b"]);
        let s1 = p.select(&ids_v, &empty, None, &inf()).unwrap();
        let s2 = p.select(&ids_v, &empty, None, &inf()).unwrap();
        let s3 = p.select(&ids_v, &empty, None, &inf()).unwrap();
        let s4 = p.select(&ids_v, &empty, None, &inf()).unwrap();
        assert_ne!(s1, s2, "同档应轮询");
        assert_eq!((s1 == s3, s2 == s4), (true, true), "轮询周期为 2");
        std::fs::remove_dir_all(&dir).ok();
    }
}
