//! 账号级传输健康熔断（GW-12 修复面，任务书 2.4 / M5）。
//!
//! 与业务状态（pool.rs PoolStatus）分离：熔断器只管"短期传输健康"，
//! Invalid/Disabled/Exhausted 等业务状态优先级更高，探测成功绝不洗回。
//!
//! - Closed：正常放行；连续传输失败达 fail_threshold → Open；
//! - Open：跳过该账号（其它账号继续服务）；recovery_ms 到期 → HalfOpen；
//! - HalfOpen：仅放行 1 个探测请求（RAII ProbePermit），成功 → Closed，
//!   失败 → 重新 Open；探测被取消（Drop 未裁决）→ 释放名额、维持 HalfOpen。
//!
//! gen 标识防旧轮次探测晚到释放新轮次名额。仅统计传输故障
//!（UpstreamError::is_transport + 上游 5xx）；客户端参数错误/耗尽/无效凭据/
//! 验证码/客户端取消不计入。单账号熔断不影响其它账号，不触发全池暂停。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub const FAIL_THRESHOLD: u32 = 4;
pub const RECOVERY_WAIT_MS: i64 = 60_000;

#[derive(Debug, Clone, PartialEq)]
enum BState {
    Closed,
    Open { open_until: i64 },
    HalfOpen { gen: u64 },
}

struct Breaker {
    state: BState,
    closed_fails: u32,
    /// HalfOpen 探测名额占用标志
    probe_out: bool,
    fail_threshold: u32,
    recovery_ms: i64,
}

impl Breaker {
    fn new() -> Breaker {
        Breaker {
            state: BState::Closed,
            closed_fails: 0,
            probe_out: false,
            fail_threshold: FAIL_THRESHOLD,
            recovery_ms: RECOVERY_WAIT_MS,
        }
    }

    /// 决策 + （半开时）领取探测名额。返回 (动作, gen)。
    fn decide(&mut self, now: i64) -> (Attempt, u64) {
        match self.state.clone() {
            BState::Closed => (Attempt::Allow, 0),
            BState::Open { open_until } => {
                if now < open_until {
                    (Attempt::Skip, 0)
                } else {
                    // 到期转半开：gen 递增，旧轮次 permit 失效
                    self.state = BState::HalfOpen { gen: GEN.next() };
                    self.probe_out = false;
                    let gen = match &self.state {
                        BState::HalfOpen { gen } => *gen,
                        _ => unreachable!(),
                    };
                    self.probe_out = true;
                    (Attempt::Probe, gen)
                }
            }
            BState::HalfOpen { gen } => {
                if self.probe_out {
                    (Attempt::Skip, gen)
                } else {
                    self.probe_out = true;
                    (Attempt::Probe, gen)
                }
            }
        }
    }

    fn note_success(&mut self) {
        match &self.state {
            BState::Closed => self.closed_fails = 0,
            BState::HalfOpen { .. } => {
                self.state = BState::Closed;
                self.probe_out = false;
                self.closed_fails = 0;
            }
            BState::Open { .. } => {} // 迟到成功不改状态
        }
    }

    fn note_failure(&mut self, now: i64) {
        match &self.state {
            BState::Closed => {
                self.closed_fails += 1;
                if self.closed_fails >= self.fail_threshold {
                    self.state = BState::Open {
                        open_until: now + self.recovery_ms,
                    };
                    self.closed_fails = 0;
                }
            }
            BState::HalfOpen { .. } => {
                self.state = BState::Open {
                    open_until: now + self.recovery_ms,
                };
                self.probe_out = false;
            }
            BState::Open { .. } => {} // 已开，刷新与否不影响语义（保持原到期时间）
        }
    }

    /// 探测许可归还（取消路径）：仅当仍处同轮 HalfOpen 时释放名额
    fn release_probe(&mut self, gen: u64) {
        if let BState::HalfOpen { gen: cur } = &self.state {
            if *cur == gen {
                self.probe_out = false;
            }
        }
    }
}

static GEN: AtomicGen = AtomicGen {
    n: std::sync::atomic::AtomicU64::new(1),
};
struct AtomicGen {
    n: std::sync::atomic::AtomicU64,
}
impl AtomicGen {
    fn next(&self) -> u64 {
        self.n.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Attempt {
    /// Closed 正常放行
    Allow,
    /// Open 未到期 / 探测名额已被占 → 跳过该账号
    Skip,
    /// HalfOpen 探测（附带轮次 gen，进入 ProbePermit）
    Probe,
}

#[derive(Debug)]
pub enum Decision {
    Allow,
    Skip,
    /// HalfOpen 探测许可：纯 RAII 名额占位，Drop 自动归还
    Probe(ProbePermit),
}

pub struct HealthManager {
    breakers: Mutex<HashMap<String, Arc<Mutex<Breaker>>>>,
}

impl std::fmt::Debug for ProbePermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProbePermit")
            .field("gen", &self.gen)
            .finish()
    }
}

/// 半开探测许可：纯 RAII 名额占位（唯一所有者）。成败一律经
/// HealthManager::note_success/note_failure 记账（避免双记）；Drop 只负责
/// 归还探测名额（gen 匹配才清，旧轮次晚到不串号）。
pub struct ProbePermit {
    breaker: Arc<Mutex<Breaker>>,
    gen: u64,
}

impl Drop for ProbePermit {
    fn drop(&mut self) {
        if let Ok(mut b) = self.breaker.lock() {
            b.release_probe(self.gen);
        }
    }
}

impl HealthManager {
    pub fn new() -> HealthManager {
        HealthManager {
            breakers: Mutex::new(HashMap::new()),
        }
    }

    fn breaker_of(&self, id: &str) -> Arc<Mutex<Breaker>> {
        self.breakers
            .lock()
            .expect("health breakers lock")
            .entry(id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(Breaker::new())))
            .clone()
    }

    /// 调度器在"请求即将开始"时领取（不得在预选列表阶段消耗探测名额）
    pub fn decide(&self, id: &str, now_ms: i64) -> Decision {
        let breaker = self.breaker_of(id);
        let decision = {
            let Ok(mut b) = breaker.lock() else {
                return Decision::Skip;
            };
            let (attempt, gen) = b.decide(now_ms);
            match attempt {
                Attempt::Allow => Decision::Allow,
                Attempt::Skip => Decision::Skip,
                Attempt::Probe => Decision::Probe(ProbePermit {
                    breaker: breaker.clone(),
                    gen,
                }),
            }
        };
        decision
    }

    /// 传输成功（Closed 成功复位 / HalfOpen 探测成功关闭）
    pub fn note_success(&self, id: &str) {
        if let Ok(mut b) = self.breaker_of(id).lock() {
            b.note_success();
        }
    }

    /// 传输失败（5xx / 连接类 / 首包与静默超时）
    pub fn note_failure(&self, id: &str, now_ms: i64) {
        if let Ok(mut b) = self.breaker_of(id).lock() {
            b.note_failure(now_ms);
        }
    }

    /// 账号删除/重新登录/凭据更新时重置（不遗留旧 breaker）
    pub fn reset(&self, id: &str) {
        if let Ok(mut g) = self.breakers.lock() {
            g.remove(id);
        }
    }

    pub fn reset_all(&self) {
        if let Ok(mut g) = self.breakers.lock() {
            g.clear();
        }
    }

    /// 每账号状态快照（UI/诊断用）：closed/open/half-open + 开启剩余毫秒
    pub fn snapshot(&self) -> HashMap<String, (String, i64)> {
        let now = super::pool::now_ms();
        self.breakers
            .lock()
            .map(|g| {
                g.iter()
                    .filter_map(|(id, b)| {
                        let mut b = b.lock().ok()?;
                        // 快照时惰性推进到期状态（不领名额）
                        if let BState::Open { open_until } = b.state {
                            if now >= open_until {
                                b.state = BState::HalfOpen { gen: GEN.next() };
                                b.probe_out = false;
                            }
                        }
                        let remain = match &b.state {
                            BState::Closed => (String::from("closed"), 0),
                            BState::Open { open_until } => {
                                (String::from("open"), open_until.saturating_sub(now))
                            }
                            BState::HalfOpen { .. } => (String::from("half-open"), 0),
                        };
                        Some((id.clone(), remain))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

impl Default for HealthManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opens_after_threshold_and_skips() {
        let h = HealthManager::new();
        for i in 1..FAIL_THRESHOLD {
            h.note_failure("a", 1000);
            assert!(
                matches!(h.decide("a", 1000), Decision::Allow),
                "第 {i} 次失败仍放行"
            );
        }
        h.note_failure("a", 1000); // 第 4 次 → Open
        assert!(
            matches!(h.decide("a", 1000), Decision::Skip),
            "达阈值后 Open 跳过"
        );
        assert!(
            matches!(h.decide("a", 30000), Decision::Skip),
            "60s 内仍跳过"
        );
        assert!(
            matches!(h.decide("b", 1000), Decision::Allow),
            "其它账号不受影响"
        );
    }

    #[test]
    fn half_open_single_probe_and_recovery() {
        let h = HealthManager::new();
        for _ in 0..FAIL_THRESHOLD {
            h.note_failure("a", 0);
        }
        // 到期 → 半开，仅一个探测名额
        let d1 = h.decide("a", RECOVERY_WAIT_MS + 1);
        let Decision::Probe(_p1) = d1 else {
            panic!("到期应给探测许可")
        };
        assert!(
            matches!(h.decide("a", RECOVERY_WAIT_MS + 2), Decision::Skip),
            "探测中第二请求跳过"
        );
        h.note_failure("a", RECOVERY_WAIT_MS + 2); // 探测失败（经执行路径记账）
        assert!(
            matches!(h.decide("a", RECOVERY_WAIT_MS + 3), Decision::Skip),
            "探测失败重新 Open"
        );
        let Decision::Probe(_p2) = h.decide("a", RECOVERY_WAIT_MS * 2 + 4) else {
            panic!("再次到期应给探测许可")
        };
        h.note_success("a"); // 探测成功
        assert!(
            matches!(h.decide("a", RECOVERY_WAIT_MS * 2 + 5), Decision::Allow),
            "探测成功回 Closed"
        );
    }

    #[test]
    fn probe_cancel_releases_slot() {
        let h = HealthManager::new();
        for _ in 0..FAIL_THRESHOLD {
            h.note_failure("a", 0);
        }
        let Decision::Probe(p) = h.decide("a", RECOVERY_WAIT_MS + 1) else {
            panic!()
        };
        drop(p); // 取消：未裁决
        assert!(
            matches!(h.decide("a", RECOVERY_WAIT_MS + 2), Decision::Probe(_)),
            "取消后名额归还，仍处 HalfOpen 可再探测"
        );
    }

    #[test]
    fn stale_probe_cannot_release_new_round() {
        let h = HealthManager::new();
        for _ in 0..FAIL_THRESHOLD {
            h.note_failure("a", 0);
        }
        // 第 1 轮半开：探测许可发出后经执行路径判失败 → 重新 Open
        let Decision::Probe(old) = h.decide("a", RECOVERY_WAIT_MS + 1) else {
            panic!()
        };
        h.note_failure("a", RECOVERY_WAIT_MS + 2);
        // 第 2 轮半开（新 gen）：新探测名额被领取
        let Decision::Probe(new) = h.decide("a", RECOVERY_WAIT_MS * 2 + 3) else {
            panic!()
        };
        assert!(
            matches!(h.decide("a", RECOVERY_WAIT_MS * 2 + 4), Decision::Skip),
            "新轮名额已占"
        );
        drop(old); // 旧轮 permit 晚到释放
        assert!(
            matches!(h.decide("a", RECOVERY_WAIT_MS * 2 + 5), Decision::Skip),
            "旧轮 permit 不得释放新轮探测名额"
        );
        drop(new);
        h.note_success("a");
        assert!(matches!(
            h.decide("a", RECOVERY_WAIT_MS * 2 + 6),
            Decision::Allow
        ));
    }

    #[test]
    fn late_probe_release_keeps_closed() {
        // 探测成功关闭后，旧 permit 晚到释放名额不得重开半开态
        let h = HealthManager::new();
        for _ in 0..FAIL_THRESHOLD {
            h.note_failure("a", 0);
        }
        let Decision::Probe(p) = h.decide("a", RECOVERY_WAIT_MS + 1) else {
            panic!()
        };
        h.note_success("a"); // 成功 → Closed
        drop(p); // 晚到释放
        assert!(matches!(
            h.decide("a", RECOVERY_WAIT_MS + 3),
            Decision::Allow
        ));
    }

    #[test]
    fn reset_clears_state() {
        let h = HealthManager::new();
        for _ in 0..FAIL_THRESHOLD {
            h.note_failure("a", 0);
        }
        h.reset("a");
        assert!(matches!(h.decide("a", 0), Decision::Allow), "重置后放行");
    }
}
