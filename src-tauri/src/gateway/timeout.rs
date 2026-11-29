//! 分层超时策略（GW-06 修复面）。
//!
//! 纪律（任务书 2.2）：共享 Client 上不设总超时，`reqwest::ClientBuilder::timeout()`
//! 是从建连到响应体结束的总时长，会误杀长流。超时全部 per-request 施加：
//!   - 首包：包住 `.send()`，语义是等上游响应头；
//!   - 流式静默：每次成功读到 chunk 重置计时；
//!   - 非流式总：覆盖响应头 + 完整 body 读取；
//!   - 建连：Client 级 connect_timeout（唯一 Client 级项）。
//!
//! 各层超时产生不同的内部错误类别（UpstreamError），指标分别计数。

use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub struct Timeouts {
    /// 建连上限（Client 级 connect_timeout）
    pub connect_secs: u64,
    /// 首包（等待响应头）上限
    pub first_byte_secs: u64,
    /// 流式静默上限（每收到一个数据块重置）
    pub stream_idle_secs: u64,
    /// 非流式总上限（响应头 + 完整 body）
    pub nonstream_total_secs: u64,
    /// 非流式成功响应体上限（超过明确报错，不静默截断，GW-10）
    pub max_body_bytes: u64,
    /// 错误响应体上限
    pub max_error_body_bytes: u64,
    /// 流式首事件 priming 字节上限
    pub prime_max_bytes: usize,
    /// 流式首事件 priming 等待上限
    pub prime_max_wait_ms: u64,
}

impl Default for Timeouts {
    fn default() -> Self {
        Timeouts {
            connect_secs: 30,
            first_byte_secs: 60,
            stream_idle_secs: 120,
            nonstream_total_secs: 600,
            max_body_bytes: 64 * 1024 * 1024,
            max_error_body_bytes: 4 * 1024 * 1024,
            prime_max_bytes: 64 * 1024,
            prime_max_wait_ms: 10_000,
        }
    }
}

impl Timeouts {
    pub fn connect(&self) -> Duration {
        Duration::from_secs(self.connect_secs)
    }
    pub fn first_byte(&self) -> Duration {
        Duration::from_secs(self.first_byte_secs)
    }
    pub fn stream_idle(&self) -> Duration {
        Duration::from_secs(self.stream_idle_secs)
    }
    pub fn nonstream_total(&self) -> Duration {
        Duration::from_secs(self.nonstream_total_secs)
    }
    pub fn prime_wait(&self) -> Duration {
        Duration::from_millis(self.prime_max_wait_ms)
    }

    /// 测试用短超时集（全链路 mock 回归用，不进生产路径）
    pub fn for_tests() -> Timeouts {
        Timeouts {
            connect_secs: 3,
            first_byte_secs: 2,
            stream_idle_secs: 1,
            nonstream_total_secs: 5,
            max_body_bytes: 64 * 1024 * 1024,
            max_error_body_bytes: 4 * 1024 * 1024,
            prime_max_bytes: 64 * 1024,
            prime_max_wait_ms: 1_500,
        }
    }
}
