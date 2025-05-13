use std::any::Any;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{Controller, ControllerFactory, BASE_DATAGRAM_SIZE};
use crate::connection::RttEstimator;
use std::cmp;
use std::io::{BufWriter, Write};
use std::fs::OpenOptions;

/// Configuration for the `Udp` congestion controller
#[derive(Debug, Clone)]
pub struct UdpConfig {
    initial_window: u64,
}

impl UdpConfig {
    /// Default limit on the amount of outstanding data in bytes.
    ///
    /// Recommended value: `min(10 * max_datagram_size, max(2 * max_datagram_size, 14720))`
    pub fn initial_window(&mut self, value: u64) -> &mut Self {
        self.initial_window = value;
        self
    }
}

impl Default for UdpConfig {
    fn default() -> Self {
        Self {
            initial_window: u64::MAX, // 设置初始窗口为最大值
        }
    }
}

/// The Udp implementation without congestion control
#[derive(Debug, Clone)]
pub struct Udp {
    config: Arc<UdpConfig>,
    /// Maximum number of bytes in flight that may be sent.
    window: u64,
    current_mtu: u64,
}

impl Udp {
    /// Construct a state using the given `config` and current time `now`
    pub fn new(config: Arc<UdpConfig>, _now: Instant, current_mtu: u16) -> Self {
        Self {
            window: config.initial_window,
            config,
            current_mtu: current_mtu as u64,
        }
    }
}

impl Controller for Udp {
    fn on_ack(
        &mut self,
        _now: Instant,
        _sent: Instant,
        _bytes: u64,
        _app_limited: bool,
        _rtt: &RttEstimator,
    ) {
        // 写入 RTT 到文件
        let file = OpenOptions::new()
           .append(true)
           .create(true)
           .open("SDK_info/quic-rtt.txt")
           .expect("Failed to open file");
        let mut writer = BufWriter::new(file);
        writeln!(writer, "{:?}", _rtt.get_latest()).expect("Failed to write to file");

        // 不进行任何拥塞控制操作
    }

    fn on_congestion_event(
        &mut self,
        _now: Instant,
        _sent: Instant,
        _is_persistent_congestion: bool,
        _lost_bytes: u64,
    ) {
        // 不进行任何拥塞控制操作
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.current_mtu = new_mtu as u64;
        // 不限制窗口大小
    }

    fn window(&self) -> u64 {
        self.window
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        self.config.initial_window
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn pacing_window(&self) -> u64 {
        self.window()
    }
}

impl ControllerFactory for UdpConfig {
    fn build(self: Arc<Self>, now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        Box::new(Udp::new(self, now, current_mtu))
    }
}
    