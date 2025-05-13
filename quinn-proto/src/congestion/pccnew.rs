use std::any::Any;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::sync::atomic::{AtomicI32, Ordering};
use std::i64::{self, MIN as S64_MIN};
use std::io::{BufWriter, Write};
use std::fs::OpenOptions;

use rand::Rng;

use super::{Controller, ControllerFactory, BASE_DATAGRAM_SIZE};
use crate::connection::RttEstimator;

/// Probing changes rate by 5% up and down of current rate
/// 


// 记录ID
// static ID_COUNTER: AtomicI32 = AtomicI32::new(0);
// latency默认值为900
// loss默认值为0
pub(super) const PCC_b: i64 = 0;
pub(super) const PCC_c: i64 = 11;
pub(super) const PCC_PROBING_EPS: u64 = 5;
pub(super) const PCC_PROBING_EPS_PART: u64 = 100;
pub(super) const USEC_PER_SEC: u64 = 1_000_000;
pub(super) const PCC_FACTOR: u64 = 1000; // scale for fractions, utilities, gradients, ...

pub(super) const PCC_MIN_RATE: u64 = 1024;
pub(super) const PCC_MIN_RATE_PACKETS_PER_RTT: u64 = 2;
pub(super) const PCC_INTERVAL_PER_BYTES: u64 =  BASE_DATAGRAM_SIZE;


pub(super) const PCC_GRAD_STEP_SIZE: u64 = 25; // default step size for gradient ascent
pub(super) const PCC_MAX_SWING_BUFFER: u64 = 2; // RTTs to dampen gradient ascent

pub(super) const PCC_LAT_INFL_FILTER: u64 = 30; // latency inflation below 3% is ignored

/// Rates must differ by at least 2% or gradients are very noisy.
pub(super) const PCC_MIN_RATE_DIFF_RATIO_FOR_GRAD: u64 = 20;

pub(super) const PCC_MIN_CHANGE_BOUND: i32 = 100; // first rate change: max 10%
pub(super) const PCC_CHANGE_BOUND_STEP: u64 = 70; // next changes can go up by 7%
pub(super) const PCC_MIN_AMP: i32 = 2; // amplifier for gradient ascent step size

/// Number of intervals for decision making
pub(super) const PCC_INTERVALS: usize = 4;

/// Whether to use probing strategy (can be toggled via feature flag)
pub(super) const USE_PROBING: bool = true;

/// Decision made by utility comparison or gradient
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PccDecision {
    RateUp,
    RateDown,
    RateStay,
}

impl Default for PccDecision {
    fn default() -> Self {
        PccDecision::RateStay
    }
}

///  Functions.
///
/// Note that these calculations are based on a count of cwnd as bytes,
/// not packets.
#[derive(Debug, Clone)]
pub struct PccInterval{
        /// 本间隔发送速率，Bps
        pub rate: u64,

        /// 接收间隔的开始时间
        pub recv_start: Instant,
        /// 接收间隔的结束时间
        pub recv_end: Instant,

        /// 发送间隔持续时间
        pub send_duration: Duration,
        /// 发送间隔的开始时间
        pub send_start: Instant,
        /// 发送间隔的结束时间
        pub send_end: Instant,
        /// 发送间隔是否结束
        pub send_ended: bool,  
        /// 最后一个发的包的序列号
        pub last_packet_seq: u64,
        /// 最后一个ack包的序列号
        pub last_acked_packet_seq: u64,
    
        /// RTT在本间隔开始和结束时的平滑值
        pub start_rtt: Duration,
        pub end_rtt: Duration,
    
        /// 本间隔开始前发送的（字节数
        pub bytes_sent: u64,
        
        /// 本间隔的效用
        pub utility: i64,
    
        /// 本间隔发送的丢失的（字节数
        pub lost: u64,
    
        /// 本间隔发送的（字节数
        pub delivered: u64,
}

impl Default for PccInterval {
    fn default() -> Self {
        Self {
            rate: 0,
            recv_start: Instant::now(),
            recv_end: Instant::now(),
            send_duration: Duration::from_micros(0),
            send_start: Instant::now(),
            send_end: Instant::now(),
            send_ended: false,
            last_packet_seq: 0,
            last_acked_packet_seq: 0,
            start_rtt: Duration::from_micros(0),
            end_rtt: Duration::from_micros(0),
            bytes_sent: 0,
            utility: S64_MIN,
            lost: 0,
            delivered: 0,
        }
    }
    
}

impl PccInterval {
    pub fn new(rate: u64) -> Self {
        Self {
            rate,
            recv_start: Instant::now(),
            recv_end: Instant::now(),
            send_duration: Duration::from_micros(0),
            send_start: Instant::now(),
            send_end: Instant::now(),
            send_ended: false,
            last_packet_seq: 0,
            last_acked_packet_seq: 0,
            start_rtt: Duration::from_micros(0),
            end_rtt: Duration::from_micros(0),
            bytes_sent: 0,
            utility: 0,
            lost: 0,
            delivered: 0,
        }
    }
}

/// PccVivace-New
#[derive(Debug, Clone)]
pub struct PccVivaceNew {
    /// 实现pcc配置
    config: Arc<PccVivaceNewConfig>,
    /// 间隔列表
    pub intervals: Vec<PccInterval>, // 用 Vec 管理动态数组

    /// 发送序列号
    pub send_index: usize,
    /// 接收序列号
    pub receive_index: usize,

    /// 发送速率Bps
    pub rate: u64,
    /// 最近一次发送速率Bps
    pub last_rate: u64,

    /// 启动模式
    pub start_mode: bool,
    /// 移动模式
    pub moving: bool,
    /// 丢包状态
    pub loss_state: bool,

    /// 是否等待
    pub wait: bool,
    /// 上次决策
    pub last_decision: PccDecision,

    // Debug helpers
    /// 调试用 唯一id
    pub id: i32,
    /// 调试用 决策次数
    pub decisions_count: i32,

    // 由于quic中包的数量不好数，用bytes
    /// 发送的字节数
    pub bytes_sent: u64,
    /// ack+丢包的字节数
    pub bytes_counted: u64,
    /// 剩余的字节数
    pub spare: u64,

    /// 信心放大器
    pub amplifier: i32,
    /// 摆动缓冲区
    pub swing_buffer: i32,
    /// 动态变化边界
    pub change_bound: i32,

    /// rust框架
    /// 当前的最大传输单元
    pub current_mtu: u64,
    /// 当前的拥塞窗口
    pub cwnd: u64,
    /// 当前的RTT
    pub rtt: Duration,
}

/// 用于自动生成 ID，可以作为全局 ID 分配器
static ID_GEN: AtomicI32 = AtomicI32::new(0);

impl PccVivaceNew {
    /// Construct a state using the given `config` and current time `now`
    pub fn new(config: Arc<PccVivaceNewConfig>) -> Self {
        // 分配intervals并初始化
        // let mut intervals = vec![PccInterval::default(); PCC_INTERVALS * 2];
        // intervals[0].utility = i64::MIN;

        // 生成唯一ID
        //let id = ID_COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut pcc= Self {
            config,
            // 接收和发送间隔各4个
            intervals: vec![PccInterval::new(50000); PCC_INTERVALS * 2],
            send_index: 0,
            receive_index: 0,
            rate: PCC_MIN_RATE * 512,
            last_rate: PCC_MIN_RATE * 512,
            start_mode: true,
            moving: false,
            loss_state: false,
            wait: false,
            last_decision: PccDecision::RateStay,
            id: ID_GEN.fetch_add(1, Ordering::Relaxed),
            decisions_count: 0,
            bytes_sent: 0,
            bytes_counted: 0,
            spare: 0,
            amplifier: PCC_MIN_AMP,
            swing_buffer: 0,
            change_bound: PCC_MIN_CHANGE_BOUND,
            current_mtu: BASE_DATAGRAM_SIZE as u64,
            cwnd: 20 * BASE_DATAGRAM_SIZE as u64,
            rtt: Duration::from_millis(1000),
        };

        // 执行 probing 初始化
        pcc.pcc_setup_intervals_probing();

        // 启动第一个 interval
        let rate = pcc.rate.clone();
        pcc.start_interval(rate);
        pcc
    }

    /******************
     * Intervals init *
     * ****************/
    /// 进入probing，为每个 interval 设置目标速率，并重置统计数据
    pub fn pcc_setup_intervals_probing(&mut self) {
        // 随机生成1字节
        let mut rng = rand::thread_rng();
        let rand_byte: u8 = rng.gen();
    
        // 计算 5% 上下浮动后的速率
        let rate_high = self.rate * (PCC_PROBING_EPS_PART + PCC_PROBING_EPS) / PCC_PROBING_EPS_PART;
        let rate_low = self.rate * (PCC_PROBING_EPS_PART - PCC_PROBING_EPS) / PCC_PROBING_EPS_PART;
    
        // 交替设置intervals的发送速率
        for i in (0..PCC_INTERVALS).step_by(2) {
            if ((rand_byte >> (i / 2)) & 1) != 0 {
                self.intervals[i].rate = rate_low;
                self.intervals[i + 1].rate = rate_high;
            } else {
                self.intervals[i].rate = rate_high;
                self.intervals[i + 1].rate = rate_low;
            }
            // 每个interval清空发送基准
            self.intervals[i].bytes_sent = 0;
            self.intervals[i + 1].bytes_sent = 0;
        }
    
        // 初始化 probing 状态
        self.send_index = 0;
        self.receive_index = 0;
        self.wait = false;
    }
    
    /// 根据当前发送interval的信息设置速率或重置信息
    /// bytes为发包基准
    /// event time为间隔开始时间
    /// sending rate为最小速率限制？
    pub fn start_interval(&mut self, sending_rate: u64) {
        let mut rate = self.rate;
    
        if !self.wait {
            if let Some(interval) = self.intervals.get_mut(self.send_index) {

                interval.lost = 0;
                interval.delivered = 0;
                
                interval.bytes_sent = 0;

                // 发送间隔开始的时间和结束的时间
                interval.send_start = Instant::now();
                interval.send_end = Instant::now();


                // 最后一个发的包的序列号
                interval.last_packet_seq = 0;
                // 最后一个ack包的序列号
                interval.last_acked_packet_seq = 0;

                interval.send_ended = false;
                interval.start_rtt = self.rtt;

                // 计算发送间隔的结束时间为一个rtt
                interval.send_duration = self.rtt;
    
                rate = interval.rate;
            }
        }
        
        // 保存速率调整
        self.rate = rate.max(PCC_MIN_RATE);
        self.rate = rate.min(sending_rate); //sk.sk_max_pacing_rate);
    
        //sk.sk_pacing_rate = rate;
        // 需要调整上面代码的实现吗？设置pacing rate
        self.pcc_set_cwnd();
    }

    /// 重置统计数据并设置仅一个监控间隔的目标速率
    pub fn pcc_setup_intervals_moving(&mut self) {
        // if let Some(interval) = self.intervals.get_mut(0) {
        //     interval.bytes_sent_base = 0;
        //     interval.rate = self.rate;
        // }
        self.intervals[0].bytes_sent = 0;
        if !self.moving{
            if self.intervals[1].utility < self.intervals[0].utility{
                self.intervals[0].utility = self.intervals[1].utility;
                self.last_rate = self.intervals[1].rate;
            }
        }
        self.intervals[0].rate = self.rate;
        self.send_index = 0;
        self.receive_index = 0;
        self.wait = false;
    }
    
    /*********************
     * Getters / Setters *
     * ******************/
    /// 获取rtt
    pub fn pcc_get_rtt(&mut self) -> Duration {
        // let mut rtt = Duration::from_micros(0);
        self.rtt
    }

    /// Initialize cwnd to support current pacing rate (but not less then 4 packets)
    /// 设置窗口，单位为字节，最小为4个基础datagram大小
    pub fn pcc_set_cwnd(&mut self) -> u64 {
        eprintln!("enter pcc_set_cwnd");
        // 速率单位为Bps
        let mut cwnd = self.rate;
        cwnd *= self.pcc_get_rtt().as_micros() as u64;
        //cwnd /= self.current_mtu as u64;

        cwnd /= USEC_PER_SEC;
        cwnd *= 2;
        cwnd = cwnd.max(4*BASE_DATAGRAM_SIZE as u64);
        eprintln!("set cwnd to : {:?}",cwnd);
        // 写入 cwnd 到文件
        let file = OpenOptions::new()
           .append(true)
           .create(true)
           .open("SDK_info/pcc-rate.txt")
           .expect("Failed to open file");
        let mut writer = BufWriter::new(file);
        writeln!(writer, "{:?}", self.rate).expect("Failed to write to file");

        cwnd
    }

    /**************************
     * intervals & sample:
     * was started, was ended,
     * find interval per sample
     * ************************/
     /// 判断 interval 是否结束
     /// 参数bytes_sent是当前interval累计发送的字节数
    pub fn send_interval_ended(&mut self, bytes_sent:u64, now:Instant, last_packet_number: u64) -> bool {
        //eprintln!("enter send interval ended,send index :{:?}, 
        //           interval last packet seq : {:?}, 
        //           sent = {:?}
        //           already sent bytes = {:?}", 
        //           self.send_index, 
        //           last_packet_number, 
        //           self.intervals[self.send_index].bytes_sent,
        //           bytes_sent,
        //        );
        
        self.intervals[self.send_index].last_packet_seq = last_packet_number;
        // interval 内发送的包数 = 当前累计发送的包数 - interval 开始时的基准值:bytes sent - base

        let bytes_sent = self.intervals[self.send_index].bytes_sent;// 或者 panic!("bad interval: base too large")

        if self.wait {
            // 如果在等待状态，直接返回
            eprintln!("still in wait state, send interval continue");
            return false;
        }

        if now - self.intervals[self.send_index].send_start < self.intervals[self.send_index].send_duration{
            // 如果当前时间距离 interval 开始时间小于发送间隔的持续时间，直接返回
            eprintln!("interval duration too short, send interval continue");
            return false;
        }

        // 如果发的字节数小于最小值
        if bytes_sent < PCC_INTERVAL_PER_BYTES {
            eprintln!("interval sent less than 1400B, send interval continue");
            return false;
        }

        // 区间发送结束
        eprintln!("send interval ended");
        self.intervals[self.send_index].send_ended = true;
        return true;
    }

    /// 判断是否结束接收
    // pub fn recive_interval_ended(&mut self, interval: &PccInterval) -> bool {
    //     interval.send_ended && interval.last_packet_seq <= interval.last_acked_packet_seq
    // }

    /// 开启一个新的 interval
    pub fn start_next_send_interval(&mut self) {
        eprintln!("started new send interval, send_index : {:?}", self.send_index + 1);
        self.send_index += 1;
        if self.send_index == PCC_INTERVALS || self.start_mode || self.moving {
            self.wait = true;
        }
    
        self.start_interval(self.rate);
    }
    
    /// 记录间隔开始和结束的时间和rtt、丢包发包数
    // pub fn pcc_update_interval(&mut self, interval: &mut PccInterval, event_time: Instant, rtt_us: Duration) {
    //     interval.recv_end = event_time; // tcp.tcp_mstamp;
    //     interval.end_rtt = rtt_us; // tcp.srtt_us;
    
    //     if interval.lost + interval.delivered == 0 {
    //         interval.recv_start = event_time; // tcp.tcp_mstamp;
    //         interval.start_rtt = rtt_us; // tcp.srtt_us;
    //     }
    
    //     interval.lost += self.lost_base;
    //     interval.delivered += self.delivered_base;
    // }
    
    /************************
     * Utility and decisions *
     * **********************/
    /// 计算 utility梯度
    pub fn pcc_calc_util_grad(&mut self, rate_1: i64, util_1: i64, rate_2: i64, util_2: i64) -> i64 {
        let rate_diff_ratio = PCC_FACTOR as i64 * (rate_2 - rate_1) / rate_1;

        if rate_diff_ratio.abs() < PCC_MIN_RATE_DIFF_RATIO_FOR_GRAD as i64 {
            return 0;
        }

        PCC_FACTOR as i64 * (util_2 - util_1) / (rate_2 - rate_1)
    }

    /// 计算基于延迟（完整的）utility
    pub fn pcc_calc_utility_vivace_latency(&mut self, interval_index: usize){//interval: &mut PccInterval,) {
        let mut loss_ratio: i64;
        //let delivered = interval.delivered;
        let delivered = self.intervals[interval_index].delivered;
        //let lost = interval.lost;
        let lost = self.intervals[interval_index].lost;
        let mss = self.current_mtu as i64;
        //let rate = interval.rate;
        let rate = self.intervals[interval_index].rate;
        let send_end = self.intervals[interval_index].send_end;
        let send_start = self.intervals[interval_index].send_start;
        let recv_end = self.intervals[interval_index].recv_end;
        let recv_start = self.intervals[interval_index].recv_start;
            eprintln!("send end {:?} , send start {:?}, receive end {:?}, receive start {:?}", 
                       send_end, send_start,recv_end,recv_start);
        let mut throughput = 0i64;
        let mut lat_infl = 0i64;
        let mut rtt_diff_thresh = 0i64;
    
        if send_end < send_start || recv_end < recv_start {
            eprintln!(" interval.send_end < interval.send_start) || interval.recv_end < interval.recv_start initial fault! ");
            return;
        }
	eprintln!("11111111");

        let send_dur = send_end - send_start;
        let recv_dur = recv_end - recv_start;
	eprintln!("22222222");
    
        if recv_dur.as_micros() > 0 {
            throughput = USEC_PER_SEC as i64 * delivered as i64 / recv_dur.as_micros() as i64;
        }
	eprintln!("33333333");
    
        if delivered == 0 {
            eprint!("{}: no packets delivered\n", self.id);
            self.intervals[interval_index].utility = 0;
            return;
        }
	
	let end_rtt = self.intervals[interval_index].end_rtt;
	let start_rtt = self.intervals[interval_index].start_rtt;
    
        let mut rtt_diff = Duration::ZERO;
	let mut rtt_sign = 1;
	if end_rtt > start_rtt{
	   rtt_diff = end_rtt - start_rtt;
	}else{
	   rtt_sign = -1;
	   rtt_diff = start_rtt - end_rtt;
	}
    	
	eprintln!("44444444");
        if throughput > 0 {
            rtt_diff_thresh = 2 * USEC_PER_SEC as i64 * mss / throughput;
        }
    
        if send_dur.as_micros() > 0 {
            // lat_infl: latency inflation，用于惩罚延迟升高, 延迟惩罚 = RTT 变化× 缩放 / 发送时长 。
            lat_infl = PCC_FACTOR as i64 * rtt_diff.as_micros() as i64 / send_dur.as_micros() as i64;
        }
    
        eprint!("{}: rate {} throughput {} lat_infl {} rtt_diff {} send_dur {} recv_dur {} lost {} delivered {}\n",
        self.id, rate, throughput, lat_infl, rtt_diff.as_micros(), send_dur.as_micros(), recv_dur.as_micros(), lost, delivered);
    
        if (rtt_diff.as_micros() as i128).abs() < rtt_diff_thresh as i128 {
            lat_infl = 0;
        }
        // 过滤无效RTT变化。
        // 如果 RTT 变化很小，则忽略。
        // 在启动模式下也忽略 RTT 增加（为了快速试探速率）。
        if lat_infl.abs() < PCC_LAT_INFL_FILTER as i64 {
            lat_infl = 0;
        }
    
        if lat_infl < 0 && self.start_mode {
            lat_infl = 0;
        }
    
        loss_ratio = if lost + delivered == 0 {
            0
        } else {
            (lost * PCC_FACTOR / (lost + delivered))as i64
        };
    
        if self.start_mode && loss_ratio < 100 {
            loss_ratio = 0;
        }
        eprintln!("rate is :{:?}, lat_infl is {:?}, loss_ratio is {:?}", rate, lat_infl, loss_ratio);
        let util = rate as i64 - (rate as i64 * (PCC_b * lat_infl * rtt_sign + PCC_c * loss_ratio)) / PCC_FACTOR as i64;

        self.intervals[interval_index].utility = util;
    }

    
    /// 获取决策
    /// 根据速率和效用的比较，决定是上调、下调还是保持当前速率
    pub fn pcc_get_decision(&mut self, new_rate: u64) -> PccDecision {
        if self.rate == new_rate {
            PccDecision::RateStay
        } else if self.rate < new_rate {
            PccDecision::RateUp
        } else {
            PccDecision::RateDown
        }
    }

    /// 根据效用变化和速率变化 决定速率
    pub fn pcc_decide_rate(&mut self) -> u64 {
        let run_1_res = self.intervals[0].utility > self.intervals[1].utility;
        let run_2_res = self.intervals[2].utility > self.intervals[3].utility;
    
        // did_agree: 是否两组结果一致
        let did_agree = !((run_1_res == run_2_res) ^ (self.intervals[0].rate == self.intervals[2].rate));
	eprintln!("u0 = {:?}, r0 = {:?}, u1 = {:?} ,r1 = {:?}, u2 = {:?}, r2 = {:?}, u3 = {:?} ,r3 = {:?}",
			self.intervals[0].utility,self.intervals[0].rate,self.intervals[1].utility,self.intervals[1].rate,
			self.intervals[2].utility,self.intervals[2].rate,self.intervals[3].utility,self.intervals[3].rate
		);
    // 如果一致
        if did_agree {
            
            if run_2_res {
                // 取 interval 2 的速率和效用
                self.last_rate = self.intervals[2].rate;
                self.intervals[0].utility = self.intervals[2].utility;
                self.intervals[2].rate
            } else {
                // 取 interval 3 的速率和效用
                self.last_rate = self.intervals[3].rate;
                self.intervals[0].utility = self.intervals[3].utility;
                self.intervals[3].rate
            }
        } else {
            // 如果不一致，返回当前速率
	    eprintln!("disagree, use old rate: {:?}",self.rate);
            self.rate
        }
    }

    /// 根据速率变化做决策
    pub fn pcc_decide(&mut self) {
        eprintln!("enter pcc decide");
        // drain(..) 是把 pcc.intervals 全部拿出来。
        // 遍历 intervals 的时候，pcc.intervals 已经是空的，所以遍历期间你可以随便 &mut pcc。
        // 遍历完后再把处理好的 intervals 放回去。
        // let mut intervals: Vec<_> = self.intervals.drain(..).collect();
        // for interval in intervals.iter_mut() {
        //     self.pcc_calc_utility_vivace_latency(interval);
        // }
        for i in 0..PCC_INTERVALS{
            self.pcc_calc_utility_vivace_latency(i);
        }

        //self.intervals = intervals;
    
        // 用两个速率测试对来决定是否改变速率
        let new_rate = self.pcc_decide_rate();
    
        if new_rate != self.rate {
            // 如果速率需要变化，进入 moving 状态
            eprintln!(
                "{} decide: on new rate {} {} ({})",
                self.id,
                if self.rate < new_rate  { 1 } else { 0 },
                new_rate,
                self.decisions_count,
            );
            self.moving = true;
            self.pcc_setup_intervals_moving();
        } else {
            // 如果速率不需要变化，进入 probing 状态
            eprintln!(
                "{} decide: stay {} ({})",
                self.id,
                self.rate,
                self.decisions_count,
            );
            self.pcc_setup_intervals_probing();
        }
    
        self.rate = new_rate;
        self.start_interval(self.rate);
        self.decisions_count += 1;
    }
    
    /// 如果速率连续朝同一个方向变化（一直升 or 一直降）→ 增加步长（更激进）
    pub fn pcc_update_step_params(&mut self, step: i64) {
        if (step > 0) == (self.rate > self.last_rate) {
            // 方向一致，信心放大器（amplifier）增加
		    // pcc->swing_buffer初始化为0
            if self.swing_buffer > 0 {
                self.swing_buffer -= 1;
            } else {
                self.amplifier += 1;
            }
        } else {
            // 方向不一致，信心放大器（amplifier）重置，max swing buffer默认为2
            self.swing_buffer = (self.swing_buffer + 1).min(PCC_MAX_SWING_BUFFER.try_into().unwrap());
            self.amplifier = PCC_MIN_AMP;
            self.change_bound = PCC_MIN_CHANGE_BOUND;
        }
    }

    /// 动态变化边界，限制速率变化的最大幅度
    pub fn pcc_apply_change_bound(&mut self, step: i64) -> i64 {
        if self.rate == 0 {
            return step;
        }
        
        // 取步长的符号
        let step_sign = if step > 0 { 1 } else { -1 };
        let mut step_abs = step.abs();
    
        // pcc_factor: 比例因子，初始化是 1000
        let change_ratio = (PCC_FACTOR as i64 * step_abs) / self.rate as i64;
        
        // 如果这个变化比率超过了100，也就是step超过了基础速率的10%
        if change_ratio > i64::from(self.change_bound) {
            // 超出变化上限：限制步长为 change_bound 百分比
            step_abs = ((self.rate * self.change_bound as u64) / PCC_FACTOR) as i64;
            eprintln!(
                "bound {} rate {} step {}",
                self.change_bound, self.rate, step_abs
            );
            // // 每次变化都增加step的上限，步长为7%
            self.change_bound += PCC_CHANGE_BOUND_STEP as i32;
        } else {
            // 没超过变化上限：重置 change_bound
            self.change_bound = PCC_MIN_CHANGE_BOUND;
        }
    
        step_sign * step_abs
    }

    /// 决策速率变化步长等
    pub fn pcc_decide_rate_moving(&mut self) -> u64 {
        //let interval = &mut self.intervals[0].clone();
        let prev_utility = self.intervals[0].utility;

        // 更新当前interval的效用
        self.pcc_calc_utility_vivace_latency(0);
        let utility = self.intervals[0].utility;
    
        eprintln!(
            "{} mv: pr {} pu {} nr {} nu {}",
            self.id, self.last_rate, prev_utility, self.rate, utility
        );
    
        // 计算效用梯度
        let grad = self.pcc_calc_util_grad(
            self.rate as i64,
            utility as i64,
            self.last_rate as i64,
            prev_utility as i64,
        );
    
        // 梯度上升，初步步长 = grad * 步长因子
        let mut step = grad * PCC_GRAD_STEP_SIZE as i64;
    
        // 根据连续变化方向，更新放大器
        self.pcc_update_step_params(step);
    
        // 乘以信心放大器
        step *= self.amplifier as i64;
        step /= PCC_FACTOR as i64; // scale back
    
        // 限制最大步长（动态变化边界）
        step = self.pcc_apply_change_bound(step);
    
        // 计算最小步长，避免梯度太小导致噪声
        let mut min_step = (self.rate as i64 * PCC_MIN_RATE_DIFF_RATIO_FOR_GRAD as i64) / PCC_FACTOR as i64;
        min_step = min_step * 11 / 10; // 稍微放大一点
    
        // 保证步长不能太小
        if step >= 0 && step < min_step {
            step = min_step;
        } else if step < 0 && step > -min_step {
            step = -min_step;
        }
    
        println!(
            "{} mv: grad {} step {} amp {} min_step {}",
            self.id, grad, step, self.amplifier, min_step
        );
    
        // 返回新的速率
        ((self.rate as i64 + step).max(1) as u32).into() // 防止返回0
    }
    
    /// 决策移动速率
    pub fn pcc_decide_moving(&mut self,) {
        // 计算移动阶段的新速率
        let mut new_rate = self.pcc_decide_rate_moving();
        let decision = self.pcc_get_decision(new_rate);
        let last_decision = self.last_decision;
    
        // 计算最小速率要求：最小一个RTT能发2个包
        let packet_min_rate = (USEC_PER_SEC as i64
            * PCC_MIN_RATE_PACKETS_PER_RTT as i64
            * self.current_mtu as i64)
            / self.pcc_get_rtt().as_micros() as i64;
        new_rate = new_rate.max(packet_min_rate.try_into().unwrap());
    
        // 更新 last_rate 和当前速率
        self.last_rate = self.rate;
        eprintln!(
            "{} moving: new rate {} ({}) old rate {}",
            self.id, new_rate, self.decisions_count, self.last_rate
        );
        self.rate = new_rate ;
    
        // 如果决策方向改变
        if decision != last_decision {
            if USE_PROBING {
                self.moving = false;
                self.pcc_setup_intervals_probing();
            }
            else {
                self.pcc_setup_intervals_moving();
            }
        } else {
            self.pcc_setup_intervals_moving();
        }
    
        self.start_interval(self.rate);
    }

    /// 慢启动过程
    pub fn pcc_decide_slow_start(&mut self) {
        // 不能重复做可变引用，所以加上了clone
        // let interval = &mut self.intervals[0].clone();
    
        // 保存之前效用
        let prev_utility = self.intervals[0].utility;
    
        // 计算新的效用
        self.pcc_calc_utility_vivace_latency(0);
        let utility = self.intervals[0].utility;

        eprintln!("prev utility :{:?}, current utility: {:?}", prev_utility, utility);
    
        // 计算调整后的效用，用来判断是否继续加速
        let adjust_utility = utility
            * if utility > 0 { 1000 } else { 750 }
            / self.rate as i64;
        let prev_adjust_utility = prev_utility
            * if prev_utility > 0 { 750 } else { 1000 }
            / self.last_rate as i64;
    
        eprintln!(
            "{}: start mode: r {} u {} pr {} pu {}",
            self.id, self.rate, utility, self.last_rate, prev_utility
        );
    
        // 如果效用增长达标
        if adjust_utility > prev_adjust_utility {
            self.last_rate = self.rate;
    
            // 估算一下能加速的 extra_rate
            let mut extra_rate = self.intervals[0].delivered; //  * self.current_mtu;
            extra_rate = extra_rate.min((self.rate / 2).try_into().unwrap());
    
            // 增大速率
            self.rate += extra_rate as u64;
            self.intervals[0].utility = utility;
            self.intervals[0].rate = self.rate;
            self.send_index = 0;
            self.receive_index = 0;
            self.wait = false;
        } else {
            // 结束慢启动
            let tmp_rate = self.last_rate;
            self.last_rate = self.rate;
            self.rate = tmp_rate;
            self.start_mode = false;
    
            eprintln!("{}: start mode ended", self.id);
    
            
            if USE_PROBING {
                self.pcc_setup_intervals_probing();
            }
            else {
                self.moving = true;
                self.pcc_setup_intervals_moving();
            }
        }
    
        self.start_interval(self.rate);
    }
    
}

impl Controller for PccVivaceNew {
    /// 发包
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet_number: u64) {

        eprintln!("pcc on sent");

        eprintln!("wait state {:?},
                   send index {:?}, 
                   last packet seq {:?}, 
                   already sent bytes: {:?}",
                   self.wait,
                   self.send_index, 
                   last_packet_number, 
                   self.intervals[self.send_index].bytes_sent);

        // 如果不用等待，那就继续往当前 interval 里写数据
        if !self.wait {

            eprintln!("no need to wait, record packet number, latest packet sent :{:?}", last_packet_number);

            if self.intervals[self.send_index].bytes_sent == 0{
                self.intervals[self.send_index].send_start = now;
                self.intervals[self.send_index].send_end = self.intervals[self.send_index].send_start;
            }

            self.intervals[self.send_index].last_packet_seq = last_packet_number;
            self.intervals[self.send_index].bytes_sent += bytes;

            // 更新当前 interval 的最大发送 packet number，并判断是否到了interval结束时间
            let is_end = self.send_interval_ended(self.intervals[self.send_index].bytes_sent, Instant::now(), last_packet_number);
            if is_end {
                eprintln!("send ended, start new interval");
                // 记录interval发送结束时间
                let interval = &mut self.intervals[self.send_index];
                interval.send_end = now;
                // 开启下一个新的interval
                self.start_next_send_interval();
            }
        }
        
    }

    fn on_ack(
        &mut self,
        now: Instant,
        _sent: Instant,
        bytes: u64,
        _app_limited: bool,
        rtt: &RttEstimator,
    ) {
        //eprintln!("pcc on acks");
        // 写入 RTT 到文件
        let file = OpenOptions::new()
        .append(true)
        .create(true)
        .open("SDK_info/quic-rtt.txt")
        .expect("Failed to open file");
        let mut writer = BufWriter::new(file);
        writeln!(writer, "{:?}", rtt.get_latest()).expect("Failed to write to file");

        // 更新rtt？？
        // interval的开始rtt和结束rtt
        self.rtt = rtt.get_latest();

        // 如果是第一次收到ack
        // 记录开始时间和开始rtt
        if self.intervals[self.receive_index].delivered + self.intervals[self.receive_index].lost == 0 {
            eprintln!("receive interval {:?} firtly receive ack", self.receive_index);
            self.intervals[self.receive_index].recv_start = now;
            self.intervals[self.receive_index].recv_end = self.intervals[self.receive_index].recv_start;
            self.intervals[self.receive_index].start_rtt = rtt.get_latest();
        }

        // 更新ack+丢包字节数
        self.bytes_counted += bytes;
        // 本间隔ack的数据
        self.intervals[self.receive_index].delivered += bytes;

        eprintln!("current rtt :{:?}, bytes acked:{:?}",self.rtt, self.intervals[self.receive_index].delivered);
    
    }

    fn on_end_acks(
            &mut self,
            now: Instant,
            _in_flight: u64,
            _app_limited: bool,
            largest_packet_num_acked: Option<u64>,
    ) {
        eprintln!("pcc on end acks, latest packet acked: {:?}", largest_packet_num_acked);

        let index = self.receive_index;
        let interval = &mut self.intervals[index];
        interval.last_acked_packet_seq = largest_packet_num_acked.unwrap_or(0);

        // 确认当前 interval 是否已完整收到 ack；
        eprintln!("interval last_packet_seq :{:?}, interval last_acked_packet_seq :{:?}",interval.last_packet_seq, interval.last_acked_packet_seq);
        if interval.send_ended && interval.last_packet_seq <= interval.last_acked_packet_seq {
            eprintln!("receive interval ended");
            // 记录结束的时间
            self.intervals[self.receive_index].recv_end = now;
            // 结束了就更新receive序列号
            self.receive_index += 1;
            // 初始化为true
            if self.start_mode{
                eprintln!("decide slow start");
                self.pcc_decide_slow_start();
            // false
            } else if self.moving {
                eprintln!("pcc decide moving");
                self.pcc_decide_moving();
            }else if self.receive_index == PCC_INTERVALS {
                eprintln!("index reach 4, can make decision");
                self.pcc_decide();
            }
        }
        
    }

    fn on_congestion_event(
        &mut self,
        _now: Instant,
        _sent: Instant,
        _is_persistent_congestion: bool,
        lost_bytes: u64,
    ) {
        // 丢包统计
        //self.loss_state = true;
        //self.lost_base += lost_bytes;
        self.intervals[self.receive_index].lost += lost_bytes;
        self.bytes_counted += lost_bytes;

        eprintln!("pcc on congestion event, lost bytes:{:?}, receive interval losts :{:?}", 
                    lost_bytes, self.intervals[self.receive_index].lost);


    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.current_mtu = new_mtu as u64;
        // self.window = self.window.max(self.minimum_window());
    }

    fn window(&self) -> u64 {
        eprintln!("enter pcc_set_cwnd");
        // 速率单位为Bps
        let mut cwnd = self.rate;
        cwnd *= self.rtt.as_micros() as u64;
        //cwnd /= self.current_mtu as u64;

        cwnd /= USEC_PER_SEC;
        cwnd *= 2;
        cwnd = cwnd.max(4*BASE_DATAGRAM_SIZE as u64);
        cwnd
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

/// Configuration for the `Cubic` congestion controller
#[derive(Debug, Clone)]
pub struct PccVivaceNewConfig {
    initial_window: u64,
}

impl PccVivaceNewConfig {
    /// Default limit on the amount of outstanding data in bytes.
    ///
    /// Recommended value: `min(10 * max_datagram_size, max(2 * max_datagram_size, 14720))`
    pub fn initial_window(&mut self, value: u64) -> &mut Self {
        self.initial_window = value;
        self
    }
}

impl Default for PccVivaceNewConfig {
    fn default() -> Self {
        Self {
            initial_window: 20 * BASE_DATAGRAM_SIZE as u64,
        }
    }
}

impl ControllerFactory for PccVivaceNewConfig {
    fn build(self: Arc<Self>, _now: Instant, _current_mtu: u16) -> Box<dyn Controller> {
        Box::new(PccVivaceNew::new(self))
    }
}
