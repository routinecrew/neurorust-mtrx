//! SRT congestion control
//!
//! Implements RTT tracking and live-mode sending rate control.

use std::time::Instant;

/// RTT estimator using exponential weighted moving average
pub struct RttEstimator {
    /// Smoothed RTT in microseconds
    srtt_us: u64,
    /// RTT variance in microseconds
    rttvar_us: u64,
    /// Number of RTT samples collected
    sample_count: u64,
}

impl RttEstimator {
    /// Create a new RTT estimator
    pub fn new() -> Self {
        Self {
            srtt_us: 100_000, // Initial estimate: 100ms
            rttvar_us: 50_000,
            sample_count: 0,
        }
    }

    /// Update RTT estimate with a new sample (in microseconds)
    pub fn update(&mut self, rtt_us: u64) {
        self.sample_count += 1;

        if self.sample_count == 1 {
            self.srtt_us = rtt_us;
            self.rttvar_us = rtt_us / 2;
            return;
        }

        // RFC 6298 EWMA
        let diff = rtt_us.abs_diff(self.srtt_us);

        self.rttvar_us = (3 * self.rttvar_us + diff) / 4;
        self.srtt_us = (7 * self.srtt_us + rtt_us) / 8;
    }

    /// Get the smoothed RTT in microseconds
    pub fn srtt_us(&self) -> u64 {
        self.srtt_us
    }

    /// Get the RTO (retransmission timeout) in microseconds
    pub fn rto_us(&self) -> u64 {
        let rto = self.srtt_us + 4 * self.rttvar_us;
        rto.clamp(100_000, 10_000_000) // Clamp to 100ms..10s
    }
}

impl Default for RttEstimator {
    fn default() -> Self {
        Self::new()
    }
}

/// Live mode congestion controller
///
/// In SRT live mode, the sending rate is determined by the input rate.
/// The controller provides packet pacing to avoid bursts.
pub struct LiveCongestionControl {
    /// RTT estimator
    pub rtt: RttEstimator,
    /// Maximum bandwidth in bytes per second (0 = unlimited)
    max_bw: u64,
    /// Time of last packet sent
    last_send: Option<Instant>,
    /// Estimated input rate in bytes per second
    input_rate_bps: u64,
    /// Bytes sent in current measurement window
    window_bytes: u64,
    /// Start of current measurement window
    window_start: Instant,
}

impl LiveCongestionControl {
    /// Create a new live congestion controller
    pub fn new(max_bw: u64) -> Self {
        Self {
            rtt: RttEstimator::new(),
            max_bw,
            last_send: None,
            input_rate_bps: 0,
            window_bytes: 0,
            window_start: Instant::now(),
        }
    }

    /// Record a packet being sent and update rate estimation
    pub fn on_packet_sent(&mut self, size: usize) {
        self.last_send = Some(Instant::now());
        self.window_bytes += size as u64;

        // Update input rate every second
        let elapsed = self.window_start.elapsed();
        if elapsed.as_secs() >= 1 {
            self.input_rate_bps =
                self.window_bytes * 1_000_000 / elapsed.as_micros().max(1) as u64;
            self.window_bytes = 0;
            self.window_start = Instant::now();
        }
    }

    /// Check if sending is allowed (basic rate limiting)
    pub fn can_send(&self) -> bool {
        if self.max_bw == 0 {
            return true;
        }
        self.input_rate_bps < self.max_bw
    }

    /// Get the estimated input rate in bytes per second
    pub fn input_rate_bps(&self) -> u64 {
        self.input_rate_bps
    }

    /// Update RTT with a new sample
    pub fn update_rtt(&mut self, rtt_us: u64) {
        self.rtt.update(rtt_us);
    }
}

impl Default for LiveCongestionControl {
    fn default() -> Self {
        Self::new(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rtt_estimator_initial() {
        let rtt = RttEstimator::new();
        assert_eq!(rtt.srtt_us(), 100_000);
    }

    #[test]
    fn test_rtt_estimator_update() {
        let mut rtt = RttEstimator::new();
        rtt.update(50_000);
        assert_eq!(rtt.srtt_us(), 50_000); // First sample sets directly

        rtt.update(60_000);
        // EWMA: (7*50000 + 60000) / 8 = 51250
        assert_eq!(rtt.srtt_us(), 51250);
    }

    #[test]
    fn test_rtt_rto_bounds() {
        let mut rtt = RttEstimator::new();
        rtt.update(1000); // Very low RTT
        assert!(rtt.rto_us() >= 100_000, "RTO should be at least 100ms");

        let mut rtt2 = RttEstimator::new();
        rtt2.update(50_000_000); // Very high RTT
        assert!(rtt2.rto_us() <= 10_000_000, "RTO should be at most 10s");
    }

    #[test]
    fn test_live_cc_unlimited() {
        let cc = LiveCongestionControl::new(0);
        assert!(cc.can_send());
    }

    #[test]
    fn test_live_cc_rate_tracking() {
        let mut cc = LiveCongestionControl::new(0);
        cc.on_packet_sent(1500);
        assert_eq!(cc.input_rate_bps(), 0); // Not enough time elapsed
    }
}
