//! Send buffer for SRT ARQ (Automatic Repeat reQuest)
//!
//! Stores recently sent data packets so they can be retransmitted when
//! a NAK (negative acknowledgement) is received from the peer.

use std::collections::VecDeque;
use bytes::Bytes;

/// A sent packet stored for potential retransmission
#[derive(Clone, Debug)]
pub struct SentPacket {
    /// SRT sequence number
    pub sequence_number: u32,
    /// Original payload
    pub payload: Bytes,
    /// Timestamp when packet was sent (microseconds)
    pub send_time_us: u64,
    /// Number of times this packet has been retransmitted
    pub retransmit_count: u32,
}

/// Circular buffer of sent packets for ARQ retransmission
pub struct SendBuffer {
    /// Ring buffer of sent packets
    packets: VecDeque<SentPacket>,
    /// Sequence number of the oldest packet in buffer
    base_seq: u32,
    /// Maximum number of packets to retain
    max_size: usize,
}

impl SendBuffer {
    /// Create a new send buffer with the given capacity
    pub fn new(max_size: usize) -> Self {
        Self {
            packets: VecDeque::with_capacity(max_size),
            base_seq: 0,
            max_size,
        }
    }

    /// Store a sent packet for potential retransmission
    pub fn push(&mut self, seq: u32, payload: Bytes, send_time_us: u64) {
        if self.packets.is_empty() {
            self.base_seq = seq;
        }

        // Evict oldest if buffer is full
        while self.packets.len() >= self.max_size {
            self.packets.pop_front();
            self.base_seq = self.base_seq.wrapping_add(1);
        }

        self.packets.push_back(SentPacket {
            sequence_number: seq,
            payload,
            send_time_us,
            retransmit_count: 0,
        });
    }

    /// Retrieve a packet for retransmission by sequence number
    ///
    /// Returns None if the packet has been evicted from the buffer.
    pub fn get_for_retransmit(&mut self, seq: u32) -> Option<&SentPacket> {
        let offset = seq.wrapping_sub(self.base_seq) as usize;
        if offset < self.packets.len() {
            let pkt = &mut self.packets[offset];
            if pkt.sequence_number == seq {
                pkt.retransmit_count += 1;
                return Some(pkt);
            }
        }
        None
    }

    /// Acknowledge all packets up to (and including) the given sequence number
    ///
    /// Removes acknowledged packets from the buffer.
    pub fn ack_up_to(&mut self, ack_seq: u32) {
        while let Some(front) = self.packets.front() {
            if is_seq_before_or_equal(front.sequence_number, ack_seq) {
                self.packets.pop_front();
                self.base_seq = self.base_seq.wrapping_add(1);
            } else {
                break;
            }
        }
    }

    /// Number of packets currently in the buffer
    pub fn len(&self) -> usize {
        self.packets.len()
    }

    /// Whether the buffer is empty
    pub fn is_empty(&self) -> bool {
        self.packets.is_empty()
    }
}

/// Check if sequence number `a` is before or equal to `b` (handling wrap-around)
fn is_seq_before_or_equal(a: u32, b: u32) -> bool {
    let diff = b.wrapping_sub(a);
    diff < 0x80000000 // Less than half the sequence space
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_push_and_get() {
        let mut buf = SendBuffer::new(100);
        buf.push(0, Bytes::from_static(b"hello"), 1000);
        buf.push(1, Bytes::from_static(b"world"), 2000);

        let pkt = buf.get_for_retransmit(0);
        assert!(pkt.is_some());
        assert_eq!(pkt.unwrap().payload.as_ref(), b"hello");
        assert_eq!(pkt.unwrap().retransmit_count, 1);
    }

    #[test]
    fn test_get_nonexistent() {
        let mut buf = SendBuffer::new(100);
        buf.push(0, Bytes::from_static(b"data"), 1000);
        assert!(buf.get_for_retransmit(5).is_none());
    }

    #[test]
    fn test_ack_removes_packets() {
        let mut buf = SendBuffer::new(100);
        for i in 0..5 {
            buf.push(i, Bytes::from(vec![i as u8]), i as u64 * 1000);
        }
        assert_eq!(buf.len(), 5);

        buf.ack_up_to(2);
        assert_eq!(buf.len(), 2); // packets 3, 4 remain
        assert!(buf.get_for_retransmit(0).is_none());
        assert!(buf.get_for_retransmit(3).is_some());
    }

    #[test]
    fn test_eviction_on_full() {
        let mut buf = SendBuffer::new(3);
        for i in 0..5 {
            buf.push(i, Bytes::from(vec![i as u8]), i as u64 * 1000);
        }
        assert_eq!(buf.len(), 3);
        // Oldest packets (0, 1) should be evicted
        assert!(buf.get_for_retransmit(0).is_none());
        assert!(buf.get_for_retransmit(1).is_none());
        assert!(buf.get_for_retransmit(2).is_some());
    }

    #[test]
    fn test_sequence_wrap_around() {
        let base = u32::MAX - 1;
        assert!(is_seq_before_or_equal(base, base.wrapping_add(1)));
        assert!(is_seq_before_or_equal(base, base.wrapping_add(2)));
        assert!(!is_seq_before_or_equal(base.wrapping_add(2), base));
    }
}
