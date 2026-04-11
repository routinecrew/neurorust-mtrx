//! RTSP transport layer -- TCP interleaved and UDP unicast modes
//!
//! Manages per-track transport selection and UDP port allocation.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::UdpSocket;
use tokio::sync::Mutex;

/// Transport mode for a single track
#[derive(Debug)]
pub enum TransportMode {
    /// RTP/RTCP over TCP (interleaved)
    TcpInterleaved {
        /// RTP channel number
        rtp_ch: u8,
        /// RTCP channel number
        rtcp_ch: u8,
    },
    /// RTP/RTCP over UDP (unicast)
    UdpUnicast {
        /// Client's RTP port
        client_rtp_port: u16,
        /// Client's RTCP port
        client_rtcp_port: u16,
        /// Client address
        client_addr: SocketAddr,
        /// Server-side RTP socket
        server_rtp: Arc<UdpSocket>,
        /// Server-side RTCP socket
        server_rtcp: Arc<UdpSocket>,
        /// Server RTP port
        server_rtp_port: u16,
        /// Server RTCP port
        server_rtcp_port: u16,
    },
}

impl TransportMode {
    /// Returns true if this is a TCP interleaved transport
    pub fn is_tcp(&self) -> bool {
        matches!(self, TransportMode::TcpInterleaved { .. })
    }

    /// Returns true if this is a UDP unicast transport
    pub fn is_udp(&self) -> bool {
        matches!(self, TransportMode::UdpUnicast { .. })
    }
}

/// Manages UDP port allocation for RTSP sessions
pub struct TransportManager {
    /// Configured port range for UDP allocation
    port_range: (u16, u16),
    /// Currently allocated ports
    allocated: Mutex<HashSet<u16>>,
}

impl TransportManager {
    /// Create a new transport manager with the given port range
    pub fn new(port_range: (u16, u16)) -> Self {
        Self {
            port_range,
            allocated: Mutex::new(HashSet::new()),
        }
    }

    /// Create with default port range (8000-8100)
    pub fn with_defaults() -> Self {
        Self::new((8000, 8100))
    }

    /// Allocate a pair of UDP ports (RTP + RTCP) and bind sockets
    ///
    /// Returns (rtp_socket, rtcp_socket, rtp_port, rtcp_port).
    /// RTP uses an even port, RTCP uses the next odd port.
    pub async fn allocate_udp_pair(
        &self,
    ) -> anyhow::Result<(Arc<UdpSocket>, Arc<UdpSocket>, u16, u16)> {
        let mut allocated = self.allocated.lock().await;
        let (start, end) = self.port_range;

        // Find an available even port (RTP uses even, RTCP uses odd)
        let mut port = start;
        if port % 2 != 0 {
            port += 1;
        }

        while port < end {
            if !allocated.contains(&port) && !allocated.contains(&(port + 1)) {
                // Try to bind both ports
                let rtp_addr = format!("0.0.0.0:{}", port);
                let rtcp_addr = format!("0.0.0.0:{}", port + 1);

                match (
                    UdpSocket::bind(&rtp_addr).await,
                    UdpSocket::bind(&rtcp_addr).await,
                ) {
                    (Ok(rtp_sock), Ok(rtcp_sock)) => {
                        allocated.insert(port);
                        allocated.insert(port + 1);
                        return Ok((
                            Arc::new(rtp_sock),
                            Arc::new(rtcp_sock),
                            port,
                            port + 1,
                        ));
                    }
                    _ => {
                        // Port in use by another process, try next pair
                    }
                }
            }
            port += 2;
        }

        anyhow::bail!("no available UDP port pair in range {}-{}", start, end)
    }

    /// Release a pair of allocated ports
    pub async fn release_ports(&self, rtp_port: u16, rtcp_port: u16) {
        let mut allocated = self.allocated.lock().await;
        allocated.remove(&rtp_port);
        allocated.remove(&rtcp_port);
    }

    /// Get the number of currently allocated port pairs
    pub async fn allocated_count(&self) -> usize {
        self.allocated.lock().await.len() / 2
    }
}

/// Per-track transport info stored in session
#[derive(Debug)]
pub struct TrackTransport {
    /// Track ID
    pub track_id: u8,
    /// Transport mode
    pub mode: TransportMode,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_transport_mode_is_tcp() {
        let tcp = TransportMode::TcpInterleaved {
            rtp_ch: 0,
            rtcp_ch: 1,
        };
        assert!(tcp.is_tcp());
        assert!(!tcp.is_udp());
    }

    #[tokio::test]
    async fn test_transport_manager_allocate() {
        let mgr = TransportManager::new((19000, 19010));
        let result = mgr.allocate_udp_pair().await;
        assert!(result.is_ok(), "should allocate UDP pair");

        let (_, _, rtp_port, rtcp_port) = result.expect("allocation succeeded");
        assert_eq!(rtp_port % 2, 0, "RTP port should be even");
        assert_eq!(rtcp_port, rtp_port + 1, "RTCP port should be RTP+1");
        assert_eq!(mgr.allocated_count().await, 1);
    }

    #[tokio::test]
    async fn test_transport_manager_release() {
        let mgr = TransportManager::new((19020, 19030));
        let (_, _, rtp_port, rtcp_port) = mgr
            .allocate_udp_pair()
            .await
            .expect("allocation succeeded");

        mgr.release_ports(rtp_port, rtcp_port).await;
        assert_eq!(mgr.allocated_count().await, 0);
    }

    #[tokio::test]
    async fn test_transport_manager_exhaustion() {
        let mgr = TransportManager::new((19040, 19041));
        // Only room for 1 pair (19040-19041)
        let result1 = mgr.allocate_udp_pair().await;
        assert!(result1.is_ok());

        let result2 = mgr.allocate_udp_pair().await;
        assert!(result2.is_err(), "should fail when ports exhausted");
    }
}
