//! 세션 관리 — 활성 WHIP/WHEP 세션 추적

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use webrtc::peer_connection::RTCPeerConnection;

/// 세션 종류
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionKind {
    /// WHIP publisher
    Publisher,
    /// WHEP reader
    Reader,
}

/// 관리되는 세션 정보
pub struct ManagedSession {
    pub session_id: String,
    pub path: String,
    pub kind: SessionKind,
    pub peer_connection: Arc<RTCPeerConnection>,
}

/// 활성 세션 저장소
pub struct SessionStore {
    sessions: RwLock<HashMap<String, ManagedSession>>,
}

impl Default for SessionStore {
    fn default() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
        }
    }
}

impl SessionStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// 세션 등록
    pub async fn insert(&self, session: ManagedSession) {
        self.sessions
            .write()
            .await
            .insert(session.session_id.clone(), session);
    }

    /// 세션 ID로 PeerConnection 조회
    pub async fn peer_connection(&self, session_id: &str) -> Option<Arc<RTCPeerConnection>> {
        self.sessions
            .read()
            .await
            .get(session_id)
            .map(|s| s.peer_connection.clone())
    }

    /// 세션 제거 및 PeerConnection 반환
    pub async fn remove(&self, session_id: &str) -> Option<ManagedSession> {
        self.sessions.write().await.remove(session_id)
    }

    /// 특정 경로의 모든 세션 ID 조회
    pub async fn sessions_for_path(&self, path: &str) -> Vec<String> {
        self.sessions
            .read()
            .await
            .values()
            .filter(|s| s.path == path)
            .map(|s| s.session_id.clone())
            .collect()
    }

    /// 활성 세션 수
    pub async fn count(&self) -> usize {
        self.sessions.read().await.len()
    }

    /// 특정 종류의 활성 세션 수
    pub async fn count_by_kind(&self, kind: SessionKind) -> usize {
        self.sessions
            .read()
            .await
            .values()
            .filter(|s| s.kind == kind)
            .count()
    }

    /// 특정 경로에 Publisher 세션이 존재하는지 확인
    pub async fn has_publisher_for_path(&self, path: &str) -> bool {
        self.sessions
            .read()
            .await
            .values()
            .any(|s| s.path == path && s.kind == SessionKind::Publisher)
    }

    /// 특정 경로의 Publisher 세션 ID 목록
    pub async fn publishers_for_path(&self, path: &str) -> Vec<String> {
        self.sessions
            .read()
            .await
            .values()
            .filter(|s| s.path == path && s.kind == SessionKind::Publisher)
            .map(|s| s.session_id.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_session_store_basic() {
        let store = SessionStore::new();
        assert_eq!(store.count().await, 0);
    }

    #[tokio::test]
    async fn test_session_store_sessions_for_path_empty() {
        let store = SessionStore::new();
        let sessions = store.sessions_for_path("cam-01").await;
        assert!(sessions.is_empty());
    }

    #[test]
    fn test_session_kind_eq() {
        assert_eq!(SessionKind::Publisher, SessionKind::Publisher);
        assert_ne!(SessionKind::Publisher, SessionKind::Reader);
    }

    #[tokio::test]
    async fn test_has_publisher_for_path_empty() {
        let store = SessionStore::new();
        assert!(!store.has_publisher_for_path("cam-01").await);
    }

    #[tokio::test]
    async fn test_publishers_for_path_empty() {
        let store = SessionStore::new();
        let pubs = store.publishers_for_path("cam-01").await;
        assert!(pubs.is_empty());
    }
}
