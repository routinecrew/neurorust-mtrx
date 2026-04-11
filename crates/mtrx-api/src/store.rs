//! 이벤트 저장소 — 인메모리 링 버퍼 기반.
//! 향후 SQLite/PostgreSQL로 교체할 수 있도록 trait 추상화.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::contracts::AgentEvent;

/// 이벤트 저장소 인터페이스
#[async_trait::async_trait]
pub trait EventStore: Send + Sync {
    /// 이벤트 추가
    async fn push(&self, event: AgentEvent);

    /// 최근 이벤트 조회 (cursor 기반 페이지네이션)
    /// `cursor`가 None이면 최신부터, Some(id)이면 해당 id 이전부터.
    /// 반환: (이벤트 목록, 다음 cursor)
    async fn list(&self, cursor: Option<u64>, limit: usize) -> (Vec<StoredEvent>, Option<u64>);

    /// 경로별 필터링 조회
    async fn list_by_path(
        &self,
        path: &str,
        cursor: Option<u64>,
        limit: usize,
    ) -> (Vec<StoredEvent>, Option<u64>);

    /// 이벤트 통계: 경로별, 라벨별 카운트
    async fn stats(&self) -> EventStats;
}

/// 저장된 이벤트 (내부 ID 포함)
#[derive(Clone, Debug, serde::Serialize)]
pub struct StoredEvent {
    pub id: u64,
    #[serde(flatten)]
    pub event: AgentEvent,
}

/// 이벤트 통계
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct EventStats {
    pub total: u64,
    pub by_path: HashMap<String, u64>,
    pub by_label: HashMap<String, u64>,
}

/// 인메모리 링 버퍼 이벤트 저장소
pub struct InMemoryEventStore {
    inner: RwLock<RingBuffer>,
}

struct RingBuffer {
    buffer: VecDeque<StoredEvent>,
    capacity: usize,
    next_id: u64,
    /// 경로별 카운트
    path_counts: HashMap<String, u64>,
    /// 라벨별 카운트
    label_counts: HashMap<String, u64>,
}

impl InMemoryEventStore {
    /// 새 저장소 생성 (최대 `capacity`건 보관)
    pub fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(RingBuffer {
                buffer: VecDeque::with_capacity(capacity),
                capacity,
                next_id: 1,
                path_counts: HashMap::new(),
                label_counts: HashMap::new(),
            }),
        })
    }
}

#[async_trait::async_trait]
impl EventStore for InMemoryEventStore {
    async fn push(&self, event: AgentEvent) {
        let mut inner = self.inner.write().await;
        let id = inner.next_id;
        inner.next_id += 1;

        // 통계 업데이트
        *inner.path_counts.entry(event.path.0.clone()).or_insert(0) += 1;
        for det in &event.detections {
            *inner.label_counts.entry(det.label.clone()).or_insert(0) += 1;
        }

        let stored = StoredEvent { id, event };

        if inner.buffer.len() >= inner.capacity {
            // 링 버퍼: 가장 오래된 것 제거 (O(1))
            inner.buffer.pop_front();
        }
        inner.buffer.push_back(stored);
    }

    async fn list(&self, cursor: Option<u64>, limit: usize) -> (Vec<StoredEvent>, Option<u64>) {
        let inner = self.inner.read().await;
        let events = match cursor {
            Some(cursor_id) => inner
                .buffer
                .iter()
                .rev()
                .filter(|e| e.id < cursor_id)
                .take(limit)
                .cloned()
                .collect::<Vec<_>>(),
            None => inner
                .buffer
                .iter()
                .rev()
                .take(limit)
                .cloned()
                .collect::<Vec<_>>(),
        };

        let next_cursor = events.last().map(|e| e.id);
        (events, next_cursor)
    }

    async fn list_by_path(
        &self,
        path: &str,
        cursor: Option<u64>,
        limit: usize,
    ) -> (Vec<StoredEvent>, Option<u64>) {
        let inner = self.inner.read().await;
        let events = match cursor {
            Some(cursor_id) => inner
                .buffer
                .iter()
                .rev()
                .filter(|e| e.event.path.0 == path && e.id < cursor_id)
                .take(limit)
                .cloned()
                .collect::<Vec<_>>(),
            None => inner
                .buffer
                .iter()
                .rev()
                .filter(|e| e.event.path.0 == path)
                .take(limit)
                .cloned()
                .collect::<Vec<_>>(),
        };

        let next_cursor = events.last().map(|e| e.id);
        (events, next_cursor)
    }

    async fn stats(&self) -> EventStats {
        let inner = self.inner.read().await;
        EventStats {
            total: inner.next_id.saturating_sub(1),
            by_path: inner.path_counts.clone(),
            by_label: inner.label_counts.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::*;

    fn make_event(path: &str, label: &str) -> AgentEvent {
        AgentEvent {
            path: PathId(path.to_string()),
            timestamp_ms: 1000,
            event_type: "test".to_string(),
            detections: vec![Detection {
                label: label.to_string(),
                confidence: 0.9,
                bbox: BoundingBox {
                    x: 0.1,
                    y: 0.2,
                    width: 0.3,
                    height: 0.4,
                },
                zone: None,
            }],
            action: ActionType::Log,
        }
    }

    #[tokio::test]
    async fn test_push_and_list() {
        let store = InMemoryEventStore::new(100);
        store.push(make_event("cam-01", "person")).await;
        store.push(make_event("cam-02", "vehicle")).await;

        let (events, cursor) = store.list(None, 10).await;
        assert_eq!(events.len(), 2);
        // 최신이 먼저
        assert_eq!(events[0].id, 2);
        assert_eq!(events[1].id, 1);
        assert_eq!(cursor, Some(1));
    }

    #[tokio::test]
    async fn test_cursor_pagination() {
        let store = InMemoryEventStore::new(100);
        for i in 0..5 {
            store
                .push(make_event(&format!("cam-{i:02}"), "person"))
                .await;
        }

        let (page1, cursor1) = store.list(None, 2).await;
        assert_eq!(page1.len(), 2);
        assert_eq!(page1[0].id, 5);
        assert_eq!(page1[1].id, 4);

        let (page2, _) = store.list(cursor1, 2).await;
        assert_eq!(page2.len(), 2);
        assert_eq!(page2[0].id, 3);
        assert_eq!(page2[1].id, 2);
    }

    #[tokio::test]
    async fn test_ring_buffer_overflow() {
        let store = InMemoryEventStore::new(3);
        for i in 0..5 {
            store
                .push(make_event(&format!("cam-{i:02}"), "person"))
                .await;
        }

        let (events, _) = store.list(None, 10).await;
        assert_eq!(events.len(), 3);
        // 가장 오래된 것(id 1,2)은 제거됨
        assert_eq!(events[0].id, 5);
        assert_eq!(events[2].id, 3);
    }

    #[tokio::test]
    async fn test_list_by_path() {
        let store = InMemoryEventStore::new(100);
        store.push(make_event("cam-01", "person")).await;
        store.push(make_event("cam-02", "vehicle")).await;
        store.push(make_event("cam-01", "person")).await;

        let (events, _) = store.list_by_path("cam-01", None, 10).await;
        assert_eq!(events.len(), 2);
    }

    #[tokio::test]
    async fn test_stats() {
        let store = InMemoryEventStore::new(100);
        store.push(make_event("cam-01", "person")).await;
        store.push(make_event("cam-01", "vehicle")).await;
        store.push(make_event("cam-02", "person")).await;

        let stats = store.stats().await;
        assert_eq!(stats.total, 3);
        assert_eq!(stats.by_path["cam-01"], 2);
        assert_eq!(stats.by_path["cam-02"], 1);
        assert_eq!(stats.by_label["person"], 2);
        assert_eq!(stats.by_label["vehicle"], 1);
    }
}
