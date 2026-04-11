//! WebSocket 채팅 번역 핸들러
//!
//! 다국어 실시간 채팅: 클라이언트가 자기 언어로 메시지를 보내면
//! 서버가 모든 타겟 언어로 번역하여 모든 참가자에게 broadcast.

use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::response::IntoResponse;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, RwLock};
use tokio::time::{Duration, Instant};

use crate::contracts::MtrxConfig;
use crate::state::AppState;

/// 채팅방 관리자
pub struct ChatRoomManager {
    rooms: DashMap<String, Arc<ChatRoom>>,
}

impl ChatRoomManager {
    /// 새 ChatRoomManager 생성
    pub fn new() -> Self {
        Self {
            rooms: DashMap::new(),
        }
    }

    /// 채팅방 가져오기 (없으면 생성)
    pub fn get_or_create(&self, path: &str) -> Arc<ChatRoom> {
        self.rooms
            .entry(path.to_string())
            .or_insert_with(|| Arc::new(ChatRoom::new(path)))
            .clone()
    }

    /// 활성 채팅방 목록
    pub fn list_rooms(&self) -> Vec<ChatRoomInfo> {
        self.rooms
            .iter()
            .map(|r| ChatRoomInfo {
                path: r.key().clone(),
                participants: r.value().participant_count(),
            })
            .collect()
    }
}

impl Default for ChatRoomManager {
    fn default() -> Self {
        Self::new()
    }
}

/// 채팅방 정보
#[derive(Debug, Serialize)]
pub struct ChatRoomInfo {
    pub path: String,
    pub participants: usize,
}

/// 단일 채팅방
pub struct ChatRoom {
    tx: broadcast::Sender<ChatMessage>,
}

impl ChatRoom {
    fn new(_path: &str) -> Self {
        let (tx, _) = broadcast::channel(256);
        Self { tx }
    }

    /// 채팅방에 메시지 broadcast
    fn broadcast(&self, msg: ChatMessage) {
        let _ = self.tx.send(msg);
    }

    /// 채팅방 구독
    fn subscribe(&self) -> broadcast::Receiver<ChatMessage> {
        self.tx.subscribe()
    }

    /// 현재 참가자 수
    fn participant_count(&self) -> usize {
        self.tx.receiver_count()
    }
}

/// Heartbeat ping interval
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
/// Maximum time to wait for a pong response before considering client dead
const PONG_TIMEOUT: Duration = Duration::from_secs(10);

/// 클라이언트 → 서버 메시지
#[derive(Debug, Deserialize)]
pub struct IncomingChat {
    /// 발신자 이름/ID
    pub sender: String,
    /// 메시지 텍스트
    pub text: String,
    /// 발신자 언어 (ISO 639-1)
    pub language: String,
    /// Optional session ID for reconnection tracking
    #[serde(default)]
    pub session_id: Option<String>,
}

/// 서버 → 클라이언트 메시지 (번역 포함)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatMessage {
    /// 발신자 이름/ID
    pub sender: String,
    /// 원본 텍스트
    pub original_text: String,
    /// 원본 언어
    pub original_language: String,
    /// 번역된 텍스트 (언어 → 텍스트)
    pub translations: Vec<ChatTranslation>,
    /// 타임스탬프 (ms since epoch)
    pub timestamp_ms: u64,
}

/// 개별 번역 결과
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatTranslation {
    pub language: String,
    pub text: String,
}

/// GET /v1/live/chat/:path — WebSocket 업그레이드
pub async fn chat_ws(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> impl IntoResponse {
    let room = state
        .chat_rooms
        .as_ref()
        .map(|mgr| mgr.get_or_create(&path));
    let config = state.config.clone();

    ws.on_upgrade(move |socket| handle_chat_socket(socket, room, config, path))
}

/// WebSocket 연결 처리
async fn handle_chat_socket(
    socket: WebSocket,
    room: Option<Arc<ChatRoom>>,
    config: Arc<RwLock<MtrxConfig>>,
    path: String,
) {
    let Some(room) = room else {
        tracing::warn!(path = %path, "chat rooms not available");
        return;
    };

    let (mut ws_tx, mut ws_rx) = socket.split();
    let mut room_rx = room.subscribe();

    // Get translate client from config if available
    let translate_client = get_translate_client(&config);

    // Spawn task to forward outgoing messages to WebSocket
    let (outgoing_tx, mut outgoing_rx) = mpsc::channel::<Message>(32);
    let send_task = tokio::spawn(async move {
        use futures_util::SinkExt;
        while let Some(msg) = outgoing_rx.recv().await {
            if ws_tx.send(msg).await.is_err() {
                break;
            }
        }
    });

    // Forward room broadcasts to outgoing channel
    let outgoing_for_room = outgoing_tx.clone();
    let room_recv_task = tokio::spawn(async move {
        loop {
            match room_rx.recv().await {
                Ok(msg) => {
                    match serde_json::to_string(&msg) {
                        Ok(json) => {
                            if outgoing_for_room
                                .send(Message::Text(json.into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "failed to serialize chat message");
                        }
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(skipped = n, "chat subscriber lagged");
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    // Heartbeat state
    let mut heartbeat_interval = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat_interval.tick().await; // consume the immediate first tick
    let mut last_pong = Instant::now();
    let mut awaiting_pong = false;

    tracing::debug!(path = %path, "chat WebSocket connected");

    // Process incoming messages with heartbeat
    use futures_util::StreamExt;
    loop {
        tokio::select! {
            msg_opt = ws_rx.next() => {
                match msg_opt {
                    Some(Ok(Message::Text(text))) => {
                        let incoming: IncomingChat = match serde_json::from_str(&text) {
                            Ok(m) => m,
                            Err(e) => {
                                tracing::debug!(error = %e, "invalid chat message format");
                                continue;
                            }
                        };

                        let timestamp_ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64;

                        // Translate the message
                        let translations = if let Some(ref client) = translate_client {
                            match client.translate(&incoming.text, &incoming.language, 0).await {
                                Ok(results) => results
                                    .into_iter()
                                    .map(|t| ChatTranslation {
                                        language: t.target_language,
                                        text: t.translated_text,
                                    })
                                    .collect(),
                                Err(e) => {
                                    tracing::warn!(error = %e, "chat translation failed");
                                    vec![]
                                }
                            }
                        } else {
                            vec![]
                        };

                        let chat_msg = ChatMessage {
                            sender: incoming.sender,
                            original_text: incoming.text,
                            original_language: incoming.language,
                            translations,
                            timestamp_ms,
                        };

                        room.broadcast(chat_msg);
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_pong = Instant::now();
                        awaiting_pong = false;
                    }
                    Some(Ok(Message::Ping(data))) => {
                        // Respond to client-initiated pings with Pong
                        // (axum may auto-respond, but be explicit for safety)
                        if outgoing_tx.send(Message::Pong(data)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) => break,
                    Some(Err(e)) => {
                        tracing::debug!(path = %path, error = %e, "WebSocket error");
                        break;
                    }
                    None => break,
                    _ => {}
                }
            }
            _ = heartbeat_interval.tick() => {
                if awaiting_pong && last_pong.elapsed() > PONG_TIMEOUT {
                    tracing::info!(path = %path, "heartbeat timeout, closing connection");
                    break;
                }
                // Send ping frame to detect silent disconnections
                if outgoing_tx.send(Message::Ping(vec![])).await.is_err() {
                    break;
                }
                awaiting_pong = true;
            }
        }
    }

    // Cleanup
    send_task.abort();
    room_recv_task.abort();
    tracing::debug!(path = %path, "chat WebSocket disconnected");
}

/// TranslateClient를 config에서 추출 (fallback: env vars)
fn get_translate_client(
    config: &Arc<RwLock<MtrxConfig>>,
) -> Option<mtrx_live::TranslateClient> {
    // Try to find the first path with a live.translate config
    if let Ok(cfg) = config.try_read() {
        for (_path_name, path_config) in &cfg.paths {
            if let Some(ref live) = path_config.live {
                if let Some(ref t) = live.translate {
                    let translate_config = mtrx_live::TranslateConfig {
                        backend: match t.backend.as_str() {
                            "openai" => mtrx_live::TranslateBackend::Openai,
                            _ => mtrx_live::TranslateBackend::Deepl,
                        },
                        api_key: t.api_key.clone(),
                        target_languages: t.target_languages.clone(),
                        source_language: live.language.clone(),
                        api_url: t.api_url.clone(),
                        model: t.model.clone(),
                        timeout_secs: 10,
                    };
                    return Some(mtrx_live::TranslateClient::new(translate_config));
                }
            }
        }
    }

    // Fallback to env vars
    let api_key = std::env::var("MTRX_TRANSLATE_API_KEY").ok()?;
    let backend = std::env::var("MTRX_TRANSLATE_BACKEND").unwrap_or_else(|_| "deepl".to_string());
    let target_langs: Vec<String> = std::env::var("MTRX_TRANSLATE_LANGUAGES")
        .unwrap_or_else(|_| "en,ja,ko".to_string())
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();

    let translate_config = mtrx_live::TranslateConfig {
        backend: match backend.as_str() {
            "openai" => mtrx_live::TranslateBackend::Openai,
            _ => mtrx_live::TranslateBackend::Deepl,
        },
        api_key,
        target_languages: target_langs,
        source_language: None,
        api_url: std::env::var("MTRX_TRANSLATE_API_URL").ok(),
        model: "gpt-4o-mini".to_string(),
        timeout_secs: 10,
    };

    Some(mtrx_live::TranslateClient::new(translate_config))
}

/// GET /v1/live/chat/rooms — 활성 채팅방 목록
pub async fn list_rooms(
    State(state): State<AppState>,
) -> axum::Json<serde_json::Value> {
    let rooms = state
        .chat_rooms
        .as_ref()
        .map(|mgr| mgr.list_rooms())
        .unwrap_or_default();

    axum::Json(serde_json::json!({
        "rooms": rooms,
        "count": rooms.len(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_chat_room_manager() {
        let mgr = ChatRoomManager::new();
        let room = mgr.get_or_create("live/test");
        assert_eq!(room.participant_count(), 0);

        let _rx = room.subscribe();
        assert_eq!(room.participant_count(), 1);

        let rooms = mgr.list_rooms();
        assert_eq!(rooms.len(), 1);
        assert_eq!(rooms[0].path, "live/test");
    }

    #[test]
    fn test_chat_message_serialization() {
        let msg = ChatMessage {
            sender: "user1".to_string(),
            original_text: "안녕하세요".to_string(),
            original_language: "ko".to_string(),
            translations: vec![
                ChatTranslation {
                    language: "en".to_string(),
                    text: "Hello".to_string(),
                },
                ChatTranslation {
                    language: "ja".to_string(),
                    text: "こんにちは".to_string(),
                },
            ],
            timestamp_ms: 1000,
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("\"sender\":\"user1\""));
        assert!(json.contains("Hello"));
        assert!(json.contains("こんにちは"));
    }

    #[test]
    fn test_incoming_chat_deserialization() {
        let json = r#"{"sender":"user1","text":"Hello","language":"en"}"#;
        let msg: IncomingChat = serde_json::from_str(json).unwrap();
        assert_eq!(msg.sender, "user1");
        assert_eq!(msg.text, "Hello");
        assert_eq!(msg.language, "en");
        assert!(msg.session_id.is_none());
    }

    #[test]
    fn test_incoming_chat_with_session_id() {
        let json =
            r#"{"sender":"user1","text":"Hello","language":"en","session_id":"abc-123"}"#;
        let msg: IncomingChat = serde_json::from_str(json).unwrap();
        assert_eq!(msg.session_id, Some("abc-123".to_string()));
    }

    #[test]
    fn test_chat_room_broadcast() {
        let room = ChatRoom::new("test");
        let mut rx1 = room.subscribe();
        let mut rx2 = room.subscribe();

        let msg = ChatMessage {
            sender: "test".to_string(),
            original_text: "hi".to_string(),
            original_language: "en".to_string(),
            translations: vec![],
            timestamp_ms: 0,
        };

        room.broadcast(msg.clone());

        // Both should receive (try_recv in sync test)
        assert!(rx1.try_recv().is_ok());
        assert!(rx2.try_recv().is_ok());
    }
}
