//! 스트림 경로 관리자.
//!
//! `PathRegistry` trait의 실제 구현체.
//! 정규식 패턴 매칭을 지원하며, 설정 기반으로 경로를 관리한다.

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use regex::Regex;

use crate::contracts::{
    MtrxConfig, PathConfig, PathId, PathRegistry, StreamReceiver, StreamSender, TrackInfo,
};
use crate::path::Path;

/// 스트림 경로 관리자.
///
/// `PathRegistry` trait을 구현하며, 프로토콜 서버들이
/// `Arc<dyn PathRegistry>`로 접근한다.
pub struct PathManager {
    paths: RwLock<HashMap<String, Arc<Path>>>,
    path_configs: RwLock<HashMap<String, PathConfig>>,
}

impl PathManager {
    /// 빈 PathManager를 생성한다.
    pub fn new() -> Self {
        Self {
            paths: RwLock::new(HashMap::new()),
            path_configs: RwLock::new(HashMap::new()),
        }
    }

    /// 설정에서 PathManager를 생성한다.
    pub fn from_config(config: &MtrxConfig) -> Self {
        let mut configs = HashMap::new();
        let mut paths = HashMap::new();

        for (name, path_config) in &config.paths {
            configs.insert(name.clone(), path_config.clone());
            let path = Arc::new(Path::new(
                PathId(name.clone()),
                path_config.clone(),
            ));
            paths.insert(name.clone(), path);
            tracing::debug!(path = %name, "path registered from config");
        }

        Self {
            paths: RwLock::new(paths),
            path_configs: RwLock::new(configs),
        }
    }

    /// 설정을 핫 리로드한다.
    ///
    /// 새로 추가된 경로는 등록하고, 제거된 경로는 해제한다.
    /// 기존 활성 스트림은 유지한다.
    pub async fn reload_config(&self, config: &MtrxConfig) -> Result<()> {
        let mut paths = self.paths.write().await;
        let mut configs = self.path_configs.write().await;

        // 새 설정에 없는 경로 제거 (활성 스트림이 없는 것만)
        let old_keys: Vec<String> = paths.keys().cloned().collect();
        for key in &old_keys {
            if !config.paths.contains_key(key) {
                if let Some(path) = paths.get(key) {
                    if !path.is_active().await {
                        paths.remove(key);
                        configs.remove(key);
                        tracing::info!(path = %key, "path removed on reload");
                    } else {
                        tracing::warn!(
                            path = %key,
                            "path has active stream, skipping removal"
                        );
                    }
                }
            }
        }

        // 새로 추가된 경로 등록
        for (name, path_config) in &config.paths {
            configs.insert(name.clone(), path_config.clone());
            if !paths.contains_key(name) {
                let path = Arc::new(Path::new(
                    PathId(name.clone()),
                    path_config.clone(),
                ));
                paths.insert(name.clone(), path);
                tracing::info!(path = %name, "path added on reload");
            }
        }

        Ok(())
    }

    /// 경로 이름이 설정된 패턴과 매칭되는지 확인한다.
    ///
    /// MediaMTX 호환: "all", "all_others", 정규식 패턴 지원.
    fn find_matching_config<'a>(
        configs: &'a HashMap<String, PathConfig>,
        path_name: &'a str,
    ) -> Option<(&'a str, &'a PathConfig)> {
        // 1. 정확한 이름 매칭
        if let Some(config) = configs.get(path_name) {
            return Some((path_name, config));
        }

        // 2. 정규식 패턴 매칭 (all_others 제외)
        for (pattern, config) in configs {
            if pattern == "all" || pattern == "all_others" {
                continue;
            }
            // ~로 시작하면 정규식 패턴
            if let Some(regex_str) = pattern.strip_prefix('~') {
                if let Ok(re) = Regex::new(regex_str) {
                    if re.is_match(path_name) {
                        return Some((pattern.as_str(), config));
                    }
                }
            }
        }

        // 3. "all" 패턴 매칭
        if let Some(config) = configs.get("all") {
            return Some(("all", config));
        }

        // 4. "all_others" 패턴 매칭 (다른 패턴에 매칭되지 않은 경우)
        if let Some(config) = configs.get("all_others") {
            return Some(("all_others", config));
        }

        None
    }

    /// 경로를 조회하거나, 패턴 매칭으로 동적 생성한다.
    async fn get_or_create_path(&self, path_name: &str) -> Result<Arc<Path>> {
        // 먼저 기존 경로 조회
        {
            let paths = self.paths.read().await;
            if let Some(path) = paths.get(path_name) {
                return Ok(Arc::clone(path));
            }
        }

        // 패턴 매칭으로 동적 생성
        let configs = self.path_configs.read().await;
        let (_, config) = Self::find_matching_config(&configs, path_name)
            .with_context(|| format!("no matching path config for: {path_name}"))?;

        let path = Arc::new(Path::new(
            PathId(path_name.to_string()),
            config.clone(),
        ));

        drop(configs);

        let mut paths = self.paths.write().await;
        // double-check: 다른 태스크가 먼저 생성했을 수 있음
        if let Some(existing) = paths.get(path_name) {
            return Ok(Arc::clone(existing));
        }
        paths.insert(path_name.to_string(), Arc::clone(&path));
        tracing::info!(path = %path_name, "path created dynamically via pattern match");

        Ok(path)
    }
}

impl Default for PathManager {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl PathRegistry for PathManager {
    /// Publisher가 스트림을 등록한다.
    async fn publish(
        &self,
        path: &str,
        tracks: Vec<TrackInfo>,
    ) -> Result<StreamSender> {
        let path_obj = self.get_or_create_path(path).await?;
        let sender = path_obj.set_publisher(tracks).await;
        tracing::info!(path = %path, "stream published");
        Ok(sender)
    }

    /// Reader가 스트림을 구독한다.
    async fn subscribe(
        &self,
        path: &str,
    ) -> Result<(StreamReceiver, Vec<TrackInfo>)> {
        let path_obj = self.get_or_create_path(path).await?;
        let stream = path_obj
            .stream()
            .await
            .with_context(|| format!("no active stream on path: {path}"))?;

        let receiver = stream.subscribe();
        let tracks = stream.track_info().to_vec();
        tracing::debug!(path = %path, "subscriber connected");
        Ok((receiver, tracks))
    }

    /// Publisher가 연결을 끊었을 때 호출
    async fn unpublish(&self, path: &str) -> Result<()> {
        let paths = self.paths.read().await;
        if let Some(path_obj) = paths.get(path) {
            path_obj.remove_publisher().await;
            tracing::info!(path = %path, "stream unpublished");
        } else {
            bail!("path not found: {}", path);
        }
        Ok(())
    }

    /// 현재 활성 경로 목록
    async fn list_paths(&self) -> Vec<PathId> {
        self.paths
            .read()
            .await
            .keys()
            .map(|k| PathId(k.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{CodecType, MediaUnit, TrackInfo};
    use bytes::Bytes;

    fn test_tracks() -> Vec<TrackInfo> {
        vec![TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 90000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
        }]
    }

    fn test_config() -> MtrxConfig {
        let mut paths = HashMap::new();
        paths.insert(
            "cam-01".to_string(),
            PathConfig {
                source: Some("publisher".to_string()),
                record: None,
                agent: None,
            },
        );
        paths.insert(
            "cam-02".to_string(),
            PathConfig {
                source: Some("rtsp://example.com/stream".to_string()),
                record: None,
                agent: None,
            },
        );
        MtrxConfig {
            log: None,
            api: None,
            rtsp: None,
            rtmp: None,
            hls: None,
            webrtc: None,
            srt: None,
            paths,
        }
    }

    #[tokio::test]
    async fn test_path_manager_from_config() {
        let config = test_config();
        let manager = PathManager::from_config(&config);
        let paths = manager.list_paths().await;
        assert_eq!(paths.len(), 2);
    }

    #[tokio::test]
    async fn test_publish_and_subscribe() {
        let config = test_config();
        let manager = PathManager::from_config(&config);

        // publish
        let sender = manager.publish("cam-01", test_tracks()).await
            .expect("publish failed");

        // subscribe
        let (mut rx, tracks) = manager.subscribe("cam-01").await
            .expect("subscribe failed");

        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].codec, CodecType::H264);

        // 데이터 흐름 확인
        let unit = MediaUnit {
            pts: 0,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(vec![1u8; 64]),
        };
        sender.send(Arc::new(unit)).expect("send failed");

        let received = rx.recv().await.expect("recv failed");
        assert_eq!(received.pts, 0);
        assert!(received.keyframe);
        assert_eq!(received.payload.len(), 64);
    }

    #[tokio::test]
    async fn test_unpublish() {
        let config = test_config();
        let manager = PathManager::from_config(&config);

        manager.publish("cam-01", test_tracks()).await
            .expect("publish failed");

        manager.unpublish("cam-01").await
            .expect("unpublish failed");

        // subscribe should fail — no active stream
        let result = manager.subscribe("cam-01").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_subscribe_nonexistent_path() {
        let manager = PathManager::new();
        let result = manager.subscribe("nonexistent").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_multiple_subscribers() {
        let config = test_config();
        let manager = PathManager::from_config(&config);

        let sender = manager.publish("cam-01", test_tracks()).await
            .expect("publish failed");

        let (mut rx1, _) = manager.subscribe("cam-01").await.expect("sub1 failed");
        let (mut rx2, _) = manager.subscribe("cam-01").await.expect("sub2 failed");
        let (mut rx3, _) = manager.subscribe("cam-01").await.expect("sub3 failed");

        let unit = MediaUnit {
            pts: 9000,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: false,
            payload: Bytes::from(vec![2u8; 32]),
        };
        sender.send(Arc::new(unit)).expect("send failed");

        let u1 = rx1.recv().await.expect("rx1 failed");
        let u2 = rx2.recv().await.expect("rx2 failed");
        let u3 = rx3.recv().await.expect("rx3 failed");

        assert_eq!(u1.pts, 9000);
        assert_eq!(u2.pts, 9000);
        assert_eq!(u3.pts, 9000);

        // zero-copy 확인
        assert!(Arc::ptr_eq(&u1, &u2));
        assert!(Arc::ptr_eq(&u2, &u3));
    }

    #[tokio::test]
    async fn test_pattern_matching_all() {
        let mut paths = HashMap::new();
        paths.insert(
            "all".to_string(),
            PathConfig {
                source: Some("publisher".to_string()),
                record: None,
                agent: None,
            },
        );
        let config = MtrxConfig {
            log: None, api: None, rtsp: None, rtmp: None,
            hls: None, webrtc: None, srt: None, paths,
        };
        let manager = PathManager::from_config(&config);

        // "all" 패턴에 의해 동적으로 경로가 생성되어야 함
        let sender = manager.publish("any-camera-name", test_tracks()).await
            .expect("publish with 'all' pattern failed");

        let (mut rx, _) = manager.subscribe("any-camera-name").await
            .expect("subscribe failed");

        let unit = MediaUnit {
            pts: 0,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(vec![0u8; 16]),
        };
        sender.send(Arc::new(unit)).expect("send failed");

        let received = rx.recv().await.expect("recv failed");
        assert_eq!(received.pts, 0);
    }

    #[tokio::test]
    async fn test_pattern_matching_regex() {
        let mut paths = HashMap::new();
        paths.insert(
            "~^cam-\\d+$".to_string(),
            PathConfig {
                source: Some("publisher".to_string()),
                record: None,
                agent: None,
            },
        );
        let config = MtrxConfig {
            log: None, api: None, rtsp: None, rtmp: None,
            hls: None, webrtc: None, srt: None, paths,
        };
        let manager = PathManager::from_config(&config);

        // 정규식 매칭: "cam-01" → "~^cam-\\d+$"
        let _sender = manager.publish("cam-01", test_tracks()).await
            .expect("publish with regex pattern failed");

        // 매칭 안 되는 이름
        let result = manager.publish("live-stream", test_tracks()).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_reload_config() {
        let config = test_config();
        let manager = PathManager::from_config(&config);

        // cam-01에 publisher 연결
        let _sender = manager.publish("cam-01", test_tracks()).await
            .expect("publish failed");

        // 새 설정: cam-01 제거, cam-03 추가
        let mut new_paths = HashMap::new();
        new_paths.insert(
            "cam-01".to_string(),
            PathConfig { source: Some("publisher".to_string()), record: None, agent: None },
        );
        new_paths.insert(
            "cam-03".to_string(),
            PathConfig { source: Some("publisher".to_string()), record: None, agent: None },
        );
        let new_config = MtrxConfig {
            log: None, api: None, rtsp: None, rtmp: None,
            hls: None, webrtc: None, srt: None,
            paths: new_paths,
        };

        manager.reload_config(&new_config).await.expect("reload failed");

        let paths = manager.list_paths().await;
        let path_names: Vec<&str> = paths.iter().map(|p| p.0.as_str()).collect();

        // cam-01은 활성 스트림이 있으므로 유지
        assert!(path_names.contains(&"cam-01"));
        // cam-03은 새로 추가
        assert!(path_names.contains(&"cam-03"));
        // cam-02는 활성 스트림이 없으므로 제거
        assert!(!path_names.contains(&"cam-02"));
    }

    #[tokio::test]
    async fn test_full_data_flow() {
        let config = test_config();
        let manager = PathManager::from_config(&config);

        // publish
        let sender = manager.publish("cam-01", test_tracks()).await
            .expect("publish failed");

        // 10 subscribers
        let mut receivers = Vec::new();
        for _ in 0..10 {
            let (rx, _) = manager.subscribe("cam-01").await.expect("sub failed");
            receivers.push(rx);
        }

        // 100 units 발행
        for i in 0..100u64 {
            let unit = MediaUnit {
                pts: i * 3000,
                track_id: 0,
                codec: CodecType::H264,
                keyframe: i % 30 == 0,
                payload: Bytes::from(vec![i as u8; 128]),
            };
            sender.send(Arc::new(unit)).expect("send failed");
        }

        // 모든 subscriber가 모든 데이터 수신 확인
        for rx in &mut receivers {
            for i in 0..100u64 {
                let unit = rx.recv().await.expect("recv failed");
                assert_eq!(unit.pts, i * 3000);
            }
        }
    }
}
