//! 인증 모듈.
//!
//! 스트림 접근에 대한 인증을 처리한다.
//! - Internal: 설정 파일 내 username/password
//! - HTTP webhook: 외부 인증 서버 (stub)
//! - JWT: 토큰 검증 (stub)

use anyhow::{bail, Result};
use serde::Deserialize;

/// 인증 방식
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthMethod {
    /// 설정 파일 내 사용자/비밀번호 인증
    Internal {
        users: Vec<AuthUser>,
    },
    /// HTTP 외부 인증 서버 (미구현)
    Http {
        url: String,
    },
    /// JWT 토큰 검증 (미구현)
    Jwt {
        secret: String,
    },
}

/// 인증 사용자 정보
#[derive(Clone, Debug, Deserialize)]
pub struct AuthUser {
    pub username: String,
    pub password: String,
    /// 접근 허용 경로 패턴 (None이면 모든 경로 허용)
    pub allowed_paths: Option<Vec<String>>,
    /// 읽기/쓰기 권한
    #[serde(default)]
    pub permissions: Permissions,
}

/// 사용자 권한
#[derive(Clone, Debug, Deserialize)]
pub struct Permissions {
    /// 스트림 발행 가능 여부
    #[serde(default = "default_true")]
    pub publish: bool,
    /// 스트림 구독 가능 여부
    #[serde(default = "default_true")]
    pub subscribe: bool,
}

impl Default for Permissions {
    fn default() -> Self {
        Self {
            publish: true,
            subscribe: true,
        }
    }
}

fn default_true() -> bool {
    true
}

/// 인증 요청의 종류
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthAction {
    /// 스트림 발행
    Publish,
    /// 스트림 구독
    Subscribe,
}

impl std::fmt::Display for AuthAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthAction::Publish => f.write_str("publish"),
            AuthAction::Subscribe => f.write_str("subscribe"),
        }
    }
}

/// 인증 관리자.
///
/// 설정된 인증 방식에 따라 자격 증명을 검증한다.
pub struct AuthManager {
    method: Option<AuthMethod>,
}

impl AuthManager {
    /// 인증 방식을 지정하여 생성한다.
    pub fn new(method: Option<AuthMethod>) -> Self {
        Self { method }
    }

    /// 인증이 설정되어 있지 않으면 모든 접근을 허용한다.
    pub fn is_enabled(&self) -> bool {
        self.method.is_some()
    }

    /// 자격 증명을 검증한다.
    ///
    /// 인증이 설정되지 않았으면 항상 성공한다.
    pub async fn authenticate(
        &self,
        username: &str,
        password: &str,
        path: &str,
        action: AuthAction,
    ) -> Result<()> {
        let method = match &self.method {
            Some(m) => m,
            None => return Ok(()), // 인증 미설정 → 항상 허용
        };

        match method {
            AuthMethod::Internal { users } => {
                self.authenticate_internal(users, username, password, path, action)
            }
            AuthMethod::Http { url } => {
                tracing::warn!(url = %url, "HTTP auth not implemented, denying access");
                bail!("HTTP authentication is not yet implemented")
            }
            AuthMethod::Jwt { .. } => {
                tracing::warn!("JWT auth not implemented, denying access");
                bail!("JWT authentication is not yet implemented")
            }
        }
    }

    /// Internal 인증: 설정 파일의 사용자 목록과 비교
    fn authenticate_internal(
        &self,
        users: &[AuthUser],
        username: &str,
        password: &str,
        path: &str,
        action: AuthAction,
    ) -> Result<()> {
        let user = users
            .iter()
            .find(|u| u.username == username)
            .ok_or_else(|| anyhow::anyhow!("authentication failed: unknown user"))?;

        if user.password != password {
            bail!("authentication failed: invalid password");
        }

        // 경로 권한 확인
        if let Some(allowed) = &user.allowed_paths {
            let path_allowed = allowed.iter().any(|pattern| {
                if pattern == "*" {
                    return true;
                }
                pattern == path
            });
            if !path_allowed {
                bail!(
                    "authentication failed: user '{}' not allowed on path '{}'",
                    username,
                    path
                );
            }
        }

        // 액션 권한 확인
        match action {
            AuthAction::Publish if !user.permissions.publish => {
                bail!(
                    "authentication failed: user '{}' not allowed to publish",
                    username
                );
            }
            AuthAction::Subscribe if !user.permissions.subscribe => {
                bail!(
                    "authentication failed: user '{}' not allowed to subscribe",
                    username
                );
            }
            _ => {}
        }

        tracing::debug!(
            user = %username,
            path = %path,
            action = %action,
            "authentication successful"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_users() -> Vec<AuthUser> {
        vec![
            AuthUser {
                username: "admin".to_string(),
                password: "admin123".to_string(),
                allowed_paths: None, // 모든 경로 허용
                permissions: Permissions {
                    publish: true,
                    subscribe: true,
                },
            },
            AuthUser {
                username: "viewer".to_string(),
                password: "view456".to_string(),
                allowed_paths: Some(vec!["cam-01".to_string(), "cam-02".to_string()]),
                permissions: Permissions {
                    publish: false,
                    subscribe: true,
                },
            },
            AuthUser {
                username: "camera".to_string(),
                password: "cam789".to_string(),
                allowed_paths: Some(vec!["cam-01".to_string()]),
                permissions: Permissions {
                    publish: true,
                    subscribe: false,
                },
            },
        ]
    }

    #[tokio::test]
    async fn test_no_auth() {
        let mgr = AuthManager::new(None);
        assert!(!mgr.is_enabled());

        // 인증 미설정 → 항상 성공
        mgr.authenticate("anyone", "anything", "any-path", AuthAction::Publish)
            .await
            .expect("should always pass without auth");
    }

    #[tokio::test]
    async fn test_admin_full_access() {
        let mgr = AuthManager::new(Some(AuthMethod::Internal {
            users: test_users(),
        }));
        assert!(mgr.is_enabled());

        mgr.authenticate("admin", "admin123", "cam-01", AuthAction::Publish)
            .await
            .expect("admin should publish");

        mgr.authenticate("admin", "admin123", "any-path", AuthAction::Subscribe)
            .await
            .expect("admin should subscribe to any path");
    }

    #[tokio::test]
    async fn test_wrong_password() {
        let mgr = AuthManager::new(Some(AuthMethod::Internal {
            users: test_users(),
        }));

        let result = mgr
            .authenticate("admin", "wrong-password", "cam-01", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_unknown_user() {
        let mgr = AuthManager::new(Some(AuthMethod::Internal {
            users: test_users(),
        }));

        let result = mgr
            .authenticate("unknown", "pass", "cam-01", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_viewer_subscribe_only() {
        let mgr = AuthManager::new(Some(AuthMethod::Internal {
            users: test_users(),
        }));

        // viewer는 subscribe만 가능
        mgr.authenticate("viewer", "view456", "cam-01", AuthAction::Subscribe)
            .await
            .expect("viewer should subscribe to cam-01");

        // publish 불가
        let result = mgr
            .authenticate("viewer", "view456", "cam-01", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_path_restriction() {
        let mgr = AuthManager::new(Some(AuthMethod::Internal {
            users: test_users(),
        }));

        // viewer는 cam-01, cam-02만 허용
        mgr.authenticate("viewer", "view456", "cam-01", AuthAction::Subscribe)
            .await
            .expect("should access cam-01");

        mgr.authenticate("viewer", "view456", "cam-02", AuthAction::Subscribe)
            .await
            .expect("should access cam-02");

        // cam-03은 불가
        let result = mgr
            .authenticate("viewer", "view456", "cam-03", AuthAction::Subscribe)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_camera_publish_only() {
        let mgr = AuthManager::new(Some(AuthMethod::Internal {
            users: test_users(),
        }));

        // camera는 cam-01에 publish만 가능
        mgr.authenticate("camera", "cam789", "cam-01", AuthAction::Publish)
            .await
            .expect("camera should publish to cam-01");

        // subscribe 불가
        let result = mgr
            .authenticate("camera", "cam789", "cam-01", AuthAction::Subscribe)
            .await;
        assert!(result.is_err());

        // cam-02에는 접근 불가
        let result = mgr
            .authenticate("camera", "cam789", "cam-02", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[test]
    fn test_auth_config_deserialization() {
        let yaml = r#"
type: internal
users:
  - username: admin
    password: secret
    permissions:
      publish: true
      subscribe: true
  - username: viewer
    password: viewpass
    allowed_paths:
      - "cam-*"
    permissions:
      publish: false
      subscribe: true
"#;
        let method: AuthMethod = serde_yaml::from_str(yaml).expect("parse failed");
        match method {
            AuthMethod::Internal { users } => {
                assert_eq!(users.len(), 2);
                assert_eq!(users[0].username, "admin");
                assert!(!users[1].permissions.publish);
            }
            _ => panic!("expected Internal auth method"),
        }
    }

    #[tokio::test]
    async fn test_http_auth_stub() {
        let mgr = AuthManager::new(Some(AuthMethod::Http {
            url: "http://auth.example.com/verify".to_string(),
        }));

        let result = mgr
            .authenticate("user", "pass", "cam-01", AuthAction::Publish)
            .await;
        assert!(result.is_err()); // stub은 항상 거부
    }

    #[tokio::test]
    async fn test_jwt_auth_stub() {
        let mgr = AuthManager::new(Some(AuthMethod::Jwt {
            secret: "my-secret".to_string(),
        }));

        let result = mgr
            .authenticate("user", "token", "cam-01", AuthAction::Subscribe)
            .await;
        assert!(result.is_err()); // stub은 항상 거부
    }
}
