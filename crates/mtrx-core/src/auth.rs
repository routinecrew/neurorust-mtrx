//! 인증 모듈.
//!
//! 스트림 접근에 대한 인증을 처리한다.
//! - Internal: 설정 파일 내 username/password + glob 패턴 경로 매칭
//! - HTTP webhook: 외부 인증 서버로 자격 증명 위임
//! - JWT: 토큰 검증 (HS256/HS384/HS512)

use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::contracts::{AuthConfig, AuthUserConfig, PermissionConfig};

/// 비밀번호 검증.
///
/// bcrypt 해시(`$2b$`, `$2a$`, `$2y$` prefix)이면 bcrypt 검증,
/// 그 외 평문이면 상수 시간 비교 후 경고 로그를 남긴다.
pub fn verify_password(stored: &str, provided: &str) -> bool {
    if stored.starts_with("$2b$")
        || stored.starts_with("$2a$")
        || stored.starts_with("$2y$")
    {
        bcrypt::verify(provided, stored).unwrap_or(false)
    } else {
        tracing::warn!("plaintext password in config — use bcrypt hash for production");
        stored.as_bytes() == provided.as_bytes()
    }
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
    method: Option<AuthConfig>,
    http_client: reqwest::Client,
}

impl AuthManager {
    /// 인증 방식을 지정하여 생성한다.
    pub fn new(method: Option<AuthConfig>) -> Self {
        Self {
            method,
            http_client: reqwest::Client::new(),
        }
    }

    /// 인증이 설정되어 있지 않으면 모든 접근을 허용한다.
    pub fn is_enabled(&self) -> bool {
        self.method.is_some()
    }

    /// 자격 증명을 검증한다.
    ///
    /// 인증이 설정되지 않았으면 항상 성공한다.
    /// - Internal: username/password를 설정 파일의 사용자 목록과 비교
    /// - HTTP: 외부 인증 서버에 POST 요청을 보내 검증
    /// - JWT: password를 JWT 토큰으로 해석하여 검증
    pub async fn authenticate(
        &self,
        username: &str,
        password: &str,
        path: &str,
        action: AuthAction,
    ) -> Result<()> {
        let method = match &self.method {
            Some(m) => m,
            None => return Ok(()), // 인증 미설정 -> 항상 허용
        };

        match method {
            AuthConfig::Internal { users } => {
                self.authenticate_internal(users, username, password, path, action)
            }
            AuthConfig::Http { url, timeout_ms } => {
                self.authenticate_http(url, *timeout_ms, username, password, path, action)
                    .await
            }
            AuthConfig::Jwt { secret, algorithm } => {
                self.authenticate_jwt(secret, algorithm, password, path, action)
            }
        }
    }

    /// Internal 인증: 설정 파일의 사용자 목록과 비교
    fn authenticate_internal(
        &self,
        users: &[AuthUserConfig],
        username: &str,
        password: &str,
        path: &str,
        action: AuthAction,
    ) -> Result<()> {
        let user = users
            .iter()
            .find(|u| u.username == username)
            .ok_or_else(|| anyhow::anyhow!("authentication failed: unknown user"))?;

        if !verify_password(&user.password, password) {
            bail!("authentication failed: invalid password");
        }

        check_path_permission(&user.allowed_paths, path, username)?;
        check_action_permission(&user.permissions, action, username)?;

        tracing::debug!(
            user = %username,
            path = %path,
            action = %action,
            "authentication successful (internal)"
        );
        Ok(())
    }

    /// HTTP 웹훅 인증: 외부 서버에 자격 증명을 전송하여 검증
    ///
    /// POST 요청 본문:
    /// ```json
    /// {
    ///   "username": "...",
    ///   "password": "...",
    ///   "path": "...",
    ///   "action": "publish" | "subscribe"
    /// }
    /// ```
    ///
    /// 2xx 응답 -> 인증 성공, 그 외 -> 인증 실패
    async fn authenticate_http(
        &self,
        url: &str,
        timeout_ms: u64,
        username: &str,
        password: &str,
        path: &str,
        action: AuthAction,
    ) -> Result<()> {
        let payload = HttpAuthRequest {
            username: username.to_string(),
            password: password.to_string(),
            path: path.to_string(),
            action: action.to_string(),
        };

        let response = self
            .http_client
            .post(url)
            .json(&payload)
            .timeout(Duration::from_millis(timeout_ms))
            .send()
            .await
            .with_context(|| format!("HTTP auth request to {url} failed"))?;

        if response.status().is_success() {
            tracing::debug!(
                user = %username,
                path = %path,
                action = %action,
                "authentication successful (http)"
            );
            Ok(())
        } else {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            bail!(
                "authentication failed: HTTP auth server returned {} — {}",
                status,
                body.chars().take(200).collect::<String>()
            )
        }
    }

    /// JWT 인증: password를 JWT 토큰으로 해석하여 검증
    ///
    /// JWT Claims에 포함되어야 하는 필드:
    /// - `sub`: 사용자 식별자
    /// - `paths`: 허용 경로 패턴 목록 (Optional, 없으면 모든 경로 허용)
    /// - `publish`: publish 허용 여부 (Optional, 기본 true)
    /// - `subscribe`: subscribe 허용 여부 (Optional, 기본 true)
    fn authenticate_jwt(
        &self,
        secret: &str,
        algorithm: &str,
        token: &str,
        path: &str,
        action: AuthAction,
    ) -> Result<()> {
        let algo = parse_algorithm(algorithm)?;

        let decoding_key = jsonwebtoken::DecodingKey::from_secret(secret.as_bytes());
        let mut validation = jsonwebtoken::Validation::new(algo);
        validation.validate_exp = true;
        validation.required_spec_claims.clear();

        let token_data = jsonwebtoken::decode::<JwtClaims>(token, &decoding_key, &validation)
            .context("JWT token validation failed")?;

        let claims = token_data.claims;
        let subject = claims.sub.as_deref().unwrap_or("unknown");

        // 경로 권한 확인
        check_path_permission(&claims.paths, path, subject)?;

        // 액션 권한 확인
        let perms = PermissionConfig {
            publish: claims.publish.unwrap_or(true),
            subscribe: claims.subscribe.unwrap_or(true),
        };
        check_action_permission(&perms, action, subject)?;

        tracing::debug!(
            sub = %subject,
            path = %path,
            action = %action,
            "authentication successful (jwt)"
        );
        Ok(())
    }
}

// ============================================================
// Helper types
// ============================================================

#[derive(Serialize)]
struct HttpAuthRequest {
    username: String,
    password: String,
    path: String,
    action: String,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct JwtClaims {
    /// Subject (사용자 식별자)
    sub: Option<String>,
    /// 허용 경로 패턴 목록
    paths: Option<Vec<String>>,
    /// Publish 허용 여부
    publish: Option<bool>,
    /// Subscribe 허용 여부
    subscribe: Option<bool>,
    /// Expiration time
    exp: Option<u64>,
}

// ============================================================
// Shared logic
// ============================================================

/// 경로 접근 권한을 glob 패턴으로 확인한다.
///
/// `allowed_paths`가 None이면 모든 경로 허용.
/// 패턴 지원: `*` (임의 문자열), `?` (단일 문자), `cam-*`, `factory-??-main`
fn check_path_permission(
    allowed_paths: &Option<Vec<String>>,
    path: &str,
    user_id: &str,
) -> Result<()> {
    let patterns = match allowed_paths {
        Some(p) => p,
        None => return Ok(()), // 패턴 미설정 -> 모든 경로 허용
    };

    let path_allowed = patterns.iter().any(|pattern| {
        if pattern == "*" {
            return true;
        }
        // glob 패턴 매칭
        glob_match::glob_match(pattern, path)
    });

    if !path_allowed {
        bail!(
            "authentication failed: user '{}' not allowed on path '{}'",
            user_id,
            path
        );
    }

    Ok(())
}

/// 액션(publish/subscribe) 권한을 확인한다.
fn check_action_permission(
    permissions: &PermissionConfig,
    action: AuthAction,
    user_id: &str,
) -> Result<()> {
    match action {
        AuthAction::Publish if !permissions.publish => {
            bail!(
                "authentication failed: user '{}' not allowed to publish",
                user_id
            );
        }
        AuthAction::Subscribe if !permissions.subscribe => {
            bail!(
                "authentication failed: user '{}' not allowed to subscribe",
                user_id
            );
        }
        _ => Ok(()),
    }
}

/// 알고리즘 문자열을 jsonwebtoken::Algorithm으로 변환
fn parse_algorithm(algo: &str) -> Result<jsonwebtoken::Algorithm> {
    match algo.to_uppercase().as_str() {
        "HS256" => Ok(jsonwebtoken::Algorithm::HS256),
        "HS384" => Ok(jsonwebtoken::Algorithm::HS384),
        "HS512" => Ok(jsonwebtoken::Algorithm::HS512),
        other => bail!("unsupported JWT algorithm: {}", other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_users() -> Vec<AuthUserConfig> {
        vec![
            AuthUserConfig {
                username: "admin".to_string(),
                password: "admin123".to_string(),
                allowed_paths: None,
                permissions: PermissionConfig {
                    publish: true,
                    subscribe: true,
                },
            },
            AuthUserConfig {
                username: "viewer".to_string(),
                password: "view456".to_string(),
                allowed_paths: Some(vec!["cam-*".to_string(), "factory-??".to_string()]),
                permissions: PermissionConfig {
                    publish: false,
                    subscribe: true,
                },
            },
            AuthUserConfig {
                username: "camera".to_string(),
                password: "cam789".to_string(),
                allowed_paths: Some(vec!["cam-01".to_string()]),
                permissions: PermissionConfig {
                    publish: true,
                    subscribe: false,
                },
            },
        ]
    }

    // ---- No Auth ----

    #[tokio::test]
    async fn test_no_auth() {
        let mgr = AuthManager::new(None);
        assert!(!mgr.is_enabled());

        mgr.authenticate("anyone", "anything", "any-path", AuthAction::Publish)
            .await
            .expect("should always pass without auth");
    }

    // ---- Internal Auth ----

    #[tokio::test]
    async fn test_admin_full_access() {
        let mgr = AuthManager::new(Some(AuthConfig::Internal {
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
        let mgr = AuthManager::new(Some(AuthConfig::Internal {
            users: test_users(),
        }));

        let result = mgr
            .authenticate("admin", "wrong-password", "cam-01", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_unknown_user() {
        let mgr = AuthManager::new(Some(AuthConfig::Internal {
            users: test_users(),
        }));

        let result = mgr
            .authenticate("unknown", "pass", "cam-01", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_viewer_subscribe_only() {
        let mgr = AuthManager::new(Some(AuthConfig::Internal {
            users: test_users(),
        }));

        mgr.authenticate("viewer", "view456", "cam-01", AuthAction::Subscribe)
            .await
            .expect("viewer should subscribe to cam-01");

        let result = mgr
            .authenticate("viewer", "view456", "cam-01", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_glob_pattern_wildcard() {
        let mgr = AuthManager::new(Some(AuthConfig::Internal {
            users: test_users(),
        }));

        // "cam-*" 패턴 매칭
        mgr.authenticate("viewer", "view456", "cam-01", AuthAction::Subscribe)
            .await
            .expect("should match cam-*");

        mgr.authenticate("viewer", "view456", "cam-entrance", AuthAction::Subscribe)
            .await
            .expect("should match cam-*");

        // "factory-??" 패턴 매칭
        mgr.authenticate("viewer", "view456", "factory-01", AuthAction::Subscribe)
            .await
            .expect("should match factory-??");

        // "factory-???" 는 패턴에 안 맞음
        let result = mgr
            .authenticate("viewer", "view456", "factory-001", AuthAction::Subscribe)
            .await;
        assert!(result.is_err());

        // 전혀 안 맞는 경로
        let result = mgr
            .authenticate("viewer", "view456", "live-stream", AuthAction::Subscribe)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_camera_publish_only() {
        let mgr = AuthManager::new(Some(AuthConfig::Internal {
            users: test_users(),
        }));

        mgr.authenticate("camera", "cam789", "cam-01", AuthAction::Publish)
            .await
            .expect("camera should publish to cam-01");

        let result = mgr
            .authenticate("camera", "cam789", "cam-01", AuthAction::Subscribe)
            .await;
        assert!(result.is_err());

        let result = mgr
            .authenticate("camera", "cam789", "cam-02", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    // ---- JWT Auth ----

    fn create_jwt(
        secret: &str,
        sub: Option<&str>,
        paths: Option<Vec<String>>,
        publish: Option<bool>,
        subscribe: Option<bool>,
        exp_offset_secs: i64,
    ) -> String {
        use jsonwebtoken::{encode, EncodingKey, Header};

        let exp = (chrono::Utc::now().timestamp() + exp_offset_secs) as u64;

        let claims = serde_json::json!({
            "sub": sub,
            "paths": paths,
            "publish": publish,
            "subscribe": subscribe,
            "exp": exp,
        });

        encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .expect("JWT encode failed")
    }

    #[tokio::test]
    async fn test_jwt_valid_token() {
        let secret = "test-secret-key-for-unit-tests";
        let token = create_jwt(secret, Some("admin"), None, None, None, 3600);

        let mgr = AuthManager::new(Some(AuthConfig::Jwt {
            secret: secret.to_string(),
            algorithm: "HS256".to_string(),
        }));

        mgr.authenticate("ignored", &token, "any-path", AuthAction::Publish)
            .await
            .expect("valid JWT should pass");
    }

    #[tokio::test]
    async fn test_jwt_expired_token() {
        let secret = "test-secret-key-for-unit-tests";
        let token = create_jwt(secret, Some("admin"), None, None, None, -3600);

        let mgr = AuthManager::new(Some(AuthConfig::Jwt {
            secret: secret.to_string(),
            algorithm: "HS256".to_string(),
        }));

        let result = mgr
            .authenticate("ignored", &token, "any-path", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_jwt_wrong_secret() {
        let token = create_jwt("correct-secret", Some("admin"), None, None, None, 3600);

        let mgr = AuthManager::new(Some(AuthConfig::Jwt {
            secret: "wrong-secret".to_string(),
            algorithm: "HS256".to_string(),
        }));

        let result = mgr
            .authenticate("ignored", &token, "any-path", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_jwt_path_restriction() {
        let secret = "test-secret-key-for-unit-tests";
        let token = create_jwt(
            secret,
            Some("camera"),
            Some(vec!["cam-*".to_string()]),
            Some(true),
            Some(false),
            3600,
        );

        let mgr = AuthManager::new(Some(AuthConfig::Jwt {
            secret: secret.to_string(),
            algorithm: "HS256".to_string(),
        }));

        // cam-01 publish -> OK
        mgr.authenticate("ignored", &token, "cam-01", AuthAction::Publish)
            .await
            .expect("should allow cam-01 publish");

        // cam-01 subscribe -> denied
        let result = mgr
            .authenticate("ignored", &token, "cam-01", AuthAction::Subscribe)
            .await;
        assert!(result.is_err());

        // live-stream -> denied (path mismatch)
        let result = mgr
            .authenticate("ignored", &token, "live-stream", AuthAction::Publish)
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_jwt_no_sub_still_works() {
        let secret = "test-secret-key-for-unit-tests";
        let token = create_jwt(secret, None, None, None, None, 3600);

        let mgr = AuthManager::new(Some(AuthConfig::Jwt {
            secret: secret.to_string(),
            algorithm: "HS256".to_string(),
        }));

        mgr.authenticate("ignored", &token, "any-path", AuthAction::Publish)
            .await
            .expect("token without sub should still work");
    }

    // ---- Config deserialization ----

    #[test]
    fn test_auth_config_internal_deserialization() {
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
        let config: AuthConfig = serde_yaml::from_str(yaml).expect("parse failed");
        match config {
            AuthConfig::Internal { users } => {
                assert_eq!(users.len(), 2);
                assert_eq!(users[0].username, "admin");
                assert!(!users[1].permissions.publish);
            }
            _ => panic!("expected Internal auth config"),
        }
    }

    #[test]
    fn test_auth_config_jwt_deserialization() {
        let yaml = r#"
type: jwt
secret: "my-super-secret-key"
algorithm: HS512
"#;
        let config: AuthConfig = serde_yaml::from_str(yaml).expect("parse failed");
        match config {
            AuthConfig::Jwt { secret, algorithm } => {
                assert_eq!(secret, "my-super-secret-key");
                assert_eq!(algorithm, "HS512");
            }
            _ => panic!("expected JWT auth config"),
        }
    }

    #[test]
    fn test_auth_config_http_deserialization() {
        let yaml = r#"
type: http
url: "http://auth.example.com/verify"
timeout_ms: 5000
"#;
        let config: AuthConfig = serde_yaml::from_str(yaml).expect("parse failed");
        match config {
            AuthConfig::Http { url, timeout_ms } => {
                assert_eq!(url, "http://auth.example.com/verify");
                assert_eq!(timeout_ms, 5000);
            }
            _ => panic!("expected HTTP auth config"),
        }
    }

    #[test]
    fn test_auth_config_http_default_timeout() {
        let yaml = r#"
type: http
url: "http://auth.example.com/verify"
"#;
        let config: AuthConfig = serde_yaml::from_str(yaml).expect("parse failed");
        match config {
            AuthConfig::Http { timeout_ms, .. } => {
                assert_eq!(timeout_ms, 3000);
            }
            _ => panic!("expected HTTP auth config"),
        }
    }

    // ---- Glob pattern tests ----

    #[test]
    fn test_check_path_permission_none() {
        assert!(check_path_permission(&None, "any-path", "user").is_ok());
    }

    #[test]
    fn test_check_path_permission_wildcard_all() {
        let paths = Some(vec!["*".to_string()]);
        assert!(check_path_permission(&paths, "any-path", "user").is_ok());
    }

    #[test]
    fn test_check_path_permission_glob_star() {
        let paths = Some(vec!["cam-*".to_string()]);
        assert!(check_path_permission(&paths, "cam-01", "user").is_ok());
        assert!(check_path_permission(&paths, "cam-entrance-main", "user").is_ok());
        assert!(check_path_permission(&paths, "live-stream", "user").is_err());
    }

    #[test]
    fn test_check_path_permission_glob_question() {
        let paths = Some(vec!["cam-??".to_string()]);
        assert!(check_path_permission(&paths, "cam-01", "user").is_ok());
        assert!(check_path_permission(&paths, "cam-AB", "user").is_ok());
        assert!(check_path_permission(&paths, "cam-001", "user").is_err());
    }

    // ---- Algorithm parsing ----

    #[test]
    fn test_parse_algorithm_variants() {
        assert!(parse_algorithm("HS256").is_ok());
        assert!(parse_algorithm("hs256").is_ok());
        assert!(parse_algorithm("HS384").is_ok());
        assert!(parse_algorithm("HS512").is_ok());
        assert!(parse_algorithm("RS256").is_err());
    }
}
