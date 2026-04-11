//! API 인증 및 Rate Limiting 미들웨어

use std::net::IpAddr;
use std::time::Instant;

use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use dashmap::DashMap;

use crate::contracts::{ApiAuthConfig, ApiRole};
use crate::state::AppState;
use mtrx_core::auth::verify_password;

// ============================================================
// 1. API 인증 미들웨어
// ============================================================

/// Read 이상 권한 필요 (Read, Admin 모두 통과)
pub async fn require_read(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    check_auth(&state, &headers, ApiRole::Read)?;
    Ok(next.run(request).await)
}

/// Write(Admin) 권한 필요
pub async fn require_write(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    check_auth(&state, &headers, ApiRole::Admin)?;
    Ok(next.run(request).await)
}

/// 인증 검사 공통 로직
fn check_auth(
    state: &AppState,
    headers: &HeaderMap,
    required_role: ApiRole,
) -> Result<(), StatusCode> {
    let config = state.api_auth.as_ref();
    let config = match config {
        Some(c) => c,
        None => return Ok(()), // 미설정 시 하위 호환 — 모든 접근 허용
    };

    let auth_header = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let role = match config.as_ref() {
        ApiAuthConfig::Internal { users } => {
            authenticate_basic(auth_header, users)?
        }
        ApiAuthConfig::Jwt { secret, algorithm } => {
            authenticate_bearer_jwt(auth_header, secret, algorithm)?
        }
        ApiAuthConfig::Http { .. } => {
            // HTTP 위임은 동기 미들웨어에서 지원 불가 — 향후 확장
            tracing::warn!("HTTP api_auth not supported in middleware yet");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    };

    if role < required_role {
        return Err(StatusCode::FORBIDDEN);
    }

    Ok(())
}

/// Basic Auth 파싱 및 검증
fn authenticate_basic(
    auth_header: &str,
    users: &[crate::contracts::ApiAuthUser],
) -> Result<ApiRole, StatusCode> {
    let encoded = auth_header
        .strip_prefix("Basic ")
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let decoded = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        encoded,
    )
    .map_err(|_| StatusCode::UNAUTHORIZED)?;

    let credentials = String::from_utf8(decoded).map_err(|_| StatusCode::UNAUTHORIZED)?;
    let (username, password) = credentials
        .split_once(':')
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let user = users
        .iter()
        .find(|u| u.username == username)
        .ok_or(StatusCode::UNAUTHORIZED)?;

    if !verify_password(&user.password, password) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    Ok(user.role.clone())
}

/// Bearer JWT 파싱 및 검증
fn authenticate_bearer_jwt(
    auth_header: &str,
    secret: &str,
    algorithm: &str,
) -> Result<ApiRole, StatusCode> {
    let token = auth_header
        .strip_prefix("Bearer ")
        .ok_or(StatusCode::UNAUTHORIZED)?;

    let algo = match algorithm.to_uppercase().as_str() {
        "HS256" => jsonwebtoken::Algorithm::HS256,
        "HS384" => jsonwebtoken::Algorithm::HS384,
        "HS512" => jsonwebtoken::Algorithm::HS512,
        _ => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    };

    let decoding_key = jsonwebtoken::DecodingKey::from_secret(secret.as_bytes());
    let mut validation = jsonwebtoken::Validation::new(algo);
    validation.validate_exp = true;
    validation.required_spec_claims.clear();

    let token_data = jsonwebtoken::decode::<ApiJwtClaims>(token, &decoding_key, &validation)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;

    Ok(token_data.claims.role.unwrap_or(ApiRole::Read))
}

#[derive(Debug, serde::Deserialize)]
struct ApiJwtClaims {
    role: Option<ApiRole>,
    #[allow(dead_code)]
    exp: Option<u64>,
}

// ============================================================
// 2. Rate Limiting 미들웨어
// ============================================================

/// Token Bucket 기반 Rate Limiter
pub struct RateLimiter {
    buckets: DashMap<IpAddr, TokenBucket>,
    rps: f64,
    burst: f64,
}

struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
}

impl RateLimiter {
    /// 새 RateLimiter 생성
    pub fn new(requests_per_second: u32, burst: u32) -> Self {
        Self {
            buckets: DashMap::new(),
            rps: requests_per_second as f64,
            burst: burst as f64,
        }
    }

    /// 요청 허용 여부 확인. true면 허용.
    pub fn check(&self, ip: IpAddr) -> bool {
        let now = Instant::now();
        let mut entry = self.buckets.entry(ip).or_insert_with(|| TokenBucket {
            tokens: self.burst,
            last_refill: now,
        });

        let bucket = entry.value_mut();
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rps).min(self.burst);
        bucket.last_refill = now;

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Rate limit 미들웨어
pub async fn rate_limit(
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<std::net::SocketAddr>>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let limiter = match &state.rate_limiter {
        Some(l) => l,
        None => return Ok(next.run(request).await),
    };

    let ip = connect_info
        .map(|ci| ci.0.ip())
        .unwrap_or(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));

    if !limiter.check(ip) {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }

    Ok(next.run(request).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rate_limiter_allows_burst() {
        let limiter = RateLimiter::new(10, 5);
        let ip = IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 1));

        for _ in 0..5 {
            assert!(limiter.check(ip));
        }
        // burst 소진 후 차단
        assert!(!limiter.check(ip));
    }

    #[test]
    fn test_rate_limiter_refills() {
        // 100 rps + 20ms sleep = 2 tokens refilled (timer granularity safe margin)
        let limiter = RateLimiter::new(100, 1);
        let ip = IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 1));

        assert!(limiter.check(ip));
        assert!(!limiter.check(ip));

        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(limiter.check(ip));
    }

    #[test]
    fn test_rate_limiter_per_ip() {
        let limiter = RateLimiter::new(10, 1);
        let ip1 = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 1));
        let ip2 = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 2));

        assert!(limiter.check(ip1));
        assert!(!limiter.check(ip1));
        // 다른 IP는 별도 버킷
        assert!(limiter.check(ip2));
    }

    #[test]
    fn test_authenticate_basic_plaintext() {
        let users = vec![crate::contracts::ApiAuthUser {
            username: "admin".to_string(),
            password: "secret".to_string(),
            role: ApiRole::Admin,
        }];

        let encoded = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            "admin:secret",
        );
        let header = format!("Basic {encoded}");
        let result = authenticate_basic(&header, &users);
        assert_eq!(result.unwrap(), ApiRole::Admin);
    }

    #[test]
    fn test_authenticate_basic_wrong_password() {
        let users = vec![crate::contracts::ApiAuthUser {
            username: "admin".to_string(),
            password: "secret".to_string(),
            role: ApiRole::Admin,
        }];

        let encoded = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            "admin:wrong",
        );
        let header = format!("Basic {encoded}");
        let result = authenticate_basic(&header, &users);
        assert_eq!(result.unwrap_err(), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn test_authenticate_basic_bcrypt() {
        let hash = bcrypt::hash("mypassword", 4).unwrap();
        let users = vec![crate::contracts::ApiAuthUser {
            username: "admin".to_string(),
            password: hash,
            role: ApiRole::Admin,
        }];

        let encoded = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            "admin:mypassword",
        );
        let header = format!("Basic {encoded}");
        let result = authenticate_basic(&header, &users);
        assert_eq!(result.unwrap(), ApiRole::Admin);
    }
}
