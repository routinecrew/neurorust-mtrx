# Brivva Rust Convention Guide

> Rust API Guidelines (RFC 430, C-* rules), Axum 공식 관례, Rust 생태계 idiomatic 패턴 기반.

---

## 1. Workspace 구조

```
brivva-backend/
├── Cargo.toml                 # workspace root (resolver = "2")
├── apps/
│   ├── api-server/            # Axum HTTP API (binary crate)
│   └── rtmp-server/           # RTMP 수신 서버 (binary crate)
├── crates/                    # 공유 library crates
│   ├── common/                # 에러, 응답, 쿼리, PBAC, 상수, prelude
│   ├── config/                # PostgreSQL, Redis 연결 설정
│   └── cache/                 # Redis 캐시 유틸리티
├── migrations/                # sqlx 마이그레이션 파일
└── k8s/                       # Kubernetes 배포 설정
```

### 변경: `packages/` → `crates/`
- Rust 생태계 표준 용어. workspace 내 공유 라이브러리는 `crates/` 디렉토리.
- `packages`는 npm/Node.js 관례이므로 사용하지 않는다.

---

## 2. 도메인 모듈 구조

각 도메인은 **5개 파일**로 구성:

```
apps/api-server/src/{domain}/
├── mod.rs            # 하위 모듈 pub 선언
├── routes.rs         # Router 정의 + 미들웨어 바인딩
├── handler.rs        # HTTP 핸들러 (Axum 공식 용어)
├── service.rs        # 비즈니스 로직 + 캐시 처리
├── repository.rs     # DB 쿼리 (모듈 free function)
└── types.rs          # 타입 정의 (Entity, DTO, Query params)
```

### 파일명 근거

| 파일 | 근거 |
|------|------|
| `handler.rs` | Axum 공식 문서에서 HTTP 함수를 "handler"로 지칭. `controller`는 Spring/MVC 관례 |
| `repository.rs` | DB 접근 레이어의 Rust 생태계 표준 명칭. `model`은 Entity 타입과 혼동 |
| `types.rs` | Rust에 "interface" 개념 없음. RFC 356에 따라 타입 모듈은 `types`로 명명 |
| `routes.rs` | 복수형이 Rust 생태계 관례 (`tests`, `utils`, `routes`) |

### mod.rs
```rust
pub mod handler;
pub mod repository;
pub mod routes;
pub mod service;
pub mod types;
```

---

## 3. 파일별 Convention

### 3.1 routes.rs

- `{domain}_routes()` 함수로 `Router<AppState>` 반환
- `super::handler` 별칭 사용
- 미들웨어는 `.layer()` 체이닝 (안쪽 = 나중 실행)

```rust
use axum::{middleware, routing::{get, post}, Router};
use crate::common::middleware::{auth, require_permission};
use crate::state::AppState;
use super::handler;

pub fn channel_routes() -> Router<AppState> {
    Router::new()
        .route("/", get(handler::list).post(handler::create))
        .route("/:id", get(handler::get_by_id).put(handler::update))
        .route("/:id/disconnect", post(handler::disconnect))
        .layer(middleware::from_fn(require_permission))
        .layer(middleware::from_fn(auth))
}
```

### 3.2 handler.rs

- Axum "handler" = HTTP 요청을 처리하는 async fn
- Extract → Validate → Service 호출 → Response 래핑
- 반환: `AppResult<Json<ApiResponse<T>>>` 또는 `AppResult<(StatusCode, Json<ApiResponse<T>>)>`

```rust
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use common::errors::{AppError, AppResult};
use common::response::ApiResponse;
use validator::Validate;

use crate::state::AppState;
use super::types::{Channel, ChannelFilter, CreateChannelPayload};
use super::service;

/// POST /channels
pub async fn create(
    State(state): State<AppState>,
    Json(payload): Json<CreateChannelPayload>,
) -> AppResult<(StatusCode, Json<ApiResponse<Channel>>)> {
    payload.validate()
        .map_err(|e| AppError::BadRequest(e.to_string()))?;

    let channel = service::create(&state, payload).await?;
    Ok((StatusCode::CREATED, Json(ApiResponse::created(channel))))
}

/// GET /channels
pub async fn list(
    State(state): State<AppState>,
    Query(filter): Query<ChannelFilter>,
) -> AppResult<Json<ApiResponse<PaginatedData<Channel>>>> {
    let (items, total) = service::list(&state, &filter).await?;
    Ok(Json(ApiResponse::paginated(items, total, &filter.base)))
}

/// GET /channels/:id
pub async fn get_by_id(
    State(state): State<AppState>,
    Path(id): Path<ChannelId>,
) -> AppResult<Json<ApiResponse<Channel>>> {
    let channel = service::get_by_id(&state, id).await?;
    Ok(Json(ApiResponse::ok(channel)))
}
```

### 3.3 service.rs

- 비즈니스 로직 담당
- `&AppState` 참조로 전달
- repository 호출 → 캐시 무효화 → 로깅
- trait 기반 추상화 (테스트 가능성 확보)

```rust
use common::errors::{AppError, AppResult};
use crate::state::AppState;
use super::types::{Channel, ChannelFilter, CreateChannelPayload, ChannelId};
use super::repository;

const CACHE_PREFIX: &str = "channel";
const CACHE_TTL: u64 = 600;

pub async fn create(state: &AppState, payload: CreateChannelPayload) -> AppResult<Channel> {
    let channel = repository::insert(&state.db, &state.schema, &payload).await?;

    cache::invalidate(&mut state.redis.clone(), CACHE_PREFIX, &[
        &format!("user:{}:*", payload.user_id),
        "list:*",
    ]).await;

    tracing::info!(channel_id = %channel.id, "channel created");
    Ok(channel)
}

pub async fn get_by_id(state: &AppState, id: ChannelId) -> AppResult<Channel> {
    repository::find_by_id(&state.db, &state.schema, id)
        .await?
        .ok_or_else(|| AppError::NotFound("channel not found".into()))
}

pub async fn list(
    state: &AppState,
    filter: &ChannelFilter,
) -> AppResult<(Vec<Channel>, i64)> {
    repository::find_all(&state.db, &state.schema, filter).await
}
```

### 3.4 repository.rs

- DB 쿼리 레이어. **모듈 free function** 사용 (Unit Struct 네임스페이스 금지)
  - Rust에서 모듈 자체가 네임스페이스. `repository::insert()` 로 충분
- 모든 사용자 입력은 반드시 `$N` parameterized query (SQL injection 방지)
- 스키마는 `&format!("{schema}.table")` 으로 동적 처리 (스키마명은 내부 제어값)

```rust
use common::errors::{AppError, AppResult};
use sqlx::PgPool;
use super::types::{Channel, ChannelFilter, CreateChannelPayload, ChannelId};

/// INSERT → RETURNING *
pub async fn insert(
    pool: &PgPool,
    schema: &str,
    payload: &CreateChannelPayload,
) -> AppResult<Channel> {
    sqlx::query_as::<_, Channel>(&format!(
        r#"
        INSERT INTO {schema}.channels
            (user_id, name, platform, connection_type, rtmp_url, stream_key, account_name, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, NOW(), NOW())
        RETURNING *
        "#
    ))
    .bind(payload.user_id.0)           // Newtype → inner value
    .bind(&payload.name)
    .bind(&payload.platform.to_string())
    .bind(payload.connection_type.as_str())
    .bind(payload.rtmp_url.as_deref())
    .bind(payload.stream_key.as_deref())
    .bind(payload.account_name.as_deref())
    .fetch_one(pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "insert channel failed");
        AppError::Database(e)
    })
}

/// SELECT by ID
pub async fn find_by_id(
    pool: &PgPool,
    schema: &str,
    id: ChannelId,
) -> AppResult<Option<Channel>> {
    sqlx::query_as::<_, Channel>(&format!(
        "SELECT * FROM {schema}.channels WHERE id = $1"
    ))
    .bind(id.0)
    .fetch_optional(pool)
    .await
    .map_err(AppError::Database)
}

/// SELECT with filter + pagination (모든 조건은 $N 바인딩)
pub async fn find_all(
    pool: &PgPool,
    schema: &str,
    filter: &ChannelFilter,
) -> AppResult<(Vec<Channel>, i64)> {
    let page = filter.base.page();
    let limit = filter.base.limit();
    let offset = filter.base.offset();

    // 동적 WHERE 조건: 반드시 parameterized
    let mut conditions = vec!["TRUE".to_string()];
    let mut bind_idx = 3u32; // $1=limit, $2=offset 이후부터

    if filter.user_id.is_some() {
        conditions.push(format!("user_id = ${bind_idx}"));
        bind_idx += 1;
    }
    if filter.platform.is_some() {
        conditions.push(format!("platform = ${bind_idx}"));
        bind_idx += 1;
    }
    if filter.status.is_some() {
        conditions.push(format!("status = ${bind_idx}"));
        // bind_idx += 1;  // 마지막이면 생략 가능
    }

    let where_clause = conditions.join(" AND ");

    // Data query
    let mut query = sqlx::query_as::<_, Channel>(&format!(
        "SELECT * FROM {schema}.channels WHERE {where_clause} ORDER BY created_at DESC LIMIT $1 OFFSET $2"
    ))
    .bind(limit)
    .bind(offset);

    if let Some(uid) = &filter.user_id { query = query.bind(uid.0); }
    if let Some(p) = &filter.platform   { query = query.bind(p.as_str()); }
    if let Some(s) = &filter.status     { query = query.bind(s.as_str()); }

    let rows = query.fetch_all(pool).await.map_err(AppError::Database)?;

    // Count query
    let mut count_query = sqlx::query_as::<_, (i64,)>(&format!(
        "SELECT COUNT(*) FROM {schema}.channels WHERE {where_clause}"
    ));
    if let Some(uid) = &filter.user_id { count_query = count_query.bind(uid.0); }
    if let Some(p) = &filter.platform   { count_query = count_query.bind(p.as_str()); }
    if let Some(s) = &filter.status     { count_query = count_query.bind(s.as_str()); }

    let (total,) = count_query.fetch_one(pool).await.map_err(AppError::Database)?;

    Ok((rows, total))
}
```

### 3.5 types.rs

**Entity, Newtype, Enum, DTO** 를 정의하는 파일.

#### Newtype 패턴 (C-NEWTYPE)
```rust
/// 타입 안전한 ID — i32와 혼동 방지
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
#[serde(transparent)]
#[sqlx(transparent)]
pub struct ChannelId(pub i32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
#[serde(transparent)]
#[sqlx(transparent)]
pub struct UserId(pub i32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
#[serde(transparent)]
#[sqlx(transparent)]
pub struct BroadcastId(pub i32);
```

#### Status/Platform Enum (C-CUSTOM-TYPE)
```rust
/// 열거 가능한 값은 반드시 enum으로 표현
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum ChannelStatus {
    Idle,
    Live,
    Error,
}

impl ChannelStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Live => "live",
            Self::Error => "error",
        }
    }
}

impl std::fmt::Display for ChannelStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum Platform {
    Youtube,
    Twitch,
    Afreeca,
    Chzzk,
    Kick,
    Custom,
}

impl Platform {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Youtube => "youtube",
            Self::Twitch => "twitch",
            Self::Afreeca => "afreeca",
            Self::Chzzk => "chzzk",
            Self::Kick => "kick",
            Self::Custom => "custom",
        }
    }
}

impl std::fmt::Display for Platform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
```

#### Entity (C-COMMON-TRAITS)
```rust
/// Entity — DB row 1:1 매핑
/// C-COMMON-TRAITS: Debug, Clone, PartialEq, Eq, Serialize, Deserialize, FromRow 구현
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct Channel {
    pub id: ChannelId,
    pub user_id: UserId,
    pub name: String,
    pub platform: Platform,
    pub connection_type: String,
    pub status: ChannelStatus,
    pub rtmp_url: Option<String>,
    pub stream_key: Option<String>,
    pub account_name: Option<String>,
    pub followers: Option<i32>,
    pub broadcast_count: Option<i32>,
    pub is_enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl std::fmt::Display for Channel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Channel({}, {}, {})", self.id.0, self.name, self.platform)
    }
}
```

#### Filter/Query (ListQuery 상속)
```rust
/// 목록 조회용 필터 — base로 공통 페이지네이션 포함
#[derive(Debug, Clone, Deserialize)]
pub struct ChannelFilter {
    #[serde(flatten)]
    pub base: ListQuery,
    pub user_id: Option<UserId>,
    pub platform: Option<Platform>,
    pub status: Option<ChannelStatus>,
}
```

#### DTO (Create/Update Payload)
```rust
/// 생성 요청 DTO
/// - DTO 명명: `Create{Domain}Payload` / `Update{Domain}Payload`
/// - "Request"도 가능하나 "Payload"가 HTTP body 의미를 더 명확히 전달
#[derive(Debug, Deserialize, validator::Validate)]
#[serde(rename_all = "camelCase")]
pub struct CreateChannelPayload {
    pub user_id: UserId,
    #[validate(length(min = 1, max = 100))]
    pub name: String,
    pub platform: Platform,
    pub connection_type: Option<String>,
    #[validate(length(max = 500))]
    pub rtmp_url: Option<String>,
    #[validate(length(max = 500))]
    pub stream_key: Option<String>,
    pub account_name: Option<String>,
}

/// 수정 요청 DTO — 모든 필드 Option (PATCH 시맨틱)
#[derive(Debug, Deserialize, validator::Validate)]
#[serde(rename_all = "camelCase")]
pub struct UpdateChannelPayload {
    #[validate(length(min = 1, max = 100))]
    pub name: Option<String>,
    pub is_enabled: Option<bool>,
    #[validate(length(max = 500))]
    pub rtmp_url: Option<String>,
    #[validate(length(max = 500))]
    pub stream_key: Option<String>,
}
```

#### From trait 변환 (C-CONV-TRAITS)
```rust
/// DTO → Domain 변환이 필요한 경우 From trait 사용
impl From<CreateChannelPayload> for NewChannel {
    fn from(p: CreateChannelPayload) -> Self {
        Self {
            user_id: p.user_id,
            name: p.name,
            platform: p.platform,
            connection_type: p.connection_type.unwrap_or_else(|| "rtmp".into()),
        }
    }
}
```

---

## 4. 공유 Crates

### crates/common

```
crates/common/src/
├── lib.rs           # 모듈 선언
├── errors.rs        # AppError (thiserror) + IntoResponse + AppResult<T>
├── response.rs      # ApiResponse<T>, PaginatedData<T>
├── query.rs         # ListQuery (공통 페이지네이션)
├── constants.rs     # 상수값
├── pbac.rs          # Action, Resource enum
└── prelude.rs       # 자주 쓰는 타입 re-export
```

#### lib.rs
```rust
pub mod constants;
pub mod errors;
pub mod pbac;
pub mod prelude;
pub mod query;
pub mod response;
```

#### prelude.rs (re-export 패턴)
```rust
//! `use common::prelude::*;` 로 자주 쓰는 타입 일괄 import
pub use crate::errors::{AppError, AppResult};
pub use crate::response::{ApiResponse, PaginatedData};
pub use crate::query::ListQuery;
```

#### errors.rs
```rust
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use thiserror::Error;

/// C-GOOD-ERR: 의미 있는 에러 타입, Display는 소문자, 마침표 없음
#[derive(Error, Debug)]
pub enum AppError {
    #[error("{0}")]
    NotFound(String),

    #[error("{0}")]
    BadRequest(String),

    #[error("{0}")]
    Unauthorized(String),

    #[error("{0}")]
    Forbidden(String),

    #[error("{0}")]
    Conflict(String),

    #[error("internal server error")]
    Internal(#[from] anyhow::Error),

    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("cache error: {0}")]
    Cache(#[from] redis::RedisError),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, message) = match &self {
            Self::NotFound(m)     => (StatusCode::NOT_FOUND, m.clone()),
            Self::BadRequest(m)   => (StatusCode::BAD_REQUEST, m.clone()),
            Self::Unauthorized(m) => (StatusCode::UNAUTHORIZED, m.clone()),
            Self::Forbidden(m)    => (StatusCode::FORBIDDEN, m.clone()),
            Self::Conflict(m)     => (StatusCode::CONFLICT, m.clone()),
            Self::Internal(e) => {
                tracing::error!(error = ?e, "internal error");
                (StatusCode::INTERNAL_SERVER_ERROR, "internal server error".into())
            }
            Self::Database(e) => {
                tracing::error!(error = ?e, "database error");
                (StatusCode::INTERNAL_SERVER_ERROR, "database error".into())
            }
            Self::Cache(e) => {
                tracing::warn!(error = ?e, "cache error");
                (StatusCode::INTERNAL_SERVER_ERROR, "cache error".into())
            }
        };

        (status, Json(json!({ "result": false, "message": message }))).into_response()
    }
}

pub type AppResult<T> = Result<T, AppError>;
```

#### query.rs — Getter 네이밍 (C-GETTER)
```rust
use serde::Deserialize;

/// 공통 페이지네이션/정렬/검색 파라미터
/// C-GETTER: get_ prefix 금지. `page()` not `get_page()`
#[derive(Debug, Clone, Deserialize, Default)]
pub struct ListQuery {
    #[serde(rename = "page")]
    page_param: Option<i64>,
    #[serde(rename = "limit")]
    limit_param: Option<i64>,
    sort: Option<String>,
    dir: Option<String>,
    pub q: Option<String>,
}

impl ListQuery {
    pub fn page(&self) -> i64 {
        self.page_param.unwrap_or(1).max(1)
    }

    pub fn limit(&self) -> i64 {
        self.limit_param.unwrap_or(20).clamp(1, 100)
    }

    pub fn offset(&self) -> i64 {
        (self.page() - 1) * self.limit()
    }

    pub fn sort_column(&self) -> &str {
        self.sort.as_deref().unwrap_or("created_at")
    }

    pub fn sort_direction(&self) -> &str {
        match self.dir.as_deref() {
            Some("DESC" | "desc") => "DESC",
            _ => "ASC",
        }
    }

    pub fn search_term(&self) -> &str {
        self.q.as_deref().unwrap_or("")
    }
}
```

#### response.rs
```rust
use serde::Serialize;
use crate::query::ListQuery;

/// 단건 응답
#[derive(Debug, Serialize)]
pub struct ApiResponse<T: Serialize> {
    pub result: bool,
    pub message: String,
    pub data: T,
}

impl<T: Serialize> ApiResponse<T> {
    pub fn ok(data: T) -> Self {
        Self { result: true, message: "ok".into(), data }
    }

    pub fn created(data: T) -> Self {
        Self { result: true, message: "created".into(), data }
    }
}

impl ApiResponse<PaginatedData<()>> {
    /// paginated 헬퍼: Vec<T> + total count로 PaginatedData 생성
    pub fn paginated<T: Serialize>(
        items: Vec<T>,
        total: i64,
        query: &ListQuery,
    ) -> ApiResponse<PaginatedData<T>> {
        let limit = query.limit();
        let total_pages = (total as f64 / limit as f64).ceil() as i64;
        ApiResponse {
            result: true,
            message: "ok".into(),
            data: PaginatedData {
                items,
                total,
                page: query.page(),
                limit,
                total_pages,
            },
        }
    }
}

/// 페이지네이션 래퍼
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PaginatedData<T: Serialize> {
    pub items: Vec<T>,       // "data" 중첩 방지 → "items"
    pub total: i64,          // "count" → "total" (더 명확)
    pub page: i64,
    pub limit: i64,
    pub total_pages: i64,
}
```

### crates/config

```
crates/config/src/
├── lib.rs
├── database.rs       # "postgres.rs" → "database.rs" (추상화 수준 통일)
└── redis.rs          # "redis_conn.rs" → "redis.rs" (불필요한 suffix 제거)
```

### crates/cache

```
crates/cache/src/
└── lib.rs            # invalidate(), get_or_set() 등 캐시 유틸
```

---

## 5. AppState

```rust
use sqlx::PgPool;
use redis::aio::MultiplexedConnection;

/// 애플리케이션 전역 상태
/// - AppState는 내부용 구조체이므로 pub 필드 허용 (C-STRUCT-PRIVATE 예외)
/// - 외부 노출 API 타입은 private 필드 + getter 사용
#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub redis: MultiplexedConnection,
    pub schema: String,
}
```

---

## 6. 에러 처리 전략

| 레이어 | crate | 전략 |
|--------|-------|------|
| `crates/*` (library) | `thiserror` | 구조화된 `AppError` enum. caller가 match 가능 |
| `apps/*` (application) | `thiserror` + `anyhow` | AppError로 처리, 예외 상황은 `anyhow::Context` 사용 |

### 규칙

1. **C-GOOD-ERR**: `Display` 메시지는 소문자로 시작, 마침표 없음
2. **`?` 연산자**: 에러 전파의 기본. 명시적 `map_err`는 로깅이 필요할 때만
3. **NotFound**: service 레이어에서 `Option` → `AppError::NotFound` 변환
4. **Validation**: handler에서 `dto.validate().map_err(...)` → `AppError::BadRequest`
5. **#[from]**: `thiserror`의 `#[from]`으로 자동 변환 (`sqlx::Error`, `redis::RedisError`)

---

## 7. 네이밍 Convention

### 7.1 RFC 430 기본 규칙

| 대상 | 규칙 | 예시 |
|------|------|------|
| Crate | `snake_case` (단일 단어 선호) | `common`, `config` |
| Module / File | `snake_case` | `channel/`, `repository.rs` |
| Type / Trait | `UpperCamelCase` | `Channel`, `ChannelStatus` |
| Enum Variant | `UpperCamelCase` | `Platform::Youtube` |
| Function / Method | `snake_case` | `find_by_id`, `insert` |
| Constant / Static | `SCREAMING_SNAKE_CASE` | `CACHE_TTL`, `MAX_CONNECTIONS` |
| Type Parameter | 단일 대문자 | `T`, `E`, `S` |
| Lifetime | 단일 소문자 | `'a`, `'de` |
| Macro | `snake_case!` | `vec!`, `println!` |

### 7.2 Acronym 처리

- UpperCamelCase: 하나의 단어로 취급 → `Uuid`, `Rtmp`, `Http` (~~UUID~~, ~~RTMP~~)
- snake_case: 전부 소문자 → `rtmp_url`, `http_client`

### 7.3 도메인별 네이밍

| 대상 | 규칙 | 예시 |
|------|------|------|
| Router 함수 | `{domain}_routes()` | `channel_routes()` |
| Handler 함수 | CRUD + REST 동사 | `create`, `list`, `get_by_id`, `update`, `delete` |
| Service 함수 | Handler와 동일 | `create`, `list`, `get_by_id` |
| Repository 함수 | DB 동사 | `insert`, `find_by_id`, `find_all`, `update`, `delete` |
| Entity | 도메인명 단수 | `Channel`, `Broadcast`, `User` |
| Newtype ID | `{Domain}Id` | `ChannelId`, `UserId` |
| Status enum | `{Domain}Status` | `ChannelStatus`, `BroadcastStatus` |
| 생성 DTO | `Create{Domain}Payload` | `CreateChannelPayload` |
| 수정 DTO | `Update{Domain}Payload` | `UpdateChannelPayload` |
| Filter/Query | `{Domain}Filter` | `ChannelFilter` |
| 캐시 prefix | `{domain}:{key}` | `channel:user:1:list` |

### 7.4 Conversion 메서드 (C-CONV)

| Prefix | 비용 | 소유권 | 예시 |
|--------|------|--------|------|
| `as_` | 무비용 | 빌림→빌림 | `as_str()`, `as_bytes()` |
| `to_` | 할당 발생 | 빌림→소유 | `to_string()`, `to_lowercase()` |
| `into_` | 소유권 이동 | 소유→소유 | `into_inner()`, `into_bytes()` |

### 7.5 Getter (C-GETTER)

- `get_` prefix 사용 금지
- `fn name(&self) -> &str` (~~`fn get_name()`~~)
- 검증 포함 getter: `fn get(&self, idx: usize) -> Option<&T>` + `unsafe fn get_unchecked()`

---

## 8. Trait 기반 설계

인프라 소프트웨어는 테스트 가능성과 확장성을 위해 trait 추상화를 적극 사용한다.

### Repository Trait (선택적 적용)
```rust
/// 테스트에서 mock 가능한 repository 인터페이스
#[async_trait::async_trait]
pub trait ChannelRepository: Send + Sync {
    async fn insert(&self, payload: &CreateChannelPayload) -> AppResult<Channel>;
    async fn find_by_id(&self, id: ChannelId) -> AppResult<Option<Channel>>;
    async fn find_all(&self, filter: &ChannelFilter) -> AppResult<(Vec<Channel>, i64)>;
    async fn update(&self, id: ChannelId, payload: &UpdateChannelPayload) -> AppResult<Channel>;
    async fn delete(&self, id: ChannelId) -> AppResult<()>;
}

/// PostgreSQL 구현
pub struct PgChannelRepository {
    pool: PgPool,
    schema: String,
}

#[async_trait::async_trait]
impl ChannelRepository for PgChannelRepository {
    async fn insert(&self, payload: &CreateChannelPayload) -> AppResult<Channel> {
        // sqlx 쿼리 ...
    }
    // ...
}
```

### 적용 기준
- 단순 CRUD 도메인: free function으로 충분 (over-engineering 방지)
- 복잡한 비즈니스 로직 / 외부 연동: trait 추상화 적용
- 테스트가 중요한 핵심 도메인: trait 필수

---

## 9. Common Traits 체크리스트 (C-COMMON-TRAITS)

새 타입을 정의할 때 아래 체크리스트를 확인:

| Trait | 적용 대상 | 비고 |
|-------|----------|------|
| `Debug` | **모든 public 타입** | 필수. `#[derive(Debug)]` |
| `Clone` | 대부분의 타입 | 값 복사가 필요한 경우 |
| `PartialEq`, `Eq` | Entity, Newtype, Enum | 비교 연산 |
| `Hash` | Newtype ID, Enum | HashMap/HashSet key로 사용 시 |
| `Default` | Config, Filter, Builder | 기본값이 의미 있는 경우 |
| `Display` | Enum, Newtype ID, Entity | 로깅/출력용 |
| `Serialize` | Entity, Response | API 응답에 포함 |
| `Deserialize` | DTO, Filter, Config | API 요청에서 수신 |
| `Send + Sync` | 자동 구현 확인 | async 환경 필수 |

---

## 10. 미들웨어 체이닝

```rust
// Axum layer 순서: 바깥쪽 layer가 먼저 실행
// 따라서 auth → permission 순서를 원하면:
.layer(middleware::from_fn(require_permission))  // 2nd: inner (나중 추가 = 먼저 실행이 아님)
.layer(middleware::from_fn(auth))                // 1st: outer (나중 추가 = 먼저 실행)
```

---

## 11. API 응답 포맷

```json
// 단건
{ "result": true, "message": "ok", "data": { ... } }

// 목록 (페이지네이션)
{
  "result": true,
  "message": "ok",
  "data": {
    "items": [...],
    "total": 100,
    "page": 1,
    "limit": 20,
    "totalPages": 5
  }
}

// 에러 (C-GOOD-ERR: 소문자, 마침표 없음)
{ "result": false, "message": "channel not found" }
```

---

## 12. 보안 규칙

1. **SQL Injection 방지**: 사용자 입력은 반드시 `$N` parameterized query. `format!` 문자열 보간에 사용자 값 직접 삽입 금지
2. **스키마명**: 내부 제어값이므로 `format!("{schema}.table")` 허용
3. **Secret 관리**: 환경변수로 주입, 코드에 하드코딩 금지
4. **JWT**: Bearer token → middleware에서 검증 → `extensions_mut().insert(claims)`

---

## 13. 기술 스택

| 역할 | Crate | 버전 |
|------|-------|------|
| HTTP Framework | `axum` | 0.7+ |
| Middleware | `tower`, `tower-http` | 0.4+, 0.5+ |
| Database | `sqlx` (PostgreSQL) | 0.7+ |
| Cache | `redis` | 0.24+ |
| Auth | `jsonwebtoken` | 9+ |
| Validation | `validator` | 0.18+ |
| Serialization | `serde`, `serde_json` | 1 |
| API Docs | `utoipa`, `utoipa-swagger-ui` | 4+, 6+ |
| Error (library) | `thiserror` | 1+ |
| Error (app) | `anyhow` | 1+ |
| Logging | `tracing`, `tracing-subscriber` | 0.1, 0.3 |
| Async Runtime | `tokio` (full) | 1+ |
| Env | `dotenvy` | 0.15+ |
| Time | `chrono` | 0.4+ |
| UUID | `uuid` | 1+ |

---

## 14. 파일 생성 체크리스트

새 도메인 모듈을 추가할 때:

```
1. src/{domain}/mod.rs         → 모듈 선언
2. src/{domain}/types.rs       → Newtype ID + Status enum + Entity + Filter + Payload
3. src/{domain}/repository.rs  → free function: insert, find_by_id, find_all, update, delete
4. src/{domain}/service.rs     → 비즈니스 로직 + 캐시
5. src/{domain}/handler.rs     → HTTP handler: create, list, get_by_id, update, delete
6. src/{domain}/routes.rs      → {domain}_routes() → Router<AppState>
7. src/main.rs                 → mod {domain}; 추가
8. src/router.rs               → .nest("/{domain}s", {domain}::routes::{domain}_routes()) 추가
```

### types.rs 작성 순서
```
1. Newtype ID       (#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ...)])
2. Status Enum      (+ Display impl + as_str())
3. Entity Struct    (#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, FromRow)])
4. Entity Display   (impl Display)
5. Filter Struct    (#[serde(flatten)] base: ListQuery)
6. Create Payload   (#[derive(Debug, Deserialize, Validate)])
7. Update Payload   (모든 필드 Option)
8. From impls       (DTO → Domain 변환)
```
