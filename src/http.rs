//! HTTP mode (axum) for plain-curl agents.
//!
//! This module serves the REST routes and mounts the streamable HTTP MCP
//! endpoint at `/mcp`. The binary is the sole S3 reader/writer. Remote
//! agents talk only to this HTTP interface (or to MCP over stdio); the
//! HTTP interface never returns Garage credentials and no presigned URL
//! is ever issued. A stdio process reads its credentials from its local
//! environment or files.
//!
//! Deployment note (see README): the intended deployment is
//! private-network / localhost. When `DAYFLY_HTTP_BEARER_TOKEN` is
//! set, every HTTP route requires `Authorization: Bearer <token>`,
//! except the favicon, robots, security.txt, and service document
//! routes. With `DAYFLY_WRITE_REQUIRES_TOKEN` on, reads stay anonymous
//! and only the mutating routes require the token. That token is a simple
//! option for the binary's own endpoint; it is not the Garage
//! credential and bucket privacy is not a substitute for securing
//! this endpoint.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{
    ConnectInfo, DefaultBodyLimit, FromRequest, MatchedPath, Multipart, Path, Query, Request, State,
};
use axum::http::header::{
    ACCEPT, ALLOW, AUTHORIZATION, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE,
    ETAG, HOST, IF_NONE_MATCH, RANGE, RETRY_AFTER,
};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, Uri};
use axum::middleware::{self, map_response, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use futures::StreamExt;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use serde::Serialize;
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

use crate::client_addr::{self, ClientAddr};
use crate::config::{Config, TextAsset};
use crate::content_type::content_disposition;
use crate::metrics::Metrics;
use crate::rate_limit::RateLimiter;
use crate::store::{
    log_paste_id, parse_list_window_request, parse_range_header, ListCursor, ListWindowRequest,
    PasteFields, PasteMetadata, SearchOptions, Store, StoreError, StoreHandle, Ttl, TtlParseError,
    MULTIPART_CHUNK_BYTES,
};
use crate::web::{api_write_allowed, Footer};

/// Maximum bytes for one multipart metadata text field.
///
/// The upload routes disable the axum body limit, so a metadata field
/// needs its own bound. The file field keeps the configured file cap.
pub const MULTIPART_METADATA_MAX_BYTES: usize = 1024;

/// Why a multipart metadata field could not be read.
pub(crate) enum MultipartFieldError {
    /// The field exceeded [`MULTIPART_METADATA_MAX_BYTES`].
    TooLarge,
    /// The multipart body failed, or the field was not UTF-8.
    Malformed(String),
    /// The body stalled past the configured read timeout.
    Timeout,
    /// The in-flight buffered-byte budget would be exceeded.
    BufferedLimit,
}

/// Read one multipart metadata field through a bounded reader.
///
/// `Field::text()` collects the complete field, and the upload routes
/// disable the axum body limit. This helper stops at the metadata bound
/// instead of buffering an arbitrary field.
pub(crate) async fn read_metadata_field(
    mut field: axum::extract::multipart::Field<'_>,
    timeout_seconds: u64,
) -> Result<String, MultipartFieldError> {
    let mut bytes = Vec::new();
    loop {
        let chunk = if timeout_seconds == 0 {
            field
                .chunk()
                .await
                .map_err(|e| MultipartFieldError::Malformed(e.to_string()))?
        } else {
            match tokio::time::timeout(Duration::from_secs(timeout_seconds), field.chunk()).await {
                Ok(result) => result.map_err(|e| MultipartFieldError::Malformed(e.to_string()))?,
                Err(_) => return Err(MultipartFieldError::Timeout),
            }
        };
        let Some(chunk) = chunk else {
            break;
        };
        if bytes.len().saturating_add(chunk.len()) > MULTIPART_METADATA_MAX_BYTES {
            return Err(MultipartFieldError::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes)
        .map_err(|_| MultipartFieldError::Malformed("multipart field is not UTF-8".to_string()))
}

/// Turn a metadata-field read error into the API response.
fn multipart_field_failure(error: MultipartFieldError) -> Response {
    match error {
        MultipartFieldError::TooLarge => error_response(StoreError::TooLarge {
            limit: MULTIPART_METADATA_MAX_BYTES as u64,
        }),
        MultipartFieldError::Malformed(message) => {
            bad_request(format!("invalid multipart body: {message}"))
        }
        MultipartFieldError::Timeout => error_response(StoreError::RequestTimeout(
            "request body read timed out".to_string(),
        )),
        MultipartFieldError::BufferedLimit => buffered_limit_response(),
    }
}

/// The in-flight caps for one [`AppState`].
///
/// A `None` semaphore means the cap is off (the configured limit is
/// zero). The semaphores are built at startup from the configuration.
/// A reload does not resize them: a cap change needs a restart, like
/// the bind address. The timeouts are read per request instead, so a
/// reload applies them at once.
pub struct InFlightLimits {
    global: Option<Arc<Semaphore>>,
    uploads: Option<Arc<Semaphore>>,
    search_list: Option<Arc<Semaphore>>,
    buffered: Option<Arc<ByteBudget>>,
}

/// The process-wide byte budget for in-flight buffered request work.
struct ByteBudget {
    limit: u64,
    used: Mutex<u64>,
}

/// One reserved slice of the in-flight buffered byte budget.
pub(crate) struct BufferedBytesGuard {
    budget: Option<Arc<ByteBudget>>,
    bytes: u64,
}

impl ByteBudget {
    fn new(limit: u64) -> Option<Arc<Self>> {
        (limit > 0).then(|| {
            Arc::new(Self {
                limit,
                used: Mutex::new(0),
            })
        })
    }

    fn try_reserve(self: &Arc<Self>, bytes: u64) -> Option<BufferedBytesGuard> {
        let mut used = self
            .used
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if used.saturating_add(bytes) > self.limit {
            return None;
        }
        *used += bytes;
        Some(BufferedBytesGuard {
            budget: Some(Arc::clone(self)),
            bytes,
        })
    }
}

impl Drop for BufferedBytesGuard {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            let mut used = budget
                .used
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *used = used.saturating_sub(self.bytes);
        }
    }
}

/// Build one semaphore, or `None` when the limit disables the cap.
fn cap_semaphore(limit: u32) -> Option<Arc<Semaphore>> {
    if limit == 0 {
        None
    } else {
        Some(Arc::new(Semaphore::new(limit as usize)))
    }
}

impl InFlightLimits {
    fn from_config(config: &crate::config::Config) -> Self {
        Self {
            global: cap_semaphore(config.http_max_in_flight),
            uploads: cap_semaphore(config.http_max_uploads),
            search_list: cap_semaphore(config.http_max_search_list),
            buffered: ByteBudget::new(config.http_max_buffered_bytes),
        }
    }
}

#[derive(Clone)]
pub struct AppState {
    store: StoreHandle,
    rate_limiter: Arc<RateLimiter>,
    metrics: Option<Arc<Metrics>>,
    in_flight: Arc<InFlightLimits>,
}

impl AppState {
    pub fn new(store: Store) -> Self {
        Self {
            in_flight: Arc::new(InFlightLimits::from_config(&store.config)),
            store: StoreHandle::new(store),
            rate_limiter: Arc::new(RateLimiter::new()),
            metrics: None,
        }
    }

    /// Build a state that records Prometheus metrics.
    pub fn with_metrics(store: Store, metrics: Arc<Metrics>) -> Self {
        Self {
            in_flight: Arc::new(InFlightLimits::from_config(&store.config)),
            store: StoreHandle::new(store),
            rate_limiter: Arc::new(RateLimiter::new()),
            metrics: Some(metrics),
        }
    }

    /// The metrics registry, when the metrics listener is enabled.
    pub fn metrics(&self) -> Option<&Metrics> {
        self.metrics.as_deref()
    }

    /// The process-wide request limiter.
    ///
    /// It survives a store reload: the configured rate changes, and the
    /// buckets keep counting.
    pub(crate) fn rate_limiter(&self) -> &RateLimiter {
        &self.rate_limiter
    }

    /// The store snapshot for one operation.
    ///
    /// An operation must take one snapshot and use it for its full
    /// duration. A reload affects the next request, not one in progress.
    pub fn store(&self) -> Arc<Store> {
        self.store.get()
    }

    /// A shared handle for the MCP service and the reload watcher.
    pub fn store_handle(&self) -> StoreHandle {
        self.store.clone()
    }

    /// Replace the store after a successful reload.
    pub fn replace_store(&self, store: Store) {
        self.store.replace(store);
    }

    /// Reserve bytes of in-flight buffered work.
    ///
    /// Returns `None` when the configured budget would be exceeded. A
    /// zero budget returns a guard that does nothing.
    pub(crate) fn reserve_buffered(&self, bytes: u64) -> Option<BufferedBytesGuard> {
        match &self.in_flight.buffered {
            Some(budget) => budget.try_reserve(bytes),
            None => Some(BufferedBytesGuard {
                budget: None,
                bytes: 0,
            }),
        }
    }
}

/// Check the bearer token for a route. The API routes and the human UI
/// routes share this one function, so both use the constant-time compare.
// Axum handlers return `Response` directly; boxing it here would only add
// indirection at every call site.
#[allow(clippy::result_large_err)]
pub(crate) fn check_auth(store: &Store, headers: &HeaderMap) -> Result<(), Response> {
    let Some(token) = store.config.http_bearer_token.as_deref() else {
        return Ok(());
    };
    // Compare the credential in constant time. A byte-by-byte comparison
    // stops at the first difference, so response timing would reveal how
    // many leading bytes of the token are correct. The credential length
    // is still visible through the timing, which is accepted.
    // A non-UTF-8 header value is rejected here.
    let ok = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| bearer_matches(v, token));
    if ok {
        Ok(())
    } else {
        Err(unauthorized_response())
    }
}

/// Check whether a read may proceed.
///
/// With `DAYFLY_WRITE_REQUIRES_TOKEN` on, reads are anonymous and the
/// bearer token gates only the mutating routes. With it off, this is the
/// same check as [`check_auth`], so an existing deployment keeps its
/// current behavior.
// Axum handlers return `Response` directly; boxing it here would only add
// indirection at every call site.
#[allow(clippy::result_large_err)]
pub(crate) fn check_read_auth(store: &Store, headers: &HeaderMap) -> Result<(), Response> {
    if store.config.write_requires_token {
        return Ok(());
    }
    check_auth(store, headers)
}

fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({
            "error": "unauthorized",
            "code": "unauthorized",
        })),
    )
        .into_response()
}

/// Check whether a request may delete a paste or change its expiry.
///
/// With `DAYFLY_PASTE_TOKENS` off this is exactly [`check_auth`], so the
/// current behavior is unchanged. With it on, a valid bearer token still
/// allows the request. Without one, the request must carry the paste
/// token for this paste. A paste without a stored token can only be
/// changed with the bearer token.
// The error carries the shared auth response unchanged.
#[allow(clippy::result_large_err)]
pub(crate) async fn check_paste_control(
    store: &Store,
    headers: &HeaderMap,
    id: &str,
    paste_token: Option<&str>,
) -> Result<(), Response> {
    if store.config.http_bearer_token.is_some() && check_auth(store, headers).is_ok() {
        return Ok(());
    }
    if store.config.paste_tokens {
        let ok = match paste_token {
            Some(token) => store.verify_paste_token(id, token).await,
            None => false,
        };
        if ok {
            return Ok(());
        }
        if paste_token.is_some() {
            // The offered token is never logged. The ID is logged only
            // as a short hash unless the operator opted into raw IDs.
            tracing::warn!(
                paste_id = %log_paste_id(id, store.config.log_raw_paste_ids),
                "paste token check failed"
            );
        }
        return Err(unauthorized_response());
    }
    check_auth(store, headers)
}

/// Why a listing request was refused.
pub(crate) enum ListAccessError {
    /// The request did not carry the configured bearer token. The shared
    /// auth response is carried through unchanged.
    Unauthorized(Response),
    /// The setting requires a token, but the server has none configured.
    MissingToken,
}

/// Check whether a request may list pastes.
///
/// With `DAYFLY_LIST_REQUIRES_TOKEN` off, listing follows the read rule.
/// It is gated by [`check_auth`] when write mode is off, and anonymous when
/// write mode is on. With the gate on, the bearer token is required even
/// when reads are anonymous. When no token is configured, the request is
/// refused: there is nothing to check against. The missing-token decision
/// is shared with MCP.
// The error carries the shared auth response unchanged. Boxing it here
// would only add an allocation at every refused listing request.
#[allow(clippy::result_large_err)]
pub(crate) fn check_list_access(store: &Store, headers: &HeaderMap) -> Result<(), ListAccessError> {
    if !store.config.list_requires_token {
        return check_read_auth(store, headers).map_err(ListAccessError::Unauthorized);
    }
    if store.config.list_token_gate_denied() {
        return Err(ListAccessError::MissingToken);
    }
    check_auth(store, headers).map_err(ListAccessError::Unauthorized)
}

/// One response for every route when listing is off.
fn listing_disabled_response() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "error": "listing_disabled",
            "code": "listing_disabled",
            "detail": crate::config::LISTING_DISABLED_MESSAGE,
        })),
    )
        .into_response()
}

fn list_access_response(error: ListAccessError) -> Response {
    match error {
        ListAccessError::Unauthorized(response) => response,
        ListAccessError::MissingToken => (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "error": "unauthorized",
                "code": "unauthorized",
                "detail": crate::config::LIST_MISSING_TOKEN_MESSAGE,
            })),
        )
            .into_response(),
    }
}

/// Return true when an `Authorization` header value carries the expected
/// bearer token. The scheme is case-insensitive. The credential is compared
/// with `subtle::ConstantTimeEq`, so the comparison time does not depend on
/// the number of matching leading bytes. A credential length difference
/// still leaks through the timing, which is accepted.
fn bearer_matches(header_value: &str, token: &str) -> bool {
    let Some((scheme, credential)) = header_value.split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return false;
    }
    // Reject an empty credential and any extra whitespace. Only one ASCII
    // space separates the scheme from the credential.
    if credential.is_empty() || credential.contains(|c: char| c.is_ascii_whitespace()) {
        return false;
    }
    credential.as_bytes().ct_eq(token.as_bytes()).into()
}

pub(crate) fn status_for(e: &StoreError) -> StatusCode {
    match e {
        StoreError::NotFound(_) => StatusCode::NOT_FOUND,
        StoreError::Expired(_) => StatusCode::GONE,
        StoreError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        StoreError::SearchPrefixTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        StoreError::InvalidId(_)
        | StoreError::InvalidDate(_)
        | StoreError::InvalidRange(_)
        | StoreError::InvalidCursor(_)
        | StoreError::InvalidTitle(_)
        | StoreError::InvalidTags(_)
        | StoreError::InvalidSearch(_)
        | StoreError::TtlOutOfRange(_)
        | StoreError::InvalidLifecycle(_)
        | StoreError::LengthMismatch { .. } => StatusCode::BAD_REQUEST,
        StoreError::InvalidPath(_) => StatusCode::BAD_REQUEST,
        // The local-path tools are MCP-only. If one of these reaches an
        // HTTP route, the caller asked for something it does not offer.
        StoreError::LocalFilesDisabled | StoreError::PathOutsideRoot(_) => StatusCode::FORBIDDEN,
        StoreError::NotText(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
        StoreError::RangeNotSatisfiable => StatusCode::RANGE_NOT_SATISFIABLE,
        StoreError::AliasUnavailable { .. } => StatusCode::INTERNAL_SERVER_ERROR,
        StoreError::TooManySegments { .. } | StoreError::AmbiguousId(_) => StatusCode::CONFLICT,
        StoreError::CopyLimit { .. } => StatusCode::BAD_REQUEST,
        StoreError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
        StoreError::RequestBody => StatusCode::BAD_REQUEST,
        StoreError::RequestTimeout(_) => StatusCode::REQUEST_TIMEOUT,
        StoreError::S3(_) => StatusCode::BAD_GATEWAY,
        StoreError::QuotaExceeded => StatusCode::INSUFFICIENT_STORAGE,
        StoreError::BucketUnavailable(_) => StatusCode::BAD_GATEWAY,
        StoreError::PartialUpdate { .. } => StatusCode::BAD_GATEWAY,
    }
}

fn error_response(e: StoreError) -> Response {
    let status = status_for(&e);
    (
        status,
        Json(serde_json::json!({
            "error": e.to_string(),
            "code": e.code(),
        })),
    )
        .into_response()
}

/// A malformed multipart body is a client error, not an S3 or I/O failure.
fn bad_request(message: String) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "error": message,
            "code": "invalid_request",
        })),
    )
        .into_response()
}

/// A browser write whose origin does not match the request host.
fn forbidden_write() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "error": "forbidden: request origin does not match the Host header",
            "code": "forbidden",
        })),
    )
        .into_response()
}

/// A 413 for a text paste points at the way out: a filename uses the file
/// cap. Other errors, and file uploads, keep the generic message.
fn upload_error_response(e: StoreError, text_paste: bool) -> Response {
    match e {
        StoreError::TooLarge { limit } if text_paste => (
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(serde_json::json!({
                "error": format!(
                    "payload too large: limit is {limit} bytes for a text paste; send X-Filename for larger files"
                ),
                "code": "too_large",
            })),
        )
            .into_response(),
        other => error_response(other),
    }
}

#[derive(Serialize)]
struct UploadEnvelope {
    id: String,
    words: Option<String>,
    url: String,
    size: u64,
    sha256: String,
    expires_at: String,
    content_type: String,
    filename: Option<String>,
    title: Option<String>,
    tags: Vec<String>,
    detection_source: Option<String>,
    detection_conflict: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    paste_token: Option<String>,
}

#[derive(Serialize)]
struct MetaEnvelope {
    id: String,
    key: String,
    words: Option<String>,
    filename: Option<String>,
    title: Option<String>,
    tags: Vec<String>,
    content_type: String,
    detection_source: Option<String>,
    detection_conflict: Option<String>,
    size: u64,
    sha256: Option<String>,
    created_at: Option<String>,
    expires_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    created_by: Option<String>,
    expired: bool,
}

impl MetaEnvelope {
    fn from_meta(meta: PasteMetadata, expose_creator_addr: bool) -> Self {
        Self {
            id: meta.id,
            key: meta.key,
            words: meta.words,
            filename: meta.filename,
            title: meta.title,
            tags: meta.tags,
            content_type: meta.content_type,
            detection_source: meta.detection_source,
            detection_conflict: meta.detection_conflict,
            size: meta.size,
            sha256: meta.sha256,
            created_at: meta.created_at.map(|d| d.to_rfc3339()),
            expires_at: meta.expires_at.map(|d| d.to_rfc3339()),
            created_by: if expose_creator_addr {
                meta.created_by
            } else {
                None
            },
            expired: meta.expired,
        }
    }
}

fn header_str(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}

/// Read a header value that may carry UTF-8 bytes.
///
/// The upload metadata headers (`X-Filename`, `X-Title`, `X-Tags`) are
/// user text, not protocol tokens. HTTP permits obs-text bytes, and curl
/// sends UTF-8 directly. Fall back to the raw bytes when `to_str` rejects
/// them. Do not use this for credentials or protocol headers.
fn header_str_utf8(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get(name).and_then(|value| {
        value.to_str().ok().map(str::to_string).or_else(|| {
            std::str::from_utf8(value.as_bytes())
                .ok()
                .map(str::to_string)
        })
    })
}

/// True when `If-None-Match` names the current entity tag.
///
/// S3 clients send a comma-separated list, a weak `W/` prefix, or `*`.
/// The comparison uses the weak form, as RFC 9110 requires for this header.
fn if_none_match_matches(headers: &HeaderMap, etag: &str) -> bool {
    let Some(value) = headers
        .get(IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    value.split(',').any(|candidate| {
        let candidate = candidate.trim();
        if candidate == "*" {
            return true;
        }
        candidate.strip_prefix("W/").unwrap_or(candidate) == etag
    })
}

/// The two TTL forms that a request can supply.
///
/// A request must use one form only. Repeated values of the same form keep
/// the last value that appears before the file field.
#[derive(Debug, Default)]
struct TtlSelection {
    duration: Option<Ttl>,
    days: Option<Ttl>,
}

impl TtlSelection {
    fn set(&mut self, name: &str, value: &str) -> Result<(), TtlParseError> {
        match name {
            "ttl" => self.duration = Some(Ttl::parse(value)?),
            "ttl_days" => self.days = Some(Ttl::parse_days(value)?),
            _ => {}
        }
        Ok(())
    }

    fn is_mixed(&self) -> bool {
        self.duration.is_some() && self.days.is_some()
    }

    fn resolve(self) -> Result<Option<Ttl>, TtlParseError> {
        match (self.duration, self.days) {
            (Some(_), Some(_)) => Err(TtlParseError::mixed_forms()),
            (Some(ttl), None) | (None, Some(ttl)) => Ok(Some(ttl)),
            (None, None) => Ok(None),
        }
    }
}

fn ttl_error_response(e: TtlParseError) -> Response {
    bad_request(e.to_string())
}

/// Read a TTL from headers and query parameters.
///
/// A header wins over the query parameter of the same form. A request
/// must use one form only: a duration form plus a day form is an error.
fn parse_ttl(
    headers: &HeaderMap,
    query: &HashMap<String, String>,
) -> Result<TtlSelection, TtlParseError> {
    let mut selection = TtlSelection::default();
    if let Some(value) = header_str(headers, "x-ttl").or_else(|| query.get("ttl").cloned()) {
        selection.set("ttl", &value)?;
    }
    if let Some(value) =
        header_str(headers, "x-ttl-days").or_else(|| query.get("ttl_days").cloned())
    {
        selection.set("ttl_days", &value)?;
    }
    Ok(selection)
}

fn wants_json(headers: &HeaderMap, query: &HashMap<String, String>) -> bool {
    if query.get("format").map(|s| s.as_str()) == Some("json") {
        return true;
    }
    headers
        .get(ACCEPT)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.contains("application/json"))
        .unwrap_or(false)
}

/// Whether the socket peer of `request` is a listed trusted proxy.
///
/// The check reads the `ConnectInfo` that the listener attaches, so it
/// works without the `client_context` middleware. A request with no peer
/// is untrusted.
pub(crate) fn peer_is_trusted(request: &Request, config: &Config) -> bool {
    request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|peer| client_addr::is_trusted(peer.0.ip(), &config.trusted_proxies))
}

/// Public base URL for the current request, without a trailing slash.
///
/// The configured [`Config::public_base_url`] wins over every header.
/// Without it, the base comes from the request only when the socket peer
/// is a listed trusted proxy: the scheme comes from `x-forwarded-proto`
/// when the value is `http` or `https`, otherwise it is `http`, and the
/// host comes from the `Host` header. A request from any other peer, or
/// one without a host, has no base URL, so the caller returns a relative
/// URL and a forged header cannot change the returned authority.
pub(crate) fn public_base(
    headers: &HeaderMap,
    config: &Config,
    peer_trusted: bool,
) -> Option<String> {
    if let Some(base) = &config.public_base_url {
        return Some(base.clone());
    }
    if !peer_trusted {
        return None;
    }
    let host = header_str(headers, HOST.as_str())?;
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .filter(|s| *s == "https" || *s == "http")
        .unwrap_or("http");
    Some(format!("{scheme}://{host}"))
}

fn paste_url(headers: &HeaderMap, config: &Config, peer_trusted: bool, id: &str) -> String {
    let path = format!("/v1/pastes/{id}");
    match public_base(headers, config, peer_trusted) {
        Some(base) => format!("{base}{path}"),
        None => path,
    }
}

fn upload_response(
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    config: &Config,
    peer_trusted: bool,
    stored: &crate::store::StoredPaste,
) -> Response {
    let url = paste_url(headers, config, peer_trusted, &stored.id);
    let mut response = if wants_json(headers, query) {
        (
            StatusCode::CREATED,
            Json(UploadEnvelope {
                id: stored.id.clone(),
                words: stored.words.clone(),
                url,
                size: stored.size,
                sha256: stored.sha256.clone(),
                expires_at: stored.expires_at.to_rfc3339(),
                content_type: stored.content_type.clone(),
                filename: stored.filename.clone(),
                title: stored.title.clone(),
                tags: stored.tags.clone(),
                detection_source: stored.detection_source.clone(),
                detection_conflict: stored.detection_conflict.clone(),
                paste_token: stored.paste_token.clone(),
            }),
        )
            .into_response()
    } else {
        // Plain-text URL only, so `url=$(curl ...)` works. The token,
        // canonical ID, and alias are headers, so the body stays a
        // single URL. Omit the alias header when the store wrote no
        // alias.
        let mut response = (StatusCode::CREATED, format!("{url}\n")).into_response();
        response.headers_mut().insert(
            HeaderName::from_static("x-paste-id"),
            HeaderValue::from_str(&stored.id).expect("a paste id is a valid header value"),
        );
        if let Some(words) = &stored.words {
            response.headers_mut().insert(
                HeaderName::from_static("x-words"),
                HeaderValue::from_str(words).expect("a word alias is a valid header value"),
            );
        }
        if let Some(token) = &stored.paste_token {
            response.headers_mut().insert(
                HeaderName::from_static("x-paste-token"),
                HeaderValue::from_str(token).expect("a hex token is a valid header value"),
            );
        }
        response
    };
    // The token travels in the body or in a header, so no cache may
    // store this response.
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    response
}

/// Single upload entry point for POST /upload and POST /v1/pastes.
/// Dispatches on Content-Type: multipart/form-data goes to the
/// multipart handler, everything else is a raw streaming body
/// (Content-Length or chunked transfer encoding).
async fn upload_dispatch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    req: Request,
) -> Response {
    let store = state.store();
    if let Err(resp) = check_auth(&store, &headers) {
        return resp;
    }
    if !api_write_allowed(&headers) {
        return forbidden_write();
    }
    let peer_trusted = peer_is_trusted(&req, &store.config);
    let created_by = req
        .extensions()
        .get::<ClientAddr>()
        .map(|address| address.0.to_string());
    let content_type = header_str(&headers, CONTENT_TYPE.as_str()).unwrap_or_default();
    let media_type = content_type.split(';').next().unwrap_or("").trim();
    if media_type.eq_ignore_ascii_case("multipart/form-data") {
        match Multipart::from_request(req, &()).await {
            Ok(multipart) => {
                multipart_inner(store, headers, query, multipart, created_by, peer_trusted).await
            }
            Err(e) => bad_request(format!("invalid multipart body: {e}")),
        }
    } else {
        let filename =
            header_str_utf8(&headers, "x-filename").or_else(|| query.get("filename").cloned());
        let title = header_str_utf8(&headers, "x-title").or_else(|| query.get("title").cloned());
        let tags = header_str_utf8(&headers, "x-tags")
            .or_else(|| query.get("tags").cloned())
            .map(|value| split_tags(&value))
            .unwrap_or_default();
        let ttl = match parse_ttl(&headers, &query).and_then(TtlSelection::resolve) {
            Ok(ttl) => ttl,
            Err(e) => return ttl_error_response(e),
        };
        let known_length = header_str(&headers, CONTENT_LENGTH.as_str())
            .and_then(|s| s.trim().parse::<u64>().ok());
        // A filename means a file upload; no filename means a text paste,
        // which must obey the smaller text cap rather than the file cap.
        let text_paste = filename
            .as_deref()
            .is_none_or(|name| name.trim().is_empty());
        let max_bytes = store.config.max_bytes_for_upload(filename.as_deref());
        let body = req.into_body();
        let stream = body
            .into_data_stream()
            .map(|item| item.map_err(|_| StoreError::RequestBody));
        // A stalled body fails with 408 instead of holding the upload
        // task. The timeout stream ends the stream with one error, so
        // the store writes no object for the stalled upload.
        let stream = read_timeout_stream(
            Box::pin(stream),
            store.config.http_body_read_timeout_seconds,
        );
        // The Content-Type here is the raw-body type, including curl's
        // --data-binary default, which detection treats as unspecified.
        let explicit = if content_type.is_empty() {
            None
        } else {
            Some(content_type.clone())
        };
        let fields = PasteFields {
            filename,
            content_type: explicit,
            title,
            tags,
            created_by,
        };
        if text_paste {
            if let Some(len) = known_length {
                if len > max_bytes {
                    return upload_error_response(
                        StoreError::TooLarge { limit: max_bytes },
                        text_paste,
                    );
                }
            }
            let mut stream = Box::pin(stream);
            let mut guards = Vec::new();
            if let Some(len) = known_length {
                let Some(guard) = state.reserve_buffered(len) else {
                    return buffered_limit_response();
                };
                guards.push(guard);
            }
            let mut body = Vec::new();
            while let Some(chunk) = stream.next().await {
                let chunk = match chunk {
                    Ok(chunk) => chunk,
                    Err(e) => return upload_error_response(e, text_paste),
                };
                let new_len = body.len() as u64 + chunk.len() as u64;
                if new_len > max_bytes {
                    return upload_error_response(
                        StoreError::TooLarge { limit: max_bytes },
                        text_paste,
                    );
                }
                if let Some(expected) = known_length {
                    if new_len > expected {
                        return upload_error_response(
                            StoreError::LengthMismatch {
                                expected,
                                actual: new_len,
                            },
                            text_paste,
                        );
                    }
                } else {
                    let Some(guard) = state.reserve_buffered(chunk.len() as u64) else {
                        return buffered_limit_response();
                    };
                    guards.push(guard);
                }
                body.extend_from_slice(&chunk);
            }
            if let Some(expected) = known_length {
                let actual = body.len() as u64;
                if actual != expected {
                    return upload_error_response(
                        StoreError::LengthMismatch { expected, actual },
                        text_paste,
                    );
                }
            }
            let response = match store.store_text_with_fields(&body, &fields, ttl).await {
                Ok(stored) => {
                    upload_response(&headers, &query, &store.config, peer_trusted, &stored)
                }
                Err(e) => upload_error_response(e, text_paste),
            };
            drop(guards);
            return response;
        }
        match store
            .store_stream_with_fields(Box::pin(stream), &fields, ttl, known_length, max_bytes)
            .await
        {
            Ok(stored) => upload_response(&headers, &query, &store.config, peer_trusted, &stored),
            Err(e) => upload_error_response(e, text_paste),
        }
    }
}

async fn multipart_inner(
    store: Arc<Store>,
    headers: HeaderMap,
    query: HashMap<String, String>,
    mut multipart: Multipart,
    created_by: Option<String>,
    peer_trusted: bool,
) -> Response {
    let max_request = store
        .config
        .max_file_paste_bytes()
        .saturating_add(store.config.max_text_paste_bytes())
        .saturating_add(1024 * 1024);
    if let Some(length) =
        header_str(&headers, CONTENT_LENGTH.as_str()).and_then(|s| s.trim().parse::<u64>().ok())
    {
        if length > max_request {
            return error_response(StoreError::TooLarge {
                limit: store.config.max_file_paste_bytes(),
            });
        }
    }
    let mut filename: Option<String> =
        header_str_utf8(&headers, "x-filename").or_else(|| query.get("filename").cloned());
    let mut title = header_str_utf8(&headers, "x-title").or_else(|| query.get("title").cloned());
    let mut tags = header_str_utf8(&headers, "x-tags")
        .or_else(|| query.get("tags").cloned())
        .map(|value| split_tags(&value))
        .unwrap_or_default();
    let mut ttl_selection = match parse_ttl(&headers, &query) {
        Ok(selection) => selection,
        Err(e) => return ttl_error_response(e),
    };
    if ttl_selection.is_mixed() {
        return ttl_error_response(TtlParseError::mixed_forms());
    }
    let body_read_timeout = store.config.http_body_read_timeout_seconds;
    // The file field is streamed inside the loop, not moved out of it:
    // an axum Field borrows its Multipart, so holding it across a
    // next_field call does not compile. Streaming inside the iteration
    // keeps the field alive only while it is being read. Text fields
    // after the file field are not read (see README); use
    // headers/query for filename/TTL instead.
    loop {
        let next_field = if body_read_timeout == 0 {
            multipart.next_field().await
        } else {
            match tokio::time::timeout(
                Duration::from_secs(body_read_timeout),
                multipart.next_field(),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => {
                    return error_response(StoreError::RequestTimeout(
                        "request body read timed out".to_string(),
                    ));
                }
            }
        };
        let field = match next_field {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(e) => return bad_request(format!("invalid multipart body: {e}")),
        };
        let name = field.name().unwrap_or("").to_string();
        if name == "file" {
            let ttl = match ttl_selection.resolve() {
                Ok(ttl) => ttl,
                Err(e) => return ttl_error_response(e),
            };
            let field_content_type = field.content_type().map(|s| s.to_string());
            if filename.is_none() {
                filename = field.file_name().map(|s| s.to_string());
            }
            let max_bytes = store.config.max_bytes_for_upload(filename.as_deref());
            let body_read_timeout = store.config.http_body_read_timeout_seconds;
            let stream = futures::stream::unfold(field, |mut f| async move {
                let chunk = if body_read_timeout == 0 {
                    f.chunk().await.map_err(|_| StoreError::RequestBody)
                } else {
                    match tokio::time::timeout(Duration::from_secs(body_read_timeout), f.chunk())
                        .await
                    {
                        Ok(Ok(chunk)) => Ok(chunk),
                        Ok(Err(_)) => Err(StoreError::RequestBody),
                        Err(_) => Err(StoreError::RequestTimeout(
                            "request body read timed out".to_string(),
                        )),
                    }
                };
                match chunk {
                    Ok(Some(chunk)) => Some((Ok(chunk), f)),
                    Ok(None) => None,
                    Err(e) => Some((Err(e), f)),
                }
            });
            let fields = PasteFields {
                filename,
                content_type: field_content_type,
                title,
                tags,
                created_by,
            };
            return match store
                .store_stream_with_fields(Box::pin(stream), &fields, ttl, None, max_bytes)
                .await
            {
                Ok(stored) => {
                    upload_response(&headers, &query, &store.config, peer_trusted, &stored)
                }
                Err(e) => error_response(e),
            };
        }
        if name == "filename" {
            match read_metadata_field(field, body_read_timeout).await {
                Ok(text) => {
                    if !text.trim().is_empty() {
                        filename = Some(text.trim().to_string());
                    }
                }
                Err(error) => return multipart_field_failure(error),
            }
        } else if name == "title" {
            match read_metadata_field(field, body_read_timeout).await {
                Ok(text) => title = Some(text),
                Err(error) => return multipart_field_failure(error),
            }
        } else if name == "tags" {
            match read_metadata_field(field, body_read_timeout).await {
                Ok(text) => tags = split_tags(&text),
                Err(error) => return multipart_field_failure(error),
            }
        } else if name == "ttl" || name == "ttl_days" {
            match read_metadata_field(field, body_read_timeout).await {
                Ok(text) => {
                    if let Err(e) = ttl_selection.set(&name, &text) {
                        return ttl_error_response(e);
                    }
                }
                Err(error) => return multipart_field_failure(error),
            }
        }
    }
    bad_request("multipart upload requires a 'file' field".to_string())
}

async fn meta_inner(state: &AppState, headers: &HeaderMap, id: &str) -> Response {
    let store = state.store();
    if let Err(resp) = check_read_auth(&store, headers) {
        return resp;
    }
    let expose_creator_addr = store.config.expose_creator_addr;
    match store.head_metadata_live(id).await {
        Ok(meta) => Json(MetaEnvelope::from_meta(meta, expose_creator_addr)).into_response(),
        Err(e) => error_response(e),
    }
}

/// Parse a query flag. The accepted true values match the config booleans.
fn query_flag(query: &HashMap<String, String>, name: &str) -> bool {
    query.get(name).is_some_and(|value| {
        matches!(
            value.to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

async fn search_inner(
    state: &AppState,
    headers: &HeaderMap,
    id: &str,
    query: &HashMap<String, String>,
) -> Response {
    let store = state.store();
    if let Err(resp) = check_read_auth(&store, headers) {
        return resp;
    }
    let Some(text) = query.get("q").filter(|value| !value.is_empty()) else {
        return bad_request("q is required".to_string());
    };
    let options = SearchOptions {
        regex: query_flag(query, "regex"),
        ignore_case: query_flag(query, "ignore_case"),
        context_lines: query
            .get("context")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0),
        max_matches: query
            .get("limit")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(50),
        after_offset: query
            .get("after_offset")
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0),
    };
    let search_budget = store
        .config
        .search_max_bytes
        .saturating_add(store.config.search_prefix_max_bytes);
    let Some(_buffered) = state.reserve_buffered(search_budget) else {
        return buffered_limit_response();
    };
    match store.search_text(id, text, options).await {
        Ok(result) => Json(serde_json::json!({
            "hits": result.hits.iter().map(|hit| serde_json::json!({
                "line": hit.line,
                "byte_offset": hit.byte_offset,
                "preview": hit.preview,
                "ranges": hit.ranges,
            })).collect::<Vec<_>>(),
            "scanned_bytes": result.scanned_bytes,
            "truncated": result.truncated,
            "next_offset": result.next_offset,
        }))
        .into_response(),
        Err(e) => error_response(e),
    }
}

pub(crate) async fn download_inner(
    state: &AppState,
    headers: &HeaderMap,
    id: &str,
    is_head: bool,
) -> Response {
    download_response(state, headers, id, is_head, false).await
}

/// Raw view link: keep the stored type, but read an unknown binary type
/// as plain text so the browser shows it instead of downloading it.
pub(crate) async fn raw_inner(state: &AppState, headers: &HeaderMap, id: &str) -> Response {
    download_response(state, headers, id, false, true).await
}

/// Whether the raw view must downgrade this type to plain text.
///
/// A browser renders markup types when it loads them inline, and their
/// scripts run on the dayfly origin. The raw route keeps the bytes and
/// shows them as text instead.
/// Declare UTF-8 on a text response when the stored type has no charset.
///
/// The store treats text as UTF-8. A browser that sees `text/plain` with
/// no charset may guess another encoding and show non-Latin text as
/// mojibake.
fn with_text_charset(content_type: String) -> String {
    let main = content_type.split(';').next().unwrap_or("").trim();
    if main.starts_with("text/") && !content_type.to_ascii_lowercase().contains("charset=") {
        format!("{content_type}; charset=utf-8")
    } else {
        content_type
    }
}

fn raw_view_type(content_type: &str) -> bool {
    let main = content_type.split(';').next().unwrap_or("").trim();
    matches!(
        main,
        "application/octet-stream"
            | "text/html"
            | "application/xhtml+xml"
            | "image/svg+xml"
            | "text/xml"
            | "application/xml"
    )
}

async fn download_response(
    state: &AppState,
    headers: &HeaderMap,
    id: &str,
    is_head: bool,
    raw_fallback: bool,
) -> Response {
    let store = state.store();
    if let Err(resp) = check_read_auth(&store, headers) {
        return resp;
    }
    let meta = match store.head_metadata(id).await {
        Ok(m) => m,
        Err(e) => return error_response(e),
    };
    if meta.expired {
        return error_response(StoreError::Expired(meta.id.clone()));
    }
    let etag = meta.etag();
    if if_none_match_matches(headers, &etag) {
        let mut not_modified = HeaderMap::new();
        not_modified.insert(
            ETAG,
            HeaderValue::from_str(&etag).unwrap_or_else(|_| HeaderValue::from_static("\"\"")),
        );
        return (StatusCode::NOT_MODIFIED, not_modified).into_response();
    }
    let range_header = header_str(headers, RANGE.as_str());
    let range = match &range_header {
        Some(h) => match parse_range_header(h, meta.size) {
            Ok(r) => Some(r),
            Err(StoreError::RangeNotSatisfiable) => {
                return (
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    [(
                        axum::http::header::CONTENT_RANGE,
                        format!("bytes */{}", meta.size),
                    )],
                    Json(serde_json::json!({
                        "error": "range not satisfiable",
                        "code": "range_not_satisfiable",
                    })),
                )
                    .into_response();
            }
            Err(e) => return error_response(e),
        },
        None => None,
    };
    let (start, end) = range.unwrap_or((0, meta.size.saturating_sub(1)));
    let length = if meta.size == 0 { 0 } else { end - start + 1 };
    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(
        ETAG,
        HeaderValue::from_str(&etag).unwrap_or_else(|_| HeaderValue::from_static("\"\"")),
    );
    let content_type = if raw_fallback && raw_view_type(&meta.content_type) {
        "text/plain; charset=utf-8".to_string()
    } else {
        with_text_charset(meta.content_type.clone())
    };
    resp_headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_str(&content_type)
            .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream")),
    );
    let disposition = content_disposition(
        &content_type,
        meta.filename.as_deref(),
        store.config.inline_pdf,
    );
    let inline = disposition.starts_with("inline");
    resp_headers.insert(
        CONTENT_DISPOSITION,
        HeaderValue::from_str(&disposition)
            .unwrap_or_else(|_| HeaderValue::from_static("attachment")),
    );
    if inline {
        resp_headers.insert(
            HeaderName::from_static("content-security-policy"),
            HeaderValue::from_static("sandbox; frame-ancestors 'none'"),
        );
    } else {
        resp_headers.insert(
            HeaderName::from_static("content-security-policy"),
            HeaderValue::from_static("frame-ancestors 'none'"),
        );
    }
    resp_headers.insert(
        HeaderName::from_static("cache-control"),
        HeaderValue::from_static("private, no-store"),
    );
    resp_headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    resp_headers.insert(
        axum::http::header::ACCEPT_RANGES,
        HeaderValue::from_static("bytes"),
    );
    if range.is_some() {
        resp_headers.insert(
            axum::http::header::CONTENT_RANGE,
            HeaderValue::from_str(&format!("bytes {start}-{end}/{}", meta.size))
                .unwrap_or_else(|_| HeaderValue::from_static("bytes */0")),
        );
    }
    resp_headers.insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&length.to_string())
            .unwrap_or_else(|_| HeaderValue::from_static("0")),
    );
    if is_head && store.config.expose_creator_addr {
        if let Some(address) = &meta.created_by {
            if let Ok(value) = HeaderValue::from_str(address) {
                resp_headers.insert(HeaderName::from_static("x-created-by"), value);
            }
        }
    }
    if is_head || meta.size == 0 {
        let status = if range.is_some() && meta.size > 0 {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        };
        return (status, resp_headers, Body::empty()).into_response();
    }
    // Stream back in 8 MiB range chunks: the server holds one chunk at
    // a time, never the whole paste. The plan is built once, so each
    // chunk maps to the base object or to the segment that holds it.
    // A stalled S3 range fetch past the body-write deadline ends the
    // body stream. The headers are already sent by then, so the client
    // sees a truncated body and a closed connection, not a 408. This
    // does not bound a client that stops reading the socket.
    let body_write_timeout = store.config.http_body_write_timeout_seconds;
    let plan = meta.plan();
    let stream = futures::stream::unfold(
        (start, end, store, plan),
        move |(cur, end, store, plan)| async move {
            if cur > end {
                return None;
            }
            let chunk_end = (cur + MULTIPART_CHUNK_BYTES as u64 - 1).min(end);
            let fetched = if body_write_timeout == 0 {
                store.fetch_range_with_plan(&plan, cur, chunk_end).await
            } else {
                match tokio::time::timeout(
                    Duration::from_secs(body_write_timeout),
                    store.fetch_range_with_plan(&plan, cur, chunk_end),
                )
                .await
                {
                    Ok(result) => result,
                    Err(_) => Err(StoreError::RequestTimeout(
                        "response body write timed out".to_string(),
                    )),
                }
            };
            match fetched {
                Ok(bytes) => {
                    if bytes.is_empty() {
                        return None;
                    }
                    let next = chunk_end + 1;
                    Some((
                        Ok::<Bytes, StoreError>(Bytes::from(bytes)),
                        (next, end, store, plan),
                    ))
                }
                // Propagate instead of ending the body. Ending it here sent a
                // `200 OK` with the full `Content-Length` already on the wire
                // and only part of the object delivered, which reads to a
                // client as a short but successful read.
                Err(e) => Some((Err(e), (end.saturating_add(1), end, store, plan))),
            }
        },
    );
    let body_stream = stream.map(|item| item.map_err(|e| std::io::Error::other(e.to_string())));
    let status = if range.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    (status, resp_headers, Body::from_stream(body_stream)).into_response()
}

/// Parse the listing query. `date` takes precedence over `start` and `end`.
/// A blank value counts as absent. A range with one date is open-ended,
/// and the range must not be inverted.
fn parse_list_query(query: &HashMap<String, String>) -> Result<ListWindowRequest, StoreError> {
    parse_list_window_request(
        query.get("date").map(String::as_str),
        query.get("start").map(String::as_str),
        query.get("end").map(String::as_str),
    )
}

/// Split a comma-separated tag header or query value.
pub(crate) fn split_tags(value: &str) -> Vec<String> {
    value.split(',').map(str::to_string).collect()
}

/// Parse the optional stateless listing cursor.
///
/// The two parts are supplied together. One part alone is a client error,
/// because the server cannot choose the missing half.
pub(crate) fn parse_list_cursor(
    query: &HashMap<String, String>,
) -> Result<Option<ListCursor>, StoreError> {
    match (query.get("after_date"), query.get("after_key")) {
        (None, None) => Ok(None),
        (Some(date), Some(start_after)) => Ok(Some(ListCursor {
            date: date.clone(),
            start_after: start_after.clone(),
        })),
        _ => Err(StoreError::InvalidCursor(
            "after_date and after_key must be supplied together".to_string(),
        )),
    }
}

async fn list_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let store = state.store();
    if !store.config.list_enabled {
        return listing_disabled_response();
    }
    if let Err(error) = check_list_access(&store, &headers) {
        return list_access_response(error);
    }
    let window = match parse_list_query(&query) {
        Ok(window) => window,
        Err(e) => return error_response(e),
    };
    let limit = query
        .get("limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100);
    let cursor = match parse_list_cursor(&query) {
        Ok(cursor) => cursor,
        Err(e) => return error_response(e),
    };
    let result = match &window {
        ListWindowRequest::Date(date) => {
            store
                .list_recent_page(Some(date), limit, cursor.as_ref())
                .await
        }
        ListWindowRequest::Range { start, end } => {
            store
                .list_window_page(Some(start), Some(end), limit, cursor.as_ref())
                .await
        }
        ListWindowRequest::RangeFrom { start } => {
            store
                .list_window_page(Some(start), None, limit, cursor.as_ref())
                .await
        }
        ListWindowRequest::RangeTo { end } => {
            store
                .list_window_page(None, Some(end), limit, cursor.as_ref())
                .await
        }
        ListWindowRequest::Default => {
            store
                .list_window_page(None, None, limit, cursor.as_ref())
                .await
        }
    };
    let mut page = match result {
        Ok(page) => page,
        Err(e) => return error_response(e),
    };
    let q = query
        .get("q")
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty());
    let tag = query
        .get("tag")
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty());
    page.items
        .retain(|item| item.matches_filter(q.as_deref(), tag.as_deref()));
    Json(serde_json::json!({
        "date": query.get("date"),
        "start": query.get("start"),
        "end": query.get("end"),
        "truncated": page.truncated,
        "next": page.next.map(|cursor| serde_json::json!({
            "date": cursor.date,
            "start_after": cursor.start_after,
        })),
        "items": page.items.iter().map(|i| serde_json::json!({
            "id": i.id,
            "key": i.key,
            "words": i.words,
            "title": i.title,
            "tags": i.tags,
            "size": i.size,
            "last_modified": i.last_modified.map(|d| d.to_rfc3339()),
            "expires_at": i.expires_at.map(|d| d.to_rfc3339()),
            "created_at": i.created_at.map(|d| d.to_rfc3339()),
            "content_type": i.content_type,
            "filename": i.filename,
        })).collect::<Vec<_>>(),
    }))
    .into_response()
}

// --- Thin route handlers: two-segment (date/random) and one-segment
// (bare random) variants, avoiding wildcard routing ambiguity with /meta.

async fn download_dated(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((date, random)): Path<(String, String)>,
) -> Response {
    download_inner(&state, &headers, &format!("{date}/{random}"), false).await
}

async fn download_dated_head(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((date, random)): Path<(String, String)>,
) -> Response {
    download_inner(&state, &headers, &format!("{date}/{random}"), true).await
}

async fn download_bare(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(random): Path<String>,
) -> Response {
    download_inner(&state, &headers, &random, false).await
}

async fn download_bare_head(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(random): Path<String>,
) -> Response {
    download_inner(&state, &headers, &random, true).await
}

async fn raw_dated(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((date, random)): Path<(String, String)>,
) -> Response {
    raw_inner(&state, &headers, &format!("{date}/{random}")).await
}

async fn raw_bare(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(random): Path<String>,
) -> Response {
    raw_inner(&state, &headers, &random).await
}

async fn meta_dated(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((date, random)): Path<(String, String)>,
) -> Response {
    meta_inner(&state, &headers, &format!("{date}/{random}")).await
}

async fn meta_bare(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(random): Path<String>,
) -> Response {
    meta_inner(&state, &headers, &random).await
}

async fn search_dated(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((date, random)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    search_inner(&state, &headers, &format!("{date}/{random}"), &query).await
}

async fn search_bare(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(random): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    search_inner(&state, &headers, &random, &query).await
}

async fn set_ttl_dated(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((date, random)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    set_ttl_inner(&state, &headers, &format!("{date}/{random}"), &query).await
}

async fn set_ttl_bare(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(random): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    set_ttl_inner(&state, &headers, &random, &query).await
}

async fn set_ttl_inner(
    state: &AppState,
    headers: &HeaderMap,
    id: &str,
    query: &HashMap<String, String>,
) -> Response {
    let store = state.store();
    let paste_token = header_str(headers, "x-paste-token");
    if let Err(resp) = check_paste_control(&store, headers, id, paste_token.as_deref()).await {
        return resp;
    }
    if !api_write_allowed(headers) {
        return forbidden_write();
    }
    let selection = match parse_ttl(headers, query) {
        Ok(selection) => selection,
        Err(e) => return ttl_error_response(e),
    };
    let ttl = match selection.resolve() {
        Ok(Some(ttl)) => ttl,
        Ok(None) => return bad_request("a TTL is required".to_string()),
        Err(e) => return ttl_error_response(e),
    };
    let expose_creator_addr = store.config.expose_creator_addr;
    match store.set_ttl(id, ttl).await {
        Ok(meta) => Json(MetaEnvelope::from_meta(meta, expose_creator_addr)).into_response(),
        Err(e) => error_response(e),
    }
}

async fn delete_dated(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((date, random)): Path<(String, String)>,
) -> Response {
    let id = format!("{date}/{random}");
    let store = state.store();
    let paste_token = header_str(&headers, "x-paste-token");
    if let Err(resp) = check_paste_control(&store, &headers, &id, paste_token.as_deref()).await {
        return resp;
    }
    if !api_write_allowed(&headers) {
        return forbidden_write();
    }
    match store.delete(&id).await {
        Ok(()) => (StatusCode::NO_CONTENT, "").into_response(),
        Err(e) => error_response(e),
    }
}

async fn delete_bare(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(random): Path<String>,
) -> Response {
    let store = state.store();
    let paste_token = header_str(&headers, "x-paste-token");
    if let Err(resp) = check_paste_control(&store, &headers, &random, paste_token.as_deref()).await
    {
        return resp;
    }
    if !api_write_allowed(&headers) {
        return forbidden_write();
    }
    match store.delete(&random).await {
        Ok(()) => (StatusCode::NO_CONTENT, "").into_response(),
        Err(e) => error_response(e),
    }
}

/// Resolve the client address once, then log a failed auth check.
///
/// The socket peer is the client unless it is a listed trusted proxy; in
/// that case `X-Forwarded-For` is walked from the right. The resolved
/// address is attached as [`ClientAddr`] so every later layer and handler
/// reads the same value. An unusable chain falls back to the socket peer
/// with one warning.
///
/// The method and resolved address are safe to log. Never log the
/// offered credential or the expected credential. Never log a raw paste
/// ID or a full paste path: a bare ID resolves the paste, so log the
/// short hash from [`log_paste_id`] unless the operator opted into raw
/// IDs. Never log the query string.
async fn client_context(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|info| info.0);
    let (trusted, expose_creator_addr, log_raw_paste_ids) = {
        let store = state.store();
        (
            store.config.trusted_proxies.clone(),
            store.config.expose_creator_addr,
            store.config.log_raw_paste_ids,
        )
    };
    let client =
        peer.map(
            |peer| match client_addr::resolve(peer.ip(), request.headers(), &trusted) {
                Ok(address) => address,
                Err(reason) => {
                    let peer_label = if expose_creator_addr {
                        peer.to_string()
                    } else {
                        String::new()
                    };
                    tracing::warn!(
                        peer = %peer_label,
                        reason = %reason,
                        method = %request.method(),
                        paste_id = %log_paste_id_from_path(request.uri().path(), log_raw_paste_ids),
                        "ignoring an unusable X-Forwarded-For chain"
                    );
                    client_addr::normalize_ip(peer.ip())
                }
            },
        );
    if let Some(address) = client {
        request.extensions_mut().insert(ClientAddr(address));
    }
    let method = request.method().clone();
    let paste_id = log_paste_id_from_path(request.uri().path(), log_raw_paste_ids);
    let response = next.run(request).await;
    if response.status() == StatusCode::UNAUTHORIZED {
        let client_label = if expose_creator_addr {
            client
                .map(|address| address.to_string())
                .unwrap_or_default()
        } else {
            String::new()
        };
        tracing::warn!(%method, paste_id = %paste_id, client = %client_label, "auth check failed");
    }
    response
}

/// The next access log request ID.
static REQUEST_COUNTER: AtomicU64 = AtomicU64::new(1);

fn next_request_id() -> String {
    format!("{:016x}", REQUEST_COUNTER.fetch_add(1, Ordering::Relaxed))
}

/// The matched route template, or a stable name for an unmatched path.
fn route_template(request: &Request) -> String {
    request
        .extensions()
        .get::<MatchedPath>()
        .map(|path| path.as_str().to_string())
        .unwrap_or_else(|| "<unmatched>".to_string())
}

/// The paste ID or alias in an API path, when the path has one.
///
/// A bare ID resolves the paste, so the value is a capability, not a
/// plain name. Never log it raw: pass it through [`log_paste_id`]
/// first. The query string is never read.
fn paste_id_from_path(path: &str) -> Option<&str> {
    let rest = path
        .strip_prefix("/v1/pastes/")
        .or_else(|| path.strip_prefix("/raw/"))
        .or_else(|| path.strip_prefix("/view/"))?;
    let mut parts = rest.split('/');
    let first = parts.next()?;
    if first.is_empty() {
        return None;
    }
    let id = if is_date_component(first) {
        parts.next()?
    } else {
        first
    };
    if id.is_empty() || matches!(id, "meta" | "search" | "append") {
        None
    } else {
        Some(id)
    }
}

fn is_date_component(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 10 && bytes[4] == b'-' && bytes[7] == b'-'
}

/// The log form of the paste ID in `path`: the raw ID only when the
/// operator opted in, else its short hash, else an empty string when
/// the path carries no paste ID.
fn log_paste_id_from_path(path: &str, log_raw: bool) -> String {
    paste_id_from_path(path)
        .map(|id| log_paste_id(id, log_raw))
        .unwrap_or_default()
}

/// The paste API operation that a route performs.
fn operation_for_route(method: &str, route: &str) -> Option<&'static str> {
    match (method, route) {
        ("POST", "/upload") | ("POST", "/v1/pastes") => Some("store"),
        ("GET", "/v1/pastes") => Some("list"),
        ("GET", "/v1/pastes/{date}/{random}")
        | ("GET", "/v1/pastes/{random}")
        | ("GET", "/raw/{date}/{random}")
        | ("GET", "/raw/{random}") => Some("fetch"),
        ("HEAD", "/v1/pastes/{date}/{random}") | ("HEAD", "/v1/pastes/{random}") => {
            Some("metadata")
        }
        ("GET", "/v1/pastes/{date}/{random}/meta") | ("GET", "/v1/pastes/{random}/meta") => {
            Some("metadata")
        }
        ("GET", "/v1/pastes/{date}/{random}/search") | ("GET", "/v1/pastes/{random}/search") => {
            Some("search")
        }
        ("POST", "/v1/pastes/{date}/{random}/append") | ("POST", "/v1/pastes/{random}/append") => {
            Some("append")
        }
        ("PATCH", "/v1/pastes/{date}/{random}") | ("PATCH", "/v1/pastes/{random}") => {
            Some("set_ttl")
        }
        ("DELETE", "/v1/pastes/{date}/{random}") | ("DELETE", "/v1/pastes/{random}") => {
            Some("delete")
        }
        _ => None,
    }
}

fn outcome_for_status(status: u16) -> &'static str {
    match status {
        200..=399 => "ok",
        401 | 403 => "forbidden",
        404 => "not_found",
        410 => "expired",
        413 => "too_large",
        429 => "rate_limited",
        400..=499 => "client_error",
        _ => "server_error",
    }
}

/// Log one line per HTTP request and record the request metrics.
///
/// This layer runs inside [`client_context`], so the client address is
/// already resolved. It runs outside the rate limiter, so a refused
/// request is logged too.
///
/// The latency stops when the response starts. A streamed body can take
/// longer. The response byte count comes from `Content-Length`, so a
/// chunked response reports zero.
async fn access_log(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let started = Instant::now();
    let method = request.method().as_str().to_string();
    let route = route_template(&request);
    let log_raw_paste_ids = state.store().config.log_raw_paste_ids;
    let paste_id = log_paste_id_from_path(request.uri().path(), log_raw_paste_ids);
    let client = if state.store().config.expose_creator_addr {
        request
            .extensions()
            .get::<ClientAddr>()
            .map(|address| address.0.to_string())
            .unwrap_or_default()
    } else {
        String::new()
    };
    let request_bytes = request
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let request_id = next_request_id();
    let metrics = state.metrics.clone();
    let in_flight = metrics.as_ref().map(|metrics| metrics.start_request());

    let mut response = next.run(request).await;
    let elapsed = started.elapsed();
    let status = response.status().as_u16();
    let response_bytes = response
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);

    if let Some(metrics) = metrics.as_ref() {
        metrics.observe_request(
            &method,
            &route,
            status,
            elapsed,
            request_bytes,
            response_bytes,
        );
        if let Some(operation) = operation_for_route(&method, &route) {
            metrics.observe_paste_operation(operation, outcome_for_status(status));
        }
    }
    drop(in_flight);

    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response.headers_mut().insert("x-request-id", value);
    }
    tracing::info!(
        request_id = %request_id,
        method = %method,
        route = %route,
        status,
        latency_ms = elapsed.as_secs_f64() * 1000.0,
        response_bytes,
        client = %client,
        paste_id = %paste_id,
        "http request"
    );
    response
}

/// The in-flight cap that a request counts against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestClass {
    /// Every route counts against the global cap.
    General,
    /// An upload route counts against the upload cap too.
    Upload,
    /// A search or listing route counts against the search cap too.
    SearchList,
}

/// Classify one request for the in-flight caps.
///
/// Uploads are the routes that read a request body into the store.
/// Searches and listings are the routes that scan the bucket. Every
/// other route counts against the global cap only.
pub(crate) fn classify_request(method: &str, path: &str) -> RequestClass {
    match method {
        "POST"
            if path == "/upload"
                || path == "/v1/pastes"
                || path == "/ui/upload"
                || path == "/ui/create"
                || path == "/ui/text"
                || path.ends_with("/append") =>
        {
            RequestClass::Upload
        }
        "GET" | "HEAD"
            if path == "/v1/pastes" || path == "/pastes" || path.ends_with("/search") =>
        {
            RequestClass::SearchList
        }
        _ => RequestClass::General,
    }
}

/// One 503 response for a request over an in-flight cap.
fn in_flight_limit_response() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(RETRY_AFTER, HeaderValue::from_static("1"))],
        Json(serde_json::json!({
            "error": "too many requests in flight",
            "code": "in_flight_limit",
            "retry_after_seconds": 1,
        })),
    )
        .into_response()
}

/// Refuse buffered work when the configured byte budget is full.
pub(crate) fn buffered_limit_response() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(RETRY_AFTER, HeaderValue::from_static("1"))],
        Json(serde_json::json!({
            "error": "too much buffered work in flight",
            "code": "buffered_limit",
            "retry_after_seconds": 1,
        })),
    )
        .into_response()
}

/// Refuse a request when the process already holds too many.
///
/// The global cap is tried first, then the cap for the request class,
/// in a fixed order. A refused request creates no task and reads no
/// body. A permit is held for the whole request and released when the
/// handler returns or the request ends.
async fn in_flight_cap(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let class = classify_request(request.method().as_str(), request.uri().path());
    let limits = state.in_flight.clone();
    let mut permits = Vec::new();
    for semaphore in [
        limits.global.as_ref(),
        match class {
            RequestClass::Upload => limits.uploads.as_ref(),
            RequestClass::SearchList => limits.search_list.as_ref(),
            RequestClass::General => None,
        },
    ]
    .into_iter()
    .flatten()
    {
        match semaphore.clone().try_acquire_owned() {
            Ok(permit) => permits.push(permit),
            Err(_) => {
                if let Some(metrics) = state.metrics() {
                    metrics.count_in_flight_limited();
                }
                return in_flight_limit_response();
            }
        }
    }
    let response = next.run(request).await;
    drop(permits);
    response
}

/// Fail one request past its overall deadline.
///
/// The deadline starts when the middleware runs and ends when the
/// handler returns. A timed-out handler is dropped, so its task ends
/// and any S3 call it waits on is cancelled. A zero deadline disables
/// the check. The streamed response body after the handler returns is
/// not covered here; the body-write deadline bounds that instead.
async fn request_timeout(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let seconds = state.store().config.http_request_timeout_seconds;
    if seconds == 0 {
        return next.run(request).await;
    }
    match tokio::time::timeout(Duration::from_secs(seconds), next.run(request)).await {
        Ok(response) => response,
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            Json(serde_json::json!({
                "error": "request timed out",
                "code": "request_timeout",
            })),
        )
            .into_response(),
    }
}

/// Wrap a body stream so a gap between chunks past the deadline fails.
///
/// Each chunk must arrive within `seconds`. A gap past the deadline
/// yields one [`StoreError::RequestTimeout`] and ends the stream, so
/// the store writes no object for a stalled upload. A zero deadline
/// passes the stream through unchanged.
fn read_timeout_stream<S>(
    stream: S,
    seconds: u64,
) -> impl futures::Stream<Item = Result<Bytes, StoreError>>
where
    S: futures::Stream<Item = Result<Bytes, StoreError>> + Send + Unpin + 'static,
{
    futures::stream::unfold(Some(stream), move |mut state| async move {
        let mut inner = state.take()?;
        let item = if seconds == 0 {
            inner.next().await
        } else {
            match tokio::time::timeout(Duration::from_secs(seconds), inner.next()).await {
                Ok(item) => item,
                Err(_) => Some(Err(StoreError::RequestTimeout(
                    "request body read timed out".to_string(),
                ))),
            }
        };
        match item {
            Some(Ok(chunk)) => Some((Ok(chunk), Some(inner))),
            Some(Err(error)) => Some((Err(error), None)),
            None => None,
        }
    })
}

/// Refuse a client over its request budget.
///
/// This runs inside [`client_context`], so the key is the same resolved
/// address the auth log uses. The refusal happens before any extractor or
/// handler reads the body, so an upload that is turned away costs no
/// bytes. Every route counts, including `/` and `/mcp`.
async fn rate_limit(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let limit = state.store().config.rate_limit_per_minute;
    if limit > 0 {
        if let Some(ClientAddr(client)) = request.extensions().get::<ClientAddr>().copied() {
            if let Err(error) = state.rate_limiter().check(client, limit) {
                if let Some(metrics) = state.metrics() {
                    metrics.count_rate_limited();
                }
                // `Retry-After` is whole seconds, and truncation would tell
                // a client to retry just before a token exists.
                let retry_after = error.retry_after.as_secs_f64().ceil().max(1.0) as u64;
                let header = HeaderValue::from_str(&retry_after.to_string())
                    .expect("a whole number is a valid header value");
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    [(RETRY_AFTER, header)],
                    Json(serde_json::json!({
                        "error": "rate_limited",
                        "code": "rate_limited",
                        "retry_after_seconds": retry_after,
                    })),
                )
                    .into_response();
            }
        } else {
            // The app router can be mounted without ConnectInfo, for example
            // in a library or a test. Do not fail closed silently: log once.
            static WARNED: std::sync::atomic::AtomicBool =
                std::sync::atomic::AtomicBool::new(false);
            if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
                tracing::warn!(
                    "rate limiting is set but no client address is available; \
                     the limit is not enforced"
                );
            }
        }
    }
    next.run(request).await
}

/// Compose the complete HTTP app from one [`AppState`].
///
/// The API routes, the human UI routes, and the MCP transport share the
/// same store and configuration. Do not build a second store here.
///
/// `client_context` is added last, so it runs first and attaches the
/// address that `access_log` and `rate_limit` read. `access_log` wraps the
/// rate limiter, so a refused request still writes one access line.
pub fn app_router(state: AppState) -> Router {
    api_router()
        .merge(mcp_router(state.clone()))
        .merge(crate::web::ui_router(state.clone()))
        .fallback(fallback_handler)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            map_method_not_allowed,
        ))
        .layer(middleware::from_fn_with_state(state.clone(), rate_limit))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            request_timeout,
        ))
        .layer(middleware::from_fn_with_state(state.clone(), in_flight_cap))
        .layer(middleware::from_fn_with_state(state.clone(), access_log))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            client_context,
        ))
        .with_state(state)
}

/// Whether an unmatched or wrong-method route should answer with JSON.
fn error_wants_json(path: &str, headers: &HeaderMap) -> bool {
    let accepts_json = headers
        .get(ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("application/json"));
    accepts_json
        || path == "/upload"
        || path == "/mcp"
        || path == "/v1"
        || path.starts_with("/v1/")
        || path == "/raw"
        || path.starts_with("/raw/")
}

/// A styled 404 page for an unknown page, and JSON for API paths.
async fn fallback_handler(State(state): State<AppState>, uri: Uri, headers: HeaderMap) -> Response {
    let path = uri.path();
    if error_wants_json(path, &headers) {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "error": format!("not found: {path}"),
                "code": "not_found",
            })),
        )
            .into_response()
    } else {
        let footer = Footer::from_config(&state.store().config);
        (
            StatusCode::NOT_FOUND,
            crate::web::not_found_page(&footer, path),
        )
            .into_response()
    }
}

/// Replace the empty 405 body with the styled page or a JSON error.
async fn map_method_not_allowed(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path().to_string();
    let wants_json = error_wants_json(&path, request.headers());
    let response = next.run(request).await;
    if response.status() != StatusCode::METHOD_NOT_ALLOWED {
        return response;
    }
    let allow = response.headers().get(ALLOW).cloned();
    let mut replacement = if wants_json {
        (
            StatusCode::METHOD_NOT_ALLOWED,
            Json(serde_json::json!({
                "error": format!("method not allowed: {path}"),
                "code": "method_not_allowed",
            })),
        )
            .into_response()
    } else {
        (
            StatusCode::METHOD_NOT_ALLOWED,
            crate::web::method_not_allowed_page(&Footer::from_config(&state.store().config), &path),
        )
            .into_response()
    };
    if let Some(allow) = allow {
        replacement.headers_mut().insert(ALLOW, allow);
    }
    replacement
}

/// Require the REST bearer token on the MCP endpoint.
///
/// The check is [`check_auth`], so `/mcp` and the REST routes agree on the
/// token, the scheme, and the 401 JSON error.
async fn require_bearer(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let store = state.store();
    match check_auth(&store, request.headers()) {
        Ok(()) => next.run(request).await,
        Err(response) => response,
    }
}

async fn require_same_origin(request: Request, next: Next) -> Response {
    if !api_write_allowed(request.headers()) {
        return forbidden_write();
    }
    next.run(request).await
}

/// Streamable HTTP MCP endpoint at `/mcp`.
///
/// The service factory shares the reloadable [`StoreHandle`] in `state`, so
/// every MCP session reads and writes the same bucket as the REST routes.
/// Each tool call takes the current snapshot, so a reload affects the next
/// call. Each `initialize` request creates an in-memory session with
/// [`LocalSessionManager`]. A restart ends the sessions, and a client then
/// initializes again.
///
/// rmcp rejects a request whose `Host` is not loopback by default. The REST
/// routes accept any `Host`, and a private-network deployment can use a LAN
/// name, so the endpoint disables that list. The bearer token and the
/// private network guard the endpoint, as they guard the REST routes.
/// Add `Cache-Control: private, no-store` to every MCP response.
///
/// Tool results can carry a paste token in JSON, and the streamable HTTP
/// transport is HTTP, so the header applies here. The stdio transport has
/// no HTTP layer, so it has no header to set.
async fn no_store_mcp_response(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    response
}

/// Buffer one `/mcp` request body under the configured read timeout,
/// request cap, and buffered-byte budget, so a stalled JSON body returns
/// 408 promptly and an oversized body cannot exhaust memory.
async fn mcp_body_guard(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let store = state.store();
    let timeout = store.config.http_body_read_timeout_seconds;
    let cap = store
        .config
        .max_text_paste_bytes()
        .saturating_add(1024 * 1024);
    if let Some(length) = request
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
    {
        if length > cap {
            return error_response(StoreError::TooLarge { limit: cap });
        }
    }
    let (parts, body) = request.into_parts();
    let mut stream = body.into_data_stream();
    let mut bytes = Vec::new();
    let mut guards = Vec::new();
    loop {
        let next = if timeout == 0 {
            stream.next().await
        } else {
            match tokio::time::timeout(Duration::from_secs(timeout), stream.next()).await {
                Ok(item) => item,
                Err(_) => {
                    return (
                        StatusCode::REQUEST_TIMEOUT,
                        Json(serde_json::json!({
                            "error": "request body read timed out",
                            "code": "request_timeout",
                        })),
                    )
                        .into_response();
                }
            }
        };
        match next {
            Some(Ok(chunk)) => {
                let new_len = (bytes.len() as u64).saturating_add(chunk.len() as u64);
                if new_len > cap {
                    return error_response(StoreError::TooLarge { limit: cap });
                }
                let Some(guard) = state.reserve_buffered(chunk.len() as u64) else {
                    return buffered_limit_response();
                };
                guards.push(guard);
                bytes.extend_from_slice(&chunk);
            }
            Some(Err(_)) => return bad_request("invalid request body".to_string()),
            None => break,
        }
    }
    let response = next
        .run(Request::from_parts(parts, Body::from(bytes)))
        .await;
    drop(guards);
    response
}

pub fn mcp_router(state: AppState) -> Router<AppState> {
    let store = state.store_handle();
    let service = StreamableHttpService::new(
        move || Ok(crate::mcp::Pastebin::http_shared(store.clone())),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default().disable_allowed_hosts(),
    );
    Router::new()
        .nest_service("/mcp", service)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            mcp_body_guard,
        ))
        .layer(middleware::from_fn_with_state(state, require_bearer))
        .layer(middleware::from_fn(require_same_origin))
        .layer(map_response(no_store_mcp_response))
}

/// The private metrics listener.
///
/// The router serves only `GET /metrics`. The public [`app_router`] does
/// not contain this route, so an ingress that forwards every path to the
/// public listener cannot reach the registry.
pub fn metrics_router(state: AppState) -> Router {
    Router::new()
        .route("/metrics", get(metrics_handler))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            metrics_source_check,
        ))
        .with_state(state)
}

async fn metrics_handler(State(state): State<AppState>) -> Response {
    let Some(metrics) = state.metrics() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let body = match metrics.render() {
        Ok(body) => body,
        Err(error) => {
            tracing::error!(%error, "cannot render Prometheus metrics");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    (headers, body).into_response()
}

/// Allow only a source inside `DAYFLY_METRICS_ALLOWED_NETWORKS`.
///
/// The check uses the socket peer. It never reads `X-Forwarded-For`. An
/// empty list allows only a loopback source, which is the only case where
/// the configuration permits an empty list.
async fn metrics_source_check(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let Some(ConnectInfo(peer)) = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .copied()
    else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let allowed = state.store().config.metrics_allowed_networks.clone();
    let peer_ip = client_addr::normalize_ip(peer.ip());
    let permitted = if allowed.is_empty() {
        peer_ip.is_loopback()
    } else {
        allowed.iter().any(|network| network.contains(peer_ip))
    };
    if permitted {
        next.run(request).await
    } else {
        let client = if state.store().config.expose_creator_addr {
            peer.to_string()
        } else {
            String::new()
        };
        tracing::warn!(client = %client, "metrics scrape refused");
        StatusCode::FORBIDDEN.into_response()
    }
}

async fn append_inner(state: &AppState, headers: &HeaderMap, id: &str, req: Request) -> Response {
    let store = state.store();
    let paste_token = header_str(headers, "x-paste-token");
    if let Err(resp) = check_paste_control(&store, headers, id, paste_token.as_deref()).await {
        return resp;
    }
    if !api_write_allowed(headers) {
        return forbidden_write();
    }
    let peer_trusted = peer_is_trusted(&req, &store.config);
    let limit = store.config.max_text_paste_bytes();
    let body_read_timeout = store.config.http_body_read_timeout_seconds;
    let known_length =
        header_str(headers, CONTENT_LENGTH.as_str()).and_then(|s| s.trim().parse::<u64>().ok());
    if let Some(len) = known_length {
        if len > limit {
            return error_response(StoreError::TooLarge { limit });
        }
    }
    let mut stream = req.into_body().into_data_stream();
    let mut guards = Vec::new();
    if let Some(len) = known_length {
        let Some(guard) = state.reserve_buffered(len) else {
            return buffered_limit_response();
        };
        guards.push(guard);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = if body_read_timeout == 0 {
        stream.next().await
    } else {
        match tokio::time::timeout(Duration::from_secs(body_read_timeout), stream.next()).await {
            Ok(chunk) => chunk,
            Err(_) => {
                return error_response(StoreError::RequestTimeout(
                    "request body read timed out".to_string(),
                ));
            }
        }
    } {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(_) => return error_response(StoreError::RequestBody),
        };
        let new_len = u64::try_from(bytes.len().saturating_add(chunk.len())).unwrap_or(u64::MAX);
        if new_len > limit {
            return error_response(StoreError::TooLarge { limit });
        }
        if let Some(expected) = known_length {
            if new_len > expected {
                return error_response(StoreError::LengthMismatch {
                    expected,
                    actual: new_len,
                });
            }
        } else {
            let Some(guard) = state.reserve_buffered(chunk.len() as u64) else {
                return buffered_limit_response();
            };
            guards.push(guard);
        }
        bytes.extend_from_slice(&chunk);
    }
    if let Some(expected) = known_length {
        let actual = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        if actual != expected {
            return error_response(StoreError::LengthMismatch { expected, actual });
        }
    }
    match store.append_text(id, &bytes).await {
        Ok(appended) => Json(serde_json::json!({
            "id": appended.meta.id,
            "words": appended.meta.words,
            "url": paste_url(headers, &store.config, peer_trusted, &appended.meta.id),
            "appended_bytes": appended.appended_bytes,
            "segment_key": appended.segment_key,
            "size": appended.meta.size,
            "sha256": appended.meta.sha256,
            "expires_at": appended.meta.expires_at.map(|d| d.to_rfc3339()),
        }))
        .into_response(),
        Err(e) => error_response(e),
    }
}

async fn append_dated(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((date, random)): Path<(String, String)>,
    req: Request,
) -> Response {
    append_inner(&state, &headers, &format!("{date}/{random}"), req).await
}

async fn append_bare(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(random): Path<String>,
    req: Request,
) -> Response {
    append_inner(&state, &headers, &random, req).await
}

/// One API route as described by the well-known service document.
#[derive(Clone, Copy)]
pub struct ApiRoute {
    pub method: &'static str,
    pub path: &'static str,
    pub purpose: &'static str,
}

/// The API routes that the service document describes.
///
/// The test at the bottom of this module compares this list with the
/// `.route(...)` calls in `api_router`, because axum does not expose its
/// route table. Add a route here when you add one there.
pub const API_ROUTE_DOCS: &[ApiRoute] = &[
    ApiRoute {
        method: "POST",
        path: "/upload",
        purpose: "Upload a raw body or a multipart file.",
    },
    ApiRoute {
        method: "POST",
        path: "/v1/pastes",
        purpose: "Store a paste.",
    },
    ApiRoute {
        method: "GET",
        path: "/v1/pastes",
        purpose: "List recent pastes.",
    },
    ApiRoute {
        method: "GET",
        path: "/v1/pastes/{date}/{random}",
        purpose: "Download a paste with the full ID.",
    },
    ApiRoute {
        method: "HEAD",
        path: "/v1/pastes/{date}/{random}",
        purpose: "Read download headers for a paste with the full ID.",
    },
    ApiRoute {
        method: "DELETE",
        path: "/v1/pastes/{date}/{random}",
        purpose: "Delete a paste with the full ID.",
    },
    ApiRoute {
        method: "PATCH",
        path: "/v1/pastes/{date}/{random}",
        purpose: "Change the expiry of a paste with the full ID.",
    },
    ApiRoute {
        method: "GET",
        path: "/v1/pastes/{random}",
        purpose: "Download a paste with a bare ID or alias.",
    },
    ApiRoute {
        method: "HEAD",
        path: "/v1/pastes/{random}",
        purpose: "Read download headers for a bare ID or alias.",
    },
    ApiRoute {
        method: "DELETE",
        path: "/v1/pastes/{random}",
        purpose: "Delete a paste with a bare ID or alias.",
    },
    ApiRoute {
        method: "PATCH",
        path: "/v1/pastes/{random}",
        purpose: "Change the expiry of a bare ID or alias.",
    },
    ApiRoute {
        method: "GET",
        path: "/v1/pastes/{date}/{random}/meta",
        purpose: "Read metadata for a paste with the full ID.",
    },
    ApiRoute {
        method: "GET",
        path: "/v1/pastes/{random}/meta",
        purpose: "Read metadata for a bare ID or alias.",
    },
    ApiRoute {
        method: "GET",
        path: "/v1/pastes/{date}/{random}/search",
        purpose: "Search one text paste with the full ID.",
    },
    ApiRoute {
        method: "GET",
        path: "/v1/pastes/{random}/search",
        purpose: "Search one text paste with a bare ID or alias.",
    },
    ApiRoute {
        method: "POST",
        path: "/v1/pastes/{date}/{random}/append",
        purpose: "Append bytes to a paste with the full ID.",
    },
    ApiRoute {
        method: "POST",
        path: "/v1/pastes/{random}/append",
        purpose: "Append bytes to a bare ID or alias.",
    },
    ApiRoute {
        method: "GET",
        path: "/raw/{date}/{random}",
        purpose: "Read the raw bytes of a paste with the full ID.",
    },
    ApiRoute {
        method: "GET",
        path: "/raw/{random}",
        purpose: "Read the raw bytes of a bare ID or alias.",
    },
    ApiRoute {
        method: "GET",
        path: "/.well-known/dayfly.json",
        purpose: "Read this machine-readable service description.",
    },
    ApiRoute {
        method: "GET",
        path: "/robots.txt",
        purpose: "Read the crawler policy.",
    },
    ApiRoute {
        method: "GET",
        path: "/.well-known/security.txt",
        purpose: "Read the security contact policy.",
    },
];

/// Build the machine-readable service description.
///
/// The HTTP well-known route and the MCP `get_info` tool both call this
/// function, so the two descriptions cannot drift.
pub fn service_info(store: &Store) -> serde_json::Value {
    let config = &store.config;
    let routes: Vec<serde_json::Value> = API_ROUTE_DOCS
        .iter()
        .map(|route| {
            serde_json::json!({
                "method": route.method,
                "path": route.path,
                "purpose": route.purpose,
            })
        })
        .collect();
    let write_routes: Vec<&str> = if config.write_requires_token {
        vec![
            "POST /upload",
            "POST /v1/pastes",
            "POST /v1/pastes/{date}/{random}/append",
            "POST /v1/pastes/{random}/append",
            "DELETE /v1/pastes/{date}/{random}",
            "DELETE /v1/pastes/{random}",
            "PATCH /v1/pastes/{date}/{random}",
            "PATCH /v1/pastes/{random}",
            "POST /ui/create",
            "POST /ui/text",
            "POST /ui/upload",
            "POST /ui/delete",
            "/mcp",
        ]
    } else {
        Vec::new()
    };
    serde_json::json!({
        "name": "dayfly",
        "version": env!("CARGO_PKG_VERSION"),
        "mcp_endpoint": "/mcp",
        "auth": if config.write_requires_token {
            "write-bearer"
        } else if config.http_bearer_token.is_some() {
            "bearer"
        } else {
            "none"
        },
        "write_requires_token": config.write_requires_token,
        "write_routes": write_routes,
        "paste_tokens": config.paste_tokens,
        "expose_creator_addr": config.expose_creator_addr,
        "listing_enabled": config.list_enabled,
        "listing_requires_token": config.list_requires_token,
        "policy": {
            "inline_pdf": config.inline_pdf,
        },
        "limits": {
            "max_text_bytes": config.max_text_bytes,
            "max_file_bytes": config.max_file_bytes,
            "max_paste_bytes": config.max_paste_bytes,
            "search_max_bytes": config.search_max_bytes,
            "search_prefix_max_bytes": config.search_prefix_max_bytes,
            "http_request_timeout_seconds": config.http_request_timeout_seconds,
            "http_body_read_timeout_seconds": config.http_body_read_timeout_seconds,
            "http_body_write_timeout_seconds": config.http_body_write_timeout_seconds,
            "http_max_in_flight": config.http_max_in_flight,
            "http_max_uploads": config.http_max_uploads,
            "http_max_search_list": config.http_max_search_list,
            "http_max_buffered_bytes": config.http_max_buffered_bytes,
            "s3_connect_timeout_seconds": config.s3_connect_timeout_seconds,
            "s3_read_timeout_seconds": config.s3_read_timeout_seconds,
            "s3_operation_timeout_seconds": config.s3_operation_timeout_seconds,
            "default_ttl_seconds": u64::from(config.default_ttl_days) * 86_400,
            "list_default_days": config.list_default_days,
            "min_ttl_seconds": u64::from(config.min_ttl_days) * 86_400,
            "max_ttl_seconds": u64::from(config.max_ttl_days) * 86_400,
            "ttl_choices_days": config.ttl_choices,
            "retention_by_size": config.retention_by_size,
            "retention_min_seconds": u64::from(config.retention_min_days) * 86_400,
            "retention_max_seconds": u64::from(config.retention_max_days) * 86_400,
            "alias_words": config.alias_words,
        },
        "routes": routes,
    })
}

/// Serve the unauthenticated service document.
async fn service_description(State(state): State<AppState>) -> Response {
    Json(service_info(&state.store())).into_response()
}

/// Serve the optional `robots.txt` file.
async fn robots_txt(State(state): State<AppState>) -> Response {
    text_asset_response(state.store().config.robots_txt.as_ref())
}

/// Serve the optional `security.txt` file.
async fn security_txt(State(state): State<AppState>) -> Response {
    text_asset_response(state.store().config.security_txt.as_ref())
}

/// Serve a configured text asset, or 404 when it is unset.
fn text_asset_response(asset: Option<&TextAsset>) -> Response {
    let Some(asset) = asset else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(
        CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=3600"),
    );
    (headers, asset.bytes.to_vec()).into_response()
}

/// API routes, without state attached. [`app_router`] merges these with the
/// human UI routes and attaches a single shared [`AppState`].
pub fn api_router() -> Router<AppState> {
    // Uploads are streamed and capped by the store while they are read.
    // The axum default limit (2 MiB) would reject real file uploads before
    // the store can apply the file cap or abort a multipart upload cleanly.
    // Keep the limit on the other routes, where bodies are buffered.
    let upload_routes = Router::new()
        .route("/upload", post(upload_dispatch))
        .route("/v1/pastes", post(upload_dispatch).get(list_handler))
        .layer(DefaultBodyLimit::disable());
    Router::new()
        .merge(upload_routes)
        .route("/.well-known/dayfly.json", get(service_description))
        .route("/robots.txt", get(robots_txt))
        .route("/.well-known/security.txt", get(security_txt))
        .route(
            "/v1/pastes/{date}/{random}",
            get(download_dated)
                .head(download_dated_head)
                .delete(delete_dated)
                .patch(set_ttl_dated),
        )
        .route(
            "/v1/pastes/{random}",
            get(download_bare)
                .head(download_bare_head)
                .delete(delete_bare)
                .patch(set_ttl_bare),
        )
        .route("/v1/pastes/{date}/{random}/meta", get(meta_dated))
        .route("/v1/pastes/{random}/meta", get(meta_bare))
        .route("/v1/pastes/{date}/{random}/search", get(search_dated))
        .route("/v1/pastes/{random}/search", get(search_bare))
        .route("/v1/pastes/{date}/{random}/append", post(append_dated))
        .route("/v1/pastes/{random}/append", post(append_bare))
        .route("/raw/{date}/{random}", get(raw_dated))
        .route("/raw/{random}", get(raw_bare))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::task::Poll;

    use axum::body::Body;
    use axum::extract::Extension;
    use axum::http::{Request, StatusCode};
    use http_body_util::{BodyExt, Full};
    use hyper_util::client::legacy::connect::HttpConnector;
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;
    use serde_json::{json, Value};
    use tower::ServiceExt;

    use super::*;
    use crate::config::Config;
    use crate::store::redact_paste_id;

    type McpClient = Client<HttpConnector, Full<Bytes>>;

    struct McpResponse {
        status: StatusCode,
        headers: HeaderMap,
        body: Bytes,
    }

    fn test_config_at(endpoint: &str, max_text_bytes: u64, max_file_bytes: u64) -> Config {
        Config {
            endpoint: endpoint.to_string(),
            bucket: "test-bucket".to_string(),
            region: "us-east-1".to_string(),
            s3_force_path_style: true,
            access_key_id: "test-access-key".to_string(),
            secret_access_key: "test-secret-key".to_string(),
            max_text_bytes,
            max_file_bytes,
            max_paste_bytes: 1024 * 1024 * 1024,
            multipart_abort_after_seconds: 3_600,
            cleanup_interval_seconds: 0,
            cleanup_on_startup: false,
            search_max_bytes: 64 * 1024 * 1024,
            search_prefix_max_bytes: 64 * 1024 * 1024,
            alias_words: 3,
            default_ttl_days: 7,
            min_ttl_days: 0,
            max_ttl_days: 3650,
            ttl_choices: vec![1, 3, 7, 14, 30, 90],
            list_default_days: 2,
            retention_by_size: false,
            retention_min_days: 30,
            retention_max_days: 365,
            http_bind: "127.0.0.1:0".to_string(),
            log_format: crate::config::LogFormat::Text,
            log_raw_paste_ids: false,
            metrics_bind: None,
            metrics_allowed_networks: Vec::new(),
            trusted_proxies: Vec::new(),
            public_base_url: None,
            show_words: false,
            show_internal_paths: false,
            inline_pdf: true,
            view_line_numbers: false,
            allow_unauthenticated: false,
            write_requires_token: false,
            list_requires_token: false,
            list_enabled: true,
            paste_tokens: false,
            expose_creator_addr: false,
            rate_limit_per_minute: 0,
            http_request_timeout_seconds: 600,
            http_body_read_timeout_seconds: 120,
            http_body_write_timeout_seconds: 120,
            http_max_in_flight: 256,
            http_max_uploads: 32,
            http_max_search_list: 32,
            http_max_buffered_bytes: 0,
            s3_connect_timeout_seconds: 5,
            s3_read_timeout_seconds: 30,
            s3_operation_timeout_seconds: 120,
            http_bearer_token: None,
            mcp_local_root: None,
            favicon: None,
            robots_txt: None,
            security_txt: None,
            site_name: None,
            contact: None,
            aup_url: None,
        }
    }

    fn test_config(max_text_bytes: u64, max_file_bytes: u64) -> Config {
        test_config_at("http://127.0.0.1:1", max_text_bytes, max_file_bytes)
    }

    async fn test_state(max_text_bytes: u64, max_file_bytes: u64) -> AppState {
        AppState::new(
            Store::from_config(test_config(max_text_bytes, max_file_bytes))
                .await
                .expect("test S3 config must build without network access"),
        )
    }

    async fn test_state_with_token(token: &str) -> AppState {
        let mut config = test_config(10 * 1024 * 1024, 1024 * 1024 * 1024);
        config.http_bearer_token = Some(token.to_string());
        AppState::new(
            Store::from_config(config)
                .await
                .expect("test S3 config must build without network access"),
        )
    }

    /// HTTP auth schemes are case-insensitive. A `bearer` scheme with the
    /// right credential must pass authentication. The request then reaches
    /// the unreachable test S3 endpoint and returns 502; a 401 means the
    /// auth check rejected it.
    #[tokio::test]
    async fn lowercase_bearer_scheme_is_accepted() {
        let state = test_state_with_token("correct-horse").await;
        let app = api_router().with_state(state);
        let req = Request::builder()
            .method("GET")
            .uri("/v1/pastes")
            .header(AUTHORIZATION, "bearer correct-horse")
            .body(Body::empty())
            .expect("request must build");
        let resp = app.oneshot(req).await.expect("router call must complete");
        assert_eq!(
            resp.status(),
            StatusCode::BAD_GATEWAY,
            "a lowercase bearer scheme must pass auth and reach the S3 sink"
        );
    }

    async fn state_with_trusted_proxies(proxies: &[&str]) -> AppState {
        let mut config = test_config(10 * 1024 * 1024, 1024 * 1024 * 1024);
        config.trusted_proxies = proxies
            .iter()
            .map(|proxy| proxy.parse().expect("test proxy must parse"))
            .collect();
        AppState::new(
            Store::from_config(config)
                .await
                .expect("test S3 config must build without network access"),
        )
    }

    fn client_echo_router(state: AppState) -> Router {
        Router::new()
            .route(
                "/",
                get(|Extension(address): Extension<ClientAddr>| async move {
                    address.0.to_string()
                }),
            )
            .layer(middleware::from_fn_with_state(state.clone(), client_context))
            .with_state(state)
    }

    async fn resolved_client(app: Router, peer: SocketAddr, forwarded: Option<&str>) -> String {
        let mut builder = Request::builder().uri("/");
        if let Some(value) = forwarded {
            builder = builder.header("x-forwarded-for", value);
        }
        let mut request = builder.body(Body::empty()).expect("request must build");
        request.extensions_mut().insert(ConnectInfo(peer));
        let response = app
            .oneshot(request)
            .await
            .expect("router call must complete");
        let body = response
            .into_body()
            .collect()
            .await
            .expect("response body must collect")
            .to_bytes();
        String::from_utf8(body.to_vec()).expect("body must be UTF-8")
    }

    #[tokio::test]
    async fn an_untrusted_peer_is_the_client_even_with_a_forwarded_header() {
        let state = state_with_trusted_proxies(&["10.0.0.0/8"]).await;
        let app = client_echo_router(state);
        let client = resolved_client(
            app,
            SocketAddr::from(([198, 51, 100, 7], 40000)),
            Some("203.0.113.9"),
        )
        .await;
        assert_eq!(client, "198.51.100.7");
    }

    #[tokio::test]
    async fn a_trusted_proxy_supplies_the_client_address() {
        let state = state_with_trusted_proxies(&["10.0.0.0/8"]).await;
        let app = client_echo_router(state);
        let client = resolved_client(
            app,
            SocketAddr::from(([10, 0, 0, 5], 40000)),
            Some("203.0.113.9"),
        )
        .await;
        assert_eq!(client, "203.0.113.9");
    }

    #[tokio::test]
    async fn a_forged_leading_hop_is_ignored() {
        let state = state_with_trusted_proxies(&["10.0.0.0/8"]).await;
        let app = client_echo_router(state);
        let client = resolved_client(
            app,
            SocketAddr::from(([10, 0, 0, 5], 40000)),
            Some("1.2.3.4, 203.0.113.9"),
        )
        .await;
        assert_eq!(client, "203.0.113.9");
    }

    #[tokio::test]
    async fn a_malformed_chain_falls_back_to_the_peer() {
        let state = state_with_trusted_proxies(&["10.0.0.0/8"]).await;
        let app = client_echo_router(state);
        let client = resolved_client(
            app,
            SocketAddr::from(([10, 0, 0, 5], 40000)),
            Some("not-an-address"),
        )
        .await;
        assert_eq!(client, "10.0.0.5");
    }

    #[tokio::test]
    async fn a_chain_of_only_proxies_falls_back_to_the_peer() {
        let state = state_with_trusted_proxies(&["10.0.0.0/8"]).await;
        let app = client_echo_router(state);
        let client = resolved_client(
            app,
            SocketAddr::from(([10, 0, 0, 5], 40000)),
            Some("10.0.0.6, 10.0.0.7"),
        )
        .await;
        assert_eq!(client, "10.0.0.5");
    }

    fn public_base_headers(host: Option<&str>, proto: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(host) = host {
            headers.insert(HOST, HeaderValue::from_str(host).unwrap());
        }
        if let Some(proto) = proto {
            headers.insert("x-forwarded-proto", HeaderValue::from_str(proto).unwrap());
        }
        headers
    }

    #[test]
    fn an_untrusted_peer_gets_no_public_base() {
        let config = test_config(1024, 1024);
        let headers = public_base_headers(Some("evil.test"), Some("https"));
        assert_eq!(public_base(&headers, &config, false), None);
        assert_eq!(
            paste_url(&headers, &config, false, "2026-11-19/abc"),
            "/v1/pastes/2026-11-19/abc"
        );
    }

    #[test]
    fn a_trusted_peer_supplies_the_scheme_and_host() {
        let config = test_config(1024, 1024);
        let headers = public_base_headers(Some("dayfly.test"), Some("https"));
        assert_eq!(
            public_base(&headers, &config, true),
            Some("https://dayfly.test".to_string())
        );
        let headers = public_base_headers(Some("dayfly.test"), None);
        assert_eq!(
            public_base(&headers, &config, true),
            Some("http://dayfly.test".to_string())
        );
        let headers = public_base_headers(None, Some("https"));
        assert_eq!(public_base(&headers, &config, true), None);
    }

    #[test]
    fn a_configured_base_wins_over_spoofed_headers() {
        let mut config = test_config(1024, 1024);
        config.public_base_url = Some("https://dayfly.example".to_string());
        let headers = public_base_headers(Some("evil.test"), Some("http"));
        assert_eq!(
            public_base(&headers, &config, false),
            Some("https://dayfly.example".to_string())
        );
        assert_eq!(
            paste_url(&headers, &config, false, "2026-11-19/abc"),
            "https://dayfly.example/v1/pastes/2026-11-19/abc"
        );
    }

    #[test]
    fn peer_trust_follows_the_socket_peer_not_the_headers() {
        let mut config = test_config(1024, 1024);
        config.trusted_proxies = vec!["10.0.0.0/8".parse().expect("proxy CIDR must parse")];
        let mut trusted = Request::builder().uri("/").body(Body::empty()).unwrap();
        trusted
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([10, 0, 0, 5], 40000))));
        assert!(peer_is_trusted(&trusted, &config));
        let mut untrusted = Request::builder().uri("/").body(Body::empty()).unwrap();
        untrusted
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([198, 51, 100, 7], 40000))));
        assert!(!peer_is_trusted(&untrusted, &config));
        let no_peer = Request::builder().uri("/").body(Body::empty()).unwrap();
        assert!(!peer_is_trusted(&no_peer, &config));
    }

    async fn state_with_rate_limit(limit: u32) -> AppState {
        let mut config = test_config(10 * 1024 * 1024, 1024 * 1024 * 1024);
        config.rate_limit_per_minute = limit;
        AppState::new(
            Store::from_config(config)
                .await
                .expect("test S3 config must build without network access"),
        )
    }

    fn request_from(peer: SocketAddr, method: &str, uri: &str) -> Request<Body> {
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .expect("request must build");
        request.extensions_mut().insert(ConnectInfo(peer));
        request
    }

    async fn status_from(app: &Router, peer: SocketAddr, method: &str, uri: &str) -> StatusCode {
        app.clone()
            .oneshot(request_from(peer, method, uri))
            .await
            .expect("router call must complete")
            .status()
    }

    #[tokio::test]
    async fn the_rate_limit_is_off_by_default() {
        let state = state_with_rate_limit(0).await;
        let app = app_router(state);
        let peer = SocketAddr::from(([198, 51, 100, 7], 40000));
        for _ in 0..100 {
            assert_eq!(
                status_from(&app, peer, "GET", "/").await,
                StatusCode::OK,
                "a zero limit must never refuse"
            );
        }
    }

    #[tokio::test]
    async fn a_client_over_the_limit_gets_429_with_retry_after() {
        let state = state_with_rate_limit(1).await;
        let app = app_router(state);
        let peer = SocketAddr::from(([198, 51, 100, 7], 40000));
        assert_eq!(
            status_from(&app, peer, "GET", "/v1/pastes").await,
            StatusCode::BAD_GATEWAY,
            "the first request must reach the S3 sink"
        );

        let response = app
            .clone()
            .oneshot(request_from(peer, "GET", "/v1/pastes"))
            .await
            .expect("router call must complete");
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .expect("a 429 must carry a numeric Retry-After");
        assert!(
            (1..=60).contains(&retry_after),
            "retry_after: {retry_after}"
        );
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .expect("error body must be readable");
        let value: serde_json::Value =
            serde_json::from_slice(&body).expect("the error body must be JSON");
        assert_eq!(value["error"], "rate_limited");
        assert_eq!(value["retry_after_seconds"].as_u64(), Some(retry_after));
    }

    #[tokio::test]
    async fn a_refused_upload_body_is_not_polled() {
        let state = state_with_rate_limit(1).await;
        let app = app_router(state);
        let peer = SocketAddr::from(([198, 51, 100, 7], 40000));
        assert_eq!(
            status_from(&app, peer, "GET", "/").await,
            StatusCode::OK,
            "the first request consumes the only token"
        );

        let polled = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&polled);
        let body = Body::from_stream(futures::stream::poll_fn(move |_| {
            flag.store(true, Ordering::SeqCst);
            Poll::<Option<Result<Bytes, std::io::Error>>>::Ready(None)
        }));
        let mut request = Request::builder()
            .method("POST")
            .uri("/upload")
            .body(body)
            .expect("request must build");
        request.extensions_mut().insert(ConnectInfo(peer));

        let response = app
            .oneshot(request)
            .await
            .expect("router call must complete");
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(
            !polled.load(Ordering::SeqCst),
            "a refused upload must not read its body"
        );
    }

    async fn state_with_limits(
        request_timeout: u64,
        body_read_timeout: u64,
        body_write_timeout: u64,
        max_in_flight: u32,
        max_uploads: u32,
        max_search_list: u32,
    ) -> AppState {
        let mut config = test_config(10 * 1024 * 1024, 1024 * 1024 * 1024);
        config.http_request_timeout_seconds = request_timeout;
        config.http_body_read_timeout_seconds = body_read_timeout;
        config.http_body_write_timeout_seconds = body_write_timeout;
        config.http_max_in_flight = max_in_flight;
        config.http_max_uploads = max_uploads;
        config.http_max_search_list = max_search_list;
        AppState::new(
            Store::from_config(config)
                .await
                .expect("test S3 config must build without network access"),
        )
    }

    /// An upload whose body never yields a chunk.
    fn pending_upload_request(peer: SocketAddr) -> Request<Body> {
        let body = Body::from_stream(futures::stream::pending::<Result<Bytes, std::io::Error>>());
        let mut request = Request::builder()
            .method("POST")
            .uri("/upload")
            .body(body)
            .expect("request must build");
        request.extensions_mut().insert(ConnectInfo(peer));
        request
    }

    #[tokio::test]
    async fn a_stalled_upload_body_fails_with_408_within_the_body_read_deadline() {
        let state = state_with_limits(0, 1, 0, 0, 0, 0).await;
        let app = app_router(state);
        let peer = SocketAddr::from(([198, 51, 100, 7], 40000));
        let started = std::time::Instant::now();
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            app.oneshot(pending_upload_request(peer)),
        )
        .await
        .expect("a stalled upload must answer within 10 seconds")
        .expect("router call must complete");
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "a 1 second body-read deadline must fail fast"
        );
    }

    #[tokio::test]
    async fn a_stalled_upload_fails_with_408_within_the_overall_deadline() {
        let state = state_with_limits(1, 0, 0, 0, 0, 0).await;
        let app = app_router(state);
        let peer = SocketAddr::from(([198, 51, 100, 7], 40000));
        let started = std::time::Instant::now();
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            app.oneshot(pending_upload_request(peer)),
        )
        .await
        .expect("a stalled upload must answer within 10 seconds")
        .expect("router call must complete");
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "a 1 second overall deadline must fail fast"
        );
    }

    #[tokio::test]
    async fn a_second_upload_over_the_upload_cap_gets_503() {
        let state = state_with_limits(0, 0, 0, 0, 1, 0).await;
        let app = app_router(state);
        let peer = SocketAddr::from(([198, 51, 100, 7], 40000));
        let first = tokio::spawn(app.clone().oneshot(pending_upload_request(peer)));
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            app.oneshot(pending_upload_request(peer)),
        )
        .await
        .expect("a capped upload must answer within 10 seconds")
        .expect("router call must complete");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .expect("error body must be readable");
        let value: serde_json::Value =
            serde_json::from_slice(&body).expect("the error body must be JSON");
        assert_eq!(value["code"], "in_flight_limit");
        first.abort();
    }

    #[tokio::test]
    async fn a_second_request_over_the_global_cap_gets_503() {
        let state = state_with_limits(0, 0, 0, 1, 0, 0).await;
        let app = app_router(state);
        let peer = SocketAddr::from(([198, 51, 100, 7], 40000));
        let first = tokio::spawn(app.clone().oneshot(pending_upload_request(peer)));
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            app.oneshot(pending_upload_request(peer)),
        )
        .await
        .expect("a capped request must answer within 10 seconds")
        .expect("router call must complete");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        first.abort();
    }

    #[test]
    fn request_classification_puts_uploads_search_and_list_in_their_own_caps() {
        assert_eq!(classify_request("POST", "/upload"), RequestClass::Upload);
        assert_eq!(classify_request("POST", "/v1/pastes"), RequestClass::Upload);
        assert_eq!(
            classify_request("POST", "/v1/pastes/2026-11-19/abc/append"),
            RequestClass::Upload
        );
        assert_eq!(
            classify_request("GET", "/v1/pastes"),
            RequestClass::SearchList
        );
        assert_eq!(
            classify_request("GET", "/v1/pastes/abc/search"),
            RequestClass::SearchList
        );
        assert_eq!(
            classify_request("GET", "/v1/pastes/abc"),
            RequestClass::General
        );
        assert_eq!(classify_request("GET", "/"), RequestClass::General);
        assert_eq!(classify_request("POST", "/mcp"), RequestClass::General);
        assert_eq!(
            classify_request("HEAD", "/v1/pastes"),
            RequestClass::SearchList
        );
        assert_eq!(
            classify_request("HEAD", "/pastes"),
            RequestClass::SearchList
        );
        assert_eq!(
            classify_request("HEAD", "/v1/pastes/abc/search"),
            RequestClass::SearchList
        );
    }

    #[tokio::test]
    async fn a_second_head_over_the_search_cap_gets_503() {
        let state = state_with_limits(0, 0, 0, 0, 0, 1).await;
        let app = Router::new()
            .route(
                "/v1/pastes",
                get(|| async { futures::future::pending::<Response>().await }),
            )
            .layer(middleware::from_fn_with_state(state.clone(), in_flight_cap))
            .with_state(state);
        let first = tokio::spawn(
            app.clone().oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/v1/pastes")
                    .body(Body::empty())
                    .expect("request must build"),
            ),
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            app.oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/v1/pastes")
                    .body(Body::empty())
                    .expect("request must build"),
            ),
        )
        .await
        .expect("a capped HEAD must answer within 10 seconds")
        .expect("router call must complete");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        first.abort();
    }

    #[tokio::test]
    async fn a_second_search_over_the_search_cap_gets_503() {
        let state = state_with_limits(0, 0, 0, 0, 0, 1).await;
        let app = Router::new()
            .route(
                "/v1/pastes/{random}/search",
                get(|| async { futures::future::pending::<Response>().await }),
            )
            .layer(middleware::from_fn_with_state(state.clone(), in_flight_cap))
            .with_state(state);
        let first = tokio::spawn(
            app.clone().oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/v1/pastes/abc/search")
                    .body(Body::empty())
                    .expect("request must build"),
            ),
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            app.oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/v1/pastes/abc/search")
                    .body(Body::empty())
                    .expect("request must build"),
            ),
        )
        .await
        .expect("a capped search must answer within 10 seconds")
        .expect("router call must complete");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        first.abort();
    }

    #[tokio::test]
    async fn a_forwarded_client_gets_its_own_bucket() {
        let mut config = test_config(10 * 1024 * 1024, 1024 * 1024 * 1024);
        config.rate_limit_per_minute = 1;
        config.trusted_proxies = vec!["10.0.0.0/8".parse().expect("proxy CIDR must parse")];
        let state = AppState::new(
            Store::from_config(config)
                .await
                .expect("test S3 config must build without network access"),
        );
        let app = app_router(state);
        let peer = SocketAddr::from(([10, 0, 0, 5], 40000));

        let forwarded_request = |forwarded: &str| {
            let mut request = Request::builder()
                .method("GET")
                .uri("/v1/pastes")
                .header("x-forwarded-for", forwarded)
                .body(Body::empty())
                .expect("request must build");
            request.extensions_mut().insert(ConnectInfo(peer));
            request
        };

        for forwarded in ["203.0.113.9", "203.0.113.10"] {
            let status = app
                .clone()
                .oneshot(forwarded_request(forwarded))
                .await
                .expect("router call must complete")
                .status();
            assert_eq!(
                status,
                StatusCode::BAD_GATEWAY,
                "{forwarded} must get its own bucket"
            );
        }
        let status = app
            .oneshot(forwarded_request("203.0.113.9"))
            .await
            .expect("router call must complete")
            .status();
        assert_eq!(
            status,
            StatusCode::TOO_MANY_REQUESTS,
            "the first forwarded client is over its budget"
        );
    }

    const TEST_TOKEN: &str = "correct-horse-battery-staple";

    #[test]
    fn bearer_matches_accepts_the_expected_credential() {
        assert!(bearer_matches(&format!("Bearer {TEST_TOKEN}"), TEST_TOKEN));
    }

    #[test]
    fn bearer_matches_accepts_any_scheme_case() {
        assert!(bearer_matches(&format!("bearer {TEST_TOKEN}"), TEST_TOKEN));
        assert!(bearer_matches(&format!("BEARER {TEST_TOKEN}"), TEST_TOKEN));
        assert!(bearer_matches(&format!("BeArEr {TEST_TOKEN}"), TEST_TOKEN));
    }

    #[test]
    fn bearer_matches_rejects_a_wrong_credential_of_equal_length() {
        let wrong = "x".repeat(TEST_TOKEN.len());
        assert!(!bearer_matches(&format!("Bearer {wrong}"), TEST_TOKEN));
    }

    #[test]
    fn bearer_matches_rejects_a_wrong_credential_of_different_length() {
        assert!(!bearer_matches("Bearer short", TEST_TOKEN));
        assert!(!bearer_matches(
            &format!("Bearer {TEST_TOKEN}extra"),
            TEST_TOKEN
        ));
        assert!(!bearer_matches("Bearer ", TEST_TOKEN));
    }

    #[test]
    fn bearer_matches_rejects_a_wrong_scheme() {
        assert!(!bearer_matches(&format!("Basic {TEST_TOKEN}"), TEST_TOKEN));
        assert!(!bearer_matches(&format!("Token {TEST_TOKEN}"), TEST_TOKEN));
        assert!(!bearer_matches(TEST_TOKEN, TEST_TOKEN));
        assert!(!bearer_matches(
            &format!("Bearerx {TEST_TOKEN}"),
            TEST_TOKEN
        ));
    }

    #[test]
    fn bearer_matches_rejects_malformed_values() {
        for value in [
            "",
            "Bearer",
            "Bearer ",
            " Bearer correct-horse-battery-staple",
            "Bearer  correct-horse-battery-staple",
            "Bearer correct-horse-battery-staple ",
            "Bearer correct-horse-battery-staple extra",
            "Bearer\tcorrect-horse-battery-staple",
        ] {
            assert!(
                !bearer_matches(value, TEST_TOKEN),
                "malformed value must be rejected: {value:?}"
            );
        }
    }

    async fn status_for_auth_request(state: AppState, auth: Option<HeaderValue>) -> StatusCode {
        let app = api_router().with_state(state);
        let mut builder = Request::builder().method("GET").uri("/v1/pastes");
        if let Some(value) = auth {
            builder = builder.header(AUTHORIZATION, value);
        }
        let req = builder.body(Body::empty()).expect("request must build");
        app.oneshot(req)
            .await
            .expect("router call must complete")
            .status()
    }

    /// A wrong credential must be rejected with the documented 401 JSON
    /// error before any store call.
    #[tokio::test]
    async fn wrong_bearer_token_returns_401() {
        let state = test_state_with_token(TEST_TOKEN).await;
        let app = api_router().with_state(state);
        let req = Request::builder()
            .method("GET")
            .uri("/v1/pastes")
            .header(AUTHORIZATION, "Bearer wrong-horse-battery-staple")
            .body(Body::empty())
            .expect("request must build");
        let resp = app.oneshot(req).await.expect("router call must complete");
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 1024)
            .await
            .expect("error body must be readable");
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let value: serde_json::Value =
            serde_json::from_slice(&body).expect("the error body must be JSON");
        assert_eq!(value["error"], "unauthorized");
        assert_eq!(value["code"], "unauthorized");
    }

    #[tokio::test]
    async fn missing_authorization_header_returns_401() {
        let state = test_state_with_token(TEST_TOKEN).await;
        assert_eq!(
            status_for_auth_request(state, None).await,
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn non_utf8_authorization_header_returns_401() {
        let state = test_state_with_token(TEST_TOKEN).await;
        let value = HeaderValue::from_bytes(b"Bearer \xff\xfe").expect("opaque value must build");
        assert_eq!(
            status_for_auth_request(state, Some(value)).await,
            StatusCode::UNAUTHORIZED
        );
    }

    /// The right credential must pass auth. The request reaches the
    /// unreachable test S3 endpoint and returns 502. A full 200 needs a real
    /// S3 service.
    #[tokio::test]
    async fn right_bearer_token_passes_auth() {
        let state = test_state_with_token(TEST_TOKEN).await;
        assert_eq!(
            status_for_auth_request(
                state,
                Some(
                    HeaderValue::from_str(&format!("Bearer {TEST_TOKEN}"))
                        .expect("header value must build")
                )
            )
            .await,
            StatusCode::BAD_GATEWAY
        );
    }

    /// An unset token keeps the endpoint open, as before.
    #[tokio::test]
    async fn request_without_token_configured_passes_auth() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        assert_eq!(
            status_for_auth_request(state, None).await,
            StatusCode::BAD_GATEWAY
        );
    }

    async fn state_with_gated_listing(token: Option<&str>) -> AppState {
        let mut config = test_config(10 * 1024 * 1024, 1024 * 1024 * 1024);
        config.list_requires_token = true;
        config.http_bearer_token = token.map(str::to_string);
        AppState::new(
            Store::from_config(config)
                .await
                .expect("test S3 config must build without network access"),
        )
    }

    #[tokio::test]
    async fn gated_listing_without_a_configured_token_is_refused() {
        let state = state_with_gated_listing(None).await;
        let app = api_router().with_state(state);
        let req = Request::builder()
            .method("GET")
            .uri("/v1/pastes")
            .body(Body::empty())
            .expect("request must build");
        let resp = app.oneshot(req).await.expect("router call must complete");
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let body = axum::body::to_bytes(resp.into_body(), 1024)
            .await
            .expect("error body must be readable");
        let text = String::from_utf8_lossy(&body);
        assert!(
            text.contains("DAYFLY_HTTP_BEARER_TOKEN"),
            "the error must name the missing token: {text}"
        );
    }

    #[tokio::test]
    async fn gated_listing_requires_the_token() {
        let state = state_with_gated_listing(Some(TEST_TOKEN)).await;
        assert_eq!(
            status_for_auth_request(state, None).await,
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn gated_listing_accepts_the_token() {
        let state = state_with_gated_listing(Some(TEST_TOKEN)).await;
        assert_eq!(
            status_for_auth_request(
                state,
                Some(
                    HeaderValue::from_str(&format!("Bearer {TEST_TOKEN}"))
                        .expect("header value must build")
                )
            )
            .await,
            StatusCode::BAD_GATEWAY
        );
    }

    /// A raw body with no filename is a text paste. Its declared length is
    /// over the text cap, so the handler must return 413 before polling the
    /// body. This is the HTTP-level counterpart of issue #2.
    #[tokio::test]
    async fn raw_text_upload_over_text_cap_is_rejected_before_body_read() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let app = api_router().with_state(state);

        let polled = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&polled);
        let body = Body::from_stream(futures::stream::poll_fn(move |_| {
            flag.store(true, Ordering::SeqCst);
            Poll::<Option<Result<Bytes, std::io::Error>>>::Ready(None)
        }));

        let req = Request::builder()
            .method("POST")
            .uri("/upload")
            .header(CONTENT_LENGTH, (64u64 * 1024 * 1024).to_string())
            .body(body)
            .expect("request must build");

        let resp = app.oneshot(req).await.expect("router call must complete");
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 1024)
            .await
            .expect("error body must be readable");
        let body = String::from_utf8_lossy(&body);
        assert_eq!(
            status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "a no-filename upload over the text cap must be 413"
        );
        assert!(
            body.contains("send X-Filename"),
            "the 413 should name the remedy, got: {body}"
        );
        assert!(
            !polled.load(Ordering::SeqCst),
            "the body must not be read after an early cap rejection"
        );
    }

    fn query(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn list_query_keeps_date_as_one_day() {
        assert_eq!(
            parse_list_query(&query(&[("date", "2026-10-28")])).unwrap(),
            ListWindowRequest::Date("2026-10-28".to_string())
        );
    }

    #[test]
    fn list_query_accepts_an_inclusive_range() {
        assert_eq!(
            parse_list_query(&query(&[("start", "2026-10-28"), ("end", "2026-10-29"),])).unwrap(),
            ListWindowRequest::Range {
                start: "2026-10-28".to_string(),
                end: "2026-10-29".to_string(),
            }
        );
    }

    #[test]
    fn list_query_accepts_a_one_sided_range() {
        assert_eq!(
            parse_list_query(&query(&[("start", "2026-10-28")])).unwrap(),
            ListWindowRequest::RangeFrom {
                start: "2026-10-28".to_string(),
            }
        );
        assert_eq!(
            parse_list_query(&query(&[("end", "2026-10-28")])).unwrap(),
            ListWindowRequest::RangeTo {
                end: "2026-10-28".to_string(),
            }
        );
    }

    #[test]
    fn list_query_treats_empty_dates_as_absent() {
        assert_eq!(
            parse_list_query(&query(&[("start", ""), ("end", "2026-10-28")])).unwrap(),
            ListWindowRequest::RangeTo {
                end: "2026-10-28".to_string(),
            }
        );
        assert_eq!(
            parse_list_query(&query(&[("start", "2026-10-28"), ("end", "")])).unwrap(),
            ListWindowRequest::RangeFrom {
                start: "2026-10-28".to_string(),
            }
        );
        assert_eq!(
            parse_list_query(&query(&[("date", "")])).unwrap(),
            ListWindowRequest::Default
        );
    }

    #[test]
    fn list_query_rejects_an_inverted_range() {
        assert!(matches!(
            parse_list_query(&query(&[("start", "2026-10-29"), ("end", "2026-10-28"),])),
            Err(StoreError::InvalidDate(_))
        ));
    }

    #[test]
    fn list_query_rejects_a_malformed_range() {
        assert!(matches!(
            parse_list_query(&query(&[("start", "2026-13-01"), ("end", "2026-12-01"),])),
            Err(StoreError::InvalidDate(_))
        ));
    }

    /// An invalid listing window must fail at the HTTP boundary. The parse
    /// happens before the store call, so this test does not reach S3.
    #[tokio::test]
    async fn list_endpoint_rejects_invalid_ranges_with_400() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let app = api_router().with_state(state);

        for uri in [
            "/v1/pastes?start=2026-10-29&end=2026-10-28",
            "/v1/pastes?start=2026-13-01&end=2026-12-01",
        ] {
            let req = Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("request must build");
            let resp = app
                .clone()
                .oneshot(req)
                .await
                .expect("router call must complete");
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "{uri} must be a 400"
            );
        }
    }

    /// A one-sided range is valid now: the request passes validation and
    /// reaches the unreachable test S3 endpoint, which returns 502. A
    /// validation failure would return 400 instead.
    #[tokio::test]
    async fn list_endpoint_accepts_one_sided_ranges_past_validation() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let app = api_router().with_state(state);

        for uri in ["/v1/pastes?start=2026-10-28", "/v1/pastes?end=2026-10-28"] {
            let req = Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("request must build");
            let resp = app
                .clone()
                .oneshot(req)
                .await
                .expect("router call must complete");
            assert_eq!(
                resp.status(),
                StatusCode::BAD_GATEWAY,
                "{uri} must reach the store"
            );
        }
    }

    /// The mirror image of the rejection test: a filename must select the
    /// file cap. The request reaches the unreachable test S3 endpoint and
    /// returns 502; if the cap selection regressed to the text cap it would
    /// be rejected locally with 413 instead.
    #[tokio::test]
    async fn filename_selects_file_cap_at_the_http_boundary() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let app = api_router().with_state(state);

        let req = Request::builder()
            .method("POST")
            .uri("/upload")
            .header(CONTENT_LENGTH, (64u64 * 1024 * 1024).to_string())
            .header("x-filename", "large.bin")
            .body(Body::empty())
            .expect("request must build");

        let resp = app.oneshot(req).await.expect("router call must complete");
        assert_eq!(
            resp.status(),
            StatusCode::BAD_GATEWAY,
            "X-Filename must select the file cap and reach the S3 sink"
        );
    }

    #[tokio::test]
    async fn mixed_x_ttl_and_x_ttl_days_are_rejected_at_the_http_boundary() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let app = api_router().with_state(state);

        let req = Request::builder()
            .method("POST")
            .uri("/upload")
            .header(CONTENT_TYPE, "text/plain")
            .header(CONTENT_LENGTH, "5")
            .header("x-ttl", "1h30m")
            .header("x-ttl-days", "7")
            .body(Body::from("hello"))
            .expect("request must build");
        let resp = app.oneshot(req).await.expect("router call must complete");
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "both TTL forms must be rejected, not silently resolved"
        );
    }

    #[tokio::test]
    async fn malformed_x_ttl_is_rejected_with_json_400() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let app = api_router().with_state(state);

        let req = Request::builder()
            .method("POST")
            .uri("/upload")
            .header(CONTENT_TYPE, "text/plain")
            .header(CONTENT_LENGTH, "5")
            .header("x-ttl", "1x")
            .body(Body::from("hello"))
            .expect("request must build");
        let resp = app.oneshot(req).await.expect("router call must complete");
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 4096)
            .await
            .expect("error body must be readable");
        let body = String::from_utf8_lossy(&body);
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "a malformed X-TTL must be a bad argument, not a default: {body}"
        );
        assert!(
            body.contains("invalid TTL"),
            "the 400 body must name the TTL error, got: {body}"
        );
    }

    #[tokio::test]
    async fn malformed_x_ttl_days_is_rejected_with_json_400() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let app = api_router().with_state(state);

        let req = Request::builder()
            .method("POST")
            .uri("/upload")
            .header(CONTENT_TYPE, "text/plain")
            .header(CONTENT_LENGTH, "5")
            .header("x-ttl-days", "soon")
            .body(Body::from("hello"))
            .expect("request must build");
        let resp = app.oneshot(req).await.expect("router call must complete");
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn mixed_duration_query_and_day_header_is_rejected() {
        let mut headers = HeaderMap::new();
        headers.insert("x-ttl-days", HeaderValue::from_static("7"));
        let query = HashMap::from([("ttl".to_string(), "90m".to_string())]);
        let error = parse_ttl(&headers, &query)
            .and_then(TtlSelection::resolve)
            .expect_err("a duration query plus a day header must fail");
        assert!(error.to_string().contains("one TTL form"), "got: {error}");
    }

    #[test]
    fn ttl_query_days_still_selects_whole_days() {
        let query = HashMap::from([("ttl_days".to_string(), "3".to_string())]);
        let ttl = parse_ttl(&HeaderMap::new(), &query)
            .expect("a valid day TTL must parse")
            .resolve()
            .expect("the day TTL must be valid")
            .expect("the day TTL must be present");
        assert_eq!(ttl.num_seconds(), 3 * 86_400);
    }

    #[test]
    fn multipart_ttl_field_sets_subday_duration() {
        let mut selection = TtlSelection::default();
        selection
            .set("ttl", "1h30m")
            .expect("a valid ttl field must parse");
        let ttl = selection
            .resolve()
            .expect("one TTL form must resolve")
            .expect("a ttl must be present");
        assert_eq!(ttl.num_seconds(), 5_400);
    }

    #[test]
    fn multipart_ttl_days_field_still_sets_whole_days() {
        let mut selection = TtlSelection::default();
        selection
            .set("ttl_days", "3")
            .expect("a valid ttl_days field must parse");
        let ttl = selection
            .resolve()
            .expect("one TTL form must resolve")
            .expect("a ttl must be present");
        assert_eq!(ttl.num_seconds(), 3 * 86_400);
    }

    #[test]
    fn multipart_duration_and_day_fields_are_rejected_in_either_order() {
        for fields in [
            [("ttl", "1h"), ("ttl_days", "7")],
            [("ttl_days", "7"), ("ttl", "1h")],
        ] {
            let mut selection = TtlSelection::default();
            for (name, value) in fields {
                selection
                    .set(name, value)
                    .expect("each field value must parse");
            }
            assert!(
                selection.resolve().is_err(),
                "both TTL forms must be rejected"
            );
        }
    }

    #[test]
    fn repeated_ttl_field_keeps_the_last_value() {
        let mut selection = TtlSelection::default();
        selection
            .set("ttl", "1h")
            .expect("the first value must parse");
        selection
            .set("ttl", "90m")
            .expect("the second value must parse");
        let ttl = selection
            .resolve()
            .expect("one TTL form must resolve")
            .expect("a ttl must be present");
        assert_eq!(ttl.num_seconds(), 5_400);
    }

    #[test]
    fn multipart_malformed_or_zero_ttl_field_is_an_error() {
        assert!(TtlSelection::default().set("ttl", "1x").is_err());
        assert!(TtlSelection::default().set("ttl", "0").is_err());
        assert!(TtlSelection::default().set("ttl_days", "soon").is_err());
        assert!(TtlSelection::default().set("ttl_days", "0").is_err());
    }

    #[test]
    fn paste_id_is_read_from_api_and_view_paths() {
        assert_eq!(
            paste_id_from_path("/v1/pastes/2026-10-28/AbC123"),
            Some("AbC123")
        );
        assert_eq!(paste_id_from_path("/v1/pastes/AbC123/meta"), Some("AbC123"));
        assert_eq!(paste_id_from_path("/raw/AbC123"), Some("AbC123"));
        assert_eq!(
            paste_id_from_path("/view/2026-10-28/abacus-abdomen-zoology"),
            Some("abacus-abdomen-zoology")
        );
        assert_eq!(
            paste_id_from_path("/view/abacus-abdomen-zoology"),
            Some("abacus-abdomen-zoology")
        );
        assert_eq!(paste_id_from_path("/v1/pastes"), None);
        assert_eq!(paste_id_from_path("/v1/pastes/"), None);
    }

    #[test]
    fn redacted_paste_id_is_a_stable_short_hash_without_the_raw_id() {
        let first = redact_paste_id("AbC123dEf456GhI789jKlM");
        let second = redact_paste_id("AbC123dEf456GhI789jKlM");
        assert_eq!(first, second, "the hash must stay stable for one ID");
        assert!(first.starts_with("sha256:"), "hash: {first}");
        assert_eq!(first.len(), "sha256:".len() + 8, "hash: {first}");
        assert!(
            first["sha256:".len()..]
                .chars()
                .all(|c| c.is_ascii_hexdigit()),
            "hash: {first}"
        );
        assert!(
            !first.contains("AbC123dEf456GhI789jKlM"),
            "the hash must not carry the raw ID: {first}"
        );
    }

    #[test]
    fn redacted_paste_id_differs_between_ids() {
        assert_ne!(
            redact_paste_id("AbC123dEf456GhI789jKlM"),
            redact_paste_id("ZzY987xWv654UtS321rQpO")
        );
    }

    #[test]
    fn log_paste_id_returns_the_raw_id_only_when_the_opt_in_is_on() {
        assert_eq!(
            log_paste_id("AbC123dEf456GhI789jKlM", true),
            "AbC123dEf456GhI789jKlM"
        );
        assert_eq!(
            log_paste_id("AbC123dEf456GhI789jKlM", false),
            redact_paste_id("AbC123dEf456GhI789jKlM")
        );
        assert_eq!(log_paste_id_from_path("/v1/pastes", false), "");
        assert!(
            log_paste_id_from_path("/v1/pastes/AbC123dEf456GhI789jKlM", false)
                .starts_with("sha256:"),
            "a paste path must hash by default"
        );
    }

    #[test]
    fn service_description_covers_every_api_route() {
        let source = include_str!("http.rs");
        let start = source
            .find("pub fn api_router()")
            .expect("api_router must exist");
        let tail = &source[start..];
        let end = tail.find("\n}\n").expect("api_router must close");
        let body = &tail[..end];

        let mut actual = HashSet::new();
        let mut rest = body;
        while let Some(index) = rest.find(".route(") {
            let after = &rest[index..];
            let next = after[1..]
                .find(".route(")
                .map(|offset| offset + 1)
                .unwrap_or(after.len());
            let segment = &after[..next];
            let Some(first_quote) = segment.find('"') else {
                break;
            };
            let after_first = &segment[first_quote + 1..];
            let Some(second_quote) = after_first.find('"') else {
                break;
            };
            let path = &after_first[..second_quote];
            for (token, method) in [
                ("get(", "GET"),
                ("post(", "POST"),
                ("head(", "HEAD"),
                ("delete(", "DELETE"),
                ("patch(", "PATCH"),
            ] {
                if segment.contains(token) {
                    actual.insert(format!("{method} {path}"));
                }
            }
            rest = &after[next..];
        }

        let expected: HashSet<String> = API_ROUTE_DOCS
            .iter()
            .map(|route| format!("{} {}", route.method, route.path))
            .collect();
        assert_eq!(
            actual, expected,
            "update API_ROUTE_DOCS when api_router changes"
        );
    }

    // --- Streamable HTTP MCP endpoint -------------------------------------

    const MCP_PROTOCOL_VERSION: &str = "2025-03-26";

    fn initialize_body() -> Value {
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "dayfly-test", "version": "0.1.0"}
            }
        })
    }

    fn tools_list_body() -> Value {
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    }

    fn initialized_body() -> Value {
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"})
    }

    fn mcp_initialize_request(auth: Option<HeaderValue>) -> Request<Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/mcp")
            .header(HOST, "localhost")
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json, text/event-stream");
        if let Some(value) = auth {
            builder = builder.header(AUTHORIZATION, value);
        }
        builder
            .body(Body::from(
                serde_json::to_vec(&initialize_body()).expect("initialize body must serialize"),
            ))
            .expect("request must build")
    }

    async fn mcp_oneshot(
        state: AppState,
        auth: Option<HeaderValue>,
    ) -> (StatusCode, HeaderMap, Bytes) {
        let app = app_router(state);
        let resp = app
            .oneshot(mcp_initialize_request(auth))
            .await
            .expect("router call must complete");
        let status = resp.status();
        let headers = resp.headers().clone();
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("response body must be readable");
        (status, headers, body)
    }

    /// The MCP endpoint must reject a request with no credential when the
    /// token is set. The 401 body is the same JSON error as the REST routes.
    #[tokio::test]
    async fn mcp_endpoint_rejects_missing_bearer_token() {
        let state = test_state_with_token(TEST_TOKEN).await;
        let (status, _, body) = mcp_oneshot(state, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let value: serde_json::Value =
            serde_json::from_slice(&body).expect("the error body must be JSON");
        assert_eq!(value["error"], "unauthorized");
        assert_eq!(value["code"], "unauthorized");
    }

    #[tokio::test]
    async fn mcp_endpoint_rejects_wrong_bearer_token() {
        let state = test_state_with_token(TEST_TOKEN).await;
        let auth = HeaderValue::from_static("Bearer wrong-horse-battery-staple");
        let (status, _, body) = mcp_oneshot(state, Some(auth)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let value: serde_json::Value =
            serde_json::from_slice(&body).expect("the error body must be JSON");
        assert_eq!(value["error"], "unauthorized");
        assert_eq!(value["code"], "unauthorized");
    }

    /// The right credential must pass auth and reach the MCP handler, which
    /// answers the initialize request and creates a session.
    #[tokio::test]
    async fn mcp_endpoint_accepts_correct_bearer_token() {
        let state = test_state_with_token(TEST_TOKEN).await;
        let auth = HeaderValue::from_str(&format!("Bearer {TEST_TOKEN}"))
            .expect("header value must build");
        let (status, headers, body) = mcp_oneshot(state, Some(auth)).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "the correct token must pass auth, got: {}",
            String::from_utf8_lossy(&body)
        );
        assert!(
            headers.contains_key("mcp-session-id"),
            "initialize must create a session"
        );
        assert_eq!(
            headers[CACHE_CONTROL], "private, no-store",
            "MCP responses can carry a paste token, so they must not be cached"
        );
    }

    /// An unset token keeps the MCP endpoint open, as it does for REST.
    #[tokio::test]
    async fn mcp_endpoint_is_open_without_configured_token() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let (status, headers, body) = mcp_oneshot(state, None).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "an unset token must leave the endpoint open, got: {}",
            String::from_utf8_lossy(&body)
        );
        assert!(headers.contains_key("mcp-session-id"));
    }

    /// A client that speaks HTTP to a real listener. A new instance is a new
    /// connection pool, so a test can use two independent clients.
    fn mcp_http_client() -> McpClient {
        Client::builder(TokioExecutor::new()).build_http()
    }

    async fn start_mcp_server(state: AppState) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener must bind");
        let addr = listener.local_addr().expect("bound address must exist");
        let app = app_router(state);
        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("test HTTP server must run");
        });
        (addr, handle)
    }

    async fn mcp_request(
        client: &McpClient,
        addr: SocketAddr,
        method: &str,
        body: &Value,
        session_id: Option<&str>,
    ) -> McpResponse {
        let mut builder = Request::builder()
            .method(method)
            .uri(format!("http://{addr}/mcp"))
            .header(HOST, addr.to_string())
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json, text/event-stream")
            .header("mcp-protocol-version", MCP_PROTOCOL_VERSION);
        if let Some(session_id) = session_id {
            builder = builder.header("mcp-session-id", session_id);
        }
        let request = builder
            .body(Full::new(Bytes::from(body.to_string())))
            .expect("request must build");
        let response = client
            .request(request)
            .await
            .expect("HTTP request must complete");
        let status = response.status();
        let headers = response.headers().clone();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("response body must be readable")
            .to_bytes();
        McpResponse {
            status,
            headers,
            body,
        }
    }

    /// Return the first non-empty JSON-RPC payload from an SSE response.
    fn sse_json(response: &McpResponse) -> Value {
        let text = String::from_utf8_lossy(&response.body);
        let data = text
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .find(|data| !data.is_empty())
            .unwrap_or_else(|| {
                panic!(
                    "response must carry an SSE JSON-RPC payload, status {} body: {text}",
                    response.status
                )
            });
        serde_json::from_str(data).expect("SSE payload must be JSON")
    }

    async fn initialize_session(client: &McpClient, addr: SocketAddr) -> (String, Value) {
        let response = mcp_request(client, addr, "POST", &initialize_body(), None).await;
        let payload = sse_json(&response);
        assert_eq!(
            response.status,
            StatusCode::OK,
            "initialize must succeed, payload: {payload}"
        );
        let session_id = response
            .headers
            .get("mcp-session-id")
            .expect("initialize response must carry a session id")
            .to_str()
            .expect("session id must be ASCII")
            .to_string();
        assert_eq!(payload["result"]["serverInfo"]["name"], "dayfly");
        let initialized =
            mcp_request(client, addr, "POST", &initialized_body(), Some(&session_id)).await;
        assert_eq!(
            initialized.status,
            StatusCode::ACCEPTED,
            "the initialized notification must be accepted"
        );
        (session_id, payload)
    }

    async fn list_tools(client: &McpClient, addr: SocketAddr, session_id: &str) -> McpResponse {
        mcp_request(client, addr, "POST", &tools_list_body(), Some(session_id)).await
    }

    fn tool_names(payload: &Value) -> Vec<String> {
        payload["result"]["tools"]
            .as_array()
            .expect("tools/list result must carry a tools array")
            .iter()
            .map(|tool| {
                tool["name"]
                    .as_str()
                    .expect("tool must carry a name")
                    .to_string()
            })
            .collect()
    }

    /// Two independent HTTP clients must get two independent MCP sessions on
    /// one server and one store. Closing one session must not close the other.
    #[tokio::test]
    async fn two_http_clients_get_independent_mcp_sessions() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let (addr, server) = start_mcp_server(state).await;
        let client_a = mcp_http_client();
        let client_b = mcp_http_client();

        let (session_a, _) = initialize_session(&client_a, addr).await;
        let (session_b, _) = initialize_session(&client_b, addr).await;
        assert_ne!(
            session_a, session_b,
            "each initialize must create a distinct session"
        );

        let (tools_a, tools_b) = tokio::join!(
            list_tools(&client_a, addr, &session_a),
            list_tools(&client_b, addr, &session_b)
        );
        assert_eq!(tools_a.status, StatusCode::OK);
        assert_eq!(tools_b.status, StatusCode::OK);
        let expected = [
            "store_text",
            "store_file",
            "append_text",
            "fetch_text",
            "fetch_file",
            "fetch_metadata",
            "delete_paste",
            "list_recent",
        ];
        for response in [&tools_a, &tools_b] {
            let names = tool_names(&sse_json(response));
            for name in expected {
                assert!(
                    names.iter().any(|candidate| candidate == name),
                    "tools/list must expose {name}, got: {names:?}"
                );
            }
        }

        let closed = mcp_request(&client_a, addr, "DELETE", &json!({}), Some(&session_a)).await;
        assert_eq!(closed.status, StatusCode::ACCEPTED);
        let (gone, alive) = tokio::join!(
            list_tools(&client_a, addr, &session_a),
            list_tools(&client_b, addr, &session_b)
        );
        assert_eq!(
            gone.status,
            StatusCode::NOT_FOUND,
            "the closed session must be gone"
        );
        assert_eq!(
            alive.status,
            StatusCode::OK,
            "closing one session must not close the other"
        );
        server.abort();
    }

    #[tokio::test]
    async fn two_concurrent_mcp_initializations_create_independent_sessions() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let (addr, server) = start_mcp_server(state).await;
        let client_a = mcp_http_client();
        let client_b = mcp_http_client();

        let (client_a, client_b) = tokio::join!(
            initialize_session(&client_a, addr),
            initialize_session(&client_b, addr)
        );
        assert_ne!(
            client_a.0, client_b.0,
            "concurrent initializations must not share a session"
        );
        server.abort();
    }

    #[tokio::test]
    async fn append_over_the_text_cap_is_rejected_before_body_read() {
        let state = test_state(10 * 1024 * 1024, 1024 * 1024 * 1024).await;
        let app = api_router().with_state(state);

        let polled = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&polled);
        let body = Body::from_stream(futures::stream::poll_fn(move |_| {
            flag.store(true, Ordering::SeqCst);
            Poll::<Option<Result<Bytes, std::io::Error>>>::Ready(None)
        }));

        let req = Request::builder()
            .method("POST")
            .uri("/v1/pastes/2026-10-28/abc/append")
            .header(CONTENT_LENGTH, (64u64 * 1024 * 1024).to_string())
            .body(body)
            .expect("request must build");

        let resp = app.oneshot(req).await.expect("router call must complete");
        assert_eq!(
            resp.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "an append over the text cap must be 413"
        );
        assert!(
            !polled.load(Ordering::SeqCst),
            "the body must not be read after an early cap rejection"
        );
    }
}
