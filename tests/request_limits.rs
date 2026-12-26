//! Request and S3 deadlines and in-flight caps (issue #256).
//!
//! The stalled-S3 test uses the in-process fake S3 harness. The fake
//! holds one HeadObject open for 30 seconds. The store must fail the
//! call within its configured S3 operation deadline instead.

use std::time::{Duration, Instant};

use axum::body::Body;
use bytes::Bytes;
use dayfly::store::Store;
use futures::StreamExt;

mod common;

use common::{metadata_refs, stored_metadata, FakeS3};

/// A stalled S3 endpoint fails within the configured operation deadline.
///
/// The fake holds HeadObject for 30 seconds. The operation deadline is
/// 1 second, so the call must fail in well under 30 seconds and must
/// release the request task instead of holding it for the full delay.
#[tokio::test]
async fn a_stalled_s3_endpoint_fails_within_the_operation_deadline() {
    let fake = FakeS3::start().await;
    let key = "pastes/2026-11-19/abcdefghijklmnopqrstuv";
    let expires_at = (chrono::Utc::now() + chrono::Duration::days(7)).to_rfc3339();
    let metadata = stored_metadata(&expires_at, "text/plain", 5, "abc");
    fake.seed(key, b"hello", "text/plain", &metadata_refs(&metadata));
    fake.delay_head(key, Duration::from_secs(30));
    let mut config = fake.config();
    config.s3_connect_timeout_seconds = 5;
    config.s3_read_timeout_seconds = 5;
    config.s3_operation_timeout_seconds = 1;
    let store = Store::from_config(config)
        .await
        .expect("fake S3 config must build without network access");
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(25),
        store.head_metadata("2026-11-19/abcdefghijklmnopqrstuv"),
    )
    .await
    .expect("a stalled S3 call must answer within 25 seconds");
    assert!(result.is_err(), "a stalled HeadObject must fail");
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "a 1 second operation deadline must fail fast, took {:?}",
        started.elapsed()
    );
}

async fn app_with_budget(fake: &FakeS3, budget: u64) -> axum::Router {
    let mut config = fake.config();
    config.http_max_buffered_bytes = budget;
    let store = Store::from_config(config)
        .await
        .expect("the budget store must build");
    dayfly::http::app_router(dayfly::http::AppState::new(store))
}

fn assert_buffered_limit(status: axum::http::StatusCode, body: &[u8]) {
    assert_eq!(status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    let value: serde_json::Value = serde_json::from_slice(body).expect("the error must be JSON");
    assert_eq!(value["code"], "buffered_limit");
}

#[tokio::test]
async fn buffered_byte_budget_refuses_raw_text_uploads_at_the_boundary() {
    let fake = FakeS3::start().await;
    let app = app_with_budget(&fake, 5).await;

    let request = common::request(
        "POST",
        "/upload",
        &[("content-type", "text/plain".to_string())],
        b"12345".to_vec(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        axum::http::StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&body)
    );

    let request = common::request(
        "POST",
        "/upload",
        &[("content-type", "text/plain".to_string())],
        b"123456".to_vec(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_buffered_limit(status, &body);
    assert_eq!(
        fake.keys()
            .iter()
            .filter(|key| key.starts_with("pastes/"))
            .count(),
        1,
        "a refused upload must write no object"
    );

    let request = common::request(
        "POST",
        "/upload",
        &[("content-type", "text/plain".to_string())],
        b"abcde".to_vec(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        axum::http::StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn buffered_byte_budget_refuses_appends_at_the_boundary() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.http_max_buffered_bytes = 5;
    let store = Store::from_config(config)
        .await
        .expect("the budget store must build");
    let stored = store
        .store_text(b"base", None, None, None)
        .await
        .expect("the base paste must store");
    let app = dayfly::http::app_router(dayfly::http::AppState::new(store));
    let uri = format!("/v1/pastes/{}/append", stored.id);

    let request = common::request("POST", &uri, &[], b"12345".to_vec());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        axum::http::StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&body)
    );

    let request = common::request("POST", &uri, &[], b"123456".to_vec());
    let (status, _, body) = common::send(&app, request).await;
    assert_buffered_limit(status, &body);
    assert_eq!(
        fake.keys()
            .iter()
            .filter(|key| key.starts_with(&format!("{}/", stored.key)))
            .count(),
        1,
        "a refused append must write no segment"
    );
}

#[tokio::test]
async fn buffered_byte_budget_refuses_url_encoded_text_forms_before_parse() {
    let fake = FakeS3::start().await;
    let form = b"text=hello".to_vec();
    let headers = |len: usize| {
        vec![
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
            (
                "content-type",
                "application/x-www-form-urlencoded".to_string(),
            ),
            ("content-length", len.to_string()),
        ]
    };
    let app = app_with_budget(&fake, form.len() as u64 - 1).await;
    let request = common::request("POST", "/ui/text", &headers(form.len()), form.clone());
    let (status, _, body) = common::send(&app, request).await;
    assert_buffered_limit(status, &body);
    assert!(
        fake.keys().iter().all(|key| !key.starts_with("pastes/")),
        "a refused form must write no paste"
    );

    let app = app_with_budget(&fake, form.len() as u64).await;
    let request = common::request("POST", "/ui/text", &headers(form.len()), form);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        axum::http::StatusCode::SEE_OTHER,
        "{}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn buffered_byte_budget_refuses_combined_create_text_fields() {
    let fake = FakeS3::start().await;
    let boundary = "budget-create";
    let body = common::multipart_fields_only(boundary, &[("text", "123456")]);
    let headers = [
        ("host", "localhost".to_string()),
        ("origin", "http://localhost".to_string()),
        (
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        ),
        ("content-length", body.len().to_string()),
    ];

    let app = app_with_budget(&fake, 5).await;
    let request = common::request("POST", "/ui/create", &headers, body.clone());
    let (status, _, response) = common::send(&app, request).await;
    assert_buffered_limit(status, &response);
    assert!(
        fake.keys().iter().all(|key| !key.starts_with("pastes/")),
        "a refused combined-form text field must write no paste"
    );

    let app = app_with_budget(&fake, 6).await;
    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, _, response) = common::send(&app, request).await;
    assert_eq!(
        status,
        axum::http::StatusCode::SEE_OTHER,
        "{}",
        String::from_utf8_lossy(&response)
    );
}

#[tokio::test]
async fn tiny_chunked_ui_text_body_fits_a_small_budget() {
    let fake = FakeS3::start().await;
    let app = app_with_budget(&fake, 1024).await;
    let headers = [
        ("host", "localhost".to_string()),
        ("origin", "http://localhost".to_string()),
        (
            "content-type",
            "application/x-www-form-urlencoded".to_string(),
        ),
    ];
    let request = common::request("POST", "/ui/text", &headers, b"text=hello".to_vec());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        axum::http::StatusCode::SEE_OTHER,
        "{}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        fake.keys().iter().any(|key| {
            key.starts_with("pastes/")
                && fake
                    .object(key)
                    .is_some_and(|object| object.body == b"hello")
        }),
        "the tiny chunked form must store its paste"
    );
}

#[tokio::test]
async fn stalled_multipart_and_mcp_bodies_fail_with_request_timeout() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.http_body_read_timeout_seconds = 1;
    config.http_request_timeout_seconds = 0;
    let store = Store::from_config(config)
        .await
        .expect("the timeout store must build");
    let app = dayfly::http::app_router(dayfly::http::AppState::new(store));

    let boundary = "stalled";
    let prefix =
        format!("--{boundary}\r\nContent-Disposition: form-data; name=\"title\"\r\n\r\npartial");
    let body = Body::from_stream(
        futures::stream::once(async move { Ok::<Bytes, std::io::Error>(Bytes::from(prefix)) })
            .chain(futures::stream::pending()),
    );
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/ui/create")
        .header("host", "localhost")
        .header("origin", "http://localhost")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(body)
        .expect("request must build");
    let (status, _, _) = tokio::time::timeout(Duration::from_secs(4), common::send(&app, request))
        .await
        .expect("a stalled multipart field must time out quickly");
    assert_eq!(status, axum::http::StatusCode::REQUEST_TIMEOUT);

    let mcp_body = Body::from_stream(
        futures::stream::once(async { Ok::<Bytes, std::io::Error>(Bytes::from_static(b"{")) })
            .chain(futures::stream::pending()),
    );
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/mcp")
        .header("content-type", "application/json")
        .body(mcp_body)
        .expect("request must build");
    let (status, _, body) =
        tokio::time::timeout(Duration::from_secs(4), common::send(&app, request))
            .await
            .expect("a stalled MCP body must time out quickly");
    assert_eq!(status, axum::http::StatusCode::REQUEST_TIMEOUT);
    assert_eq!(common::json_body(&body)["code"], "request_timeout");
}

#[tokio::test]
async fn buffered_byte_budget_refuses_a_search_that_does_not_fit() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.search_max_bytes = 100;
    config.search_prefix_max_bytes = 100;
    let store = Store::from_config(config)
        .await
        .expect("the search store must build");
    let stored = store
        .store_text(b"hello world", None, None, None)
        .await
        .expect("the search paste must store");
    let app = |budget: u64| {
        let mut config = fake.config();
        config.search_max_bytes = 100;
        config.search_prefix_max_bytes = 100;
        config.http_max_buffered_bytes = budget;
        async move {
            let store = Store::from_config(config).await.expect("the budget store");
            dayfly::http::app_router(dayfly::http::AppState::new(store))
        }
    };
    let uri = format!("/v1/pastes/{}/search?q=hello", stored.id);

    let refused = app(199).await;
    let request = common::request("GET", &uri, &[], Vec::new());
    let (status, _, body) = common::send(&refused, request).await;
    assert_buffered_limit(status, &body);

    let allowed = app(200).await;
    let request = common::request("GET", &uri, &[], Vec::new());
    let (status, _, body) = common::send(&allowed, request).await;
    assert_eq!(
        status,
        axum::http::StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn mcp_body_budget_applies_when_timeout_is_disabled_and_cap_is_enforced() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.http_body_read_timeout_seconds = 0;
    config.http_max_buffered_bytes = 5;
    let store = Store::from_config(config)
        .await
        .expect("the budget store must build");
    let app = dayfly::http::app_router(dayfly::http::AppState::new(store));
    let request = common::request(
        "POST",
        "/mcp",
        &[("content-type", "application/json".to_string())],
        b"{\"jsonrpc\":\"2.0\"}".to_vec(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_buffered_limit(status, &body);

    let mut config = fake.config();
    config.max_text_bytes = 1;
    let store = Store::from_config(config)
        .await
        .expect("the cap store must build");
    let app = dayfly::http::app_router(dayfly::http::AppState::new(store));
    let cap = 1u64 + 1024 * 1024;
    let request = common::request(
        "POST",
        "/mcp",
        &[
            ("content-type", "application/json".to_string()),
            ("content-length", (cap + 1).to_string()),
        ],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, axum::http::StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(common::json_body(&body)["code"], "too_large");
}
