//! HTTP route integration tests, in process through the axum router.

mod common;

use std::io::Write;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{header, HeaderMap, StatusCode};
use axum::Router;
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use common::{FailOp, FakeS3};
use dayfly::http::{api_router, app_router, AppState, MULTIPART_METADATA_MAX_BYTES};
use dayfly::store::{normalize_words, Store, Ttl};
use serde_json::{json, Value};
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl Write for CapturedLog {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for CapturedLog {
    type Writer = CapturedLog;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

fn id_from_plain_url(body: &[u8]) -> String {
    String::from_utf8_lossy(body)
        .trim()
        .rsplit("/v1/pastes/")
        .next()
        .expect("plain response must contain a paste URL")
        .to_string()
}

fn expires_in_seconds(expires_at: &str) -> i64 {
    let expires = DateTime::parse_from_rfc3339(expires_at)
        .expect("expires_at must be RFC 3339")
        .with_timezone(&Utc);
    (expires - Utc::now()).num_seconds()
}

fn assert_expires_about(expires_at: &str, days: i64) {
    let seconds = expires_in_seconds(expires_at);
    let target = days * 86_400;
    assert!(
        (seconds - target).abs() < 120,
        "expiry should be about {days} days away, got {seconds} seconds"
    );
}

fn content_length(body_len: usize) -> (&'static str, String) {
    ("content-length", body_len.to_string())
}

fn multipart_headers(boundary: &str) -> Vec<(&'static str, String)> {
    vec![(
        "content-type",
        format!("multipart/form-data; boundary={boundary}"),
    )]
}

#[tokio::test]
async fn client_body_stream_errors_are_stable_client_errors() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);

    let failing_body = || {
        Body::from_stream(futures::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"partial")),
            Err(std::io::Error::other("secret transport detail")),
        ]))
    };
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/upload")
        .header("content-type", "text/plain")
        .body(failing_body())
        .expect("request must build");
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let value = common::json_body(&body);
    assert_eq!(value["code"], "invalid_request");
    assert!(
        !String::from_utf8_lossy(&body).contains("secret transport detail"),
        "transport error detail must not be echoed: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        fake.puts().is_empty(),
        "a failed body stream must write no paste"
    );

    let stored = fake
        .store()
        .await
        .store_text(b"base", None, None, None)
        .await
        .expect("base paste must store");
    let request = axum::http::Request::builder()
        .method("POST")
        .uri(format!("/v1/pastes/{}/append", stored.id))
        .body(failing_body())
        .expect("request must build");
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let value = common::json_body(&body);
    assert_eq!(value["code"], "invalid_request");
    assert_eq!(
        fake.keys()
            .iter()
            .filter(|key| key.starts_with(&format!("{}/", stored.key)))
            .count(),
        0,
        "a failed append body stream must write no segment"
    );
}

#[tokio::test]
async fn raw_text_upload_returns_plain_url_or_json() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.trusted_proxies = vec!["10.0.0.0/8".parse().expect("proxy CIDR must parse")];
    let app = common::app(store);

    let body = b"hello".to_vec();
    let mut request = common::request(
        "POST",
        "/upload",
        &[
            ("host", "dayfly.test".to_string()),
            ("x-forwarded-proto", "https".to_string()),
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([10, 0, 0, 5], 40000))));
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .starts_with("text/plain"));
    let text = String::from_utf8(body).expect("plain response must be UTF-8");
    let id = id_from_plain_url(text.as_bytes());
    assert!(
        text.starts_with(&format!("https://dayfly.test/v1/pastes/{id}")),
        "plain response must be the full URL: {text}"
    );
    assert!(fake.object(&format!("pastes/{id}")).is_some());

    let body = b"json body".to_vec();
    let mut request = common::request(
        "POST",
        "/v1/pastes?format=json",
        &[
            ("host", "dayfly.test".to_string()),
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([10, 0, 0, 5], 40000))));
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(json["size"], 9);
    assert_eq!(json["filename"], Value::Null);
    assert_eq!(json["detection_source"], "client");
    assert_eq!(
        json["url"],
        format!(
            "http://dayfly.test/v1/pastes/{}",
            json["id"].as_str().unwrap()
        )
    );
}

#[tokio::test]
async fn a_spoofed_host_and_proto_do_not_change_the_returned_paste_url() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);

    let body = b"spoof me".to_vec();
    let request = common::request(
        "POST",
        "/upload",
        &[
            ("host", "evil.test".to_string()),
            ("x-forwarded-proto", "https".to_string()),
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let text = String::from_utf8(body).expect("plain response must be UTF-8");
    assert!(
        text.starts_with("/v1/pastes/"),
        "an untrusted peer must get a relative URL, got: {text}"
    );
    assert!(
        !text.contains("evil.test"),
        "the spoofed host must not reach the response: {text}"
    );
}

#[tokio::test]
async fn a_configured_public_base_wins_over_spoofed_headers() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.public_base_url = Some("https://dayfly.example".to_string());
    let app = common::app(store);

    let body = b"configured base".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("host", "evil.test".to_string()),
            ("x-forwarded-proto", "http".to_string()),
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(
        json["url"],
        format!(
            "https://dayfly.example/v1/pastes/{}",
            json["id"].as_str().unwrap()
        ),
        "the configured base must win over the spoofed host and scheme"
    );

    let body = b"appended".to_vec();
    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append", json["id"].as_str().unwrap()),
        &[
            ("host", "evil.test".to_string()),
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    assert_eq!(
        json["url"],
        format!(
            "https://dayfly.example/v1/pastes/{}",
            json["id"].as_str().unwrap()
        ),
        "the append response must use the same configured base"
    );
}

#[tokio::test]
async fn a_trusted_proxy_forwarded_proto_sets_the_returned_scheme() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.trusted_proxies = vec!["10.0.0.0/8".parse().expect("proxy CIDR must parse")];
    let app = common::app(store);

    let body = b"trusted proxy".to_vec();
    let mut request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("host", "dayfly.test".to_string()),
            ("x-forwarded-proto", "https".to_string()),
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([10, 0, 0, 5], 40000))));
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(
        json["url"],
        format!(
            "https://dayfly.test/v1/pastes/{}",
            json["id"].as_str().unwrap()
        ),
        "a trusted proxy may supply the scheme"
    );
}

#[tokio::test]
async fn plain_upload_response_exposes_the_id_and_the_alias_in_headers() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.public_base_url = Some("http://dayfly.test".to_string());
    let app = common::app(store);

    let body = b"header paste".to_vec();
    let request = common::request(
        "POST",
        "/upload",
        &[
            ("host", "dayfly.test".to_string()),
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);

    let text = String::from_utf8(body).expect("plain response must be UTF-8");
    let id = headers
        .get("x-paste-id")
        .and_then(|value| value.to_str().ok())
        .expect("the plain response must carry the paste ID header")
        .to_string();
    let words = headers
        .get("x-words")
        .and_then(|value| value.to_str().ok())
        .expect("the plain response must carry the alias header")
        .to_string();

    assert_eq!(
        text,
        format!("http://dayfly.test/v1/pastes/{id}\n"),
        "the body must stay one URL and one newline"
    );
    let stored = fake
        .object(&format!("pastes/{id}"))
        .expect("the ID header must name the stored object");
    assert_eq!(
        stored.metadata.get("words"),
        Some(&words),
        "the alias header must hold the stored alias"
    );

    let request = common::request("GET", &format!("/v1/pastes/{words}"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK, "the alias header must resolve");
    assert_eq!(body, b"header paste");
}

#[tokio::test]
async fn json_upload_response_keeps_its_fields_and_has_no_plain_headers() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.public_base_url = Some("http://dayfly.test".to_string());
    let app = common::app(store);

    let body = b"json fields".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("host", "dayfly.test".to_string()),
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(
        !headers.contains_key("x-paste-id"),
        "the JSON response must not carry the plain paste ID header"
    );
    assert!(
        !headers.contains_key("x-words"),
        "the JSON response must not carry the plain alias header"
    );

    let json = common::json_body(&body);
    let mut keys: Vec<&str> = json
        .as_object()
        .expect("the JSON response must be an object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "content_type",
            "detection_conflict",
            "detection_source",
            "expires_at",
            "filename",
            "id",
            "sha256",
            "size",
            "tags",
            "title",
            "url",
            "words",
        ],
        "the JSON response fields must stay unchanged"
    );
    assert_eq!(
        json["url"],
        format!(
            "http://dayfly.test/v1/pastes/{}",
            json["id"].as_str().unwrap()
        )
    );
}

#[tokio::test]
async fn ttl_days_zero_is_rejected() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);

    let body = b"header zero".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[("x-ttl-days", "0".to_string()), content_length(body.len())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "X-TTL-Days: 0 must be rejected, got body: {}",
        String::from_utf8_lossy(&body)
    );

    let body = b"query zero".to_vec();
    let request = common::request(
        "POST",
        "/upload?ttl_days=0&format=json",
        &[content_length(body.len())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "ttl_days=0 must be rejected, got body: {}",
        String::from_utf8_lossy(&body)
    );

    let boundary = "dayfly-boundary";
    let body = common::multipart_body(
        boundary,
        None,
        Some("text/plain"),
        b"form zero",
        &[("ttl_days", "0")],
    );
    let mut headers = multipart_headers(boundary);
    headers.push(content_length(body.len()));
    headers.push(("host", "dayfly.test".to_string()));
    let request = common::request("POST", "/upload?format=json", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a multipart ttl_days=0 must be rejected, got body: {}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn mixed_ttl_forms_are_rejected() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);

    let mixed_headers = [("x-ttl", "1h".to_string()), ("x-ttl-days", "7".to_string())];
    let body = b"both headers".to_vec();
    let mut headers = vec![content_length(body.len())];
    headers.extend(mixed_headers.iter().cloned());
    let request = common::request("POST", "/upload?format=json", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "X-TTL plus X-TTL-Days must be rejected, got body: {}",
        String::from_utf8_lossy(&body)
    );

    let body = b"both query fields".to_vec();
    let request = common::request(
        "POST",
        "/upload?ttl=1h&ttl_days=7&format=json",
        &[content_length(body.len())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "ttl plus ttl_days must be rejected, got body: {}",
        String::from_utf8_lossy(&body)
    );

    let body = b"mixed header and query".to_vec();
    let request = common::request(
        "POST",
        "/upload?ttl_days=7&format=json",
        &[("x-ttl", "1h".to_string()), content_length(body.len())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a duration header plus a day query must be rejected, got body: {}",
        String::from_utf8_lossy(&body)
    );

    let boundary = "dayfly-boundary";
    for fields in [
        [("ttl", "1h"), ("ttl_days", "7")],
        [("ttl_days", "7"), ("ttl", "1h")],
    ] {
        let body =
            common::multipart_body(boundary, None, Some("text/plain"), b"mixed form", &fields);
        let mut headers = multipart_headers(boundary);
        headers.push(content_length(body.len()));
        headers.push(("host", "dayfly.test".to_string()));
        let request = common::request("POST", "/upload?format=json", &headers, body);
        let (status, _, body) = common::send(&app, request).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "multipart ttl plus ttl_days must be rejected in either order, got body: {}",
            String::from_utf8_lossy(&body)
        );
    }
}

#[tokio::test]
async fn raw_upload_reads_filename_and_ttl_from_headers_and_query() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);

    let body = b"header wins".to_vec();
    let request = common::request(
        "POST",
        "/upload?filename=query.txt&ttl_days=3&format=json",
        &[
            ("x-filename", "header.txt".to_string()),
            ("x-ttl-days", "1".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(json["filename"], "header.txt");
    assert_expires_about(json["expires_at"].as_str().unwrap(), 1);

    let body = b"query wins".to_vec();
    let request = common::request(
        "POST",
        "/upload?filename=query.txt&ttl_days=3&format=json",
        &[content_length(body.len())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(json["filename"], "query.txt");
    assert_expires_about(json["expires_at"].as_str().unwrap(), 3);
}

#[tokio::test]
async fn raw_text_cap_rejects_without_url_and_filename_switches_to_file_cap() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_caps(5, 100).await;
    let app = common::app(store);

    let body = b"123456".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[content_length(body.len())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("send X-Filename"), "got: {text}");
    assert!(!text.contains("/v1/pastes"), "no URL on failure: {text}");
    assert!(fake.keys().is_empty());

    let body = b"123456".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("x-filename", "big.txt".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(common::json_body(&body)["size"], 6);
}

#[tokio::test]
async fn multipart_upload_rejects_an_oversized_content_length_before_reading() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "api-cap-preflight";
    let body = common::multipart_fields_only(boundary, &[("ttl_days", "1")]);
    let mut headers = multipart_headers(boundary);
    headers.push(content_length(2usize * 1024 * 1024 * 1024));
    let request = common::request("POST", "/upload?format=json", &headers, body);
    let (status, _, response_body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let json = common::json_body(&response_body);
    assert!(
        json["error"]
            .as_str()
            .is_some_and(|message| message.contains("payload too large")),
        "got: {json}"
    );
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn multipart_upload_reads_form_fields_and_enforces_caps() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_caps(5, 100).await;
    let app = common::app(store);
    let boundary = "dayfly-boundary";

    let body = common::multipart_body(
        boundary,
        None,
        Some("text/plain"),
        b"123456",
        &[("filename", "form.txt"), ("ttl_days", "2")],
    );
    let mut headers = multipart_headers(boundary);
    headers.push(content_length(body.len()));
    headers.push(("host", "dayfly.test".to_string()));
    let request = common::request("POST", "/upload?format=json", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(json["filename"], "form.txt");
    assert_expires_about(json["expires_at"].as_str().unwrap(), 2);

    let body = common::multipart_body(boundary, Some("own.bin"), None, b"bytes", &[]);
    let mut headers = multipart_headers(boundary);
    headers.push(content_length(body.len()));
    let request = common::request("POST", "/v1/pastes?format=json", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(common::json_body(&body)["filename"], "own.bin");

    let body = common::multipart_body(boundary, None, Some("text/plain"), b"123456", &[]);
    let mut headers = multipart_headers(boundary);
    headers.push(content_length(body.len()));
    let request = common::request("POST", "/upload?format=json", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "a multipart file without a filename uses the text cap"
    );
    assert!(!String::from_utf8_lossy(&body).contains("/v1/pastes"));

    let body = common::multipart_fields_only(boundary, &[("filename", "empty.txt")]);
    let mut headers = multipart_headers(boundary);
    headers.push(content_length(body.len()));
    let request = common::request("POST", "/upload", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&body).contains("requires a 'file' field"));
}

#[tokio::test]
async fn multipart_metadata_fields_are_bounded() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "metadata-boundary";
    let oversized = "a".repeat(MULTIPART_METADATA_MAX_BYTES + 1);

    for field_name in ["filename", "ttl", "ttl_days"] {
        let body = common::multipart_body(
            boundary,
            Some("small.txt"),
            Some("text/plain"),
            b"body",
            &[(field_name, oversized.as_str())],
        );
        let mut headers = multipart_headers(boundary);
        headers.push(content_length(body.len()));
        headers.push(("host", "dayfly.test".to_string()));
        let request = common::request("POST", "/upload?format=json", &headers, body);
        let (status, _, body) = common::send(&app, request).await;
        assert_eq!(
            status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "an oversized {field_name} field must be a 413, got: {}",
            String::from_utf8_lossy(&body)
        );
        assert!(
            fake.keys().is_empty(),
            "an oversized {field_name} field must store nothing: {:?}",
            fake.keys()
        );
    }
}

#[tokio::test]
async fn malformed_multipart_body_returns_400_without_url() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);

    let request = common::request(
        "POST",
        "/upload?format=json",
        &[("content-type", "multipart/form-data".to_string())],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("invalid multipart body"), "got: {text}");
    assert!(!text.contains("/v1/pastes"), "no URL on failure: {text}");
    assert!(fake.requests().is_empty());

    let request = common::request(
        "POST",
        "/ui/upload",
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
            ("content-type", "multipart/form-data".to_string()),
        ],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!String::from_utf8_lossy(&body).contains("/v1/pastes"));
    assert!(fake.requests().is_empty());

    let broken = b"--xyz\r\nBroken header\r\n\r\nx\r\n--xyz--\r\n".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            (
                "content-type",
                "multipart/form-data; boundary=xyz".to_string(),
            ),
            ("content-length", broken.len().to_string()),
        ],
        broken.clone(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("invalid multipart body"), "got: {text}");
    assert!(!text.contains("/v1/pastes"));
    assert!(fake.requests().is_empty());

    let request = common::request(
        "POST",
        "/ui/upload",
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
            (
                "content-type",
                "multipart/form-data; boundary=xyz".to_string(),
            ),
            ("content-length", broken.len().to_string()),
        ],
        broken,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&body).contains("invalid multipart body"));
    assert!(fake.requests().is_empty());
}

#[tokio::test]
async fn bearer_auth_is_required_and_accepted_on_api_and_ui() {
    let fake = FakeS3::start().await;
    let config = common::config_with_token(fake.config(), "secret-token");
    let store = Store::from_config(config)
        .await
        .expect("authorized store must build");
    let app = common::app(store);

    let request = common::request("GET", "/v1/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(common::json_body(&body)["error"], "unauthorized");

    let request = common::request(
        "GET",
        "/v1/pastes",
        &[("authorization", "Bearer wrong-token".to_string())],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let request = common::request(
        "GET",
        "/v1/pastes",
        &[("authorization", "Bearer secret-token".to_string())],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);

    let body = b"auth body".to_vec();
    let requests_before = fake.requests().len();
    let request = common::request(
        "POST",
        "/upload",
        &[content_length(body.len())],
        body.clone(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        fake.requests().len(),
        requests_before,
        "an unauthorized upload must not reach S3"
    );

    let request = common::request(
        "POST",
        "/upload",
        &[
            ("authorization", "Bearer secret-token".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);

    let request = common::request("GET", "/", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        common::json_body(&body)["error"],
        "unauthorized",
        "the UI must use the shared JSON auth error"
    );

    let request = common::request(
        "GET",
        "/",
        &[("authorization", "Bearer secret-token".to_string())],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn write_auth_allows_anonymous_reads() {
    let fake = FakeS3::start().await;
    let config = common::config_with_write_token(fake.config(), "secret-token");
    let store = Store::from_config(config)
        .await
        .expect("the write-only store must build");
    let stored = store
        .store_text(b"public read text", None, None, Some(Ttl::days(1)))
        .await
        .expect("the read target must store");
    let app = common::full_app(store);

    let reads = [
        ("GET", format!("/v1/pastes/{}", stored.id)),
        ("HEAD", format!("/v1/pastes/{}", stored.id)),
        ("GET", format!("/v1/pastes/{}/meta", stored.id)),
        ("GET", format!("/v1/pastes/{}/search?q=public", stored.id)),
        ("GET", format!("/raw/{}", stored.id)),
        ("GET", format!("/view/{}", stored.id)),
        ("GET", "/".to_string()),
        ("GET", "/pastes".to_string()),
        ("GET", "/v1/pastes".to_string()),
    ];
    for (method, uri) in reads {
        let request = common::request(method, &uri, &[], Vec::new());
        let (status, _, body) = common::send(&app, request).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{method} {uri} must stay anonymous: {}",
            String::from_utf8_lossy(&body)
        );
    }
}

#[tokio::test]
async fn write_auth_gates_writes_with_the_bearer_token() {
    let fake = FakeS3::start().await;
    let config = common::config_with_write_token(fake.config(), "secret-token");
    let store = Store::from_config(config)
        .await
        .expect("the write-only store must build");
    let stored = store
        .store_text(b"public read text", None, None, Some(Ttl::days(1)))
        .await
        .expect("the write target must store");
    let stored_key = stored.key.clone();
    let app = common::full_app(store);
    let requests_before = fake.requests().len();

    let body = b"blocked".to_vec();
    let request = common::request(
        "POST",
        "/upload",
        &[content_length(body.len())],
        body.clone(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        fake.requests().len(),
        requests_before,
        "an anonymous upload must not reach S3"
    );

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append", stored.id),
        &[("content-length", "1".to_string())],
        b"x".to_vec(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let request = common::request(
        "PATCH",
        &format!("/v1/pastes/{}", stored.id),
        &[("x-ttl", "1h".to_string())],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(
        fake.object(&stored_key).is_some(),
        "an anonymous delete must keep the paste"
    );

    let form = b"text=blocked".to_vec();
    let request = common::request(
        "POST",
        "/ui/text",
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
            (
                "content-type",
                "application/x-www-form-urlencoded".to_string(),
            ),
            ("content-length", form.len().to_string()),
        ],
        form,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let form = format!("id={}", stored.id).into_bytes();
    let request = common::request(
        "POST",
        "/ui/delete",
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
            (
                "content-type",
                "application/x-www-form-urlencoded".to_string(),
            ),
            ("content-length", form.len().to_string()),
        ],
        form,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(
        fake.object(&stored_key).is_some(),
        "an anonymous human delete must keep the paste"
    );

    let boundary = "write-auth-create";
    let body = common::multipart_fields_only(boundary, &[("text", "blocked")]);
    let request = common::request(
        "POST",
        "/ui/create",
        &multipart_headers(boundary)
            .into_iter()
            .chain([("content-length", body.len().to_string())])
            .collect::<Vec<_>>(),
        body,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let boundary = "write-auth-upload";
    let body = common::multipart_body(
        boundary,
        Some("blocked.txt"),
        Some("text/plain"),
        b"blocked",
        &[],
    );
    let request = common::request(
        "POST",
        "/ui/upload",
        &multipart_headers(boundary)
            .into_iter()
            .chain([("content-length", body.len().to_string())])
            .collect::<Vec<_>>(),
        body,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _, _) = mcp_post_with_auth(&app, &initialize_body(), None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let request = common::request(
        "POST",
        "/upload",
        &[
            ("authorization", "Bearer secret-token".to_string()),
            content_length("allowed".len()),
        ],
        b"allowed".to_vec(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append", stored.id),
        &[
            ("authorization", "Bearer secret-token".to_string()),
            ("content-length", "1".to_string()),
        ],
        b"y".to_vec(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);

    let request = common::request(
        "PATCH",
        &format!("/v1/pastes/{}", stored.id),
        &[
            ("authorization", "Bearer secret-token".to_string()),
            ("x-ttl", "1h".to_string()),
        ],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);

    let form = b"text=allowed".to_vec();
    let request = common::request(
        "POST",
        "/ui/text",
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
            ("authorization", "Bearer secret-token".to_string()),
            (
                "content-type",
                "application/x-www-form-urlencoded".to_string(),
            ),
            ("content-length", form.len().to_string()),
        ],
        form,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);

    let form = format!("id={}", stored.id).into_bytes();
    let request = common::request(
        "POST",
        "/ui/delete",
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
            ("authorization", "Bearer secret-token".to_string()),
            (
                "content-type",
                "application/x-www-form-urlencoded".to_string(),
            ),
            ("content-length", form.len().to_string()),
        ],
        form,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    assert!(
        fake.object(&stored_key).is_none(),
        "the bearer token must allow the human delete"
    );

    initialize_mcp_session_with_auth(&app, Some("Bearer secret-token")).await;
}

#[tokio::test]
async fn write_auth_keeps_the_list_gate_independent() {
    let fake = FakeS3::start().await;
    let mut config = common::config_with_write_token(fake.config(), "secret-token");
    config.list_requires_token = true;
    let store = Store::from_config(config)
        .await
        .expect("the write-only list store must build");
    let stored = store
        .store_text(b"public read text", None, None, Some(Ttl::days(1)))
        .await
        .expect("the read target must store");
    let app = common::full_app(store);

    for uri in ["/v1/pastes", "/pastes"] {
        let request = common::request("GET", uri, &[], Vec::new());
        let (status, _, _) = common::send(&app, request).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "the list gate must still require the token on {uri}"
        );
    }

    let request = common::request("GET", &format!("/v1/pastes/{}", stored.id), &[], Vec::new());
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the list gate must not gate a single download"
    );

    for uri in ["/v1/pastes", "/pastes"] {
        let request = common::request(
            "GET",
            uri,
            &[("authorization", "Bearer secret-token".to_string())],
            Vec::new(),
        );
        let (status, _, _) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::OK, "the token must open {uri}");
    }
}

#[tokio::test]
async fn write_auth_reports_write_bearer_and_gated_routes() {
    let fake = FakeS3::start().await;
    let config = common::config_with_write_token(fake.config(), "secret-token");
    let store = Store::from_config(config)
        .await
        .expect("the write-only store must build");
    let app = common::app(store);

    let request = common::request("GET", "/.well-known/dayfly.json", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let info = common::json_body(&body);
    assert_eq!(info["auth"], "write-bearer");
    assert_eq!(info["write_requires_token"], true);
    let routes: Vec<&str> = info["write_routes"]
        .as_array()
        .expect("write_routes must be an array")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for expected in [
        "POST /upload",
        "POST /v1/pastes",
        "POST /v1/pastes/{random}/append",
        "DELETE /v1/pastes/{random}",
        "PATCH /v1/pastes/{random}",
        "POST /ui/create",
        "POST /ui/text",
        "POST /ui/upload",
        "POST /ui/delete",
        "/mcp",
    ] {
        assert!(
            routes.contains(&expected),
            "the service document must name {expected}: {info}"
        );
    }
    assert!(
        routes.iter().all(|route| !route.starts_with("GET ")),
        "the service document must not name a read route as gated: {info}"
    );
}

#[tokio::test]
async fn write_auth_off_reports_bearer_auth_without_gated_routes() {
    let fake = FakeS3::start().await;
    let config = common::config_with_token(fake.config(), "secret-token");
    let store = Store::from_config(config)
        .await
        .expect("the bearer store must build");
    let app = common::app(store);

    let request = common::request("GET", "/.well-known/dayfly.json", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let info = common::json_body(&body);
    assert_eq!(info["auth"], "bearer");
    assert_eq!(info["write_requires_token"], false);
    assert_eq!(info["write_routes"], json!([]));
}

#[tokio::test]
async fn write_auth_off_keeps_reads_gated_by_the_bearer_token() {
    let fake = FakeS3::start().await;
    let config = common::config_with_token(fake.config(), "secret-token");
    let store = Store::from_config(config)
        .await
        .expect("the bearer store must build");
    let stored = store
        .store_text(b"private read", None, None, Some(Ttl::days(1)))
        .await
        .expect("the read target must store");
    let app = common::full_app(store);

    for uri in [
        format!("/v1/pastes/{}", stored.id),
        format!("/v1/pastes/{}/meta", stored.id),
        format!("/view/{}", stored.id),
    ] {
        let request = common::request("GET", &uri, &[], Vec::new());
        let (status, _, _) = common::send(&app, request).await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{uri} must require a token"
        );
    }

    for uri in [
        format!("/v1/pastes/{}", stored.id),
        format!("/v1/pastes/{}/meta", stored.id),
        format!("/view/{}", stored.id),
    ] {
        let request = common::request(
            "GET",
            &uri,
            &[("authorization", "Bearer secret-token".to_string())],
            Vec::new(),
        );
        let (status, _, _) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::OK, "{uri} must accept the token");
    }
}

#[tokio::test]
async fn write_auth_keeps_paste_tokens_authorized() {
    let fake = FakeS3::start().await;
    let mut config = common::config_with_write_token(fake.config(), "secret-token");
    config.paste_tokens = true;
    let store = Store::from_config(config)
        .await
        .expect("the write-only token store must build");
    let deleted = store
        .store_text(b"delete me", None, None, Some(Ttl::days(1)))
        .await
        .expect("the delete target must store");
    let patched = store
        .store_text(b"patch me", None, None, Some(Ttl::days(1)))
        .await
        .expect("the patch target must store");
    let appended = store
        .store_text(b"append me", None, None, Some(Ttl::days(1)))
        .await
        .expect("the append target must store");
    let deleted_token = deleted.paste_token.clone().expect("the delete token");
    let patched_token = patched.paste_token.clone().expect("the patch token");
    let appended_token = appended.paste_token.clone().expect("the append token");
    let deleted_key = deleted.key.clone();
    let app = common::full_app(store);

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", deleted.id),
        &[("x-paste-token", deleted_token)],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "a paste token must still authorize its own delete"
    );
    assert!(fake.object(&deleted_key).is_none());

    let request = common::request(
        "PATCH",
        &format!("/v1/pastes/{}", patched.id),
        &[
            ("x-ttl", "1h".to_string()),
            ("x-paste-token", patched_token),
        ],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a paste token must still authorize its own expiry change"
    );

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append", appended.id),
        &[
            ("x-paste-token", appended_token),
            ("content-length", "1".to_string()),
        ],
        b"z".to_vec(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a paste token must still authorize its own append"
    );
}

async fn upload_named(app: &Router, content_type: &str, filename: &str, body: Vec<u8>) -> String {
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("content-type", content_type.to_string()),
            ("x-filename", filename.to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, _, response) = common::send(app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    common::json_body(&response)["id"]
        .as_str()
        .expect("the upload response must carry an id")
        .to_string()
}

#[tokio::test]
async fn gated_listing_returns_200_with_a_configured_token() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.list_requires_token = true;
    config.http_bearer_token = Some("list-secret".to_string());
    let store = Store::from_config(config)
        .await
        .expect("gated listing store must build");
    let app = common::app(store);

    let request = common::request("GET", "/v1/pastes", &[], Vec::new());
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let request = common::request(
        "GET",
        "/v1/pastes",
        &[("authorization", "Bearer list-secret".to_string())],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn disabled_listing_returns_a_clear_error() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.list_enabled = false;
    let store = Store::from_config(config)
        .await
        .expect("a store with listing off must build");
    let app = common::app(store);

    let request = common::request("GET", "/v1/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let response = common::json_body(&body);
    assert_eq!(response["error"], "listing_disabled");
    assert_eq!(
        response["detail"],
        "Listing is turned off on this instance."
    );
}

#[tokio::test]
async fn ttl_bounds_apply_to_http_uploads() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.min_ttl_days = 1;
    config.max_ttl_days = 3;
    config.ttl_choices = vec![1, 2, 3];
    let store = Store::from_config(config)
        .await
        .expect("a store with a TTL range must build");
    let app = common::app(store);

    let body = b"ttl".to_vec();
    let short = common::request(
        "POST",
        "/upload?format=json",
        &[("x-ttl", "6h".to_string()), content_length(body.len())],
        body.clone(),
    );
    let (status, _, response) = common::send(&app, short).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8_lossy(&response).contains("minimum TTL is 1 day"),
        "got: {}",
        String::from_utf8_lossy(&response)
    );

    let long = common::request(
        "POST",
        "/upload?format=json",
        &[("x-ttl", "4d".to_string()), content_length(body.len())],
        body.clone(),
    );
    let (status, _, response) = common::send(&app, long).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        String::from_utf8_lossy(&response).contains("maximum TTL is 3 days"),
        "got: {}",
        String::from_utf8_lossy(&response)
    );

    let at_max = common::request(
        "POST",
        "/upload?format=json",
        &[("x-ttl", "3d".to_string()), content_length(body.len())],
        body,
    );
    let (status, _, _) = common::send(&app, at_max).await;
    assert_eq!(status, StatusCode::CREATED);
}

#[tokio::test]
async fn pdf_inline_control_and_inline_sandbox_policy() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);
    let pdf_id = upload_named(
        &app,
        "application/pdf",
        "report.pdf",
        b"%PDF-1.7 fake".to_vec(),
    )
    .await;

    let request = common::request("GET", &format!("/v1/pastes/{pdf_id}"), &[], Vec::new());
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers[header::CONTENT_DISPOSITION]
        .to_str()
        .unwrap()
        .starts_with("inline"));
    assert_eq!(
        headers["content-security-policy"],
        "sandbox; frame-ancestors 'none'"
    );
    assert_eq!(headers[header::CACHE_CONTROL], "private, no-store");
    assert_eq!(headers["x-content-type-options"], "nosniff");

    let mut store = fake.store().await;
    store.config.inline_pdf = false;
    let app = common::app(store);
    let request = common::request("GET", &format!("/v1/pastes/{pdf_id}"), &[], Vec::new());
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let disposition = headers[header::CONTENT_DISPOSITION].to_str().unwrap();
    assert!(disposition.starts_with("attachment"));
    assert!(disposition.contains("filename=\"report.pdf\""));
    assert_eq!(headers["content-security-policy"], "frame-ancestors 'none'");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert_eq!(headers[header::CACHE_CONTROL], "private, no-store");

    for (content_type, filename, body) in [
        ("text/html", "x.html", b"<html>hello</html>".to_vec()),
        ("image/svg+xml", "x.svg", b"<svg></svg>".to_vec()),
    ] {
        let id = upload_named(&app, content_type, filename, body).await;
        let request = common::request("GET", &format!("/v1/pastes/{id}"), &[], Vec::new());
        let (status, headers, _) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            headers[header::CONTENT_DISPOSITION]
                .to_str()
                .unwrap()
                .starts_with("attachment"),
            "{content_type} must stay an attachment"
        );
        assert_eq!(
            headers["content-security-policy"], "frame-ancestors 'none'",
            "{content_type}"
        );
    }
}

#[tokio::test]
async fn inline_text_has_a_sandbox_policy() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"hello", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);
    let request = common::request("GET", &format!("/v1/pastes/{}", stored.id), &[], Vec::new());
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers["content-security-policy"],
        "sandbox; frame-ancestors 'none'"
    );
    assert_eq!(headers[header::CACHE_CONTROL], "private, no-store");

    let request = common::request("GET", &format!("/raw/{}", stored.id), &[], Vec::new());
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers["content-security-policy"],
        "sandbox; frame-ancestors 'none'"
    );
    assert_eq!(headers[header::CACHE_CONTROL], "private, no-store");
}

#[tokio::test]
async fn create_responses_carry_no_store() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_paste_tokens().await);

    let body = b"hello".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body.clone(),
    );
    let (status, headers, response) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(headers[header::CACHE_CONTROL], "private, no-store");
    assert!(
        common::json_body(&response)["paste_token"]
            .as_str()
            .is_some_and(|token| !token.is_empty()),
        "the JSON create response must carry the paste token"
    );

    let request = common::request(
        "POST",
        "/upload",
        &[
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(headers[header::CACHE_CONTROL], "private, no-store");
    assert!(
        headers
            .get("x-paste-token")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|token| !token.is_empty()),
        "the plain create response must carry the paste token header"
    );
}

#[tokio::test]
async fn download_head_and_range_responses_carry_the_right_headers() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"abcdefghij", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);
    let uri = format!("/v1/pastes/{}", stored.id);

    let request = common::request("GET", &uri, &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"abcdefghij");
    assert_eq!(headers[header::CONTENT_LENGTH], "10");
    assert_eq!(headers[header::CONTENT_TYPE], "text/plain; charset=utf-8");
    assert!(headers[header::CONTENT_DISPOSITION]
        .to_str()
        .unwrap()
        .starts_with("inline"));
    assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
    assert_eq!(headers["x-content-type-options"], "nosniff");

    let request = common::request("HEAD", &uri, &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.is_empty(), "HEAD must not return a body");
    assert_eq!(headers[header::CONTENT_LENGTH], "10");

    let request = common::request(
        "GET",
        &uri,
        &[("range", "bytes=2-4".to_string())],
        Vec::new(),
    );
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body, b"cde");
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 2-4/10");
    assert_eq!(headers[header::CONTENT_LENGTH], "3");

    let request = common::request(
        "GET",
        &uri,
        &[("range", "bytes=-3".to_string())],
        Vec::new(),
    );
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body, b"hij");
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 7-9/10");

    let request = common::request(
        "GET",
        &uri,
        &[("range", "bytes=20-".to_string())],
        Vec::new(),
    );
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes */10");
    assert!(!String::from_utf8_lossy(&body).contains("/v1/pastes"));

    let request = common::request("GET", &uri, &[("range", "garbage".to_string())], Vec::new());
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let bare = stored.id.split_once('/').unwrap().1;
    let request = common::request("GET", &format!("/v1/pastes/{bare}"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"abcdefghij");
}

#[tokio::test]
async fn expired_and_missing_downloads_return_gone_and_not_found() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let metadata = common::stored_metadata(
        &(Utc::now() - Duration::days(1)).to_rfc3339(),
        "text/plain",
        3,
        "abc",
    );
    let key = format!("pastes/{today}/expired");
    fake.seed(
        &key,
        b"abc",
        "text/plain",
        &common::metadata_refs(&metadata),
    );
    let app = common::app(store);

    for method in ["GET", "HEAD"] {
        let request = common::request(
            method,
            &format!("/v1/pastes/{today}/expired"),
            &[],
            Vec::new(),
        );
        let (status, _, _) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::GONE, "{method} must report expiry");
    }

    let request = common::request(
        "GET",
        &format!("/v1/pastes/{today}/expired/meta"),
        &[],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::GONE);

    let request = common::request("GET", "/v1/pastes/2026-10-28/missing", &[], Vec::new());
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn metadata_and_delete_routes_work_for_dated_and_bare_ids() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"meta body", Some("meta.txt"), None, Some(Ttl::days(4)))
        .await
        .expect("text must store");
    let other = store
        .store_text(b"second body", None, None, None)
        .await
        .expect("second text must store");
    let app = common::app(store);
    let bare = stored.id.split_once('/').unwrap().1;
    let other_bare = other.id.split_once('/').unwrap().1;

    let request = common::request(
        "GET",
        &format!("/v1/pastes/{}/meta", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    assert_eq!(json["id"], stored.id);
    assert_eq!(json["filename"], "meta.txt");
    assert_eq!(json["size"], 9);
    assert_eq!(json["expired"], false);
    assert!(json["sha256"].is_string());

    let request = common::request("GET", &format!("/v1/pastes/{bare}/meta"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(common::json_body(&body)["id"], stored.id);

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{other_bare}"),
        &[],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(fake.object(&other.key).is_none());

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(body.is_empty());
    assert!(fake.object(&stored.key).is_none());

    let request = common::request("GET", &format!("/v1/pastes/{}", stored.id), &[], Vec::new());
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn ambiguous_bare_id_returns_conflict_on_metadata() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    for date in ["2026-10-28", "2026-10-29"] {
        let metadata = common::stored_metadata(
            &(Utc::now() + Duration::days(1)).to_rfc3339(),
            "text/plain",
            8,
            "abc",
        );
        fake.seed(
            &format!("pastes/{date}/dup123"),
            b"dup body",
            "text/plain",
            &common::metadata_refs(&metadata),
        );
    }
    let app = common::app(store);
    let request = common::request("GET", "/v1/pastes/dup123/meta", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(common::json_body(&body)["code"], "ambiguous_id");
}

#[tokio::test]
async fn word_alias_works_on_fetch_metadata_append_delete_and_list() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);

    let body = b"alias over http".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("content-type", "text/plain".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    let id = json["id"]
        .as_str()
        .expect("id must be a string")
        .to_string();
    let words = json["words"]
        .as_str()
        .expect("the upload JSON must include words")
        .to_string();
    assert_eq!(
        normalize_words(&words).as_deref(),
        Some(words.as_str()),
        "the response must use the canonical hyphen form"
    );

    let request = common::request("GET", &format!("/v1/pastes/{words}"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_slice(), b"alias over http");

    let spaced = words.replace('-', "%20");
    let request = common::request("GET", &format!("/v1/pastes/{spaced}"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_slice(), b"alias over http");

    let request = common::request("GET", &format!("/v1/pastes/{words}/meta"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let meta = common::json_body(&body);
    assert_eq!(meta["id"], id);
    assert_eq!(meta["words"], words);

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{words}/append"),
        &[("content-type", "text/plain".to_string())],
        b"!".to_vec(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let appended = common::json_body(&body);
    assert_eq!(appended["id"], id);
    assert_eq!(appended["words"], words);

    let date = id.split_once('/').expect("dated id").0;
    let request = common::request("GET", &format!("/v1/pastes?date={date}"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let listed = common::json_body(&body);
    assert_eq!(listed["items"][0]["words"], words);

    let request = common::request("DELETE", &format!("/v1/pastes/{words}"), &[], Vec::new());
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(fake.object(&format!("pastes/{id}")).is_none());
    assert!(fake.object(&format!("words/{words}")).is_none());

    let request = common::request("GET", &format!("/v1/pastes/{words}"), &[], Vec::new());
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn list_route_filters_expired_objects_and_validates_dates() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let valid = common::stored_metadata(
        &(Utc::now() + Duration::days(1)).to_rfc3339(),
        "text/plain",
        3,
        "abc",
    );
    let expired = common::stored_metadata(
        &(Utc::now() - Duration::days(1)).to_rfc3339(),
        "text/plain",
        3,
        "abc",
    );
    fake.seed(
        &format!("pastes/{today}/aaa"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&valid),
    );
    fake.seed(
        &format!("pastes/{today}/bbb"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&expired),
    );
    fake.seed(
        &format!("pastes/{today}/ccc"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&valid),
    );
    let app = common::app(store);

    let request = common::request("GET", "/v1/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    assert_eq!(json["items"].as_array().unwrap().len(), 2);
    assert_eq!(json["date"], Value::Null);

    let request = common::request(
        "GET",
        &format!("/v1/pastes?date={today}&limit=1"),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    assert_eq!(json["date"], today);
    assert_eq!(json["items"].as_array().unwrap().len(), 1);

    let request = common::request("GET", "/v1/pastes?date=28-10-2026", &[], Vec::new());
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn list_route_returns_502_when_the_metadata_scan_fails() {
    let fake = FakeS3::start().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let metadata = common::stored_metadata(
        &(Utc::now() + Duration::days(1)).to_rfc3339(),
        "text/plain",
        3,
        "abc",
    );
    let key = format!("pastes/{today}/denied");
    fake.seed(
        &key,
        b"abc",
        "text/plain",
        &common::metadata_refs(&metadata),
    );
    fake.fail_head_with(&key, StatusCode::FORBIDDEN, "AccessDenied");
    let app = common::app(fake.store().await);

    let request = common::request("GET", &format!("/v1/pastes?date={today}"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_GATEWAY,
        "an S3 metadata failure must be a 502, got: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        String::from_utf8_lossy(&body).contains("s3 error"),
        "the error must name the S3 failure: {}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn list_route_does_not_echo_the_s3_error_detail() {
    let fake = FakeS3::start().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let metadata = common::stored_metadata(
        &(Utc::now() + Duration::days(1)).to_rfc3339(),
        "text/plain",
        3,
        "abc",
    );
    let key = format!("pastes/{today}/denied");
    fake.seed(
        &key,
        b"abc",
        "text/plain",
        &common::metadata_refs(&metadata),
    );
    fake.fail_head_with(&key, StatusCode::FORBIDDEN, "AccessDenied");
    let app = common::app(fake.store().await);

    let request = common::request("GET", &format!("/v1/pastes?date={today}"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    let text = String::from_utf8_lossy(&body);
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(text.contains("s3 error"), "the error must name S3: {text}");
    assert!(
        !text.contains("ServiceError") && !text.contains("StatusCode"),
        "the SDK debug dump must not reach the client: {text}"
    );
}

#[tokio::test]
async fn list_route_pages_with_a_cursor_and_reports_truncation() {
    let fake = FakeS3::start().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let metadata = common::stored_metadata(
        &(Utc::now() + Duration::days(1)).to_rfc3339(),
        "text/plain",
        5,
        "abcde",
    );
    for key in ["aaa", "bbb", "ccc"] {
        fake.seed(
            &format!("pastes/{today}/{key}"),
            b"abcde",
            "text/plain",
            &common::metadata_refs(&metadata),
        );
    }
    let app = common::app(fake.store().await);

    let request = common::request(
        "GET",
        &format!("/v1/pastes?date={today}&limit=2"),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let first = common::json_body(&body);
    assert_eq!(first["truncated"], true);
    assert_eq!(first["items"].as_array().expect("items").len(), 2);
    let next = &first["next"];
    assert_eq!(next["date"], today);
    let next_key = next["start_after"]
        .as_str()
        .expect("the cursor must carry a key")
        .replace('/', "%2F");

    let request = common::request(
        "GET",
        &format!("/v1/pastes?date={today}&limit=2&after_date={today}&after_key={next_key}"),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let second = common::json_body(&body);
    assert_eq!(second["items"].as_array().expect("items").len(), 1);
    assert_eq!(second["items"][0]["id"], format!("{today}/ccc"));
    assert_eq!(second["truncated"], false);
    assert!(second["next"].is_null());
}

#[tokio::test]
async fn text_downloads_declare_utf8_and_non_ascii_filenames_use_rfc5987() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);

    let request = common::request(
        "POST",
        "/upload",
        &[("content-type", "text/plain; charset=utf-8".to_string())],
        "emoji 😀 日本語".as_bytes().to_vec(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let id = id_from_plain_url(&body);
    let request = common::request("GET", &format!("/v1/pastes/{id}"), &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "emoji 😀 日本語".as_bytes());
    let content_type = headers[header::CONTENT_TYPE]
        .to_str()
        .expect("content type must be ASCII");
    assert!(
        content_type.contains("charset=utf-8"),
        "a text response must declare UTF-8: {content_type}"
    );

    let boundary = "i18n-filename";
    let body = common::multipart_body(
        boundary,
        Some("日本語-😀.txt"),
        Some("application/octet-stream"),
        b"file body",
        &[],
    );
    let request = common::request(
        "POST",
        "/upload",
        &[
            (
                "content-type",
                format!("multipart/form-data; boundary={boundary}"),
            ),
            ("accept", "application/json".to_string()),
        ],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(json["filename"], "日本語-😀.txt");
    let id = json["id"].as_str().expect("id").to_string();
    let request = common::request("GET", &format!("/v1/pastes/{id}"), &[], Vec::new());
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let disposition = headers[header::CONTENT_DISPOSITION]
        .to_str()
        .expect("content disposition must be ASCII");
    assert!(
        disposition.contains("filename*=UTF-8''"),
        "the real non-ASCII name must use RFC 5987: {disposition}"
    );
    assert!(
        disposition.contains("filename=\"___-_.txt\""),
        "the ASCII fallback must stay: {disposition}"
    );
}

#[tokio::test]
async fn utf8_metadata_headers_are_accepted() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let mut request = common::request(
        "POST",
        "/upload",
        &[
            ("content-type", "text/plain".to_string()),
            ("accept", "application/json".to_string()),
        ],
        b"body".to_vec(),
    );
    request.headers_mut().insert(
        "x-title",
        axum::http::HeaderValue::from_bytes("日本語タイトル 😀".as_bytes())
            .expect("UTF-8 title bytes must form a header value"),
    );
    request.headers_mut().insert(
        "x-tags",
        axum::http::HeaderValue::from_bytes("日本語,emoji😀".as_bytes())
            .expect("UTF-8 tag bytes must form a header value"),
    );
    request.headers_mut().insert(
        "x-filename",
        axum::http::HeaderValue::from_bytes("日本語-😀.txt".as_bytes())
            .expect("UTF-8 filename bytes must form a header value"),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(json["title"], "日本語タイトル 😀");
    assert_eq!(json["tags"], json!(["日本語", "emoji😀"]));
    assert_eq!(json["filename"], "日本語-😀.txt");
}

#[tokio::test]
async fn search_route_returns_hits_and_rejects_binary_and_bad_patterns() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let text = store
        .store_text(b"alpha\nbeta\ngamma\n", None, Some("text/plain"), None)
        .await
        .expect("the text must store");
    let binary = store
        .store_text(b"\x00\x01\x02", None, None, None)
        .await
        .expect("the binary object must store");
    let app = common::app(store);

    let request = common::request(
        "GET",
        &format!("/v1/pastes/{}/search?q=beta", text.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let result = common::json_body(&body);
    assert_eq!(result["hits"][0]["line"], 2);
    assert_eq!(result["hits"][0]["preview"], "beta");
    assert_eq!(result["truncated"], false);

    let request = common::request(
        "GET",
        &format!("/v1/pastes/{}/search?q=%28&regex=true", text.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(common::json_body(&body)["code"], "invalid_search");

    let request = common::request(
        "GET",
        &format!("/v1/pastes/{}/search?q=x", binary.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(common::json_body(&body)["code"], "not_text");

    let request = common::request(
        "GET",
        &format!("/v1/pastes/{}/search", text.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(common::json_body(&body)["code"], "invalid_request");
}

#[tokio::test]
async fn search_route_rejects_after_offset_past_prefix_bound() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.search_prefix_max_bytes = 1024;
    let store = Store::from_config(config)
        .await
        .expect("the test store must build");
    let stored = store
        .store_text(
            "0123456789abcdef0123456789abcde\n".repeat(128).as_bytes(),
            None,
            Some("text/plain"),
            None,
        )
        .await
        .expect("the text must store");
    let app = common::app(store);

    let request = common::request(
        "GET",
        &format!("/v1/pastes/{}/search?q=abcde&after_offset=2048", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(common::json_body(&body)["code"], "search_prefix_too_large");
}

#[tokio::test]
async fn upload_accepts_a_title_and_tags_and_list_filters_on_them() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let request = common::request(
        "POST",
        "/upload",
        &[
            ("content-type", "text/plain".to_string()),
            ("accept", "application/json".to_string()),
            ("x-title", "Build log".to_string()),
            ("x-tags", "ops,build".to_string()),
        ],
        b"body".to_vec(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let stored = common::json_body(&body);
    assert_eq!(stored["title"], "Build log");
    assert_eq!(stored["tags"], json!(["ops", "build"]));
    let id = stored["id"].as_str().expect("id").to_string();

    let request = common::request("GET", &format!("/v1/pastes/{id}/meta"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let meta = common::json_body(&body);
    assert_eq!(meta["title"], "Build log");
    assert_eq!(meta["tags"], json!(["ops", "build"]));

    let request = common::request("GET", "/v1/pastes?q=build", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let listed = common::json_body(&body);
    assert_eq!(listed["items"].as_array().expect("items").len(), 1);
    assert_eq!(listed["items"][0]["id"], id);
    assert_eq!(listed["items"][0]["title"], "Build log");
    assert_eq!(listed["items"][0]["tags"], json!(["ops", "build"]));

    let request = common::request("GET", "/v1/pastes?tag=ops", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let listed = common::json_body(&body);
    assert_eq!(listed["items"].as_array().expect("items").len(), 1);

    let request = common::request("GET", "/v1/pastes?q=missing", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let listed = common::json_body(&body);
    assert_eq!(listed["items"].as_array().expect("items").len(), 0);
}

#[tokio::test]
async fn http_list_filter_behavior_stays_unchanged() {
    let fake = FakeS3::start().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let expires = (Utc::now() + Duration::days(1)).to_rfc3339();
    let mut build_meta = common::stored_metadata(&expires, "text/plain", 3, "abc");
    build_meta.push(("title".to_string(), "Build log".to_string()));
    build_meta.push(("tags".to_string(), r#"["ops","build"]"#.to_string()));
    let mut release_meta = common::stored_metadata(&expires, "text/plain", 3, "abc");
    release_meta.push(("title".to_string(), "Release notes".to_string()));
    release_meta.push(("tags".to_string(), r#"["notes"]"#.to_string()));
    fake.seed(
        &format!("pastes/{today}/aaa"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&build_meta),
    );
    fake.seed(
        &format!("pastes/{today}/bbb"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&release_meta),
    );
    let app = common::app(fake.store().await);

    for uri in [
        format!("/v1/pastes?date={today}&q=BUILD"),
        format!("/v1/pastes?date={today}&tag=OPS"),
        format!("/v1/pastes?date={today}&q=log&tag=ops"),
    ] {
        let request = common::request("GET", &uri, &[], Vec::new());
        let (status, _, body) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::OK, "request must succeed: {uri}");
        let listed = common::json_body(&body);
        let items = listed["items"].as_array().expect("items must be an array");
        assert_eq!(
            items.len(),
            1,
            "filter must keep one item for {uri}: {listed}"
        );
        assert_eq!(items[0]["id"], format!("{today}/aaa"));
    }

    let request = common::request(
        "GET",
        &format!("/v1/pastes?date={today}&q=build&tag=notes"),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let listed = common::json_body(&body);
    assert_eq!(
        listed["items"].as_array().expect("items").len(),
        0,
        "both filters must match the same item: {listed}"
    );

    let request = common::request(
        "GET",
        &format!("/v1/pastes?date={today}&limit=1&q=needle"),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let listed = common::json_body(&body);
    assert!(
        listed["items"].as_array().expect("items").is_empty(),
        "the filter must apply to the returned page: {listed}"
    );
    assert_eq!(listed["truncated"], true);
    assert_eq!(listed["next"]["start_after"], format!("pastes/{today}/aaa"));
}

#[tokio::test]
async fn list_route_rejects_half_a_cursor() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);

    let request = common::request("GET", "/v1/pastes?after_date=2026-10-28", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(common::json_body(&body)["code"], "invalid_cursor");
}

#[tokio::test]
async fn failed_uploads_return_an_error_and_never_a_paste_url() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);
    fake.fail_put_prefix("pastes/");

    let body = b"will fail".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[content_length(body.len())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    let text = String::from_utf8_lossy(&body);
    assert!(!text.contains("/v1/pastes"), "no URL on failure: {text}");
    assert!(fake.keys().is_empty());

    fake.fail(FailOp::CompleteMultipartUpload);
    let body = common::pattern_bytes(6 * 1024 * 1024);
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[("x-filename", "large.bin".to_string())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_GATEWAY,
        "chunked file write must fail through multipart"
    );
    assert!(!String::from_utf8_lossy(&body).contains("/v1/pastes"));
    assert_eq!(fake.aborted_uploads().len(), 1);
}

#[tokio::test]
async fn quota_exceeded_code_with_another_message_maps_to_507() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);
    fake.fail_put_with(
        "pastes/",
        StatusCode::FORBIDDEN,
        "QuotaExceeded",
        "the bucket is full",
    );

    let body = b"quota".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[content_length(body.len())],
        body,
    );
    let (status, _, response) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::INSUFFICIENT_STORAGE,
        "got: {}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(common::json_body(&response)["code"], "quota_exceeded");
    assert!(fake.keys().is_empty(), "a failed upload must store nothing");
}

#[tokio::test]
async fn multipart_part_failure_over_http_aborts_and_returns_no_url() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);
    fake.fail_part(1);

    let body = common::pattern_bytes(6 * 1024 * 1024);
    let request = common::request(
        "POST",
        "/upload",
        &[("x-filename", "large.bin".to_string())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(!String::from_utf8_lossy(&body).contains("/v1/pastes"));
    assert_eq!(fake.aborted_uploads().len(), 1);
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn chunked_text_upload_over_cap_is_rejected_before_s3() {
    let fake = FakeS3::start().await;
    let store = fake
        .store_with_caps(5 * 1024 * 1024, 1024 * 1024 * 1024)
        .await;
    let app = common::app(store);

    let body = common::pattern_bytes(6 * 1024 * 1024);
    let request = common::request("POST", "/upload?format=json", &[], body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("send X-Filename"), "got: {text}");
    assert!(!text.contains("/v1/pastes"));
    assert!(
        fake.requests().is_empty(),
        "an oversize text paste must be rejected before any S3 write"
    );
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn content_type_detection_and_disposition_are_applied() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);

    let png = b"\x89PNG\r\n\x1a\nfake-body".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            (
                "content-type",
                "application/x-www-form-urlencoded".to_string(),
            ),
            content_length(png.len()),
        ],
        png,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(json["content_type"], "image/png");
    assert_eq!(json["detection_source"], "sniffed");
    let id = json["id"].as_str().unwrap();

    let request = common::request("GET", &format!("/v1/pastes/{id}"), &[], Vec::new());
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers[header::CONTENT_DISPOSITION]
        .to_str()
        .unwrap()
        .starts_with("inline"));

    let html = b"<html><script>alert(1)</script></html>".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("content-type", "text/html".to_string()),
            content_length(html.len()),
        ],
        html,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(json["content_type"], "text/html");
    let id = json["id"].as_str().unwrap();

    let request = common::request("GET", &format!("/v1/pastes/{id}"), &[], Vec::new());
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers[header::CONTENT_DISPOSITION]
        .to_str()
        .unwrap()
        .starts_with("attachment"));
    assert_eq!(headers["x-content-type-options"], "nosniff");
}

#[tokio::test]
async fn chunked_text_body_without_content_length_uses_one_put() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);

    let body = vec![b'a'; 20 * 1024];
    let request = common::request("POST", "/upload?format=json", &[], body.clone());
    let (status, _, response_body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&response_body);
    assert_eq!(json["size"], 20 * 1024);
    assert_eq!(json["content_type"], "text/plain; charset=utf-8");
    let id = json["id"].as_str().unwrap();
    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("buffered text object must exist");
    assert_eq!(object.body, body);
    assert!(
        !fake
            .requests()
            .iter()
            .any(|request| request.query.contains("uploads")),
        "a buffered text paste must use one PutObject"
    );
}

#[tokio::test]
async fn multipart_upload_above_the_axum_default_body_limit() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_caps(1024, 16 * 1024 * 1024).await;
    let app = common::app(store);
    let boundary = "dayfly-large-boundary";
    let content = common::pattern_bytes(3 * 1024 * 1024);
    let body = common::multipart_body(
        boundary,
        Some("large.bin"),
        Some("application/octet-stream"),
        &content,
        &[],
    );
    let mut headers = multipart_headers(boundary);
    headers.push(content_length(body.len()));
    let request = common::request("POST", "/upload?format=json", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "multipart uploads above 2 MiB must not be rejected by the body limit: {}",
        String::from_utf8_lossy(&body)
    );
    let json = common::json_body(&body);
    assert_eq!(json["size"], 3 * 1024 * 1024);
    assert_eq!(json["filename"], "large.bin");
}

#[tokio::test]
async fn empty_upload_and_zero_length_download() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);

    let request = common::request(
        "POST",
        "/upload?format=json",
        &[content_length(0)],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert_eq!(json["size"], 0);
    let id = json["id"].as_str().unwrap();

    let request = common::request("GET", &format!("/v1/pastes/{id}"), &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.is_empty());
    assert_eq!(headers[header::CONTENT_LENGTH], "0");
}

#[tokio::test]
async fn cross_origin_api_upload_is_forbidden() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let body = b"cross-site paste".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://evil.example".to_string()),
            content_length(body.len()),
        ],
        body,
    );

    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "a cross-origin write must be refused, got: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(fake.keys().is_empty(), "a refused write must store nothing");
}

#[tokio::test(flavor = "current_thread")]
async fn failed_bearer_check_logs_method_paste_hash_and_client() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.http_bearer_token = Some("correct-horse-battery-staple".to_string());
    store.config.expose_creator_addr = true;
    let app = dayfly::http::app_router(AppState::new(store));

    let captured = CapturedLog::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(captured.clone())
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let mut request = common::request(
        "GET",
        "/v1/pastes/example",
        &[(
            "authorization",
            "Bearer wrong-horse-battery-staple".to_string(),
        )],
        Vec::new(),
    );
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 4567))));
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).expect("logs must be UTF-8");
    assert!(logs.contains("WARN"), "expected one warning, got: {logs}");
    assert!(logs.contains("method=GET"), "got: {logs}");
    assert!(
        logs.contains("paste_id=sha256:"),
        "the auth failure must carry the ID hash, got: {logs}"
    );
    assert!(
        !logs.contains("/v1/pastes/example"),
        "the raw paste path must not be logged, got: {logs}"
    );
    assert!(
        !logs.contains("example"),
        "the raw alias must not appear in any log line, got: {logs}"
    );
    assert!(logs.contains("client=127.0.0.1"), "got: {logs}");
    assert!(
        !logs.contains("127.0.0.1:4567"),
        "the peer port must not be logged"
    );
    assert!(!logs.contains("wrong-horse"), "the offered token leaked");
    assert!(!logs.contains("correct-horse"), "the expected token leaked");

    captured.0.lock().unwrap().clear();
    let mut request = common::request(
        "GET",
        "/v1/pastes/example",
        &[(
            "authorization",
            "Bearer correct-horse-battery-staple".to_string(),
        )],
        Vec::new(),
    );
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 4567))));
    let (_, _, _) = common::send(&app, request).await;
    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).expect("logs must be UTF-8");
    assert!(
        !logs.contains("WARN"),
        "a valid token must not warn, got: {logs}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn failed_bearer_check_logs_the_forwarded_client() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.http_bearer_token = Some("correct-horse-battery-staple".to_string());
    store.config.trusted_proxies = vec!["10.0.0.0/8".parse().expect("proxy CIDR must parse")];
    store.config.expose_creator_addr = true;
    let app = dayfly::http::app_router(AppState::new(store));

    let captured = CapturedLog::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(captured.clone())
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let mut request = common::request(
        "GET",
        "/v1/pastes/example",
        &[
            (
                "authorization",
                "Bearer wrong-horse-battery-staple".to_string(),
            ),
            ("x-forwarded-for", "203.0.113.9".to_string()),
        ],
        Vec::new(),
    );
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([10, 0, 0, 5], 4567))));
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).expect("logs must be UTF-8");
    assert!(
        logs.contains("client=203.0.113.9"),
        "the forwarded client must be logged, got: {logs}"
    );
    assert!(
        !logs.contains("client=10.0.0.5"),
        "the proxy must not be logged as the client, got: {logs}"
    );
}

#[tokio::test]
async fn failed_bearer_check_omits_the_client_when_exposure_is_off() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.http_bearer_token = Some("correct-horse-battery-staple".to_string());
    let app = dayfly::http::app_router(AppState::new(store));

    let captured = CapturedLog::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(captured.clone())
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let mut request = common::request(
        "GET",
        "/v1/pastes/example",
        &[(
            "authorization",
            "Bearer wrong-horse-battery-staple".to_string(),
        )],
        Vec::new(),
    );
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 4567))));
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).expect("logs must be UTF-8");
    assert!(logs.contains("client="), "got: {logs}");
    assert!(
        !logs.contains("127.0.0.1"),
        "the address must not be logged when exposure is off: {logs}"
    );
}

#[tokio::test]
async fn cross_site_referer_api_upload_is_forbidden() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let body = b"cross-site paste".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("host", "localhost".to_string()),
            ("referer", "http://evil.example/page".to_string()),
            content_length(body.len()),
        ],
        body,
    );

    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(fake.keys().is_empty(), "a refused write must store nothing");
}

#[tokio::test]
async fn same_origin_api_upload_is_allowed() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let body = b"same-origin paste".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
            content_length(body.len()),
        ],
        body,
    );

    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
}

#[tokio::test]
async fn delete_routes_check_the_origin() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let foreign = store
        .store_text(b"foreign delete", None, None, None)
        .await
        .expect("foreign paste must store");
    let bare = store
        .store_text(b"bare delete", None, None, None)
        .await
        .expect("bare paste must store");
    let same = store
        .store_text(b"same delete", None, None, None)
        .await
        .expect("same-origin paste must store");
    let app = common::app(store);

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", foreign.id),
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://evil.example".to_string()),
        ],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        fake.object(&foreign.key).is_some(),
        "a refused delete must keep the object"
    );

    let bare_id = bare.id.split_once('/').unwrap().1;
    let request = common::request("DELETE", &format!("/v1/pastes/{bare_id}"), &[], Vec::new());
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(fake.object(&bare.key).is_none());

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", same.id),
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
        ],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(fake.object(&same.key).is_none());
}

#[tokio::test]
async fn cross_origin_api_append_is_forbidden() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"base", None, Some("text/plain"), None)
        .await
        .expect("the base paste must store");
    let app = common::app(store);
    let body = b"cross-site append".to_vec();
    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append?format=json", stored.id),
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://evil.example".to_string()),
            content_length(body.len()),
        ],
        body,
    );

    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        !fake
            .keys()
            .iter()
            .any(|key| key.starts_with(&format!("{}/", stored.key))),
        "a refused append must write no segment"
    );
}

#[tokio::test]
async fn cross_origin_preflight_is_not_answered_for_upload() {
    // The API has no CORS layer. This test records the current behaviour so
    // a future CORS change is a deliberate test change.
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);
    let request = common::request("OPTIONS", "/upload", &[], Vec::new());
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert!(headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
}

#[tokio::test]
async fn response_headers_do_not_leak_secrets() {
    let fake = FakeS3::start().await;
    let config = common::config_with_token(fake.config(), "secret-token");
    let store = Store::from_config(config)
        .await
        .expect("authorized store must build");
    let app = common::app(store);
    let request = common::request(
        "GET",
        "/",
        &[("authorization", "Bearer secret-token".to_string())],
        Vec::new(),
    );
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let header_text = format!("{headers:?}");
    let body_text = String::from_utf8_lossy(&body);
    for secret in ["secret-token", "test-secret-key", "test-access-key"] {
        assert!(!header_text.contains(secret));
        assert!(!body_text.contains(secret));
    }
}

// --- Append tests that need a fake S3 service -----------------------------

async fn fake_state(max_text_bytes: u64) -> (AppState, FakeS3) {
    let fake = FakeS3::start().await;
    let state = AppState::new(fake.store_with_caps(max_text_bytes, 1024 * 1024).await);
    (state, fake)
}

#[tokio::test]
async fn append_endpoint_extends_the_paste_and_fetch_returns_the_concatenation() {
    let (state, _fake) = fake_state(1024).await;
    let stored = state
        .store()
        .store_text(b"hello", None, Some("text/plain"), Some(Ttl::days(7)))
        .await
        .expect("store must succeed against the fake");
    let app = api_router().with_state(state);

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append", stored.id),
        &[("content-type", "text/plain".to_string())],
        b" world".to_vec(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    assert_eq!(json["appended_bytes"], 6);
    assert_eq!(json["size"], 11);

    let request = common::request("GET", &format!("/v1/pastes/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_slice(), b"hello world");

    let request = common::request(
        "GET",
        &format!("/v1/pastes/{}", stored.id),
        &[("range", "bytes=3-7".to_string())],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.as_slice(), b"lo wo");

    let request = common::request(
        "GET",
        &format!("/v1/pastes/{}/meta", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    assert_eq!(json["size"], 11);
    assert!(
        json["sha256"].is_null(),
        "a base-only hash must not be reported after an append"
    );
}

#[tokio::test]
async fn append_accepts_a_body_above_the_axum_default_limit() {
    let cap = 3 * 1024 * 1024;
    let (state, fake) = fake_state(cap).await;
    let stored = state
        .store()
        .store_text(b"base", None, Some("text/plain"), Some(Ttl::days(1)))
        .await
        .expect("store must succeed against the fake");
    let app = api_router().with_state(state);
    let body = vec![b'a'; 2 * 1024 * 1024 + 1];

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append", stored.id),
        &[content_length(body.len())],
        body.clone(),
    );
    let (status, _, response) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "an append above 2 MiB and below the text cap must succeed: {}",
        String::from_utf8_lossy(&response)
    );
    let json = common::json_body(&response);
    assert_eq!(json["appended_bytes"], body.len());
    assert_eq!(json["size"], body.len() + 4);
    let segment_puts = fake
        .puts()
        .iter()
        .filter(|(key, _)| key.starts_with(&format!("{}/", stored.key)))
        .count();
    assert_eq!(segment_puts, 1);
}

#[tokio::test]
async fn append_rejects_a_body_shorter_than_content_length() {
    let (state, fake) = fake_state(1024).await;
    let stored = state
        .store()
        .store_text(b"base", None, Some("text/plain"), Some(Ttl::days(1)))
        .await
        .expect("store must succeed against the fake");
    let app = api_router().with_state(state);
    let body = b"short".to_vec();
    let claimed = body.len() + 5;

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append", stored.id),
        &[("content-length", claimed.to_string())],
        body,
    );
    let (status, _, response) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a short body must fail: {}",
        String::from_utf8_lossy(&response)
    );
    let segment_puts = fake
        .puts()
        .iter()
        .filter(|(key, _)| key.starts_with(&format!("{}/", stored.key)))
        .count();
    assert_eq!(segment_puts, 0, "a refused append must write no segment");
}

#[tokio::test]
async fn append_to_a_missing_id_returns_not_found_and_writes_nothing() {
    let (state, fake) = fake_state(1024).await;
    let app = api_router().with_state(state);
    let request = common::request(
        "POST",
        "/v1/pastes/2026-10-28/missing/append",
        &[],
        b"x".to_vec(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(fake.puts().is_empty(), "a missing id must write nothing");
}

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

fn initialized_body() -> Value {
    json!({"jsonrpc": "2.0", "method": "notifications/initialized"})
}

fn store_file_body(id: u64, path: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {"name": "store_file", "arguments": {"path": path}}
    })
}

fn fetch_file_body(id: u64, target: &str, dest_path: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {"name": "fetch_file", "arguments": {"id": target, "dest_path": dest_path}}
    })
}

fn store_text_body(id: u64, text: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {"name": "store_text", "arguments": {"text": text}}
    })
}

fn list_recent_body(id: u64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {"name": "list_recent", "arguments": {}}
    })
}

async fn mcp_post_with_auth(
    app: &Router,
    body: &Value,
    session_id: Option<&str>,
    authorization: Option<&str>,
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut headers = vec![
        ("host", "localhost".to_string()),
        ("content-type", "application/json".to_string()),
        ("accept", "application/json, text/event-stream".to_string()),
        ("mcp-protocol-version", MCP_PROTOCOL_VERSION.to_string()),
    ];
    if let Some(session_id) = session_id {
        headers.push(("mcp-session-id", session_id.to_string()));
    }
    if let Some(authorization) = authorization {
        headers.push(("authorization", authorization.to_string()));
    }
    let mut request = common::request("POST", "/mcp", &headers, body.to_string().into_bytes());
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:1234".parse::<SocketAddr>().expect("test peer"),
    ));
    common::send(app, request).await
}

async fn mcp_post(
    app: &Router,
    body: &Value,
    session_id: Option<&str>,
) -> (StatusCode, HeaderMap, Vec<u8>) {
    mcp_post_with_auth(app, body, session_id, None).await
}

fn sse_json(body: &[u8]) -> Value {
    let text = String::from_utf8_lossy(body);
    let data = text
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .find(|data| !data.is_empty())
        .unwrap_or_else(|| panic!("response must carry an SSE JSON-RPC payload, body: {text}"));
    serde_json::from_str(data).expect("SSE payload must be JSON")
}

fn stored_paste(payload: &Value) -> Value {
    let text = payload["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("store_text must return JSON text, got: {payload}"));
    serde_json::from_str(text).expect("store_text result must be JSON")
}

#[tokio::test]
async fn mcp_rejects_a_foreign_origin() {
    let fake = FakeS3::start().await;
    let app = app_router(AppState::new(fake.store().await));
    let request = common::request(
        "POST",
        "/mcp",
        &[
            ("host", "localhost".to_string()),
            ("origin", "http://evil.example".to_string()),
            ("content-type", "application/json".to_string()),
            ("accept", "application/json, text/event-stream".to_string()),
        ],
        initialize_body().to_string().into_bytes(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

async fn initialize_mcp_session_with_auth(app: &Router, authorization: Option<&str>) -> String {
    let (status, headers, body) =
        mcp_post_with_auth(app, &initialize_body(), None, authorization).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "initialize must succeed, got: {}",
        String::from_utf8_lossy(&body)
    );
    let session = headers
        .get("mcp-session-id")
        .expect("initialize must create a session")
        .to_str()
        .expect("session id must be ASCII")
        .to_string();

    let (status, _, body) =
        mcp_post_with_auth(app, &initialized_body(), Some(&session), authorization).await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "the initialized notification must be accepted, got: {}",
        String::from_utf8_lossy(&body)
    );
    session
}

async fn initialize_mcp_session(app: &Router) -> String {
    initialize_mcp_session_with_auth(app, None).await
}

#[tokio::test]
async fn mcp_http_list_gate_refuses_without_a_configured_token() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.list_requires_token = true;
    let store = Store::from_config(config)
        .await
        .expect("the gated store must build");
    let app = common::full_app(store);
    let session = initialize_mcp_session(&app).await;

    let (status, _, body) = mcp_post(&app, &list_recent_body(2), Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        payload["result"]["isError"], true,
        "the gate must refuse the tool call: {payload}"
    );
    let error = stored_paste(&payload);
    assert_eq!(error["code"], "unauthorized");
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|message| message.contains("DAYFLY_LIST_REQUIRES_TOKEN")),
        "the error must name the setting: {error}"
    );
}

#[tokio::test]
async fn mcp_http_list_gate_allows_an_authorized_session() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.list_requires_token = true;
    config.http_bearer_token = Some("list-secret".to_string());
    let store = Store::from_config(config)
        .await
        .expect("the gated store must build");
    let app = common::full_app(store);
    let session = initialize_mcp_session_with_auth(&app, Some("Bearer list-secret")).await;

    let (status, _, body) = mcp_post_with_auth(
        &app,
        &list_recent_body(2),
        Some(&session),
        Some("Bearer list-secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        payload["result"]["isError"], false,
        "an authorized list must succeed: {payload}"
    );
    let listed = stored_paste(&payload);
    assert!(
        listed["items"].is_array(),
        "the list result must carry items: {listed}"
    );
}

#[tokio::test]
async fn mcp_http_listing_works_when_the_gate_is_off() {
    let fake = FakeS3::start().await;
    let app = common::full_app(fake.store().await);
    let session = initialize_mcp_session(&app).await;

    let (status, _, body) = mcp_post(&app, &list_recent_body(2), Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        payload["result"]["isError"], false,
        "the default listing mode must stay open: {payload}"
    );
}

#[tokio::test]
async fn mcp_http_store_text_records_and_exposes_the_creator() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.expose_creator_addr = true;
    let store = Store::from_config(config)
        .await
        .expect("the exposing store must build");
    let app = common::full_app(store);
    let session = initialize_mcp_session(&app).await;

    let (status, _, body) = mcp_post(&app, &store_text_body(2, "hello"), Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let stored = stored_paste(&sse_json(&body));
    let key = stored["key"].as_str().expect("stored key");
    assert_eq!(
        fake.object(key)
            .expect("the stored object must exist")
            .metadata
            .get("created-by")
            .map(String::as_str),
        Some("127.0.0.1"),
        "the HTTP MCP transport must record the client address"
    );

    let meta_request = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {"name": "fetch_metadata", "arguments": {"id": stored["id"]}}
    });
    let (status, _, body) = mcp_post(&app, &meta_request, Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let meta = stored_paste(&sse_json(&body));
    assert_eq!(meta["created_by"], "127.0.0.1");
}

#[tokio::test]
async fn mcp_http_fetch_metadata_hides_the_creator_by_default() {
    let fake = FakeS3::start().await;
    let app = common::full_app(fake.store().await);
    let session = initialize_mcp_session(&app).await;

    let (status, _, body) = mcp_post(&app, &store_text_body(2, "hello"), Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let stored = stored_paste(&sse_json(&body));

    let meta_request = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {"name": "fetch_metadata", "arguments": {"id": stored["id"]}}
    });
    let (status, _, body) = mcp_post(&app, &meta_request, Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let meta = stored_paste(&sse_json(&body));
    assert!(
        meta.get("created_by").is_none(),
        "created_by must be absent by default: {meta}"
    );
}

#[tokio::test]
async fn paste_tokens_gate_http_append() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.paste_tokens = true;
    let store = Store::from_config(config)
        .await
        .expect("the token store must build");
    let stored = store
        .store_text(b"base", None, None, None)
        .await
        .expect("the paste must store");
    let token = stored
        .paste_token
        .clone()
        .expect("a token paste must return a token");
    let id = stored.id.clone();
    let app = common::app(store);

    let body = b"more".to_vec();
    let request = common::request(
        "POST",
        &format!("/v1/pastes/{id}/append"),
        &[("content-length", body.len().to_string())],
        body.clone(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{id}/append"),
        &[
            ("content-length", body.len().to_string()),
            ("x-paste-token", token),
        ],
        body,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn paste_tokens_gate_mcp_append() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.paste_tokens = true;
    let store = Store::from_config(config)
        .await
        .expect("the token store must build");
    let stored = store
        .store_text(b"base", None, None, None)
        .await
        .expect("the paste must store");
    let token = stored
        .paste_token
        .clone()
        .expect("a token paste must return a token");
    let id = stored.id.clone();
    let app = app_router(AppState::new(store));
    let session = initialize_mcp_session(&app).await;

    let denied = json!({
        "jsonrpc": "2.0",
        "id": 12,
        "method": "tools/call",
        "params": {"name": "append_text", "arguments": {"id": id, "text": " more"}}
    });
    let (status, _, body) = mcp_post(&app, &denied, Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        payload["result"]["isError"], true,
        "an append without a token must fail: {payload}"
    );

    let allowed = json!({
        "jsonrpc": "2.0",
        "id": 13,
        "method": "tools/call",
        "params": {"name": "append_text", "arguments": {"id": id, "text": " more", "paste_token": token}}
    });
    let (status, _, body) = mcp_post(&app, &allowed, Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        payload["result"]["isError"], false,
        "an append with the right token must succeed: {payload}"
    );
}

#[tokio::test]
async fn append_text_works_through_the_http_mcp_endpoint() {
    let (state, _fake) = fake_state(1024).await;
    let app = app_router(state.clone());
    let session = initialize_mcp_session(&app).await;

    let (status, _, body) = mcp_post(&app, &store_text_body(10, "hello"), Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let stored = stored_paste(&sse_json(&body));
    let id = stored["id"].as_str().expect("id must be a string");

    let append_body = json!({
        "jsonrpc": "2.0",
        "id": 11,
        "method": "tools/call",
        "params": {"name": "append_text", "arguments": {"id": id, "text": " world"}}
    });
    let (status, _, body) = mcp_post(&app, &append_body, Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(payload["result"]["isError"], false);
    let appended = stored_paste(&payload);
    assert_eq!(appended["appended_bytes"], 6);
    assert_eq!(appended["size"], 11);

    let slice = state
        .store()
        .fetch_text(id, 0, None)
        .await
        .expect("fetch must succeed");
    assert_eq!(slice.text, "hello world");
}

#[tokio::test]
async fn x_ttl_header_stores_exact_hour_expiry() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);

    let request = common::request(
        "POST",
        "/upload",
        &[
            ("content-type", "text/plain".to_string()),
            ("content-length", "5".to_string()),
            ("x-ttl", "1h".to_string()),
        ],
        b"hello".to_vec(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "a valid X-TTL header must be accepted"
    );

    let key = fake
        .puts()
        .into_iter()
        .find(|(key, _)| key.starts_with("pastes/"))
        .expect("the upload must reach S3")
        .0;
    let meta = fake
        .object(&key)
        .expect("the upload must be stored")
        .metadata;
    assert_eq!(
        meta.get("ttl-seconds").map(String::as_str),
        Some("3600"),
        "ttl-seconds must hold the exact sub-day duration"
    );
    let created = meta
        .get("created-at")
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .expect("created-at must be stored");
    let expires = meta
        .get("expires-at")
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .expect("expires-at must be stored");
    assert_eq!(
        expires - created,
        chrono::Duration::hours(1),
        "expires-at must be exactly one hour after created-at"
    );
}

#[tokio::test]
async fn x_ttl_days_still_stores_whole_day_expiry() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);

    let request = common::request(
        "POST",
        "/upload",
        &[
            ("content-type", "text/plain".to_string()),
            ("content-length", "5".to_string()),
            ("x-ttl-days", "7".to_string()),
        ],
        b"hello".to_vec(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);

    let key = fake
        .puts()
        .into_iter()
        .find(|(key, _)| key.starts_with("pastes/"))
        .expect("the upload must reach S3")
        .0;
    let meta = fake
        .object(&key)
        .expect("the upload must be stored")
        .metadata;
    assert_eq!(meta.get("ttl-seconds").map(String::as_str), Some("604800"));
    assert_eq!(meta.get("ttl-days").map(String::as_str), Some("7"));
    let created = meta
        .get("created-at")
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .expect("created-at must be stored");
    let expires = meta
        .get("expires-at")
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .expect("expires-at must be stored");
    assert_eq!(expires - created, chrono::Duration::days(7));
}

#[tokio::test]
async fn two_mcp_clients_store_text_through_one_shared_store() {
    let fake = FakeS3::start().await;
    let app = app_router(AppState::new(fake.store().await));
    let session_a = initialize_mcp_session(&app).await;
    let session_b = initialize_mcp_session(&app).await;
    assert_ne!(
        session_a, session_b,
        "each initialize must create a distinct session"
    );

    let request_a = store_text_body(10, "paste from client a");
    let request_b = store_text_body(11, "paste from client b");
    let ((status_a, _, body_a), (status_b, _, body_b)) = tokio::join!(
        mcp_post(&app, &request_a, Some(&session_a)),
        mcp_post(&app, &request_b, Some(&session_b))
    );
    assert_eq!(status_a, StatusCode::OK);
    assert_eq!(status_b, StatusCode::OK);
    let payload_a = sse_json(&body_a);
    let payload_b = sse_json(&body_b);
    assert_eq!(payload_a["result"]["isError"], false);
    assert_eq!(payload_b["result"]["isError"], false);
    let paste_a = stored_paste(&payload_a);
    let paste_b = stored_paste(&payload_b);
    assert_ne!(
        paste_a["id"], paste_b["id"],
        "each store_text call must create a new paste"
    );

    let puts = fake.puts();
    assert_eq!(
        puts.len(),
        4,
        "each store_text call writes the paste and its alias"
    );
    let paste_keys: Vec<&str> = puts
        .iter()
        .map(|(key, _)| key.as_str())
        .filter(|key| key.starts_with("pastes/"))
        .collect();
    assert_eq!(paste_keys.len(), 2, "each store_text call writes one paste");
    assert_ne!(
        paste_keys[0], paste_keys[1],
        "each paste must use a distinct key"
    );
}

// --- Issue #63: local-path tools on the HTTP transport ---

/// Build a state whose MCP handler is configured with an allowed local root.
async fn state_with_local_root(fake: &FakeS3, root: &std::path::Path) -> AppState {
    let mut config = fake.config();
    config.mcp_local_root = Some(
        root.canonicalize()
            .expect("the allowed root must exist before the store is built"),
    );
    AppState::new(Store::from_config(config).await.expect("store builds"))
}

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = common::temp_path(name);
    std::fs::create_dir_all(&dir).expect("temporary test directory must be creatable");
    dir
}

fn rpc_error_code(payload: &Value) -> Option<i64> {
    payload["error"]["code"].as_i64()
}

/// An HTTP MCP client must not be able to read a file the process can reach.
#[tokio::test]
async fn http_mcp_cannot_position_itself_to_read_a_local_file() {
    let fake = FakeS3::start().await;
    let app = app_router(AppState::new(fake.store().await));
    let session = initialize_mcp_session(&app).await;

    let canary = b"dayfly-test-canary-credential-material";
    let canary_path = common::write_temp_file("issue63-canary.txt", canary);
    let paths = [
        canary_path
            .to_str()
            .expect("path must be UTF-8")
            .to_string(),
        "/proc/self/environ".to_string(),
    ];

    for (index, path) in paths.iter().enumerate() {
        let id = 20 + index as u64;
        let (status, _, body) = mcp_post(&app, &store_file_body(id, path), Some(&session)).await;
        assert_eq!(status, StatusCode::OK);
        let payload = sse_json(&body);
        assert_eq!(
            rpc_error_code(&payload),
            Some(-32602),
            "the HTTP transport must refuse a local read of {path}, got: {payload}"
        );
        assert!(
            payload["result"]["content"].is_null(),
            "a refused read must return no tool result: {payload}"
        );
    }

    assert!(
        fake.puts()
            .iter()
            .all(|(_, body)| body.as_slice() != canary),
        "the canary must never reach the bucket"
    );
    assert!(
        fake.puts().is_empty(),
        "a refused local read must issue no PutObject"
    );
}

/// An HTTP MCP client must not be able to write a file the process can reach.
#[tokio::test]
async fn http_mcp_cannot_position_itself_to_write_a_local_file() {
    let fake = FakeS3::start().await;
    let app = app_router(AppState::new(fake.store().await));
    let session = initialize_mcp_session(&app).await;

    let (status, _, body) = mcp_post(&app, &store_text_body(30, "payload"), Some(&session)).await;
    assert_eq!(status, StatusCode::OK);
    let id = stored_paste(&sse_json(&body))["id"]
        .as_str()
        .expect("stored paste must carry an id")
        .to_string();

    let dest = common::temp_path("issue63-dest.txt");
    let _ = std::fs::remove_file(&dest);
    let (status, _, body) = mcp_post(
        &app,
        &fetch_file_body(31, &id, dest.to_str().expect("path must be UTF-8")),
        Some(&session),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        rpc_error_code(&payload),
        Some(-32602),
        "the HTTP transport must refuse a local write, got: {payload}"
    );
    assert!(
        !dest.exists(),
        "a refused local write must not create the destination"
    );
}

/// With an allowed root configured, the same tools work inside it.
#[tokio::test]
async fn http_mcp_allows_a_local_file_under_the_configured_root() {
    let fake = FakeS3::start().await;
    let root = temp_dir("issue63-root");
    let app = app_router(state_with_local_root(&fake, &root).await);
    let session = initialize_mcp_session(&app).await;

    let inside = root.join("note.txt");
    std::fs::write(&inside, b"allowed payload").expect("test file must be writable");
    let (status, _, body) = mcp_post(
        &app,
        &store_file_body(40, inside.to_str().expect("path must be UTF-8")),
        Some(&session),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        payload["result"]["isError"], false,
        "a file under the allowed root must be accepted, got: {payload}"
    );
    assert!(
        fake.puts()
            .iter()
            .any(|(_, body)| body.as_slice() == b"allowed payload"),
        "the allowed file must reach the bucket"
    );

    let _ = std::fs::remove_dir_all(&root);
}

/// A path outside the allowed root is refused, including through a symlink.
#[tokio::test]
async fn http_mcp_rejects_a_local_path_outside_the_configured_root() {
    let fake = FakeS3::start().await;
    let root = temp_dir("issue63-root-escape");
    let outside = common::write_temp_file("issue63-outside.txt", b"outside payload");
    let app = app_router(state_with_local_root(&fake, &root).await);
    let session = initialize_mcp_session(&app).await;

    let link = root.join("escape.txt");
    std::os::unix::fs::symlink(&outside, &link).expect("test symlink must be creatable");

    // `..` out of the root, with a file that exists, so the check runs
    // against a real path instead of a resolution failure.
    let traversal = root
        .join("..")
        .join(outside.file_name().expect("temp file has a name"));
    let candidates = [
        outside.clone(),
        link.clone(),
        traversal,
        std::path::PathBuf::from("/etc/hostname"),
    ];

    for (index, path) in candidates.iter().enumerate() {
        let id = 50 + index as u64;
        let (status, _, body) = mcp_post(
            &app,
            &store_file_body(id, path.to_str().expect("path must be UTF-8")),
            Some(&session),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let payload = sse_json(&body);
        assert_eq!(
            rpc_error_code(&payload),
            Some(-32602),
            "a path outside the root must be refused ({}), got: {payload}",
            path.display()
        );
    }

    assert!(
        fake.puts().is_empty(),
        "no out-of-root file may reach the bucket"
    );

    let _ = std::fs::remove_file(&outside);
    let _ = std::fs::remove_dir_all(&root);
}

async fn store_text_id(app: &Router, session: &str, request_id: u64, text: &str) -> String {
    let (status, _, body) = mcp_post(app, &store_text_body(request_id, text), Some(session)).await;
    assert_eq!(status, StatusCode::OK);
    stored_paste(&sse_json(&body))["id"]
        .as_str()
        .expect("stored paste must carry an id")
        .to_string()
}

/// A write through a symlink that leaves the configured root is refused.
#[tokio::test]
async fn http_mcp_rejects_a_write_through_a_symlink_outside_the_root() {
    let fake = FakeS3::start().await;
    let root = temp_dir("issue73-write-symlink-root");
    let outside = common::write_temp_file("issue73-write-symlink-target.txt", b"outside payload");
    let app = app_router(state_with_local_root(&fake, &root).await);
    let session = initialize_mcp_session(&app).await;
    let id = store_text_id(&app, &session, 70, "download me").await;

    let link = root.join("escape.txt");
    std::os::unix::fs::symlink(&outside, &link).expect("test symlink must be creatable");
    let (status, _, body) = mcp_post(
        &app,
        &fetch_file_body(71, &id, link.to_str().expect("path must be UTF-8")),
        Some(&session),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        rpc_error_code(&payload),
        Some(-32602),
        "a symlink out of the root must be refused, got: {payload}"
    );
    assert_eq!(
        std::fs::read(&outside).expect("the outside file must remain readable"),
        b"outside payload",
        "a refused write must leave the outside file unchanged"
    );

    let _ = std::fs::remove_file(&outside);
    let _ = std::fs::remove_dir_all(&root);
}

/// A write through `..` that leaves the configured root is refused.
#[tokio::test]
async fn http_mcp_rejects_a_write_through_parent_traversal() {
    let fake = FakeS3::start().await;
    let root = temp_dir("issue73-write-traversal-root");
    let outside = common::temp_path("issue73-write-traversal-target.txt");
    let _ = std::fs::remove_file(&outside);
    let app = app_router(state_with_local_root(&fake, &root).await);
    let session = initialize_mcp_session(&app).await;
    let id = store_text_id(&app, &session, 80, "download me").await;

    let traversal = root
        .join("..")
        .join(outside.file_name().expect("temporary path has a name"));
    let (status, _, body) = mcp_post(
        &app,
        &fetch_file_body(81, &id, traversal.to_str().expect("path must be UTF-8")),
        Some(&session),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        rpc_error_code(&payload),
        Some(-32602),
        "a traversal out of the root must be refused, got: {payload}"
    );
    assert!(
        !outside.exists(),
        "a refused traversal must write nothing outside the root"
    );

    let _ = std::fs::remove_dir_all(&root);
}

/// `fetch_file` writes a destination under the configured root.
#[tokio::test]
async fn http_mcp_writes_a_fetch_file_under_the_configured_root() {
    let fake = FakeS3::start().await;
    let root = temp_dir("issue73-write-allowed-root");
    let app = app_router(state_with_local_root(&fake, &root).await);
    let session = initialize_mcp_session(&app).await;
    let text = "downloaded payload";
    let id = store_text_id(&app, &session, 90, text).await;

    let dest = root.join("downloaded.txt");
    let (status, _, body) = mcp_post(
        &app,
        &fetch_file_body(91, &id, dest.to_str().expect("path must be UTF-8")),
        Some(&session),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        payload["result"]["isError"], false,
        "a destination under the root must succeed, got: {payload}"
    );
    assert_eq!(
        std::fs::read(&dest).expect("the destination must exist"),
        text.as_bytes()
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn http_mcp_fetch_file_replaces_a_destination_symlink_not_its_target() {
    let fake = FakeS3::start().await;
    let root = temp_dir("issue336-write-symlink-root");
    let target = root.join("target.txt");
    std::fs::write(&target, b"keep me").expect("target must be writable");
    let link = root.join("link.txt");
    std::os::unix::fs::symlink(&target, &link).expect("symlink must be creatable");
    let app = app_router(state_with_local_root(&fake, &root).await);
    let session = initialize_mcp_session(&app).await;
    let text = "downloaded payload";
    let id = store_text_id(&app, &session, 92, text).await;

    let (status, _, body) = mcp_post(
        &app,
        &fetch_file_body(93, &id, link.to_str().expect("path must be UTF-8")),
        Some(&session),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let payload = sse_json(&body);
    assert_eq!(
        payload["result"]["isError"], false,
        "a destination symlink inside the root must succeed, got: {payload}"
    );
    assert_eq!(
        std::fs::read(&target).expect("the target must still exist"),
        b"keep me",
        "the rename must replace the link, not its target"
    );
    assert_eq!(
        std::fs::read(&link).expect("the link name must now be a file"),
        text.as_bytes()
    );
    assert!(
        !std::fs::symlink_metadata(&link)
            .expect("link metadata must be readable")
            .file_type()
            .is_symlink(),
        "the destination must not remain a symlink"
    );

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn download_etag_honors_if_none_match_and_changes_after_append() {
    let fake = FakeS3::start().await;
    let store_a = fake.store().await;
    let store_b = fake.store().await;
    let stored = store_a
        .store_text(b"hello", None, Some("text/plain"), Some(Ttl::days(1)))
        .await
        .expect("the paste must store");
    let meta_a = store_a
        .head_metadata(&stored.id)
        .await
        .expect("metadata must load");
    let meta_b = store_b
        .head_metadata(&stored.id)
        .await
        .expect("a second store must load the same metadata");
    assert_eq!(
        meta_a.etag(),
        meta_b.etag(),
        "the etag must survive a new store"
    );

    let app = common::app(store_a);
    let url = format!("/v1/pastes/{}", stored.id);
    let request = common::request("GET", &url, &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!body.is_empty());
    let etag = headers[header::ETAG]
        .to_str()
        .expect("etag must be ASCII")
        .to_string();

    let request = common::request("HEAD", &url, &[], Vec::new());
    let (status, head_headers, head_body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(head_headers[header::ETAG], headers[header::ETAG]);
    assert!(head_body.is_empty());

    let request = common::request("GET", &url, &[("if-none-match", etag.clone())], Vec::new());
    let (status, not_modified_headers, not_modified_body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert_eq!(not_modified_headers[header::ETAG], headers[header::ETAG]);
    assert!(not_modified_body.is_empty());

    let append_body = b" world".to_vec();
    let request = common::request(
        "POST",
        &format!("{url}/append"),
        &[("content-length", append_body.len().to_string())],
        append_body,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);

    let request = common::request("GET", &url, &[("if-none-match", etag.clone())], Vec::new());
    let (status, new_headers, new_body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(new_body, b"hello world");
    let new_etag = new_headers[header::ETAG]
        .to_str()
        .expect("etag must be ASCII")
        .to_string();
    assert_ne!(new_etag, etag, "append must change the etag");

    let store_c = fake.store().await;
    let meta_c = store_c
        .head_metadata(&stored.id)
        .await
        .expect("a third store must load segmented metadata");
    assert_eq!(
        meta_c.etag(),
        new_etag,
        "the segmented etag must survive a new store"
    );

    let request = common::request(
        "GET",
        &url,
        &[("range", "bytes=0-1".to_string()), ("if-none-match", etag)],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body, b"he");
}

#[tokio::test]
async fn patch_ttl_shortens_and_extends_the_same_paste() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"ttl body", None, Some("text/plain"), Some(Ttl::days(7)))
        .await
        .expect("the paste must store");
    let words = stored
        .words
        .clone()
        .expect("a new paste must have an alias");
    let app = common::app(store);
    let url = format!("/v1/pastes/{}", stored.id);

    let request = common::request("PATCH", &url, &[("x-ttl", "1h".to_string())], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    assert_eq!(json["id"].as_str(), Some(stored.id.as_str()));
    assert_eq!(json["words"].as_str(), Some(words.as_str()));
    let first_expiry = json["expires_at"]
        .as_str()
        .expect("expires_at must be a string")
        .to_string();
    assert!(
        (expires_in_seconds(&first_expiry) - 3_600).abs() < 60,
        "the new expiry must be about one hour away"
    );

    let request = common::request("GET", &url, &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"ttl body", "set_ttl must not change the bytes");

    let request = common::request(
        "PATCH",
        &format!("/v1/pastes/{words}"),
        &[("x-ttl-days", "30".to_string())],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    let second_expiry = json["expires_at"]
        .as_str()
        .expect("expires_at must be a string")
        .to_string();
    assert!(
        (expires_in_seconds(&second_expiry) - 30 * 86_400).abs() < 120,
        "the extension must be about 30 days away"
    );

    let request = common::request("GET", &format!("{url}/meta"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let meta = common::json_body(&body);
    assert_eq!(meta["expires_at"].as_str(), Some(second_expiry.as_str()));

    let request = common::request("PATCH", &url, &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        common::json_body(&body)["error"]
            .as_str()
            .is_some_and(|message| message.contains("TTL")),
        "a missing TTL must name the TTL requirement"
    );
}

#[tokio::test]
async fn well_known_service_description_reports_live_limits_without_auth() {
    let fake = FakeS3::start().await;
    let config = common::config_with_token(fake.config_with_caps(1_234, 5_678), "secret");
    let store = Store::from_config(config)
        .await
        .expect("the test store must build");
    let app = common::app(store);

    let request = common::request("GET", "/.well-known/dayfly.json", &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers[header::CONTENT_TYPE]
        .to_str()
        .expect("content type must be ASCII")
        .starts_with("application/json"));
    let json = common::json_body(&body);
    assert_eq!(json["name"], "dayfly");
    assert_eq!(json["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(json["mcp_endpoint"], "/mcp");
    assert_eq!(json["auth"], "bearer");
    assert_eq!(json["paste_tokens"], false);
    assert_eq!(json["expose_creator_addr"], false);
    assert_eq!(json["policy"]["inline_pdf"], true);
    assert_eq!(json["limits"]["max_text_bytes"], 1_234);
    assert_eq!(json["limits"]["max_file_bytes"], 5_678);
    assert_eq!(json["limits"]["max_paste_bytes"], 1024 * 1024 * 1024);
    assert_eq!(json["limits"]["search_max_bytes"], 64 * 1024 * 1024);
    assert_eq!(json["limits"]["search_prefix_max_bytes"], 64 * 1024 * 1024);
    assert_eq!(json["limits"]["default_ttl_seconds"], 7 * 86_400);
    assert_eq!(json["limits"]["list_default_days"], 2);
    assert_eq!(json["limits"]["max_ttl_seconds"], 3_650 * 86_400);
    assert_eq!(json["limits"]["retention_by_size"], false);
    assert_eq!(json["limits"]["retention_min_seconds"], 30 * 86_400);
    assert_eq!(json["limits"]["retention_max_seconds"], 365 * 86_400);
    let routes = json["routes"].as_array().expect("routes must be an array");
    assert!(routes
        .iter()
        .any(|route| { route["method"] == "PATCH" && route["path"] == "/v1/pastes/{random}" }));
    assert!(routes
        .iter()
        .any(|route| { route["method"] == "GET" && route["path"] == "/.well-known/dayfly.json" }));
    assert!(routes
        .iter()
        .any(|route| { route["method"] == "GET" && route["path"] == "/raw/{random}" }));
    assert!(routes
        .iter()
        .any(|route| { route["method"] == "GET" && route["path"] == "/raw/{date}/{random}" }));
}

#[tokio::test]
async fn well_known_service_description_reports_the_inline_pdf_policy() {
    let fake = FakeS3::start().await;
    let mut config = fake.config_with_caps(1_234, 5_678);
    config.inline_pdf = false;
    let store = Store::from_config(config)
        .await
        .expect("the test store must build");
    let app = common::app(store);

    let request = common::request("GET", "/.well-known/dayfly.json", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    assert_eq!(
        json["policy"]["inline_pdf"], false,
        "the service description must report the effective inline PDF policy"
    );
}

#[tokio::test]
async fn api_error_responses_carry_a_stable_code() {
    let fake = FakeS3::start().await;

    let app = common::app(fake.store().await);
    let request = common::request("GET", "/v1/pastes/2026-10-28/missing", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(common::json_body(&body)["code"], "not_found");

    let request = common::request("GET", "/v1/pastes?date=not-a-date", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(common::json_body(&body)["code"], "invalid_date");

    let config = common::config_with_token(fake.config(), "secret");
    let app = common::app(
        Store::from_config(config)
            .await
            .expect("the token store must build"),
    );
    let request = common::request("GET", "/v1/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(common::json_body(&body)["code"], "unauthorized");

    let mut config = fake.config();
    config.list_enabled = false;
    let app = common::app(
        Store::from_config(config)
            .await
            .expect("the no-list store must build"),
    );
    let request = common::request("GET", "/v1/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(common::json_body(&body)["code"], "listing_disabled");

    let app = app_router(AppState::new(fake.store().await));
    let request = common::request("GET", "/v1/nope", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(common::json_body(&body)["code"], "not_found");

    let request = common::request("POST", "/v1/pastes/2026-10-28/missing", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(common::json_body(&body)["code"], "method_not_allowed");
}

#[tokio::test]
async fn discovery_files_serve_text_without_auth_and_404_when_unset() {
    let fake = FakeS3::start().await;
    let mut config = common::config_with_token(fake.config(), "secret");
    config.robots_txt = Some(dayfly::config::TextAsset {
        bytes: Arc::from(&b"User-agent: *\nDisallow: /\n"[..]),
    });
    config.security_txt = Some(dayfly::config::TextAsset {
        bytes: Arc::from(
            &b"Contact: https://example.invalid/\nExpires: 2027-01-01T00:00:00Z\n"[..],
        ),
    });
    let store = Store::from_config(config)
        .await
        .expect("the test store must build");
    let app = common::app(store);

    for (path, expected) in [
        ("/robots.txt", &b"User-agent: *\nDisallow: /\n"[..]),
        (
            "/.well-known/security.txt",
            &b"Contact: https://example.invalid/\nExpires: 2027-01-01T00:00:00Z\n"[..],
        ),
    ] {
        let request = common::request("GET", path, &[], Vec::new());
        let (status, headers, body) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::OK, "{path} must be public");
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "text/plain; charset=utf-8",
            "{path} must be plain text"
        );
        assert_eq!(
            &body[..],
            expected,
            "{path} must serve the configured bytes"
        );
    }

    let mut empty_config = fake.config();
    empty_config.robots_txt = None;
    empty_config.security_txt = None;
    let empty_store = Store::from_config(empty_config)
        .await
        .expect("the empty test store must build");
    let empty_app = common::app(empty_store);
    for path in ["/robots.txt", "/.well-known/security.txt"] {
        let request = common::request("GET", path, &[], Vec::new());
        let (status, _, _) = common::send(&empty_app, request).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "{path} must be 404 when unset"
        );
    }
}

#[tokio::test]
async fn paste_token_control_rejects_a_bare_id_without_a_bucket_scan() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.paste_tokens = true;
    let store = Store::from_config(config)
        .await
        .expect("the token store must build");
    let stored = store
        .store_text(b"alias token", None, None, None)
        .await
        .expect("the paste must store");
    let words = stored
        .words
        .clone()
        .expect("the paste must have a word alias");
    let token = stored
        .paste_token
        .clone()
        .expect("the paste must have a token");
    let key = stored.key.clone();
    assert_eq!(
        dayfly::store::normalize_words("bare-paste-id"),
        None,
        "the bare ID must not be a word alias"
    );
    let before_direct = fake.requests().len();
    assert!(
        !store
            .verify_paste_token("bare-paste-id", &"0".repeat(32))
            .await
    );
    assert_eq!(
        fake.requests().len(),
        before_direct,
        "a direct bare-ID token check must not scan"
    );
    let app = common::app(store);
    let requests_before = fake.requests().len();

    let request = common::request(
        "DELETE",
        "/v1/pastes/bare-paste-id",
        &[("x-paste-token", "0".repeat(32))],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;

    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let new_requests = &fake.requests()[requests_before..];
    assert!(
        new_requests.is_empty(),
        "a bare ID with a wrong paste token must not scan the bucket: {new_requests:?}"
    );

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{words}"),
        &[("x-paste-token", token)],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::NO_CONTENT,
        "a word alias with a valid paste token must still delete"
    );
    assert!(
        fake.object(&key).is_none(),
        "the alias delete must remove the paste"
    );
}

#[tokio::test]
async fn paste_tokens_authorize_delete_and_patch_without_a_bearer() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.paste_tokens = true;
    let store = Store::from_config(config)
        .await
        .expect("the token store must build");
    let first = store
        .store_text(b"first", None, None, None)
        .await
        .expect("the first paste must store");
    let second = store
        .store_text(b"second", None, None, None)
        .await
        .expect("the second paste must store");
    let third = store
        .store_text(b"third", None, None, None)
        .await
        .expect("the third paste must store");
    let first_token = first.paste_token.clone().expect("the first token");
    let second_token = second.paste_token.clone().expect("the second token");
    let third_token = third.paste_token.clone().expect("the third token");
    let second_key = second.key.clone();
    let app = common::app(store);

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", second.id),
        &[("x-paste-token", "0".repeat(32))],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(
        fake.object(&second_key).is_some(),
        "a wrong token must keep the paste"
    );

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", second.id),
        &[],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(
        fake.object(&second_key).is_some(),
        "a missing token must keep the paste"
    );

    let request = common::request(
        "PATCH",
        &format!("/v1/pastes/{}", second.id),
        &[
            ("x-ttl", "1h".to_string()),
            ("x-paste-token", third_token.clone()),
        ],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "a token for another paste must not change the expiry"
    );

    let request = common::request(
        "PATCH",
        &format!("/v1/pastes/{}", second.id),
        &[("x-ttl", "1h".to_string()), ("x-paste-token", second_token)],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let json = common::json_body(&body);
    let seconds = expires_in_seconds(json["expires_at"].as_str().unwrap());
    assert!(
        (3_500..=3_700).contains(&seconds),
        "the token must allow a one-hour expiry, got {seconds}"
    );

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", first.id),
        &[("x-paste-token", first_token)],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(
        fake.object(&first.key).is_none(),
        "the correct token must delete the paste"
    );
}

#[tokio::test]
async fn a_paste_token_is_absent_from_upload_and_meta_responses_when_off() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let app = common::app(store);

    let body = b"off json".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[content_length(body.len())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    assert!(
        json.get("paste_token").is_none(),
        "the default response must omit the token: {json}"
    );

    let body = b"off plain".to_vec();
    let request = common::request("POST", "/upload", &[content_length(body.len())], body);
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(
        !headers.contains_key("x-paste-token"),
        "the default plain response must omit the token header"
    );
}

#[tokio::test]
async fn a_paste_token_appears_once_in_json_and_plain_upload_responses() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_paste_tokens().await;
    let app = common::app(store);

    let body = b"token json".to_vec();
    let request = common::request(
        "POST",
        "/upload?format=json",
        &[content_length(body.len())],
        body,
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let json = common::json_body(&body);
    let token = json["paste_token"]
        .as_str()
        .expect("the JSON response must carry the token")
        .to_string();
    assert_eq!(token.len(), 32);
    let id = json["id"].as_str().expect("the id must be a string");

    let request = common::request("GET", &format!("/v1/pastes/{id}/meta"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let meta = common::json_body(&body);
    assert!(
        meta.get("paste_token").is_none(),
        "the meta response must not return the token: {meta}"
    );
    assert!(
        !String::from_utf8_lossy(&body).contains(&token),
        "the meta response must not leak the token"
    );
    assert!(
        !String::from_utf8_lossy(&body).contains("paste-token-sha256"),
        "the meta response must not leak the hash"
    );

    let body = b"token plain".to_vec();
    let request = common::request("POST", "/upload", &[content_length(body.len())], body);
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let plain_token = headers
        .get("x-paste-token")
        .and_then(|value| value.to_str().ok())
        .expect("the plain response must carry the token header")
        .to_string();
    assert_eq!(plain_token.len(), 32);
    let plain_id = id_from_plain_url(&body);

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{plain_id}"),
        &[("x-paste-token", plain_token)],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{id}"),
        &[("x-paste-token", token)],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn a_bearer_token_stays_universal_and_a_paste_token_authorizes_append() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.paste_tokens = true;
    config.http_bearer_token = Some("secret".to_string());
    let store = Store::from_config(config)
        .await
        .expect("the bearer and token store must build");
    let bearer_paste = store
        .store_text(b"bearer", None, None, None)
        .await
        .expect("the bearer paste must store");
    let token_paste = store
        .store_text(b"token", None, None, None)
        .await
        .expect("the token paste must store");
    let token = token_paste.paste_token.clone().expect("the paste token");
    let app = common::app(store);

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append", token_paste.id),
        &[
            ("authorization", "Bearer secret".to_string()),
            ("content-length", "1".to_string()),
        ],
        b"x".to_vec(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);

    let request = common::request(
        "POST",
        &format!("/v1/pastes/{}/append", token_paste.id),
        &[
            ("x-paste-token", token.clone()),
            ("content-length", "1".to_string()),
        ],
        b"y".to_vec(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "an append must accept the paste token"
    );

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", bearer_paste.id),
        &[("authorization", "Bearer secret".to_string())],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let request = common::request(
        "DELETE",
        &format!("/v1/pastes/{}", token_paste.id),
        &[("x-paste-token", token)],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn the_human_delete_form_does_not_bypass_paste_tokens() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.paste_tokens = true;
    let store = Store::from_config(config)
        .await
        .expect("the token store must build");
    let stored = store
        .store_text(b"ui delete", None, None, None)
        .await
        .expect("the paste must store");
    let key = stored.key.clone();
    let app = common::app(store);

    let body = format!("id={}", stored.id).into_bytes();
    let request = common::request(
        "POST",
        "/ui/delete",
        &[
            (
                "content-type",
                "application/x-www-form-urlencoded".to_string(),
            ),
            ("host", "localhost".to_string()),
            ("origin", "http://localhost".to_string()),
            content_length(body.len()),
        ],
        body,
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(
        fake.object(&key).is_some(),
        "the UI must not delete without a token"
    );
}

#[tokio::test]
async fn multipart_missing_file_reports_invalid_request() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "missing-file";
    let body = common::multipart_fields_only(boundary, &[("title", "no file")]);
    let headers = [
        (
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        ),
        ("content-length", body.len().to_string()),
    ];
    let request = common::request("POST", "/upload?format=json", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let value = common::json_body(&body);
    assert_eq!(value["code"], "invalid_request");
}

#[tokio::test]
async fn multipart_media_type_is_case_insensitive() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "mixed-case";
    let body = common::multipart_body(
        boundary,
        Some("note.txt"),
        Some("text/plain"),
        b"hello case",
        &[],
    );
    let headers = [
        (
            "content-type",
            format!("MuLtIpArT/FoRm-DaTa; boundary={boundary}"),
        ),
        ("content-length", body.len().to_string()),
    ];
    let request = common::request("POST", "/upload?format=json", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&body)
    );
    let value = common::json_body(&body);
    assert_eq!(value["filename"], "note.txt");
}
