//! Human web handler integration tests, in process through the axum router.

mod common;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{header, StatusCode};
use chrono::{Duration, Utc};
use common::FakeS3;
use dayfly::config::{Favicon, TextAsset};
use dayfly::http::{app_router, AppState, MULTIPART_METADATA_MAX_BYTES};
use dayfly::store::Store;

const TEST_HOST: &str = "localhost";
const TEST_ORIGIN: &str = "http://localhost";

fn form_headers(body_len: usize) -> Vec<(&'static str, String)> {
    vec![
        ("host", TEST_HOST.to_string()),
        ("origin", TEST_ORIGIN.to_string()),
        (
            "content-type",
            "application/x-www-form-urlencoded".to_string(),
        ),
        ("content-length", body_len.to_string()),
    ]
}

/// Percent-encode only the non-alphanumeric bytes, so an ASCII form body
/// stays close to the decoded size.
fn text_form_body(text: &str) -> Vec<u8> {
    let mut body = String::from("text=");
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() {
            body.push(byte as char);
        } else {
            body.push_str(&format!("%{byte:02X}"));
        }
    }
    body.into_bytes()
}

fn multipart_headers(boundary: &str, body_len: usize) -> Vec<(&'static str, String)> {
    vec![
        ("host", TEST_HOST.to_string()),
        ("origin", TEST_ORIGIN.to_string()),
        (
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        ),
        ("content-length", body_len.to_string()),
    ]
}

fn html_text(body: &[u8]) -> String {
    String::from_utf8_lossy(body).into_owned()
}

/// Return the text content of the first `<pre>` element in a page.
///
/// The helper strips tags and decodes the entities that the page writes.
/// It lets a test assert the copy and `textContent` invariant directly.
fn pre_text(page: &str) -> String {
    let open = page
        .find("<pre")
        .expect("the page must render a pre element");
    let start = open + page[open..].find('>').expect("the pre tag must close") + 1;
    let end = start + page[start..].find("</pre>").expect("the pre must close");
    let mut text = String::new();
    let mut in_tag = false;
    for ch in page[start..end].chars() {
        match ch {
            '<' => in_tag = true,
            '>' => in_tag = false,
            _ if !in_tag => text.push(ch),
            _ => {}
        }
    }
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&amp;", "&")
}

fn id_from_redirect(headers: &axum::http::HeaderMap) -> String {
    let location = headers[header::LOCATION]
        .to_str()
        .expect("redirect must carry a UTF-8 Location header");
    let prefix = "/view/";
    let id = location
        .strip_prefix(prefix)
        .unwrap_or_else(|| panic!("unexpected redirect target: {location}"));
    assert!(!id.is_empty(), "redirect must name a paste id");
    id.to_string()
}

fn future_metadata(size: usize) -> Vec<(String, String)> {
    common::stored_metadata(
        &(Utc::now() + Duration::days(2)).to_rfc3339(),
        "text/plain",
        size,
        "abc",
    )
}

#[tokio::test]
async fn index_page_renders_the_combined_form_and_the_default_ttl() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);

    let request = common::request("GET", "/", &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers[header::CONTENT_TYPE]
        .to_str()
        .unwrap()
        .starts_with("text/html"));
    let page = html_text(&body);
    assert!(page.contains("action=\"/ui/create\""));
    assert!(page.contains("enctype=\"multipart/form-data\""));
    assert!(page.contains("id=\"dropzone\""));
    assert!(page.contains("id=\"file-status\""));
    assert!(
        page.contains("id=\"file-status\" aria-live=\"polite\" aria-atomic=\"true\""),
        "the file status must announce changes: {page}"
    );
    assert!(
        page.contains("aria-label=\"Choose a file\""),
        "the file input needs a short accessible name: {page}"
    );
    assert!(
        page.contains(".dropzone:focus-within"),
        "the drop zone needs a keyboard focus state: {page}"
    );
    assert!(page.contains("id=\"clear-file\""));
    assert!(page.contains("data-max-file-bytes=\"1073741824\""));
    assert!(page.contains("Max file size: 1 GiB"));
    assert!(page.contains("File is too large"));
    assert!(page.contains("name=\"file\""));
    assert!(page.contains("name=\"text\""));
    assert!(page.contains("name=\"filename\""));
    assert!(page.contains("name=\"ttl_days\""));
    let ttl_at = page.find("name=\"ttl_days\"").expect("TTL selector");
    let file_at = page.find("name=\"file\"").expect("file input");
    assert!(
        ttl_at < file_at,
        "the TTL field must precede the file field"
    );
    let text_at = page.find("name=\"text\"").expect("text field");
    assert!(
        text_at < file_at,
        "the text field must precede the file field"
    );
    let filename_at = page.find("name=\"filename\"").expect("filename field");
    assert!(
        ttl_at < filename_at,
        "the TTL field must precede the filename field"
    );
    assert!(page.contains("<option value=\"7\" selected>7 days</option>"));
    assert!(page.contains("The selector uses whole days"));
    assert!(
        page.contains("class=\"hint\" title=\"The selector uses whole days."),
        "the TTL note must move into a tooltip by the selector: {page}"
    );
    assert!(
        !page.contains("<p class=\"muted\">The selector uses whole days."),
        "the TTL note must not stay in a paragraph: {page}"
    );
    assert!(page.contains("~/dayfly $"));
    assert!(page.contains("href=\"/.well-known/dayfly.json\""));
    assert!(page.contains("&copy; 2026 suorcd"));
    assert!(
        page.contains("<a href=\"/\" class=\"active\" aria-current=\"page\">new paste</a>"),
        "the current page must be marked in the nav: {page}"
    );
    assert!(
        !page.contains("<h1>New paste</h1>"),
        "the page title must not repeat the nav link: {page}"
    );
    assert!(
        !page.contains("<h2>Paste or upload</h2>"),
        "the form must not repeat a section heading: {page}"
    );
    assert!(
        page.contains("<title>New paste — dayfly</title>"),
        "the page title must use the product name: {page}"
    );
    assert!(
        page.contains("<footer>dayfly — internal use only"),
        "the footer must use the product name: {page}"
    );
}

#[tokio::test]
async fn new_paste_page_offers_global_and_form_shortcuts() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let request = common::request("GET", "/", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);

    assert!(
        page.contains(
            "<aside id=\"shortcut-help\" class=\"shortcut-help\" \
             aria-labelledby=\"shortcut-help-title\" hidden>"
        ),
        "the page must render the hidden shortcut help pane: {page}"
    );
    assert!(
        page.contains("id=\"shortcut-help-open\"")
            && page.contains("aria-controls=\"shortcut-help\""),
        "the header must offer a shortcut help button: {page}"
    );
    assert!(page.contains("Keyboard shortcuts"));
    assert!(page.contains("Show or close this help pane"));
    assert!(page.contains("<kbd>g</kbd> <kbd>n</kbd>"));
    assert!(page.contains("Open the new paste page"));
    assert!(page.contains("Create the paste"));
    assert!(
        page.contains("<kbd>Ctrl</kbd>") && page.contains("<kbd>Cmd</kbd>"),
        "the create shortcut must list both Ctrl and Cmd: {page}"
    );
    assert!(
        !page.contains("Open the selected paste"),
        "the new paste help must not list list-page shortcuts: {page}"
    );
    assert!(
        page.contains("document.addEventListener('keydown'")
            && page.contains("inTextField(event.target)"),
        "the page must load the shared keyboard handler and ignore text fields: {page}"
    );
}

#[tokio::test]
async fn list_page_offers_row_motion_shortcuts() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    store
        .store_text(b"row text", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);
    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);

    assert!(
        page.contains("<tr class=\"paste-row\">"),
        "each paste row must be marked for keyboard selection: {page}"
    );
    assert!(page.contains("Open the selected paste"));
    assert!(page.contains("Focus the search field"));
    assert!(page.contains("Select the next or previous paste"));
    assert!(page.contains("Select the first or last paste"));
    assert!(
        page.contains("<dt><kbd>d</kbd> <kbd>d</kbd></dt><dd>Delete the selected paste</dd>"),
        "the list help must list the dd delete shortcut: {page}"
    );
    assert!(
        page.contains("querySelectorAll('tr.paste-row')"),
        "the shortcut script must find the paste rows: {page}"
    );
    assert!(
        page.contains("event.key === 'd' && listPage")
            && page.contains("startPending('d')")
            && page.contains("deleteSelectedRow"),
        "the shortcut script must wire dd to the selected row delete form: {page}"
    );
    assert!(
        !page.contains("Copy the paste content"),
        "the list help must not list view-page shortcuts: {page}"
    );
}

#[tokio::test]
async fn view_page_offers_in_paste_find() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let text = store
        .store_text(b"alpha beta alpha", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);
    let request = common::request("GET", &format!("/view/{}", text.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);

    assert!(
        page.contains("<div class=\"find-bar\" id=\"find-bar\" hidden>"),
        "the page must render a hidden find bar: {page}"
    );
    assert!(page.contains("id=\"find-input\""));
    assert!(page.contains("id=\"find-status\""));
    assert!(page.contains("id=\"find-next\""));
    assert!(page.contains("id=\"find-prev\""));
    assert!(page.contains("Find in the paste"));
    assert!(page.contains("Go to the next or previous match"));
    assert!(
        page.contains("document.createTreeWalker")
            && page.contains("CSS.highlights")
            && page.contains("findForm.addEventListener('submit'")
            && page.contains("runFind(findInput.value)"),
        "the page must wire in-paste find without DOM replacement: {page}"
    );
    assert!(
        !page.contains("innerHTML"),
        "in-paste find must not rewrite the paste HTML: {page}"
    );
}

#[tokio::test]
async fn view_page_command_mode_supports_syntax_and_navigation() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let text = store
        .store_text(b"fn main() {}\n", Some("main.rs"), Some("text/plain"), None)
        .await
        .expect("code must store");
    let app = common::app(store);
    let request = common::request("GET", &format!("/view/{}", text.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);

    assert!(page.contains("<kbd>:set syntax &lt;language&gt;</kbd>"));
    assert!(page.contains("Set the syntax highlighter"));
    assert!(page.contains("<kbd>:new</kbd>"));
    assert!(page.contains("<kbd>:pastes</kbd>"));
    assert!(page.contains("<kbd>:raw</kbd>"));
    assert!(page.contains("Open the raw paste"));
    assert!(
        page.contains("url.searchParams.set('syntax'")
            && page.contains("command === 'pastes'")
            && page.contains("command === 'raw'"),
        "the command handler must implement syntax and navigation commands: {page}"
    );
}

#[tokio::test]
async fn view_page_command_mode_has_a_hidden_bar_and_help() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let text = store
        .store_text(b"view text", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);
    let request = common::request("GET", &format!("/view/{}", text.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);

    assert!(
        page.contains("<div class=\"command-bar\" id=\"command-bar\" hidden>"),
        "the page must render a hidden command bar: {page}"
    );
    assert!(page.contains("id=\"command-input\""));
    assert!(page.contains("id=\"command-status\""));
    assert!(page.contains("Open command mode"));
    assert!(page.contains("<kbd>:set number</kbd>"));
    assert!(page.contains("Show line numbers"));
    assert!(page.contains("<kbd>:set nonumber</kbd>"));
    assert!(page.contains("Hide line numbers"));
    assert!(page.contains("<kbd>:set wrap</kbd>"));
    assert!(page.contains("Wrap long lines"));
    assert!(page.contains("<kbd>:set nowrap</kbd>"));
    assert!(page.contains("Do not wrap long lines"));
    assert!(
        page.contains("commandForm.addEventListener('submit'")
            && page.contains("runCommand(commandInput.value)")
            && page.contains("history.replaceState"),
        "the page must wire the command mode actions: {page}"
    );
}

#[tokio::test]
async fn view_query_wrap_sets_the_pre_class() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"one long line", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(html_text(&body).contains("<pre>one long line</pre>"));

    let request = common::request(
        "GET",
        &format!("/view/{}?wrap=on", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html_text(&body).contains("<pre class=\"wrap\">one long line</pre>"),
        "wrap=on must add the wrap class"
    );

    let request = common::request(
        "GET",
        &format!("/view/{}?line_numbers=on&wrap=off", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("<pre class=\"numbered nowrap\">"),
        "wrap=off must keep the nowrap class with line numbers: {page}"
    );
}

#[tokio::test]
async fn view_page_offers_action_shortcuts() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let text = store
        .store_text(b"view text", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);
    let request = common::request("GET", &format!("/view/{}", text.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);

    assert!(page.contains("Copy the paste content"));
    assert!(page.contains("Copy the paste link"));
    assert!(page.contains("Open or close the metadata panel"));
    assert!(page.contains("Open the raw paste"));
    assert!(
        !page.contains("Open the selected paste"),
        "the view help must not list list-page shortcuts: {page}"
    );
}

#[tokio::test]
async fn new_paste_page_autofocuses_the_text_area() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let request = common::request("GET", "/", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);

    let start = page
        .find("<textarea")
        .expect("the page must render a text area");
    let end = start + page[start..].find('>').expect("the text area must close");
    let tag = &page[start..end];
    assert!(
        tag.split_ascii_whitespace().any(|part| part == "autofocus"),
        "the text area must take focus on load: {tag}"
    );
}

#[tokio::test]
async fn index_page_paste_selects_a_clipboard_file_for_upload() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let request = common::request("GET", "/", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);

    assert!(
        page.contains("Drop or paste a file"),
        "the drop zone must offer a clipboard paste: {page}"
    );
    assert!(
        page.contains("document.addEventListener('paste'"),
        "the page must listen for a clipboard paste: {page}"
    );
    assert!(
        page.contains("event.clipboardData"),
        "the paste handler must read the clipboard: {page}"
    );
    assert!(
        page.contains("kind === 'file'"),
        "the paste handler must take a clipboard file: {page}"
    );
    assert!(
        page.contains("event.preventDefault()"),
        "a clipboard file must not also paste as text: {page}"
    );
    assert!(
        page.contains("if (!file) return;"),
        "a text-only clipboard must keep the default paste: {page}"
    );
}

#[tokio::test]
async fn disabled_listing_renders_the_turned_off_page() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.list_enabled = false;
    let store = Store::from_config(config)
        .await
        .expect("fake S3 config must build without network access");
    let app = common::app(store);

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let page = html_text(&body);
    assert!(
        page.contains("Listing is turned off on this instance."),
        "the page must say listing is off: {page}"
    );
}

#[tokio::test]
async fn ttl_selector_uses_the_configured_choices() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.default_ttl_days = 1;
    config.ttl_choices = vec![1, 2, 3];
    let store = Store::from_config(config)
        .await
        .expect("fake S3 config must build without network access");
    let app = common::app(store);

    let request = common::request("GET", "/", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    for days in [1, 2, 3] {
        assert!(
            page.contains(&format!("<option value=\"{days}\"")),
            "missing TTL choice {days}: {page}"
        );
    }
    assert!(
        !page.contains("<option value=\"7\""),
        "the default choices must not appear: {page}"
    );
}

#[tokio::test]
async fn configured_footer_replaces_the_internal_use_text() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.site_name = Some("dayfly".to_string());
    config.contact = Some("abuse@example.com".to_string());
    config.aup_url = Some("https://example.com/aup".to_string());
    let store = Store::from_config(config)
        .await
        .expect("fake S3 config must build without network access");
    let app = common::app(store);

    let request = common::request("GET", "/", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(!page.contains("internal use only"), "{page}");
    assert!(
        page.contains(
            "<footer>dayfly · <a href=\"mailto:abuse@example.com\">abuse@example.com</a>"
        ),
        "the configured footer must show the site name and contact: {page}"
    );
    assert!(
        page.contains("<a href=\"https://example.com/aup\">acceptable use</a>"),
        "the configured footer must link the acceptable-use page: {page}"
    );
}

#[tokio::test]
async fn index_page_shows_curl_examples_for_the_request_base() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.trusted_proxies = vec!["10.0.0.0/8".parse().expect("proxy CIDR must parse")];
    let app = common::app(store);
    let mut request = common::request(
        "GET",
        "/",
        &[
            ("host", "dayfly.test".to_string()),
            ("x-forwarded-proto", "https".to_string()),
        ],
        Vec::new(),
    );
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([10, 0, 0, 5], 40000))));
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("BASE=https://dayfly.test"),
        "the hint must use the request base URL: {page}"
    );
    assert!(
        page.contains("<details class=\"cli-hint\"><summary>cli</summary>"),
        "the hint must collapse under a cli summary: {page}"
    );
    assert!(
        page.contains("curl -sS --data-binary @note.txt &quot;$BASE/upload&quot;"),
        "the text example is missing: {page}"
    );
    assert!(
        page.contains("cat error.log | curl -sS --data-binary @- &quot;$BASE/upload&quot;"),
        "the stdin example is missing: {page}"
    );
    assert!(
        page.contains(
            "curl -sS --data-binary @report.pdf -H &quot;X-Filename: report.pdf&quot; \
             &quot;$BASE/upload&quot;"
        ),
        "the file example is missing: {page}"
    );
    assert!(
        page.contains(
            "curl -sS -H &quot;Accept: application/json&quot; -H &quot;X-TTL: 1h&quot; \
             --data-binary @note.txt &quot;$BASE/upload&quot;"
        ),
        "the JSON and TTL example is missing: {page}"
    );
    assert!(
        !page.contains("Authorization:"),
        "a page without a configured token must not show the header: {page}"
    );
}

#[tokio::test]
async fn index_page_curl_examples_carry_the_bearer_placeholder() {
    const TOKEN: &str = "index-page-secret-token";
    let fake = FakeS3::start().await;
    let mut config = common::config_with_token(fake.config(), TOKEN);
    config.public_base_url = Some("http://dayfly.test".to_string());
    let store = Store::from_config(config)
        .await
        .expect("the store must build without network access");
    let app = common::app(store);
    let request = common::request(
        "GET",
        "/",
        &[
            ("host", "dayfly.test".to_string()),
            ("authorization", format!("Bearer {TOKEN}")),
        ],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains(
            "curl -sS -H &quot;Authorization: Bearer $DAYFLY_HTTP_BEARER_TOKEN&quot; \
             --data-binary @note.txt &quot;$BASE/upload&quot;"
        ),
        "the example must carry the bearer placeholder: {page}"
    );
    assert!(
        !page.contains(TOKEN),
        "the configured token must not reach the page: {page}"
    );
}

#[tokio::test]
async fn index_page_hides_the_curl_examples_from_an_untrusted_peer() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let request = common::request(
        "GET",
        "/",
        &[(
            "host",
            "evil.example\"><script>alert(1)</script>".to_string(),
        )],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        !page.contains("evil.example"),
        "a forged host from an untrusted peer must not reach the page: {page}"
    );
    assert!(
        !page.contains("<details class=\"cli-hint\">"),
        "the page must show no curl examples without a trusted base: {page}"
    );
    assert!(
        !page.contains("<script>alert(1)</script>"),
        "the base URL must not inject markup: {page}"
    );
}

#[tokio::test]
async fn index_page_escapes_the_base_url_in_the_curl_examples() {
    let fake = FakeS3::start().await;
    let mut store = fake.store().await;
    store.config.trusted_proxies = vec!["10.0.0.0/8".parse().expect("proxy CIDR must parse")];
    let app = common::app(store);
    let mut request = common::request(
        "GET",
        "/",
        &[(
            "host",
            "evil.example\"><script>alert(1)</script>".to_string(),
        )],
        Vec::new(),
    );
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([10, 0, 0, 5], 40000))));
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("BASE=http://evil.example&quot;&gt;&lt;script&gt;"),
        "the base URL must be escaped: {page}"
    );
    assert!(
        !page.contains("<script>alert(1)</script>"),
        "the base URL must not inject markup: {page}"
    );
}

#[tokio::test]
async fn index_page_groups_optional_fields_and_hides_the_file_precedence_note() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let request = common::request("GET", "/", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);

    assert!(
        page.contains("<label>Keep for <select name=\"ttl_days\">"),
        "the TTL selector must stay on the Keep for line: {page}"
    );
    assert!(
        page.contains(".optional-bar{display:grid;grid-template-columns:1fr auto;align-items:center;gap:.5rem;margin-bottom:1rem}"),
        "the whole Keep for line must break before the panel: {page}"
    );
    let ttl_at = page.find("name=\"ttl_days\"").expect("the TTL selector");
    let toggle_at = page
        .find("id=\"optional-toggle\"")
        .unwrap_or_else(|| panic!("the optional toggle is missing: {page}"));
    let label_at = page
        .find("<label for=\"optional-toggle\" class=\"optional-label\">More details</label>")
        .unwrap_or_else(|| panic!("the more-details label is missing: {page}"));
    let panel_at = page
        .find("<div class=\"optional-panel\">")
        .unwrap_or_else(|| panic!("the optional panel is missing: {page}"));
    assert!(
        ttl_at < toggle_at && toggle_at < label_at && label_at < panel_at,
        "the More details toggle must sit on the same row as Keep for, before the panel"
    );
    for field in ["name=\"filename\"", "name=\"title\"", "name=\"tags\""] {
        let at = page
            .find(field)
            .unwrap_or_else(|| panic!("missing optional field {field}"));
        assert!(panel_at < at, "{field} must be inside the optional panel");
    }
    assert!(
        page.contains(".optional-toggle:checked ~ .optional-panel{display:block}"),
        "the More details toggle must open the panel: {page}"
    );
    assert!(
        page.contains(".optional-label::before{content:\"▶ \"}"),
        "the More details label must use the same collapse marker: {page}"
    );
    let badge_at = page
        .find("id=\"file-status\"")
        .expect("the file status badge");
    let limit_at = page
        .find("Max file size: 1 GiB.")
        .expect("the max file size note");
    let dropzone_end = badge_at
        + page[badge_at..]
            .find("</label>")
            .expect("the drop zone end");
    assert!(
        badge_at < limit_at && limit_at < dropzone_end,
        "the max file size note must sit inside the drop zone, under the status"
    );
    assert!(
        page.contains(".dropzone.compact .badge{align-self:center;text-align:center}"),
        "the file status must be centered in the drop zone: {page}"
    );
    assert!(
        page.contains("id=\"file-precedence\" hidden"),
        "the precedence note must start hidden: {page}"
    );
    assert!(
        page.contains("A selected file takes precedence and disables the text fields."),
        "the precedence note must still exist"
    );
    assert!(
        page.contains("precedence.hidden ="),
        "the script must toggle the precedence note"
    );
}

#[tokio::test]
async fn index_page_selects_a_default_outside_the_fixed_list() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.default_ttl_days = 2;
    let store = Store::from_config(config)
        .await
        .expect("the store must build without network access");
    let app = common::app(store);

    let request = common::request("GET", "/", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("<option value=\"2\" selected>2 days</option>"),
        "the configured default must be selected: {page}"
    );
    assert_eq!(
        page.matches("<option value=\"2\" selected>2 days</option>")
            .count(),
        1,
        "the combined form must select the configured default"
    );
}

#[tokio::test]
async fn text_submit_rejects_zero_ttl_days() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let form = b"text=hello&ttl_days=0".to_vec();

    let request = common::request("POST", "/ui/text", &form_headers(form.len()), form);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a zero TTL must not create an expired paste, got: {}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn text_submit_creates_a_paste_and_redirects_to_the_view() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let form = b"text=hello+world&filename=note.txt&ttl_days=1".to_vec();

    let request = common::request("POST", "/ui/text", &form_headers(form.len()), form);
    let (status, headers, _body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let id = id_from_redirect(&headers);
    assert_eq!(
        headers[header::LOCATION].to_str().unwrap(),
        format!("/view/{id}")
    );

    let request = common::request("GET", &format!("/view/{id}"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(html_text(&body).contains(&id));

    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("the paste must be stored");
    assert_eq!(object.body, b"hello world");
    assert_eq!(
        object.metadata.get("filename").map(String::as_str),
        Some("note%2Etxt")
    );
    assert_eq!(
        object.metadata.get("ttl-days").map(String::as_str),
        Some("1")
    );
}

#[tokio::test]
async fn text_submit_accepts_a_paste_above_the_axum_default_limit() {
    let fake = FakeS3::start().await;
    let cap = 3 * 1024 * 1024;
    let app = common::app(fake.store_with_caps(cap, 1024 * 1024 * 1024).await);
    let text = "a".repeat(2 * 1024 * 1024 + 1);
    let body = text_form_body(&text);

    let request = common::request("POST", "/ui/text", &form_headers(body.len()), body);
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "a paste above 2 MiB but below the text cap must succeed: {}",
        html_text(&body)
    );
    let id = id_from_redirect(&headers);
    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("the paste must be stored");
    assert_eq!(object.body, text.as_bytes());
}

#[tokio::test]
async fn text_submit_accepts_url_encoded_non_ascii_above_the_default_limit() {
    let fake = FakeS3::start().await;
    let cap = 3 * 1024 * 1024;
    let app = common::app(fake.store_with_caps(cap, 1024 * 1024 * 1024).await);
    // 2.4 MiB decoded, 7.2 MiB after percent-encoding.
    let text = "é".repeat(1_200_000);
    let body = text_form_body(&text);
    assert!(body.len() > 2 * 1024 * 1024);

    let request = common::request("POST", "/ui/text", &form_headers(body.len()), body);
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "encoded text above 2 MiB but below the cap must succeed: {}",
        html_text(&body)
    );
    let id = id_from_redirect(&headers);
    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("the paste must be stored");
    assert_eq!(object.body, text.as_bytes());
}

#[tokio::test]
async fn text_submit_over_the_configured_cap_returns_413_without_storing() {
    let fake = FakeS3::start().await;
    let cap = 1024 * 1024;
    let app = common::app(fake.store_with_caps(cap, 1024 * 1024 * 1024).await);
    let text = "a".repeat(1024 * 1024 + 1);
    let body = text_form_body(&text);

    let request = common::request("POST", "/ui/text", &form_headers(body.len()), body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(
        html_text(&body).contains("payload too large"),
        "the error page must name the size limit"
    );
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn text_submit_over_cap_returns_413_error_page() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_caps(5, 1024).await);
    let form = b"text=123456".to_vec();

    let request = common::request("POST", "/ui/text", &form_headers(form.len()), form);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let page = html_text(&body);
    assert!(page.contains("payload too large"));
    assert!(!page.contains("/v1/pastes/"));
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn create_submit_creates_a_file_with_form_ttl() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);

    let request = common::request("GET", "/", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let rendered = html_text(&body);
    let create_form = rendered
        .split("action=\"/ui/create\"")
        .nth(1)
        .expect("the combined form must be rendered");
    let ttl_position = create_form
        .find("name=\"ttl_days\"")
        .expect("the combined form must render the TTL selector");
    let file_position = create_form
        .find("name=\"file\"")
        .expect("the combined form must render the file input");
    assert!(
        ttl_position < file_position,
        "the TTL selector must come before the file input, so the handler reads it: {create_form}"
    );

    let boundary = "web-boundary";
    let body = common::multipart_body(
        boundary,
        Some("report.txt"),
        Some("text/plain"),
        b"file body",
        &[("ttl_days", "3")],
    );
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, response_headers, _body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let id = id_from_redirect(&response_headers);
    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("the upload must be stored");
    assert_eq!(object.body, b"file body");
    assert_eq!(
        object.metadata.get("filename").map(String::as_str),
        Some("report%2Etxt")
    );
    assert_eq!(
        object.metadata.get("ttl-days").map(String::as_str),
        Some("3")
    );
}

#[tokio::test]
async fn create_submit_creates_a_text_paste_with_filename_and_ttl() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "web-create-text";
    let body = common::multipart_fields_only(
        boundary,
        &[
            ("ttl_days", "1"),
            ("text", "hello world"),
            ("filename", "note.txt"),
        ],
    );
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, response_headers, _body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let id = id_from_redirect(&response_headers);
    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("the text must be stored");
    assert_eq!(object.body, b"hello world");
    assert_eq!(
        object.metadata.get("filename").map(String::as_str),
        Some("note%2Etxt")
    );
    assert_eq!(
        object.metadata.get("ttl-days").map(String::as_str),
        Some("1")
    );
}

#[tokio::test]
async fn create_submit_stores_a_title_and_tags_and_list_filters_on_them() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "web-create-title";
    let body = common::multipart_fields_only(
        boundary,
        &[
            ("ttl_days", "1"),
            ("title", "Build log"),
            ("tags", "ops,build"),
            ("text", "hello world"),
        ],
    );
    let headers = multipart_headers(boundary, body.len());
    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, response_headers, _body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let id = id_from_redirect(&response_headers);
    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("the text must be stored");
    assert_eq!(
        object.metadata.get("title").map(String::as_str),
        Some("Build%20log")
    );
    assert_eq!(
        object.metadata.get("tags").map(String::as_str),
        Some("[\"ops\",\"build\"]")
    );

    let request = common::request("GET", "/pastes?q=build", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains("Build log"));
    assert!(page.contains(&id));

    let request = common::request("GET", "/pastes?q=missing", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(!page.contains("Build log"));

    let request = common::request("GET", &format!("/view/{id}"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains("Build log"));
    assert!(page.contains("ops, build"));
}

#[tokio::test]
async fn favicon_route_serves_the_configured_bytes() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.favicon = Some(dayfly::config::Favicon {
        bytes: std::sync::Arc::from(&b"\x00\x00\x01\x00icon"[..]),
        content_type: "image/x-icon",
    });
    let store = Store::from_config(config)
        .await
        .expect("the store must build without network access");
    let app = common::app(store);

    let request = common::request("GET", "/favicon.ico", &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_TYPE], "image/x-icon");
    assert_eq!(body, b"\x00\x00\x01\x00icon");

    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let request = common::request("GET", "/favicon.ico", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        body.is_empty(),
        "an unset favicon must not return the HTML error page"
    );
}

#[tokio::test]
async fn unknown_routes_and_methods_render_error_pages() {
    let fake = FakeS3::start().await;
    let app = common::full_app(fake.store().await);

    let request = common::request("GET", "/does-not-exist", &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/html"),
        "an unknown page must return the HTML error page"
    );
    let page = html_text(&body);
    assert!(
        page.contains("/does-not-exist"),
        "the page must name the path"
    );
    assert!(page.contains("href=\"/\""), "the page must link home");
    assert!(
        page.contains("class=\"not-found-code\">404"),
        "the page must carry the 404 treatment: {page}"
    );
    assert!(
        page.contains("Sector not found"),
        "the page must carry the themed heading: {page}"
    );

    let request = common::request("POST", "/", &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert!(
        headers[header::ALLOW].to_str().unwrap().contains("GET"),
        "the 405 must keep the Allow header"
    );
    assert!(html_text(&body).contains("Method not allowed"));

    let request = common::request("GET", "/v1/does-not-exist", &[], Vec::new());
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("application/json"),
        "an unknown API path must return JSON"
    );
    assert!(String::from_utf8_lossy(&body).contains("not found"));
}

#[tokio::test]
async fn create_submit_redirects_to_the_words_when_enabled() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_show_words(true).await);
    let boundary = "web-create-words";
    let body =
        common::multipart_fields_only(boundary, &[("ttl_days", "1"), ("text", "word redirect")]);
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, response_headers, _body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let location = response_headers[header::LOCATION].to_str().unwrap();
    let alias = location.strip_prefix("/view/").expect("view redirect");
    assert!(
        !alias.contains('/'),
        "the redirect must use the alias, not the date/id: {location}"
    );
    let alias_object = fake
        .object(&format!("words/{alias}"))
        .expect("the alias object must exist");
    let target = String::from_utf8(alias_object.body.clone()).expect("alias body is UTF-8");
    assert!(target.starts_with("pastes/"));

    let request = common::request("GET", location, &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains(&format!("<h1>{alias}</h1>")));
    assert!(page.contains(&format!(
        "<a class=\"button\" href=\"/raw/{alias}\">Raw</a>"
    )));
}

#[tokio::test]
async fn create_submit_prefers_a_file_when_both_are_supplied() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "web-create-both";
    let body = common::multipart_body(
        boundary,
        Some("report.txt"),
        Some("text/plain"),
        b"file body",
        &[
            ("ttl_days", "3"),
            ("text", "text that must be ignored"),
            ("filename", "note.txt"),
        ],
    );
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, response_headers, _body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let id = id_from_redirect(&response_headers);
    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("the file must be stored");
    assert_eq!(object.body, b"file body");
    assert_eq!(
        object.metadata.get("filename").map(String::as_str),
        Some("report%2Etxt"),
        "the file name must win over the text filename"
    );
}

#[tokio::test]
async fn multipart_over_the_declared_cap_is_rejected_before_reading() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "web-cap-preflight";
    let body = common::multipart_fields_only(boundary, &[("ttl_days", "1")]);
    let mut headers = multipart_headers(boundary, body.len());
    for (name, value) in headers.iter_mut() {
        if *name == "content-length" {
            *value = (2u64 * 1024 * 1024 * 1024).to_string();
        }
    }

    for route in ["/ui/create", "/ui/upload"] {
        let request = common::request("POST", route, &headers, body.clone());
        let (status, _, response_body) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{route}");
        let page = html_text(&response_body);
        assert!(page.contains("payload too large"), "{route}: {page}");
        assert!(page.contains("1 GiB"), "{route}: {page}");
    }
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn create_submit_ignores_an_empty_file_part_and_uses_text() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "web-create-empty-file";
    let body = common::multipart_body(
        boundary,
        None,
        None,
        b"",
        &[("ttl_days", "1"), ("text", "hello from text")],
    );
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, response_headers, _body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let id = id_from_redirect(&response_headers);
    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("the text must be stored");
    assert_eq!(object.body, b"hello from text");
}

#[tokio::test]
async fn create_submit_rejects_an_empty_form() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "web-create-empty";
    let body = common::multipart_fields_only(boundary, &[("ttl_days", "1")]);
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(html_text(&body).contains("provide text or a file"));
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn create_submit_rejects_an_oversized_text_without_storing() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_caps(5, 1024).await);
    let boundary = "web-create-oversized";
    let body = common::multipart_fields_only(boundary, &[("ttl_days", "1"), ("text", "123456")]);
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(html_text(&body).contains("payload too large"));
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn create_submit_rejects_an_oversized_ttl_field() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "web-create-ttl";
    let oversized = "a".repeat(MULTIPART_METADATA_MAX_BYTES + 1);
    let body = common::multipart_fields_only(
        boundary,
        &[("ttl_days", oversized.as_str()), ("text", "hello")],
    );
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(html_text(&body).contains("payload too large"));
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn upload_submit_rejects_an_oversized_ttl_field() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "web-metadata-boundary";
    let oversized = "a".repeat(MULTIPART_METADATA_MAX_BYTES + 1);
    let body = common::multipart_body(
        boundary,
        Some("small.txt"),
        Some("text/plain"),
        b"file body",
        &[("ttl_days", oversized.as_str())],
    );
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/upload", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "an oversized ttl_days field must be a 413, got: {}",
        html_text(&body)
    );
    assert!(
        fake.keys().is_empty(),
        "an oversized metadata field must store nothing: {:?}",
        fake.keys()
    );
}

#[tokio::test]
async fn upload_submit_uses_the_default_ttl_without_a_form_selection() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let boundary = "web-default-ttl";
    let body = common::multipart_body(
        boundary,
        Some("default.txt"),
        Some("text/plain"),
        b"file body",
        &[],
    );
    let headers = multipart_headers(boundary, body.len());

    let request = common::request("POST", "/ui/upload", &headers, body);
    let (status, response_headers, _body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    let id = id_from_redirect(&response_headers);
    let object = fake
        .object(&format!("pastes/{id}"))
        .expect("the upload must be stored");
    assert_eq!(
        object.metadata.get("ttl-days").map(String::as_str),
        Some("7"),
        "an upload without a TTL selection must use the default"
    );
}

#[tokio::test]
async fn upload_submit_reports_missing_fields_and_caps() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_caps(5, 5).await);
    let boundary = "web-boundary";

    let body = common::multipart_fields_only(boundary, &[("ttl_days", "1")]);
    let headers = multipart_headers(boundary, body.len());
    let request = common::request("POST", "/ui/upload", &headers, body);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(html_text(&body).contains("upload requires a"));

    let body = common::multipart_body(boundary, Some("big.bin"), None, b"123456", &[]);
    let headers = multipart_headers(boundary, body.len());
    let request = common::request("POST", "/ui/upload", &headers, body);
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "a filename must select the file cap, which this body exceeds"
    );
}

#[tokio::test]
async fn upload_submit_accepts_bodies_above_the_axum_default_limit() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_caps(1024, 16 * 1024 * 1024).await);
    let boundary = "web-large-boundary";
    let content = common::pattern_bytes(3 * 1024 * 1024);
    let body = common::multipart_body(
        boundary,
        Some("large.bin"),
        Some("application/octet-stream"),
        &content,
        &[],
    );
    let headers = multipart_headers(boundary, body.len());
    let request = common::request("POST", "/ui/upload", &headers, body);
    let (status, response_headers, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "a 3 MiB web upload must not hit the axum body limit: {}",
        html_text(&body)
    );
    assert!(id_from_redirect(&response_headers).contains('/'));
}

#[tokio::test]
async fn list_page_shows_current_pastes_and_hides_expired_ones() {
    let fake = FakeS3::start().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let valid = future_metadata(5);
    let expired = common::stored_metadata(
        &(Utc::now() - Duration::days(1)).to_rfc3339(),
        "text/plain",
        5,
        "abc",
    );
    fake.seed(
        &format!("pastes/{today}/visible"),
        b"abcde",
        "text/plain",
        &common::metadata_refs(&valid),
    );
    fake.seed(
        &format!("pastes/{today}/expired"),
        b"abcde",
        "text/plain",
        &common::metadata_refs(&expired),
    );
    let app = common::app(fake.store().await);

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains(&format!("{today}/visible")));
    assert!(!page.contains(&format!("{today}/expired")));
    assert!(page.contains("<td>02</td>"));
    assert!(
        !page.contains("name=\"date\""),
        "the page must not offer the single-date selector: {page}"
    );
    assert!(
        !page.contains("Show date"),
        "the page must not offer the single-date button: {page}"
    );
    assert!(page.contains("name=\"start\""));
    assert!(page.contains("name=\"end\""));
    let yesterday = (Utc::now() - Duration::days(1))
        .format("%Y-%m-%d")
        .to_string();
    assert!(
        page.contains(&format!("name=\"start\" value=\"{yesterday}\"")),
        "the start input must show yesterday: {page}"
    );
    assert!(
        page.contains(&format!("name=\"end\" value=\"{today}\"")),
        "the end input must show today: {page}"
    );
    assert!(page.contains("last 2 days, ending today in UTC"));
    assert!(
        page.contains(
            "class=\"hint\" title=\"Dates are UTC. With no dates, the page shows the last 2 days"
        ),
        "the range box must carry the explanation in a tooltip: {page}"
    );
    assert!(
        !page.contains("<p class=\"muted\">Dates are UTC."),
        "the explanation must not stay in a paragraph: {page}"
    );
    assert!(
        !page.contains("sort=expires"),
        "the redundant expires column must be gone: {page}"
    );
    assert!(
        page.contains("class=\"content-type-cell\" title=\"text/plain"),
        "the content type cell must keep the full type in a title attribute: {page}"
    );
    assert!(
        page.contains(">text/plain"),
        "the content type text must stay unedited: {page}"
    );
    assert!(
        page.contains(
            "<td class=\"size-cell\"><span class=\"size-number\">5</span>\
             <span class=\"size-unit\">B</span></td>"
        ),
        "the size must split into a right-aligned value and a unit: {page}"
    );
    assert!(
        page.contains("<th>Action</th>"),
        "the delete column must have a header: {page}"
    );
    assert!(
        page.contains("<th class=\"ttl-header\" title=\"days\">TTL</th>"),
        "the duration column must be labelled TTL with a days title: {page}"
    );
    assert!(
        !page.contains("<th>Remaining</th>"),
        "the old duration header must be gone: {page}"
    );

    let request = common::request("GET", "/pastes?date=2020-01-01", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains("No current pastes in this window."));

    let request = common::request("GET", "/pastes?date=bad-date", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(html_text(&body).contains("invalid date"));
}

#[tokio::test]
async fn list_page_treats_blank_dates_as_an_open_ended_range() {
    let fake = FakeS3::start().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let yesterday = (Utc::now() - Duration::days(1))
        .format("%Y-%m-%d")
        .to_string();
    let valid = future_metadata(5);
    fake.seed(
        &format!("pastes/{today}/visible"),
        b"abcde",
        "text/plain",
        &common::metadata_refs(&valid),
    );
    fake.seed(
        &format!("pastes/{yesterday}/visible"),
        b"abcde",
        "text/plain",
        &common::metadata_refs(&valid),
    );
    let app = common::app(fake.store().await);

    let request = common::request(
        "GET",
        &format!("/pastes?start=&end={today}&q=&tag="),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains(&format!("{today}/visible")));

    let request = common::request(
        "GET",
        &format!("/pastes?start={yesterday}&end=&q=&tag="),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains(&format!("{yesterday}/visible")));
    assert!(page.contains(&format!("{today}/visible")));
}

#[tokio::test]
async fn list_page_middle_truncates_long_filenames_with_a_title() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let name = "very-long-report-name-that-keeps-going.xlsx";
    store
        .store_text(b"data", Some(name), None, None)
        .await
        .expect("text with a filename must store");
    let app = common::app(store);

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains(&format!("title=\"{name}\"")),
        "the cell must keep the full filename in a title attribute: {page}"
    );
    assert!(
        page.contains("very-long-repor…going.xlsx"),
        "the visible name must be truncated in the middle: {page}"
    );
}

#[tokio::test]
async fn list_page_prepopulates_the_configured_default_window() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.list_default_days = 3;
    let store = Store::from_config(config)
        .await
        .expect("the store must build without network access");
    let app = common::app(store);

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    let start = (Utc::now() - Duration::days(2))
        .format("%Y-%m-%d")
        .to_string();
    let end = Utc::now().format("%Y-%m-%d").to_string();
    assert!(
        page.contains(&format!("name=\"start\" value=\"{start}\"")),
        "the start input must follow DAYFLY_LIST_DEFAULT_DAYS: {page}"
    );
    assert!(
        page.contains(&format!("name=\"end\" value=\"{end}\"")),
        "the end input must follow DAYFLY_LIST_DEFAULT_DAYS: {page}"
    );
}

#[tokio::test]
async fn diff_page_renders_added_removed_and_escaped_lines() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let old = store
        .store_text(b"same\nold\n<script>alert(1)</script>\n", None, None, None)
        .await
        .expect("old text must store");
    let new = store
        .store_text(b"same\nnew\n<script>alert(1)</script>\n", None, None, None)
        .await
        .expect("new text must store");
    let app = common::app(store);

    let request = common::request(
        "GET",
        &format!("/diff?a={}&b={}", old.id, new.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("diff-same"),
        "unchanged lines must render: {page}"
    );
    assert!(
        page.contains("diff-delete"),
        "removed lines must render: {page}"
    );
    assert!(page.contains("diff-add"), "added lines must render: {page}");
    assert!(
        page.contains("- old"),
        "the removed line must have a marker: {page}"
    );
    assert!(
        page.contains("+ new"),
        "the added line must have a marker: {page}"
    );
    assert!(page.contains("1 added") && page.contains("1 removed"));
    assert!(
        page.contains("&lt;script&gt;alert(1)&lt;/script&gt;"),
        "diff lines must be HTML-escaped: {page}"
    );
    assert!(!page.contains("<script>alert(1)</script>"));
}

#[tokio::test]
async fn diff_page_rejects_missing_and_non_text_pastes() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let text = store
        .store_text(b"text\n", None, None, None)
        .await
        .expect("text must store");
    let png = store
        .store_text(
            b"\x89PNG\r\n\x1a\nfake-body",
            Some("pic.png"),
            Some("image/png"),
            None,
        )
        .await
        .expect("png must store");
    let app = common::app(store);

    let request = common::request("GET", "/diff", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(html_text(&body).contains("a and b"));

    let request = common::request(
        "GET",
        &format!("/diff?a={}&b={}", text.id, png.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(html_text(&body).contains("text"));
}

#[tokio::test]
async fn view_page_renders_text_escaped_and_images_inline() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let text = store
        .store_text(b"a < b & c > d \"quoted\"", None, None, None)
        .await
        .expect("text must store");
    let png = store
        .store_text(
            b"\x89PNG\r\n\x1a\nfake-body",
            Some("pic.png"),
            Some("image/png"),
            None,
        )
        .await
        .expect("png must store");
    let html = store
        .store_text(
            b"<html>body</html>",
            Some("page.html"),
            Some("text/html"),
            None,
        )
        .await
        .expect("html must store");
    let app = common::app(store);

    let request = common::request("GET", &format!("/view/{}", text.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains("<pre>a &lt; b &amp; c &gt; d &quot;quoted&quot;</pre>"));
    assert!(
        page.contains(
            "<div class=\"content-box\"><button type=\"button\" class=\"copy-content\" \
             aria-label=\"Copy paste content\" hidden>Copy</button><pre>"
        ),
        "the content box must carry a hidden copy button: {page}"
    );
    assert!(
        page.contains(&format!("<h1>{}</h1>", text.id)),
        "the words must be the page header: {page}"
    );
    assert!(
        page.contains(&format!(
            "<a class=\"button\" href=\"/v1/pastes/{}\" download=",
            text.id
        )),
        "the download button must target the API route: {page}"
    );
    assert!(
        page.contains(&format!(
            "<a class=\"button\" href=\"/raw/{}\">Raw</a>",
            text.id
        )),
        "the raw button must target the raw route: {page}"
    );
    assert!(
        page.contains("data-copy=\"/view/") && page.contains("hidden>Copy link</button>"),
        "the copy link button must start hidden and wait for JS: {page}"
    );
    assert!(
        !page.contains("Download / raw:"),
        "the old raw link line must be gone: {page}"
    );
    assert!(
        page.contains(
            "<input type=\"checkbox\" id=\"metadata-toggle\" class=\"metadata-toggle\">\
             <label for=\"metadata-toggle\" class=\"metadata-label\">Metadata &amp; actions</label>\
             <div class=\"metadata-panel\">"
        ),
        "the metadata toggle must be a checkbox and label with a panel: {page}"
    );
    assert!(page.contains("Delete this paste"));
    let actions_at = page
        .find("class=\"view-actions\"")
        .expect("the action row must render");
    let details_at = page
        .find("class=\"metadata-panel\"")
        .expect("the metadata panel must render");
    let pre_at = page.find("<pre>").expect("the paste text must render");
    assert!(
        actions_at < details_at && details_at < pre_at,
        "the action row must sit above the metadata and the content last"
    );
    let hr_at = page
        .find("<hr>")
        .expect("the separator above the text must render");
    assert!(
        hr_at < pre_at,
        "the separator must sit directly above the text box"
    );

    let request = common::request("GET", &format!("/view/{}", png.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains(&format!("<img src=\"/v1/pastes/{}\"", png.id)));
    assert!(!page.contains("<pre>"));

    let request = common::request("GET", &format!("/view/{}", html.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(!page.contains("<img"));
    assert!(
        page.contains("<pre>&lt;html&gt;body&lt;/html&gt;</pre>"),
        "html source must render escaped in the view: {page}"
    );
    assert!(page.contains(&format!("/raw/{}", html.id)));

    let request = common::request(
        "GET",
        &format!("/view/{}", text.id.split_once('/').unwrap().1),
        &[],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn view_page_shows_words_when_enabled_and_hides_them_when_disabled() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_show_words(true).await;
    let stored = store
        .store_text(b"word view", None, None, None)
        .await
        .expect("text must store");
    let words = stored.words.clone().expect("a new paste must have words");
    let app = common::app(store);

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(page.contains(&format!("<h1>{words}</h1>")));
    assert!(page.contains(&format!(
        "<a class=\"button\" href=\"/raw/{words}\">Raw</a>"
    )));

    let fake = FakeS3::start().await;
    let store = fake.store_with_show_words(false).await;
    let stored = store
        .store_text(b"word view", None, None, None)
        .await
        .expect("text must store");
    let id = stored.id.clone();
    let app = common::app(store);

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(!page.contains("Words:"));
    assert!(page.contains(&format!("<h1>{id}</h1>")));
    assert!(page.contains(&format!("<a class=\"button\" href=\"/raw/{id}\">Raw</a>")));
}

#[tokio::test]
async fn raw_route_returns_the_unformatted_bytes() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let body = b"a < b & c\n";
    let stored = store
        .store_text(body, None, None, None)
        .await
        .expect("text must store");
    let html = store
        .store_text(
            b"<html>raw</html>",
            Some("page.html"),
            Some("text/html"),
            None,
        )
        .await
        .expect("html must store");
    let id = stored.id.clone();
    let words = stored.words.clone().expect("a new paste must have words");
    let html_id = html.id.clone();
    let app = common::app(store);

    let request = common::request("GET", &format!("/raw/{id}"), &[], Vec::new());
    let (status, headers, bytes) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/plain"),
        "raw must keep the text content type"
    );
    assert_eq!(bytes, body, "raw must return the unformatted bytes");

    let request = common::request("GET", &format!("/raw/{words}"), &[], Vec::new());
    let (status, _, bytes) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, body, "the alias must resolve on the raw route");

    let request = common::request("GET", &format!("/raw/{html_id}"), &[], Vec::new());
    let (status, headers, bytes) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/plain"),
        "html raw must downgrade to plain text"
    );
    assert!(
        headers[header::CONTENT_DISPOSITION]
            .to_str()
            .unwrap()
            .starts_with("inline"),
        "html raw must open in the browser, not download"
    );
    assert_eq!(bytes, b"<html>raw</html>");

    let today = Utc::now().format("%Y-%m-%d").to_string();
    fake.seed(
        &format!("pastes/{today}/binaryish"),
        b"abcde",
        "application/octet-stream",
        &common::metadata_refs(&future_metadata(5)),
    );
    let request = common::request("GET", &format!("/raw/{today}/binaryish"), &[], Vec::new());
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        headers[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/plain"),
        "an unknown binary type must fall back to text/plain"
    );
}

#[tokio::test]
async fn list_page_shows_words_when_enabled_and_hides_them_when_disabled() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_show_words(true).await;
    let stored = store
        .store_text(b"word list", None, None, None)
        .await
        .expect("text must store");
    let words = stored.words.clone().expect("a new paste must have words");
    let id = stored.id.clone();
    let app = common::app(store);

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains(&format!("href=\"/view/{words}\"")),
        "the alias must be the primary link: {page}"
    );
    assert!(
        !page.contains(&format!("<span class=\"muted\">{id}</span>")),
        "the canonical ID must be hidden by default: {page}"
    );
    assert!(
        page.contains("<th>Link</th>"),
        "the header must say Link by default: {page}"
    );

    let fake = FakeS3::start().await;
    let store = fake.store_with_show_words(false).await;
    let stored = store
        .store_text(b"word list", None, None, None)
        .await
        .expect("text must store");
    let words = stored.words.clone().expect("a new paste must have words");
    let id = stored.id.clone();
    let app = common::app(store);

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(!page.contains(&format!("href=\"/view/{words}\"")));
    assert!(page.contains(&format!("href=\"/view/{id}\"")));
}

#[tokio::test]
async fn list_page_shows_the_internal_path_when_configured() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.show_words = true;
    config.show_internal_paths = true;
    let store = Store::from_config(config)
        .await
        .expect("the store must build without network access");
    let stored = store
        .store_text(b"path list", None, None, None)
        .await
        .expect("text must store");
    let id = stored.id.clone();
    let app = common::app(store);

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains(&format!("<span class=\"muted\">{id}</span>")),
        "the configured page must show the canonical ID: {page}"
    );
    assert!(
        page.contains("<th>Link / ID</th>"),
        "the configured header must say Link / ID: {page}"
    );
}

#[tokio::test]
async fn view_page_offers_append_and_expiry_forms() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"body", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("action=\"/ui/append\"") && page.contains("name=\"text\""),
        "the view must offer an append form: {page}"
    );
    assert!(
        page.contains("action=\"/ui/ttl\"") && page.contains("name=\"ttl\""),
        "the view must offer an expiry form: {page}"
    );
    assert!(page.contains("Change expiry"));
    assert!(page.contains("Append text"));
    assert!(
        page.contains("Metadata &amp; actions"),
        "the metadata toggle must include the new actions: {page}"
    );
}

#[tokio::test]
async fn ui_append_appends_text_and_redirects() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"base", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store.clone());
    let form = format!("id={}&text=more", stored.id).into_bytes();

    let request = common::request("POST", "/ui/append", &form_headers(form.len()), form);
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "append must redirect: {}",
        html_text(&body)
    );
    assert!(headers[header::LOCATION]
        .to_str()
        .expect("redirect must be UTF-8")
        .starts_with("/view/"));
    let slice = store
        .fetch_text(&stored.id, 0, None)
        .await
        .expect("the paste must read");
    assert_eq!(slice.text, "basemore");
}

#[tokio::test]
async fn ui_ttl_changes_expiry_and_redirects() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"body", None, None, None)
        .await
        .expect("text must store");
    let before = store
        .head_metadata(&stored.id)
        .await
        .expect("metadata must read");
    let app = common::app(store.clone());
    let form = format!("id={}&ttl=30d", stored.id).into_bytes();

    let request = common::request("POST", "/ui/ttl", &form_headers(form.len()), form);
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "expiry change must redirect: {}",
        html_text(&body)
    );
    assert!(headers[header::LOCATION]
        .to_str()
        .expect("redirect must be UTF-8")
        .starts_with("/view/"));
    let after = store
        .head_metadata(&stored.id)
        .await
        .expect("metadata must read");
    assert!(
        after.expires_at > before.expires_at,
        "30d must extend the default 7d expiry"
    );

    let form = format!("id={}&ttl=soon", stored.id).into_bytes();
    let request = common::request("POST", "/ui/ttl", &form_headers(form.len()), form);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(html_text(&body).contains("invalid TTL"));
}

#[tokio::test]
async fn view_page_offers_a_paste_token_field_when_enabled() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.paste_tokens = true;
    let store = Store::from_config(config)
        .await
        .expect("the token store must build");
    let stored = store
        .store_text(b"token view", None, None, None)
        .await
        .expect("the paste must store");
    let token = stored
        .paste_token
        .clone()
        .expect("a token paste must return a token");
    let app = common::app(store);

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("name=\"paste_token\""),
        "the delete form must accept a paste token: {page}"
    );

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("Paste tokens are on"),
        "the list must explain how to delete with tokens: {page}"
    );

    let body = format!("id={}&paste_token={token}", stored.id).into_bytes();
    let request = common::request("POST", "/ui/delete", &form_headers(body.len()), body);
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "the token field must let the UI delete the paste"
    );
}

async fn assert_token_result_page(
    app: &axum::Router,
    fake: &FakeS3,
    route: &str,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
) {
    let request = common::request("POST", route, &headers, body);
    let (status, response_headers, body) = common::send(app, request).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{route} must show the token result page: {}",
        html_text(&body)
    );
    assert_eq!(
        response_headers
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("private, no-store"),
        "{route} must not cache the token page"
    );
    assert!(
        response_headers.get(header::LOCATION).is_none(),
        "{route} must not redirect and lose the token"
    );

    let page = html_text(&body);
    assert!(
        page.contains("shown once") && page.contains("cannot be recovered"),
        "{route} must warn that the token is not recoverable: {page}"
    );
    let token = page
        .split("<code id=\"paste-token\">")
        .nth(1)
        .and_then(|rest| rest.split("</code>").next())
        .expect("the page must show the token")
        .to_string();
    let id = page
        .split("name=\"id\" value=\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .expect("the page must carry the paste id")
        .to_string();
    assert!(!token.is_empty(), "{route} must show a token");
    assert!(
        page.contains(&format!(
            "<input type=\"hidden\" name=\"paste_token\" value=\"{token}\">"
        )),
        "{route} must put the token in the delete form: {page}"
    );
    assert!(
        page.contains(&format!("href=\"/view/{id}\"")),
        "{route} must show the view URL: {page}"
    );
    assert!(
        !page.contains(&format!("/view/{token}")) && !page.contains("paste_token="),
        "{route} must not put the token in a URL: {page}"
    );
    for (name, value) in &response_headers {
        assert!(
            !value.to_str().unwrap_or("").contains(&token),
            "{route} must not put the token in the {} header",
            name.as_str()
        );
    }

    let request = common::request("GET", &format!("/view/{id}"), &[], Vec::new());
    let (status, _, body) = common::send(app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        !html_text(&body).contains(&token),
        "{route} must not show the token on the view page"
    );

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        !html_text(&body).contains(&token),
        "{route} must not show the token on the list page"
    );

    let body = format!("id={id}&paste_token={token}").into_bytes();
    let request = common::request("POST", "/ui/delete", &form_headers(body.len()), body);
    let (status, _, _) = common::send(app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "{route} must let the shown token delete the paste"
    );
    assert!(
        fake.object(&format!("pastes/{id}")).is_none(),
        "{route} must delete the paste through /ui/delete"
    );
}

#[tokio::test]
async fn text_submit_shows_the_paste_token_once() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_paste_tokens().await);
    let form = b"text=hello+token&ttl_days=1".to_vec();
    assert_token_result_page(&app, &fake, "/ui/text", form_headers(form.len()), form).await;
}

#[tokio::test]
async fn create_submit_shows_the_paste_token_once() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_paste_tokens().await);
    let boundary = "web-create-token-text";
    let body =
        common::multipart_fields_only(boundary, &[("ttl_days", "1"), ("text", "secret body")]);
    let headers = multipart_headers(boundary, body.len());
    assert_token_result_page(&app, &fake, "/ui/create", headers, body).await;
}

#[tokio::test]
async fn create_submit_file_shows_the_paste_token_once() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_paste_tokens().await);
    let boundary = "web-create-token-file";
    let body = common::multipart_body(
        boundary,
        Some("secret.txt"),
        Some("text/plain"),
        b"secret file",
        &[("ttl_days", "1")],
    );
    let headers = multipart_headers(boundary, body.len());
    assert_token_result_page(&app, &fake, "/ui/create", headers, body).await;
}

#[tokio::test]
async fn upload_submit_shows_the_paste_token_once() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store_with_paste_tokens().await);
    let boundary = "web-upload-token";
    let body = common::multipart_body(
        boundary,
        Some("secret.bin"),
        Some("application/octet-stream"),
        b"secret upload",
        &[("ttl_days", "1")],
    );
    let headers = multipart_headers(boundary, body.len());
    assert_token_result_page(&app, &fake, "/ui/upload", headers, body).await;
}

#[tokio::test]
async fn browser_create_redirects_when_paste_tokens_are_off() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);

    let form = b"text=off".to_vec();
    let request = common::request("POST", "/ui/text", &form_headers(form.len()), form);
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "/ui/text must keep the redirect when tokens are off: {}",
        html_text(&body)
    );
    let location = headers[header::LOCATION].to_str().unwrap();
    assert!(
        location.starts_with("/view/"),
        "unexpected target: {location}"
    );
    assert!(
        !location.contains("paste_token"),
        "token leaked: {location}"
    );

    let boundary = "web-create-off";
    let body =
        common::multipart_fields_only(boundary, &[("ttl_days", "1"), ("text", "off create")]);
    let headers = multipart_headers(boundary, body.len());
    let request = common::request("POST", "/ui/create", &headers, body);
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "/ui/create must keep the redirect when tokens are off: {}",
        html_text(&body)
    );
    let location = headers[header::LOCATION].to_str().unwrap();
    assert!(
        location.starts_with("/view/"),
        "unexpected target: {location}"
    );
    assert!(
        !location.contains("paste_token"),
        "token leaked: {location}"
    );

    let boundary = "web-upload-off";
    let body = common::multipart_body(
        boundary,
        Some("off.txt"),
        Some("text/plain"),
        b"off upload",
        &[("ttl_days", "1")],
    );
    let headers = multipart_headers(boundary, body.len());
    let request = common::request("POST", "/ui/upload", &headers, body);
    let (status, headers, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "/ui/upload must keep the redirect when tokens are off: {}",
        html_text(&body)
    );
    let location = headers[header::LOCATION].to_str().unwrap();
    assert!(
        location.starts_with("/view/"),
        "unexpected target: {location}"
    );
    assert!(
        !location.contains("paste_token"),
        "token leaked: {location}"
    );
}

#[tokio::test]
async fn view_page_numbers_lines_without_changing_the_text() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.view_line_numbers = true;
    let store = Store::from_config(config)
        .await
        .expect("the store must build");
    let text = "a < b\nsecond\n";
    let stored = store
        .store_text(text.as_bytes(), None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    let marker = "<pre class=\"numbered\">";
    let start = page.find(marker).expect("the numbered pre must render") + marker.len();
    let end = start + page[start..].find("</pre>").expect("the pre must close");
    let inner = &page[start..end];
    let plain = inner
        .replace("<span class=\"line\">", "")
        .replace("<span class=\"ln\" aria-hidden=\"true\"></span>", "")
        .replace("</span>", "")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&amp;", "&");
    assert_eq!(plain, text, "textContent must equal the paste text");
    assert!(page.contains("pre.numbered .ln{user-select:none}"));

    let many = "x\n".repeat(5_001);
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.view_line_numbers = true;
    let store = Store::from_config(config)
        .await
        .expect("the store must build");
    let stored = store
        .store_text(many.as_bytes(), None, None, None)
        .await
        .expect("the large text must store");
    let app = common::app(store);
    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        !page.contains("class=\"numbered\""),
        "a paste over the line cap must render unnumbered"
    );
}

#[tokio::test]
async fn ui_fallback_and_method_pages_carry_security_headers() {
    let fake = FakeS3::start().await;
    let app = app_router(AppState::new(fake.store().await));

    for (method, path, expected) in [
        ("GET", "/missing-ui-page", StatusCode::NOT_FOUND),
        ("POST", "/", StatusCode::METHOD_NOT_ALLOWED),
    ] {
        let request = common::request(method, path, &[], Vec::new());
        let (status, headers, _) = common::send(&app, request).await;
        assert_eq!(status, expected, "{method} {path}");
        assert_eq!(
            headers
                .get("content-security-policy")
                .and_then(|value| value.to_str().ok()),
            Some("frame-ancestors 'none'"),
            "{method} {path}"
        );
        assert_eq!(
            headers
                .get("x-frame-options")
                .and_then(|value| value.to_str().ok()),
            Some("DENY"),
            "{method} {path}"
        );
        assert_eq!(
            headers
                .get("x-content-type-options")
                .and_then(|value| value.to_str().ok()),
            Some("nosniff"),
            "{method} {path}"
        );
    }
}

#[tokio::test]
async fn xhtml_view_previews_escaped_source() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let text = "<html xmlns=\"http://www.w3.org/1999/xhtml\">hello</html>";
    let stored = store
        .store_text(
            text.as_bytes(),
            Some("page.xhtml"),
            Some("application/xhtml+xml"),
            None,
        )
        .await
        .expect("xhtml must store");
    let app = common::app(store);

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("&lt;html xmlns="),
        "the xhtml source must be shown escaped in a pre: {page}"
    );
}

#[tokio::test]
async fn view_query_line_numbers_overrides_the_config_default() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let text = "first\nsecond\n";
    let stored = store
        .store_text(text.as_bytes(), None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);

    let request = common::request(
        "GET",
        &format!("/view/{}?line_numbers=on", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("<pre class=\"numbered\">"),
        "the query must turn line numbers on: {page}"
    );
    assert_eq!(pre_text(&page), text, "the numbers must not enter the text");

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        !html_text(&body).contains("class=\"numbered\""),
        "the configured default must stay off"
    );

    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.view_line_numbers = true;
    let store = Store::from_config(config)
        .await
        .expect("the store must build");
    let stored = store
        .store_text(text.as_bytes(), None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);
    let request = common::request(
        "GET",
        &format!("/view/{}?line_numbers=off", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        !page.contains("class=\"numbered\""),
        "the query must turn line numbers off: {page}"
    );
    assert_eq!(pre_text(&page), text);
}

#[tokio::test]
async fn view_query_syntax_highlights_a_text_paste() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let code = "fn main() {\n    println!(\"a < b & c\");\n}\n";
    let stored = store
        .store_text(code.as_bytes(), Some("main.rs"), Some("text/plain"), None)
        .await
        .expect("code must store");
    let app = common::app(store);

    let request = common::request(
        "GET",
        &format!("/view/{}?syntax=rust", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("style=\"color:"),
        "the paste must have highlighted spans: {page}"
    );
    assert_eq!(
        pre_text(&page),
        code,
        "the highlighted text must equal the paste text"
    );

    let request = common::request(
        "GET",
        &format!("/view/{}?syntax=auto", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html_text(&body).contains("style=\"color:"),
        "auto must use the .rs filename"
    );

    let request = common::request(
        "GET",
        &format!("/view/{}?syntax=none", stored.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        !page.contains("style=\"color:"),
        "syntax=none must not highlight: {page}"
    );
    assert_eq!(pre_text(&page), code);
}

#[tokio::test]
async fn view_query_rejects_invalid_display_values() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"plain", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);

    for (query, parameter) in [
        ("line_numbers=sometimes", "line_numbers"),
        ("syntax=", "syntax"),
        ("syntax=definitely-not-a-language", "syntax"),
    ] {
        let request = common::request(
            "GET",
            &format!("/view/{}?{query}", stored.id),
            &[],
            Vec::new(),
        );
        let (status, _, body) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
        let page = html_text(&body);
        assert!(
            page.contains(parameter),
            "{query} must name the parameter: {page}"
        );
        assert!(
            page.contains("expected"),
            "{query} must name the accepted values: {page}"
        );
    }
}

#[tokio::test]
async fn view_query_links_keep_display_parameters() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"fn main() {}\n", Some("main.rs"), Some("text/plain"), None)
        .await
        .expect("code must store");
    let app = common::app(store);

    let request = common::request(
        "GET",
        &format!(
            "/view/{}?line_numbers=1&syntax=rust&wrap=off&unused=1",
            stored.id
        ),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    let raw = format!(
        "href=\"/raw/{}?line_numbers=on&amp;syntax=rust&amp;wrap=off\"",
        stored.id
    );
    assert!(
        page.contains(&raw),
        "the raw link must keep the display parameters: {page}"
    );
    let copy = format!(
        "data-copy=\"/view/{}?line_numbers=on&amp;syntax=rust&amp;wrap=off\"",
        stored.id
    );
    assert!(
        page.contains(&copy),
        "the copy link must keep the display parameters: {page}"
    );
}

#[tokio::test]
async fn view_query_text_options_do_not_change_a_binary_view() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let png = store
        .store_text(
            b"\x89PNG\r\n\x1a\nfake-body",
            Some("pic.png"),
            Some("image/png"),
            None,
        )
        .await
        .expect("png must store");
    let app = common::app(store);

    let request = common::request(
        "GET",
        &format!("/view/{}?line_numbers=on&syntax=rust", png.id),
        &[],
        Vec::new(),
    );
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("<img src="),
        "the image must stay inline: {page}"
    );
    assert!(
        !page.contains("class=\"numbered\""),
        "a binary view must not be numbered: {page}"
    );
    assert!(
        !page.contains("style=\"color:"),
        "a binary view must not be highlighted: {page}"
    );
}

#[tokio::test]
async fn view_page_marks_truncated_large_text() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let large = vec![b'a'; 1_000_001];
    let stored = store
        .store_text(&large, None, None, None)
        .await
        .expect("large text must store");
    let app = common::app(store);

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(html_text(&body).contains("Text truncated at 1 MiB"));
}

#[tokio::test]
async fn view_missing_and_expired_pages_return_not_found_and_gone() {
    let fake = FakeS3::start().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let metadata = common::stored_metadata(
        &(Utc::now() - Duration::days(1)).to_rfc3339(),
        "text/plain",
        3,
        "abc",
    );
    fake.seed(
        &format!("pastes/{today}/expired"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&metadata),
    );
    let app = common::app(fake.store().await);

    let request = common::request("GET", "/view/2026-10-28/missing", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(html_text(&body).contains("paste not found"));

    let request = common::request("GET", &format!("/view/{today}/expired"), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::GONE);
    assert!(html_text(&body).contains("paste expired"));
}

#[tokio::test]
async fn delete_form_removes_the_paste_and_redirects() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"delete me", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);
    let form = format!("id={}", stored.id).into_bytes();

    let request = common::request("POST", "/ui/delete", &form_headers(form.len()), form);
    let (status, headers, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    assert_eq!(headers[header::LOCATION], "/pastes");
    assert!(fake.object(&stored.key).is_none());

    let form = b"id=..%2Fetc".to_vec();
    let request = common::request("POST", "/ui/delete", &form_headers(form.len()), form);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(html_text(&body).contains("invalid id"));
}

#[tokio::test]
async fn ui_auth_rejects_requests_without_the_bearer_token() {
    let fake = FakeS3::start().await;
    let config = common::config_with_token(fake.config(), "web-secret");
    let store = Store::from_config(config)
        .await
        .expect("authorized store must build");
    let app = common::app(store);

    for uri in ["/", "/pastes", "/view/2026-10-28/missing"] {
        let request = common::request("GET", uri, &[], Vec::new());
        let (status, _, body) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}");
        assert_eq!(
            common::json_body(&body)["error"],
            "unauthorized",
            "{uri} must use the shared JSON auth error"
        );
    }

    let form = b"text=blocked".to_vec();
    let requests_before = fake.requests().len();
    let request = common::request("POST", "/ui/text", &form_headers(form.len()), form);
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(fake.requests().len(), requests_before);

    let request = common::request(
        "GET",
        "/",
        &[("authorization", "Bearer web-secret".to_string())],
        Vec::new(),
    );
    let (status, _, _) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn cross_site_form_post_is_forbidden() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    let form = b"text=blocked".to_vec();
    let headers = vec![
        ("host", TEST_HOST.to_string()),
        ("origin", "http://evil.example".to_string()),
        (
            "content-type",
            "application/x-www-form-urlencoded".to_string(),
        ),
        ("content-length", form.len().to_string()),
    ];

    let request = common::request("POST", "/ui/text", &headers, form);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(html_text(&body).contains("does not match the Host header"));
    assert!(
        fake.keys().is_empty(),
        "a cross-site post must write nothing"
    );
}

#[tokio::test]
async fn upload_error_page_never_shows_a_paste_url() {
    let fake = FakeS3::start().await;
    let app = common::app(fake.store().await);
    fake.fail_put_prefix("pastes/");
    let form = b"text=will+fail".to_vec();

    let request = common::request("POST", "/ui/text", &form_headers(form.len()), form);
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::BAD_GATEWAY,
        "an S3 failure must not look like a client error"
    );
    let page = html_text(&body);
    assert!(!page.contains("/v1/pastes/"));
    assert!(fake.keys().is_empty());
}

#[tokio::test]
async fn list_page_uses_the_same_body_width_as_the_paste_page() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"layout", None, None, None)
        .await
        .expect("the paste must store");
    let app = common::app(store);

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let list = html_text(&body);

    let request = common::request("GET", &format!("/view/{}", stored.id), &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let view = html_text(&body);

    assert!(
        list.contains("<body>"),
        "the list page must use the shared body width: {list}"
    );
    assert!(
        view.contains("<body>"),
        "the paste page must use the shared body width: {view}"
    );
    assert!(
        !list.contains("class=\"wide\""),
        "the list page must not widen the body"
    );
    assert!(
        !view.contains("class=\"wide\""),
        "the paste page must not widen the body"
    );
}

#[tokio::test]
async fn list_page_table_fits_the_body_width() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    store
        .store_text(b"layout", None, None, None)
        .await
        .expect("the paste must store");
    let app = common::app(store);

    let request = common::request("GET", "/pastes", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    let style_start = page
        .find("<style>")
        .expect("the page must carry a style block");
    let style_end = page[style_start..]
        .find("</style>")
        .expect("the style block must close")
        + style_start;
    let css = &page[style_start + "<style>".len()..style_end];

    // The table must fill the body, not size to its content.
    assert!(
        css.contains("table{border-collapse:collapse;width:100%"),
        "the table must use the full body width: {css}"
    );

    // Convert each column width to pixels. One ch is 0.6em in the
    // monospace body font, and the body font size is 16px.
    let width_px = |selector: &str| -> f64 {
        let marker = format!(".{selector}{{width:");
        let start = css
            .find(&marker)
            .unwrap_or_else(|| panic!("the CSS must set {selector}"));
        let rest = &css[start + marker.len()..];
        let end = rest.find('}').expect("the rule must close");
        let value = &rest[..end];
        if let Some(number) = value.strip_suffix("ch") {
            number.parse::<f64>().expect("the ch width must parse") * 9.6
        } else if let Some(number) = value.strip_suffix("rem") {
            number.parse::<f64>().expect("the rem width must parse") * 16.0
        } else {
            panic!("the {selector} width must use ch or rem: {value}");
        }
    };
    let columns = [
        "col-link",
        "col-title",
        "col-filename",
        "col-content-type",
        "col-size",
        "col-created",
        "col-ttl",
        "col-action",
    ];
    let total: f64 = columns.iter().map(|name| width_px(name)).sum::<f64>() + 9.0;
    assert!(
        total <= 1180.0,
        "the eight columns plus borders must fit the 1200px body: {total}px"
    );

    // The Content-Type header has 12 characters. The column must hold
    // the header text plus the cell padding.
    let header_px = 12.0 * 9.6 + 0.8 * 16.0;
    assert!(
        width_px("col-content-type") >= header_px,
        "the Content-Type column must fit its header"
    );
}

#[tokio::test]
async fn dynamic_pages_carry_no_store() {
    let fake = FakeS3::start().await;
    let store = fake.store().await;
    let stored = store
        .store_text(b"hello", None, None, None)
        .await
        .expect("text must store");
    let app = common::app(store);

    for uri in [
        "/".to_string(),
        format!("/view/{}", stored.id),
        "/pastes".to_string(),
    ] {
        let request = common::request("GET", &uri, &[], Vec::new());
        let (status, headers, _) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::OK, "{uri} must render");
        assert_eq!(
            headers[header::CACHE_CONTROL],
            "private, no-store",
            "{uri} must not be cached"
        );
    }
}

#[tokio::test]
async fn static_assets_stay_cacheable() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.favicon = Some(Favicon {
        bytes: Arc::from(b"fake-png".as_slice()),
        content_type: "image/png",
    });
    config.robots_txt = Some(TextAsset {
        bytes: Arc::from(b"User-agent: *\n".as_slice()),
    });
    config.security_txt = Some(TextAsset {
        bytes: Arc::from(b"Contact: mailto:security@example.com\n".as_slice()),
    });
    let store = Store::from_config(config)
        .await
        .expect("the asset store must build");
    let app = common::app(store);

    for (uri, cache) in [
        ("/favicon.ico", "public, max-age=86400"),
        ("/robots.txt", "public, max-age=3600"),
        ("/.well-known/security.txt", "public, max-age=3600"),
    ] {
        let request = common::request("GET", uri, &[], Vec::new());
        let (status, headers, _) = common::send(&app, request).await;
        assert_eq!(status, StatusCode::OK, "{uri} must serve");
        assert_eq!(
            headers[header::CACHE_CONTROL],
            cache,
            "{uri} must keep its cache policy"
        );
    }
}

#[tokio::test]
async fn list_page_shows_truncation_notice_and_next_page_link() {
    let fake = FakeS3::start().await;
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let valid = future_metadata(1);
    for index in 0..1001 {
        let key = format!("pastes/{today}/page-paste-{index:04}");
        fake.seed(&key, b"x", "text/plain", &common::metadata_refs(&valid));
    }
    let app = common::app(fake.store().await);

    let request = common::request("GET", "/pastes?sort=size&order=desc", &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let page = html_text(&body);
    assert!(
        page.contains("More pastes exist beyond this page."),
        "the page must state that it shows one page: {page}"
    );
    let next_label = page
        .find(">Next page</a>")
        .expect("the next-page link must exist");
    let link_start = page[..next_label]
        .rfind("href=\"/pastes?")
        .expect("the next-page link must have an href");
    let rest = &page[link_start + 6..];
    let link_end = rest.find('"').expect("the link must close");
    let href = rest[..link_end].replace("&amp;", "&");
    assert!(
        href.contains("sort=size"),
        "the link must keep the sort: {href}"
    );
    assert!(
        href.contains("order=desc"),
        "the link must keep the order: {href}"
    );
    assert!(
        href.contains("after_date="),
        "the link must carry the cursor: {href}"
    );
    assert!(
        href.contains("after_key="),
        "the link must carry the cursor: {href}"
    );
    assert!(page.contains("page-paste-0000"));
    assert!(
        !page.contains("page-paste-1000"),
        "the last paste must be on the next page"
    );

    let request = common::request("GET", &href, &[], Vec::new());
    let (status, _, body) = common::send(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let next_page = html_text(&body);
    assert!(
        next_page.contains("page-paste-1000"),
        "the next page must show the remaining paste: {next_page}"
    );
    assert!(!next_page.contains("page-paste-0000"));
    assert!(!next_page.contains("More pastes exist beyond this page."));
}

#[tokio::test]
async fn ui_form_auth_and_origin_checks_run_before_reading_the_body() {
    let fake = FakeS3::start().await;
    let config = common::config_with_token(fake.config(), "secret");
    let app = common::app(
        Store::from_config(config)
            .await
            .expect("the token store must build"),
    );
    for path in ["/ui/text", "/ui/delete", "/ui/append", "/ui/ttl"] {
        let polled = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&polled);
        let body = Body::from_stream(futures::stream::poll_fn(move |_| {
            flag.store(true, Ordering::SeqCst);
            std::task::Poll::Pending::<Option<Result<bytes::Bytes, std::io::Error>>>
        }));
        let request = axum::http::Request::builder()
            .method("POST")
            .uri(path)
            .header("host", TEST_HOST)
            .header("content-type", "application/x-www-form-urlencoded")
            .header("content-length", "10")
            .body(body)
            .expect("request must build");
        let (status, _, _) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            common::send(&app, request),
        )
        .await
        .unwrap_or_else(|_| panic!("{path} must reject auth before reading the body"));
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
        assert!(!polled.load(Ordering::SeqCst), "{path} polled the body");
    }

    let open = common::app(fake.store().await);
    let polled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&polled);
    let body = Body::from_stream(futures::stream::poll_fn(move |_| {
        flag.store(true, Ordering::SeqCst);
        std::task::Poll::Pending::<Option<Result<bytes::Bytes, std::io::Error>>>
    }));
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/ui/text")
        .header("host", TEST_HOST)
        .header("origin", "http://evil.example")
        .header("content-type", "application/x-www-form-urlencoded")
        .header("content-length", "10")
        .body(body)
        .expect("request must build");
    let (status, _, _) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        common::send(&open, request),
    )
    .await
    .expect("a bad origin must be rejected before reading the body");
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        !polled.load(Ordering::SeqCst),
        "a bad origin polled the body"
    );
}

#[tokio::test]
async fn ui_delete_paste_token_works_with_bearer_auth_configured() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.http_bearer_token = Some("secret".to_string());
    config.paste_tokens = true;
    let store = Store::from_config(config)
        .await
        .expect("the token store must build");
    let stored = store
        .store_text(b"body", None, None, None)
        .await
        .expect("the paste must store");
    let token = stored
        .paste_token
        .clone()
        .expect("a paste token must exist");
    let id = stored.id.clone();
    let app = common::app(store);

    let body = format!("id={id}&paste_token={token}").into_bytes();
    let request = common::request("POST", "/ui/delete", &form_headers(body.len()), body);
    let (status, _, response) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "a valid paste token must delete through the UI with bearer auth configured: {}",
        html_text(&response)
    );
    assert!(fake.object(&format!("pastes/{id}")).is_none());
}

#[tokio::test]
async fn ui_append_and_ttl_paste_tokens_work_with_bearer_auth_configured() {
    let fake = FakeS3::start().await;
    let mut config = fake.config();
    config.http_bearer_token = Some("secret".to_string());
    config.paste_tokens = true;
    let store = Store::from_config(config)
        .await
        .expect("the token store must build");
    let stored = store
        .store_text(b"body", None, None, None)
        .await
        .expect("the paste must store");
    let token = stored
        .paste_token
        .clone()
        .expect("a paste token must exist");
    let id = stored.id.clone();
    let app = common::app(store.clone());

    let body = format!("id={id}&paste_token={token}&text=more").into_bytes();
    let request = common::request("POST", "/ui/append", &form_headers(body.len()), body);
    let (status, _, response) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "a valid paste token must append through the UI with bearer auth configured: {}",
        html_text(&response)
    );

    let body = format!("id={id}&paste_token={token}&ttl=30d").into_bytes();
    let request = common::request("POST", "/ui/ttl", &form_headers(body.len()), body);
    let (status, _, response) = common::send(&app, request).await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "a valid paste token must change expiry through the UI with bearer auth configured: {}",
        html_text(&response)
    );
    let slice = store
        .fetch_text(&id, 0, None)
        .await
        .expect("the paste must read");
    assert_eq!(slice.text, "bodymore");
}
