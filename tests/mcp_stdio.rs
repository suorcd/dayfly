//! MCP stdio integration tests.
//!
//! These tests spawn the real binary, speak newline-delimited JSON-RPC to
//! it, and point it at the in-process fake S3 service. This covers the MCP
//! transport, the tool router, and the store together.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use chrono::{Duration, Utc};
use common::FakeS3;
use serde_json::{json, Value};

#[derive(Debug)]
enum ToolCallError {
    /// A JSON-RPC protocol error, with its JSON-RPC code.
    JsonRpc { code: i64, message: String },
    /// A tool result with `isError: true`. The request itself succeeded.
    Tool { message: String },
}

struct McpClient {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl Drop for McpClient {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl McpClient {
    fn spawn(fake: &FakeS3, extra_env: &[(&str, &str)]) -> Self {
        let mut client = Self::spawn_process(fake, extra_env);
        client.initialize();
        client
    }

    /// Start the binary without the MCP handshake.
    fn spawn_process(fake: &FakeS3, extra_env: &[(&str, &str)]) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_dayfly"));
        command
            .arg("mcp")
            .env("S3_ENDPOINT", &fake.endpoint)
            .env("S3_BUCKET", &fake.bucket)
            .env("S3_REGION", "us-east-1")
            .env("S3_ACCESS_KEY_ID", "test-access-key")
            .env("S3_SECRET_ACCESS_KEY", "test-secret-key")
            .env("RUST_LOG", "warn")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        for (key, value) in extra_env {
            command.env(key, value);
        }
        let mut child = command.spawn().expect("dayfly MCP process must start");
        let stdin = child.stdin.take().expect("MCP stdin must be piped");
        let stdout = child.stdout.take().expect("MCP stdout must be piped");
        Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            next_id: 0,
        }
    }

    /// Send the initialize request and return its result object.
    fn initialize(&mut self) -> Value {
        let response = self.request(
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "dayfly-integration", "version": "0.1.0"}
            }),
        );
        let result = response
            .get("result")
            .cloned()
            .unwrap_or_else(|| panic!("initialize must succeed: {response}"));
        assert_eq!(result["serverInfo"]["name"], "dayfly");
        assert!(result["capabilities"]["tools"].is_object());
        self.notify("notifications/initialized", json!({}));
        result
    }

    fn notify(&mut self, method: &str, params: Value) {
        let message = json!({"jsonrpc": "2.0", "method": method, "params": params});
        writeln!(self.stdin, "{message}").expect("MCP notification must be writable");
        self.stdin.flush().expect("MCP notification must flush");
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        let message = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        writeln!(self.stdin, "{message}").expect("MCP request must be writable");
        self.stdin.flush().expect("MCP request must flush");
        loop {
            let mut line = String::new();
            let read = self
                .stdout
                .read_line(&mut line)
                .expect("MCP response must be readable");
            assert!(read > 0, "MCP server closed stdout before responding");
            let value: Value = serde_json::from_str(line.trim())
                .unwrap_or_else(|e| panic!("MCP response must be JSON ({e}): {line}"));
            if value.get("id") == Some(&json!(id)) {
                return value;
            }
            // Ignore server notifications and log messages.
        }
    }

    fn call_tool(&mut self, name: &str, arguments: Value) -> Result<Value, ToolCallError> {
        let response = self.request("tools/call", json!({"name": name, "arguments": arguments}));
        if let Some(error) = response.get("error") {
            let code = error.get("code").and_then(Value::as_i64).unwrap_or(0);
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown MCP error")
                .to_string();
            return Err(ToolCallError::JsonRpc { code, message });
        }
        let result = &response["result"];
        if result.get("isError").and_then(Value::as_bool) == Some(true) {
            let message = result["content"][0]["text"]
                .as_str()
                .unwrap_or("unknown tool error")
                .to_string();
            return Err(ToolCallError::Tool { message });
        }
        let text = result["content"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("tool result must contain text: {result}"));
        Ok(serde_json::from_str(text).expect("tool result text must be JSON"))
    }
}

fn assert_tool_error(error: ToolCallError, expected: &str) {
    match error {
        ToolCallError::Tool { message } => {
            assert!(message.contains(expected), "got: {message}");
        }
        other => panic!("expected a tool error result, got {other:?}"),
    }
}

fn assert_json_rpc_error(error: ToolCallError, code: i64, expected: &str) {
    match error {
        ToolCallError::JsonRpc {
            code: actual,
            message,
        } => {
            assert_eq!(actual, code, "message: {message}");
            assert!(message.contains(expected), "got: {message}");
        }
        other => panic!("expected JSON-RPC error {code}, got {other:?}"),
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("test runtime must build")
}

#[test]
fn mcp_initialize_reports_the_crate_version() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn_process(&fake, &[]);

    let initialized = client.initialize();
    assert_eq!(
        initialized["serverInfo"]["version"],
        env!("CARGO_PKG_VERSION"),
        "the MCP initialize response must report the version from Cargo.toml"
    );
}

#[test]
fn tools_list_exposes_every_dayfly_tool() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let response = client.request("tools/list", json!({}));
    let tools = response["result"]["tools"]
        .as_array()
        .expect("tools/list must return an array");
    let names: Vec<&str> = tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    for expected in [
        "store_text",
        "store_file",
        "append_text",
        "set_ttl",
        "fetch_text",
        "fetch_file",
        "fetch_metadata",
        "delete_paste",
        "list_recent",
        "search_text",
        "get_info",
    ] {
        assert!(
            names.contains(&expected),
            "missing tool {expected}: {names:?}"
        );
    }
}

#[test]
fn get_info_reports_live_limits_and_domain_errors_have_a_stable_code() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let info = client
        .call_tool("get_info", json!({}))
        .expect("get_info must succeed");
    assert_eq!(info["name"], "dayfly");
    assert_eq!(info["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(info["auth"], "none");
    assert_eq!(info["expose_creator_addr"], false);
    assert_eq!(info["listing_enabled"], true);
    assert_eq!(info["mcp_local_files"], "open");
    assert!(info["limits"]["max_text_bytes"].as_u64().is_some());
    assert!(info["limits"]["max_paste_bytes"].as_u64().is_some());
    assert!(info["routes"]
        .as_array()
        .is_some_and(|routes| !routes.is_empty()));

    let error = client
        .call_tool("fetch_text", json!({"id": "2026-10-28/missing"}))
        .expect_err("a missing paste must be an error");
    match error {
        ToolCallError::Tool { message } => {
            let value: Value = serde_json::from_str(&message).expect("a domain error must be JSON");
            assert_eq!(value["code"], "not_found");
            assert!(value["message"]
                .as_str()
                .is_some_and(|text| text.contains("paste not found")));
        }
        other => panic!("expected a tool error result, got {other:?}"),
    }
}

#[test]
fn stdio_store_text_writes_no_creator_address() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let stored = client
        .call_tool("store_text", json!({"text": "hello stdio"}))
        .expect("store_text must succeed");
    let key = stored["key"].as_str().expect("stored key");
    let object = fake.object(key).expect("the stored object must exist");
    assert!(
        !object.metadata.contains_key("created-by"),
        "the stdio transport must not write a creator address"
    );
}

#[test]
fn store_text_fetch_metadata_list_and_delete_round_trip() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let stored = client
        .call_tool(
            "store_text",
            json!({"text": "hello mcp", "filename": "note.txt", "ttl_days": 1}),
        )
        .expect("store_text must succeed");
    assert_eq!(stored["size"], 9);
    assert_eq!(stored["filename"], "note.txt");
    assert_eq!(stored["content_type"], "text/plain");
    let id = stored["id"].as_str().expect("id must be a string");
    let key = stored["key"].as_str().expect("key must be a string");
    let object = fake.object(key).expect("the fake must hold the object");
    assert_eq!(object.body, b"hello mcp");

    let slice = client
        .call_tool("fetch_text", json!({"id": id, "offset": 0, "limit": 5}))
        .expect("fetch_text must succeed");
    assert_eq!(slice["text"], "hello");
    assert_eq!(slice["total_bytes"], 9);
    assert_eq!(slice["returned_bytes"], 5);
    assert_eq!(slice["truncated"], true);

    let date = id.split_once('/').expect("dated id").0;
    let bare = id.split_once('/').expect("dated id").1;
    let meta = client
        .call_tool("fetch_metadata", json!({"id": bare}))
        .expect("fetch_metadata must resolve a bare id");
    assert_eq!(meta["id"], id);
    assert_eq!(meta["filename"], "note.txt");
    assert_eq!(meta["expired"], false);

    let listed = client
        .call_tool("list_recent", json!({"date": date}))
        .expect("list_recent must succeed");
    let items = listed["items"].as_array().expect("items must be an array");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], id);

    let deleted = client
        .call_tool("delete_paste", json!({"id": id}))
        .expect("delete_paste must succeed");
    assert_eq!(deleted["deleted"], id);
    assert!(fake.object(key).is_none());

    let error = client
        .call_tool("fetch_metadata", json!({"id": id}))
        .expect_err("a deleted paste must not be found");
    assert_tool_error(error, "paste not found");
}

#[test]
fn search_text_and_line_reads_work_through_mcp() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let stored = client
        .call_tool(
            "store_text",
            json!({"text": "one\ntwo\nthree\n", "ttl_days": 1}),
        )
        .expect("store_text must succeed");
    let id = stored["id"].as_str().expect("id").to_string();

    let found = client
        .call_tool("search_text", json!({"id": &id, "query": "two"}))
        .expect("search_text must succeed");
    assert_eq!(found["hits"][0]["line"], 2);
    assert_eq!(found["hits"][0]["preview"], "two");

    let tail = client
        .call_tool("fetch_text", json!({"id": &id, "tail_bytes": 5}))
        .expect("tail_bytes must succeed");
    assert_eq!(tail["text"], "hree\n");
    assert!(
        tail.get("offset").is_none(),
        "a short tail must keep the existing response shape: {tail}"
    );

    let lines = client
        .call_tool(
            "fetch_text",
            json!({"id": &id, "line_start": 2, "line_end": 3}),
        )
        .expect("line_start and line_end must succeed");
    assert_eq!(lines["text"], "two\nthree\n");
}

#[test]
fn fetch_text_tail_above_cap_returns_the_end_and_an_offset_for_earlier_bytes() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let payload_len = dayfly::store::MAX_FETCH_TEXT_BYTES as usize + 4096;
    let mut payload = vec![b'a'; payload_len];
    payload[..4096].fill(b'b');
    let marker = b"TAIL-END-MARKER";
    payload[payload_len - marker.len()..].copy_from_slice(marker);
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let id = format!("{today}/tailbig");
    let digest = "0".repeat(64);
    let metadata = common::stored_metadata(
        &(Utc::now() + Duration::days(1)).to_rfc3339(),
        "text/plain",
        payload.len(),
        &digest,
    );
    fake.seed(
        &format!("pastes/{id}"),
        &payload,
        "text/plain",
        &common::metadata_refs(&metadata),
    );
    let mut client = McpClient::spawn(&fake, &[]);

    let tail = client
        .call_tool(
            "fetch_text",
            json!({
                "id": &id,
                "tail_bytes": dayfly::store::MAX_FETCH_TEXT_BYTES + 2048,
            }),
        )
        .expect("a tail above the cap must succeed");
    assert_eq!(
        tail["returned_bytes"],
        json!(dayfly::store::MAX_FETCH_TEXT_BYTES)
    );
    assert_eq!(tail["total_bytes"], json!(payload.len()));
    assert_eq!(tail["truncated"], true);
    let offset = tail["offset"]
        .as_u64()
        .expect("a capped tail must report the offset of the returned text");
    assert_eq!(offset, 4096);
    let text = tail["text"].as_str().expect("text must be a string");
    assert_eq!(text.len() as u64, dayfly::store::MAX_FETCH_TEXT_BYTES);
    assert!(
        text.ends_with("TAIL-END-MARKER"),
        "the returned text must end at the paste end"
    );

    let earlier = client
        .call_tool(
            "fetch_text",
            json!({"id": &id, "offset": 0, "limit": offset}),
        )
        .expect("the reported offset must bound the earlier part");
    let earlier_text = earlier["text"].as_str().expect("text must be a string");
    assert_eq!(earlier_text.len(), offset as usize);
    assert!(
        earlier_text.bytes().all(|byte| byte == b'b'),
        "the earlier page must hold the missing bytes"
    );
}

#[test]
fn store_text_round_trips_title_and_tags_through_mcp() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let stored = client
        .call_tool(
            "store_text",
            json!({
                "text": "body",
                "title": "Build log",
                "tags": ["Ops", "ops", "build"],
                "ttl_days": 1,
            }),
        )
        .expect("store_text must succeed");
    assert_eq!(stored["title"], "Build log");
    assert_eq!(stored["tags"], json!(["ops", "build"]));

    let meta = client
        .call_tool("fetch_metadata", json!({"id": stored["id"]}))
        .expect("fetch_metadata must succeed");
    assert_eq!(meta["title"], "Build log");
    assert_eq!(meta["tags"], json!(["ops", "build"]));

    let listed = client
        .call_tool(
            "list_recent",
            json!({"date": stored["id"].as_str().unwrap().split_once('/').unwrap().0}),
        )
        .expect("list_recent must succeed");
    assert_eq!(listed["items"][0]["title"], "Build log");
    assert_eq!(listed["items"][0]["tags"], json!(["ops", "build"]));
}

#[test]
fn list_recent_returns_a_cursor_for_the_next_page() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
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
    let mut client = McpClient::spawn(&fake, &[]);

    let first = client
        .call_tool("list_recent", json!({"date": today, "limit": 2}))
        .expect("the first page must succeed");
    assert_eq!(first["truncated"], true);
    assert_eq!(first["items"].as_array().expect("items").len(), 2);
    let next = &first["next"];

    let second = client
        .call_tool(
            "list_recent",
            json!({
                "date": today,
                "limit": 2,
                "after_date": next["date"],
                "after_key": next["start_after"],
            }),
        )
        .expect("the second page must succeed");
    assert_eq!(second["items"].as_array().expect("items").len(), 1);
    assert_eq!(second["items"][0]["id"], format!("{today}/ccc"));
    assert_eq!(second["truncated"], false);
    assert!(second["next"].is_null());
}

#[test]
fn list_recent_matches_a_title_case_insensitively() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let matching = client
        .call_tool(
            "store_text",
            json!({"text": "one", "title": "Build log", "ttl_days": 1}),
        )
        .expect("store_text must succeed");
    client
        .call_tool(
            "store_text",
            json!({"text": "two", "title": "Release notes", "ttl_days": 1}),
        )
        .expect("store_text must succeed");
    let date = matching["id"]
        .as_str()
        .expect("id must be a string")
        .split_once('/')
        .expect("id must be dated")
        .0;

    let listed = client
        .call_tool("list_recent", json!({"date": date, "q": "BUILD"}))
        .expect("list_recent must succeed");
    let items = listed["items"].as_array().expect("items must be an array");
    assert_eq!(
        items.len(),
        1,
        "q must match the title case-insensitively: {listed}"
    );
    assert_eq!(items[0]["id"], matching["id"]);
}

#[test]
fn list_recent_matches_a_normalized_tag() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let matching = client
        .call_tool(
            "store_text",
            json!({"text": "one", "tags": ["Ops", "Build"], "ttl_days": 1}),
        )
        .expect("store_text must succeed");
    client
        .call_tool(
            "store_text",
            json!({"text": "two", "tags": ["notes"], "ttl_days": 1}),
        )
        .expect("store_text must succeed");
    let date = matching["id"]
        .as_str()
        .expect("id must be a string")
        .split_once('/')
        .expect("id must be dated")
        .0;

    let listed = client
        .call_tool("list_recent", json!({"date": date, "tag": "OPS"}))
        .expect("list_recent must succeed");
    let items = listed["items"].as_array().expect("items must be an array");
    assert_eq!(
        items.len(),
        1,
        "tag must match one normalized tag: {listed}"
    );
    assert_eq!(items[0]["id"], matching["id"]);
    assert_eq!(items[0]["tags"], json!(["ops", "build"]));
}

#[test]
fn list_recent_applies_both_filters() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let matching = client
        .call_tool(
            "store_text",
            json!({
                "text": "one",
                "title": "Build log",
                "tags": ["ops"],
                "ttl_days": 1,
            }),
        )
        .expect("store_text must succeed");
    client
        .call_tool(
            "store_text",
            json!({
                "text": "two",
                "title": "Build log",
                "tags": ["notes"],
                "ttl_days": 1,
            }),
        )
        .expect("store_text must succeed");
    client
        .call_tool(
            "store_text",
            json!({
                "text": "three",
                "title": "Release notes",
                "tags": ["ops"],
                "ttl_days": 1,
            }),
        )
        .expect("store_text must succeed");
    let date = matching["id"]
        .as_str()
        .expect("id must be a string")
        .split_once('/')
        .expect("id must be dated")
        .0;

    let listed = client
        .call_tool(
            "list_recent",
            json!({"date": date, "q": "build", "tag": "ops"}),
        )
        .expect("list_recent must succeed");
    let items = listed["items"].as_array().expect("items must be an array");
    assert_eq!(
        items.len(),
        1,
        "both filters must apply to the returned page: {listed}"
    );
    assert_eq!(items[0]["id"], matching["id"]);
}

#[test]
fn list_recent_keeps_the_cursor_when_a_filtered_page_is_empty() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let expires = (Utc::now() + Duration::days(1)).to_rfc3339();
    let mut first_meta = common::stored_metadata(&expires, "text/plain", 3, "abc");
    first_meta.push(("title".to_string(), "Haystack".to_string()));
    let mut second_meta = common::stored_metadata(&expires, "text/plain", 3, "abc");
    second_meta.push(("title".to_string(), "Needle".to_string()));
    fake.seed(
        &format!("pastes/{today}/aaa"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&first_meta),
    );
    fake.seed(
        &format!("pastes/{today}/bbb"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&second_meta),
    );
    let mut client = McpClient::spawn(&fake, &[]);

    let first = client
        .call_tool(
            "list_recent",
            json!({"date": today, "limit": 1, "q": "needle"}),
        )
        .expect("the filtered page must succeed");
    assert_eq!(first["truncated"], true);
    let items = first["items"].as_array().expect("items must be an array");
    assert!(
        items.is_empty(),
        "the filter must apply to the returned page: {first}"
    );
    let next = &first["next"];
    assert!(
        next.is_object(),
        "a filtered page must keep the store cursor: {first}"
    );
    assert_eq!(next["start_after"], format!("pastes/{today}/aaa"));

    let second = client
        .call_tool(
            "list_recent",
            json!({
                "date": today,
                "limit": 1,
                "q": "needle",
                "after_date": next["date"],
                "after_key": next["start_after"],
            }),
        )
        .expect("the next page must succeed");
    let items = second["items"].as_array().expect("items must be an array");
    assert_eq!(items.len(), 1, "the cursor must reach the match: {second}");
    assert_eq!(items[0]["id"], format!("{today}/bbb"));
}

#[test]
fn word_alias_round_trip_through_mcp() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let stored = client
        .call_tool("store_text", json!({"text": "hello alias", "ttl_days": 1}))
        .expect("store_text must succeed");
    let id = stored["id"]
        .as_str()
        .expect("id must be a string")
        .to_string();
    let words = stored["words"]
        .as_str()
        .expect("store_text must return words")
        .to_string();
    assert!(
        fake.object(&format!("words/{words}")).is_some(),
        "the alias object must exist"
    );

    let meta = client
        .call_tool("fetch_metadata", json!({"id": words}))
        .expect("fetch_metadata must resolve the alias");
    assert_eq!(meta["id"], id);
    assert_eq!(meta["words"], words);

    let slice = client
        .call_tool("fetch_text", json!({"id": words}))
        .expect("fetch_text must resolve the alias");
    assert_eq!(slice["text"], "hello alias");

    client
        .call_tool("append_text", json!({"id": words, "text": "!"}))
        .expect("append_text must resolve the alias");
    let slice = client
        .call_tool("fetch_text", json!({"id": words}))
        .expect("fetch_text must resolve the alias after an append");
    assert_eq!(slice["text"], "hello alias!");

    let date = id.split_once('/').expect("dated id").0;
    let listed = client
        .call_tool("list_recent", json!({"date": date}))
        .expect("list_recent must succeed");
    assert_eq!(listed["items"][0]["words"], words);

    client
        .call_tool("delete_paste", json!({"id": words}))
        .expect("delete_paste must resolve the alias");
    assert!(fake.object(&format!("pastes/{id}")).is_none());
    assert!(fake.object(&format!("words/{words}")).is_none());
}

#[test]
fn store_file_and_fetch_file_move_bytes_without_json_payloads() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let source_path = common::write_temp_file("mcp-source.bin", b"abcdefghij");
    let dest_path = common::temp_path("mcp-dest.bin");
    let range_path = common::temp_path("mcp-range.bin");
    let mut client = McpClient::spawn(&fake, &[]);

    let stored = client
        .call_tool(
            "store_file",
            json!({
                "path": source_path.to_str().unwrap(),
                "filename": "data.bin",
                "ttl_days": 2
            }),
        )
        .expect("store_file must succeed");
    assert_eq!(stored["size"], 10);
    assert_eq!(stored["filename"], "data.bin");
    let id = stored["id"].as_str().expect("id must be a string");

    let fetched = client
        .call_tool(
            "fetch_file",
            json!({"id": id, "dest_path": dest_path.to_str().unwrap()}),
        )
        .expect("fetch_file must succeed");
    assert_eq!(fetched["id"], id);
    assert_eq!(
        std::fs::read(&dest_path).expect("downloaded file must exist"),
        b"abcdefghij"
    );

    client
        .call_tool(
            "fetch_file",
            json!({
                "id": id,
                "dest_path": range_path.to_str().unwrap(),
                "range_start": 2,
                "range_end": 4
            }),
        )
        .expect("ranged fetch_file must succeed");
    assert_eq!(
        std::fs::read(&range_path).expect("ranged file must exist"),
        b"cde"
    );

    let _ = std::fs::remove_file(source_path);
    let _ = std::fs::remove_file(dest_path);
    let _ = std::fs::remove_file(range_path);
}

#[test]
fn text_cap_and_file_cap_are_enforced_through_mcp() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let source_path = common::write_temp_file("mcp-over-cap.bin", b"123456");
    let mut client = McpClient::spawn(
        &fake,
        &[
            ("DAYFLY_MAX_TEXT_BYTES", "5"),
            ("DAYFLY_MAX_FILE_BYTES", "5"),
        ],
    );

    let error = client
        .call_tool("store_text", json!({"text": "123456"}))
        .expect_err("six text bytes must exceed a five-byte cap");
    assert_tool_error(error, "payload too large");
    assert!(fake.keys().is_empty());

    let error = client
        .call_tool(
            "store_file",
            json!({"path": source_path.to_str().unwrap(), "filename": "over.bin"}),
        )
        .expect_err("six file bytes must exceed a five-byte cap");
    assert_tool_error(error, "payload too large");
    assert!(fake.keys().is_empty());
    let _ = std::fs::remove_file(source_path);
}

#[test]
fn errors_are_reported_for_missing_and_invalid_inputs() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let error = client
        .call_tool("fetch_text", json!({"id": "2026-10-28/missing"}))
        .expect_err("a missing paste must be an error");
    assert_tool_error(error, "paste not found");

    let error = client
        .call_tool("fetch_metadata", json!({"id": "../etc/passwd"}))
        .expect_err("a traversal id must be rejected");
    assert_json_rpc_error(error, -32602, "invalid id");

    let error = client
        .call_tool("store_file", json!({"path": "/no/such/dayfly/file"}))
        .expect_err("a missing local file must be an error");
    assert_json_rpc_error(error, -32603, "io error");

    let error = client
        .call_tool("list_recent", json!({"date": "not-a-date"}))
        .expect_err("an invalid date must be an error");
    assert_json_rpc_error(error, -32602, "invalid date");

    let error = client
        .call_tool("delete_paste", json!({"id": ".."}))
        .expect_err("a traversal id must be rejected on delete");
    assert_json_rpc_error(error, -32602, "invalid id");
}

#[test]
fn ttl_days_zero_is_rejected() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let error = client
        .call_tool(
            "store_text",
            json!({"text": "expired at creation", "ttl_days": 0}),
        )
        .expect_err("ttl_days=0 must be rejected");
    assert_json_rpc_error(error, -32602, "ttl_days");

    let error = client
        .call_tool(
            "store_file",
            json!({"path": "/no/such/file", "ttl_days": 0}),
        )
        .expect_err("ttl_days=0 must be rejected before the file is read");
    assert_json_rpc_error(error, -32602, "ttl_days");
}

#[test]
fn mixed_ttl_forms_are_rejected() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let error = client
        .call_tool(
            "store_text",
            json!({"text": "mixed", "ttl": "1h", "ttl_days": 7}),
        )
        .expect_err("ttl plus ttl_days must be rejected");
    assert_json_rpc_error(error, -32602, "ttl");

    let error = client
        .call_tool(
            "store_file",
            json!({"path": "/no/such/file", "ttl": "1h", "ttl_days": 7}),
        )
        .expect_err("ttl plus ttl_days must be rejected before the file is read");
    assert_json_rpc_error(error, -32602, "ttl");
}

#[test]
fn list_recent_reports_that_listing_is_off() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[("DAYFLY_LIST_ENABLED", "0")]);

    let error = client
        .call_tool("list_recent", json!({}))
        .expect_err("listing must be off");
    assert_tool_error(error, "Listing is turned off on this instance.");
}

#[test]
fn list_recent_refuses_the_gate_without_a_bearer_token() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[("DAYFLY_LIST_REQUIRES_TOKEN", "1")]);

    let error = client
        .call_tool("list_recent", json!({}))
        .expect_err("the list gate must refuse a server with no token");
    assert_tool_error(error, "DAYFLY_LIST_REQUIRES_TOKEN");
}

#[test]
fn list_recent_allows_stdio_when_the_gate_has_a_bearer_token() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(
        &fake,
        &[
            ("DAYFLY_LIST_REQUIRES_TOKEN", "1"),
            ("DAYFLY_HTTP_BEARER_TOKEN", "list-secret"),
        ],
    );

    let listed = client
        .call_tool("list_recent", json!({}))
        .expect("stdio is the local trust boundary");
    assert!(listed["items"].is_array(), "got: {listed}");
}

#[test]
fn list_recent_filters_expired_objects_through_mcp() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let valid = common::stored_metadata(
        &(Utc::now() + chrono::Duration::days(1)).to_rfc3339(),
        "text/plain",
        3,
        "abc",
    );
    let expired = common::stored_metadata(
        &(Utc::now() - chrono::Duration::days(1)).to_rfc3339(),
        "text/plain",
        3,
        "abc",
    );
    fake.seed(
        &format!("pastes/{today}/valid"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&valid),
    );
    fake.seed(
        &format!("pastes/{today}/expired"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&expired),
    );
    let mut client = McpClient::spawn(&fake, &[]);

    let listed = client
        .call_tool("list_recent", json!({"date": today, "limit": 10}))
        .expect("list_recent must succeed");
    let items = listed["items"].as_array().expect("items must be an array");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], format!("{today}/valid"));
}

#[test]
fn fetch_metadata_rejects_an_expired_paste_through_mcp() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let expired = common::stored_metadata(
        &(Utc::now() - chrono::Duration::days(1)).to_rfc3339(),
        "text/plain",
        3,
        "abc",
    );
    fake.seed(
        &format!("pastes/{today}/expired"),
        b"abc",
        "text/plain",
        &common::metadata_refs(&expired),
    );
    let mut client = McpClient::spawn(&fake, &[]);

    let error = client
        .call_tool("fetch_metadata", json!({"id": format!("{today}/expired")}))
        .expect_err("fetch_metadata must reject an expired paste");
    assert_tool_error(error, "paste expired");
}

#[test]
fn fetch_file_rejects_malformed_ranges_before_writing() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);
    let stored = client
        .call_tool("store_text", json!({"text": "abcdefghij"}))
        .expect("text must store");
    let id = stored["id"]
        .as_str()
        .expect("id must be a string")
        .to_string();

    let dest = common::temp_path("mcp-bad-range.bin");
    std::fs::write(&dest, b"keep me").expect("destination sentinel must be writable");

    // An end without a start is a malformed request, not "whole paste".
    let error = client
        .call_tool(
            "fetch_file",
            json!({
                "id": id,
                "dest_path": dest.to_str().unwrap(),
                "range_end": 4
            }),
        )
        .expect_err("range_end without range_start must be rejected");
    assert_json_rpc_error(error, -32602, "range");
    assert_eq!(
        std::fs::read(&dest).expect("destination must still exist"),
        b"keep me",
        "a rejected range must not touch the destination"
    );

    // A reversed range must not truncate the destination or report success.
    let error = client
        .call_tool(
            "fetch_file",
            json!({
                "id": id,
                "dest_path": dest.to_str().unwrap(),
                "range_start": 5,
                "range_end": 2
            }),
        )
        .expect_err("a reversed range must be rejected");
    assert_json_rpc_error(error, -32602, "range");
    assert_eq!(
        std::fs::read(&dest).expect("destination must still exist"),
        b"keep me",
        "a rejected range must not truncate the destination"
    );

    // A start-only range still downloads to the end.
    client
        .call_tool(
            "fetch_file",
            json!({
                "id": id,
                "dest_path": dest.to_str().unwrap(),
                "range_start": 2
            }),
        )
        .expect("a start-only range must succeed");
    assert_eq!(
        std::fs::read(&dest).expect("destination must exist"),
        b"cdefghij"
    );

    let _ = std::fs::remove_file(dest);
}

#[test]
fn fetch_file_missing_object_returns_an_error_without_writing() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let dest_path = common::temp_path("mcp-missing.bin");
    let mut client = McpClient::spawn(&fake, &[]);

    let error = client
        .call_tool(
            "fetch_file",
            json!({
                "id": "2026-10-28/missing",
                "dest_path": dest_path.to_str().unwrap()
            }),
        )
        .expect_err("a missing object must be an error");
    assert_tool_error(error, "paste not found");
    assert!(
        !dest_path.exists(),
        "a failed fetch must not create the destination file"
    );
}

#[test]
fn set_ttl_updates_expiry_and_keeps_alias() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[]);

    let stored = client
        .call_tool("store_text", json!({"text": "ttl body", "ttl_days": 1}))
        .expect("store_text must succeed");
    let id = stored["id"]
        .as_str()
        .expect("id must be a string")
        .to_string();
    let words = stored["words"]
        .as_str()
        .expect("words must be a string")
        .to_string();

    let updated = client
        .call_tool("set_ttl", json!({"id": words, "ttl": "1h"}))
        .expect("set_ttl must succeed");
    assert_eq!(updated["id"].as_str(), Some(id.as_str()));
    assert_eq!(updated["words"].as_str(), Some(words.as_str()));
    let expires = chrono::DateTime::parse_from_rfc3339(
        updated["expires_at"]
            .as_str()
            .expect("expires_at must be a string"),
    )
    .expect("expires_at must be RFC 3339")
    .with_timezone(&Utc);
    let seconds = (expires - Utc::now()).num_seconds();
    assert!(
        (seconds - 3_600).abs() < 60,
        "the new expiry must be about one hour away, got {seconds}"
    );

    let meta = client
        .call_tool("fetch_metadata", json!({"id": id}))
        .expect("fetch_metadata must succeed");
    assert_eq!(meta["expires_at"], updated["expires_at"]);
    assert_eq!(meta["words"], updated["words"]);
}

#[test]
fn paste_tokens_work_through_mcp_store_metadata_delete_and_set_ttl() {
    let runtime = runtime();
    let fake = runtime.block_on(FakeS3::start());
    let mut client = McpClient::spawn(&fake, &[("DAYFLY_PASTE_TOKENS", "true")]);

    let stored = client
        .call_tool("store_text", json!({"text": "mcp token"}))
        .expect("store_text must succeed");
    let token = stored["paste_token"]
        .as_str()
        .expect("store_text must return the token")
        .to_string();
    assert_eq!(token.len(), 32);
    let id = stored["id"]
        .as_str()
        .expect("id must be a string")
        .to_string();
    let key = stored["key"]
        .as_str()
        .expect("key must be a string")
        .to_string();

    let meta = client
        .call_tool("fetch_metadata", json!({"id": &id}))
        .expect("fetch_metadata must succeed");
    assert!(
        meta.get("paste_token").is_none(),
        "fetch_metadata must not return the token: {meta}"
    );
    assert!(
        !meta.to_string().contains(&token),
        "fetch_metadata must not leak the token"
    );
    assert!(
        !meta.to_string().contains("paste-token-sha256"),
        "fetch_metadata must not leak the hash"
    );

    let error = client
        .call_tool("delete_paste", json!({"id": &id}))
        .expect_err("delete_paste must require the token");
    assert_tool_error(error, "unauthorized");
    assert!(
        fake.object(&key).is_some(),
        "a refused delete must keep the object"
    );

    let error = client
        .call_tool("set_ttl", json!({"id": &id, "ttl": "1h"}))
        .expect_err("set_ttl must require the token");
    assert_tool_error(error, "unauthorized");

    let extended = client
        .call_tool(
            "set_ttl",
            json!({"id": &id, "ttl": "1h", "paste_token": &token}),
        )
        .expect("set_ttl with the token must succeed");
    assert_eq!(extended["id"], id);

    let deleted = client
        .call_tool("delete_paste", json!({"id": &id, "paste_token": &token}))
        .expect("delete_paste with the token must succeed");
    assert_eq!(deleted["deleted"], id);
    assert!(fake.object(&key).is_none());
}
