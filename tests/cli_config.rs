//! CLI tests for the optional environment file.

use std::path::PathBuf;
use std::process::{Command, Stdio};

use dayfly::config::Config;

fn temp_env_file(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "dayfly-cli-config-{}-{name}.env",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    path
}

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dayfly"));
    for name in [
        "S3_ENDPOINT",
        "S3_BUCKET",
        "S3_REGION",
        "S3_ACCESS_KEY_ID",
        "S3_SECRET_ACCESS_KEY",
        "S3_ACCESS_KEY_ID_FILE",
        "S3_SECRET_ACCESS_KEY_FILE",
        "DAYFLY_MAX_TEXT_BYTES",
        "DAYFLY_MAX_FILE_BYTES",
        "DAYFLY_MAX_PASTE_BYTES",
        "DAYFLY_ALIAS_WORDS",
        "DAYFLY_DEFAULT_TTL_DAYS",
        "DAYFLY_LIST_DEFAULT_DAYS",
        "DAYFLY_RETENTION_BY_SIZE",
        "DAYFLY_RETENTION_MIN_DAYS",
        "DAYFLY_RETENTION_MAX_DAYS",
        "DAYFLY_HTTP_BIND",
        "DAYFLY_LOG_FORMAT",
        "DAYFLY_METRICS_BIND",
        "DAYFLY_METRICS_ALLOWED_NETWORKS",
        "DAYFLY_TRUSTED_PROXIES",
        "DAYFLY_PUBLIC_BASE_URL",
        "DAYFLY_LIST_REQUIRES_TOKEN",
        "DAYFLY_WRITE_REQUIRES_TOKEN",
        "DAYFLY_PASTE_TOKENS",
        "DAYFLY_EXPOSE_CREATOR_ADDR",
        "DAYFLY_RATE_LIMIT_PER_MINUTE",
        "DAYFLY_SHOW_WORDS",
        "DAYFLY_SHOW_INTERNAL_PATHS",
        "DAYFLY_INLINE_PDF",
        "DAYFLY_HTTP_BEARER_TOKEN",
        "DAYFLY_HTTP_BEARER_TOKEN_FILE",
        "DAYFLY_MCP_LOCAL_ROOT",
        "DAYFLY_FAVICON_PATH",
        "DAYFLY_ROBOTS_TXT_PATH",
        "DAYFLY_SECURITY_TXT_PATH",
        "DAYFLY_VIEW_LINE_NUMBERS",
        "DAYFLY_CONFIG",
        "RUST_LOG",
        "HOME",
        "XDG_CONFIG_HOME",
    ] {
        command.env_remove(name);
    }
    command.stdin(Stdio::null());
    command.stdout(Stdio::piped());
    command.stderr(Stdio::piped());
    command
}

#[test]
fn config_file_supplies_values_and_verbose_shows_startup() {
    let path = temp_env_file("values");
    std::fs::write(
        &path,
        "S3_ENDPOINT=https://file.example:3900\nS3_BUCKET=file-bucket\nS3_ACCESS_KEY_ID=file-key\nS3_SECRET_ACCESS_KEY=file-secret\n",
    )
    .expect("temporary config file must be writable");

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("--verbose")
        .arg("mcp")
        .output()
        .expect("dayfly must start");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("dayfly starting: bucket=file-bucket"),
        "the config file values must reach startup: {stderr}"
    );
    assert!(
        stderr.contains("INFO"),
        "--verbose must show the INFO startup line: {stderr}"
    );
    let _ = std::fs::remove_file(path);
}

#[test]
fn a_named_config_file_must_exist() {
    let path = temp_env_file("missing");
    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("mcp")
        .output()
        .expect("dayfly must start");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cannot read config file"),
        "a missing named file must fail: {stderr}"
    );
    assert!(
        stderr.contains(path.to_str().expect("path must be UTF-8")),
        "the error must name the path: {stderr}"
    );
}

#[test]
fn process_environment_wins_over_the_config_file() {
    let path = temp_env_file("precedence");
    std::fs::write(
        &path,
        "S3_ENDPOINT=https://file.example:3900\nS3_BUCKET=file-bucket\nS3_ACCESS_KEY_ID=file-key\nS3_SECRET_ACCESS_KEY=file-secret\n",
    )
    .expect("temporary config file must be writable");

    let output = command()
        .env("S3_BUCKET", "environment-bucket")
        .arg("--config")
        .arg(&path)
        .arg("--verbose")
        .arg("mcp")
        .output()
        .expect("dayfly must start");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("dayfly starting: bucket=environment-bucket"),
        "the process environment must win: {stderr}"
    );
    let _ = std::fs::remove_file(path);
}

fn temp_config_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dayfly-cli-init-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn config_init_writes_a_parseable_private_file() {
    let dir = temp_config_dir("private");
    let path = dir.join("dayfly.env");

    let output = command()
        .arg("config")
        .arg("init")
        .arg("--out")
        .arg(&path)
        .output()
        .expect("config init must run");
    assert!(
        output.status.success(),
        "config init must succeed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Wrote"), "got: {stdout}");
    assert!(stdout.contains("S3_ENDPOINT"), "got: {stdout}");
    assert!(path.exists());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }

    let config = Config::from_env_file(Some(&path)).expect("the generated file must parse");
    assert_eq!(config.bucket, "pastebin-test");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_init_refuses_to_replace_without_force() {
    let dir = temp_config_dir("refuse");
    let path = dir.join("dayfly.env");
    let args = ["config", "init", "--out"];
    let first = command()
        .args(args)
        .arg(&path)
        .output()
        .expect("config init must run");
    assert!(first.status.success());
    let original = std::fs::read_to_string(&path).expect("the file must exist");
    std::fs::write(&path, "S3_BUCKET=changed\n").expect("the file must be writable");

    let second = command()
        .args(args)
        .arg(&path)
        .output()
        .expect("config init must run");
    assert!(!second.status.success(), "a second run must fail");
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(stderr.contains("already exists"), "got: {stderr}");
    assert_ne!(
        std::fs::read_to_string(&path).expect("the file must still exist"),
        original,
        "the existing file must not be replaced"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_init_force_replaces_an_existing_file() {
    let dir = temp_config_dir("force");
    let path = dir.join("dayfly.env");
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    std::fs::write(&path, "S3_BUCKET=changed\n").expect("the file must be writable");

    let output = command()
        .arg("config")
        .arg("init")
        .arg("--out")
        .arg(&path)
        .arg("--force")
        .output()
        .expect("config init must run");
    assert!(
        output.status.success(),
        "config init --force must succeed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(std::fs::read_to_string(&path)
        .expect("the file must exist")
        .contains("S3_BUCKET=pastebin-test"));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn env_file_name_is_gitignored() {
    let ignore = include_str!("../.gitignore");
    assert!(
        ignore.lines().any(|line| line.trim() == ".env"),
        "the .env name must be ignored"
    );
    assert!(
        ignore.lines().any(|line| line.trim() == "deploy/*.env"),
        "deployment env files must be ignored"
    );
}

fn init_file(path: &std::path::Path) {
    let output = command()
        .arg("config")
        .arg("init")
        .arg("--out")
        .arg(path)
        .output()
        .expect("config init must run");
    assert!(
        output.status.success(),
        "config init must succeed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn config_init_ignores_a_malformed_existing_config() {
    let dir = temp_config_dir("init-from-broken");
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    let broken = dir.join("bad.env");
    let out = dir.join("new.env");
    std::fs::write(&broken, "BROKEN LINE\n").expect("the broken file must be writable");

    let output = command()
        .arg("--config")
        .arg(&broken)
        .arg("config")
        .arg("init")
        .arg("--out")
        .arg(&out)
        .output()
        .expect("config init must run");
    assert!(
        output.status.success(),
        "config init must not parse the old file: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(out.exists(), "config init must write the requested file");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_init_force_replaces_a_malformed_config() {
    let dir = temp_config_dir("init-force-broken");
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    let path = dir.join("dayfly.env");
    std::fs::write(&path, "DAYFLY_LOG_FORMAT=xml\n").expect("the broken file must be writable");

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("init")
        .arg("--force")
        .output()
        .expect("config init must run");
    assert!(
        output.status.success(),
        "config init --force must repair a malformed file: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(std::fs::read_to_string(&path)
        .expect("the replaced file must exist")
        .contains("S3_BUCKET=pastebin-test"));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_check_rejects_a_blank_process_token_with_an_env_file() {
    let dir = temp_config_dir("check-blank-token");
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    let path = dir.join("dayfly.env");
    std::fs::write(
        &path,
        "S3_ENDPOINT=https://s3.example.invalid\n\
         S3_BUCKET=bucket\n\
         S3_ACCESS_KEY_ID=key\n\
         S3_SECRET_ACCESS_KEY=secret\n\
         DAYFLY_HTTP_BEARER_TOKEN=file-token\n",
    )
    .expect("the env file must be writable");

    let output = command()
        .env("DAYFLY_HTTP_BEARER_TOKEN", "   ")
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    assert!(
        !output.status.success(),
        "a set-but-blank process token must fail the check"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("DAYFLY_HTTP_BEARER_TOKEN"),
        "the error must name the variable: {stderr}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_check_accepts_a_generated_file_and_prints_every_name() {
    let dir = temp_config_dir("check-valid");
    let path = dir.join("dayfly.env");
    init_file(&path);

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    assert!(
        output.status.success(),
        "config check must pass: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    for name in [
        "S3_ENDPOINT",
        "S3_BUCKET",
        "S3_ACCESS_KEY_ID",
        "S3_SECRET_ACCESS_KEY",
        "S3_REGION",
        "DAYFLY_MAX_TEXT_BYTES",
        "DAYFLY_PUBLIC_BASE_URL",
        "DAYFLY_SHOW_WORDS",
    ] {
        assert!(stdout.contains(name), "missing {name} in output: {stdout}");
    }
    assert!(stdout.contains("configuration check: ok"));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_check_reports_multiple_faults_in_one_run() {
    let dir = temp_config_dir("check-faults");
    let path = dir.join("dayfly.env");
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    std::fs::write(
        &path,
        "S3_ENDPOINT=ftp://bad.example\nS3_ACCESS_KEY_ID=key\nS3_SECRET_ACCESS_KEY=secret\n",
    )
    .expect("the env file must be writable");

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    assert!(!output.status.success(), "two faults must fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("S3_ENDPOINT"), "got: {stderr}");
    assert!(stderr.contains("S3_BUCKET"), "got: {stderr}");
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(unix)]
#[test]
fn config_check_strict_turns_a_secret_file_warning_into_a_fault() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_config_dir("check-strict");
    let path = dir.join("dayfly.env");
    let secret = dir.join("access-key");
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    std::fs::write(&secret, "access-key-value").expect("the secret file must be writable");
    std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o644))
        .expect("the secret file mode must be set");
    std::fs::write(
        &path,
        format!(
            "S3_ENDPOINT=https://s3.example.invalid\nS3_BUCKET=bucket\nS3_ACCESS_KEY_ID_FILE={}\nS3_SECRET_ACCESS_KEY=secret\n",
            secret.display()
        ),
    )
    .expect("the env file must be writable");

    let normal = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    assert!(
        normal.status.success(),
        "a warning must not fail without --strict: {}",
        String::from_utf8_lossy(&normal.stderr)
    );
    assert!(
        String::from_utf8_lossy(&normal.stdout).contains("warning:"),
        "the warning must be printed"
    );

    let strict = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .arg("--strict")
        .output()
        .expect("config check must run");
    assert!(!strict.status.success(), "--strict must fail on a warning");
    let stderr = String::from_utf8_lossy(&strict.stderr);
    assert!(
        stderr.contains("warnings are faults under --strict"),
        "got: {stderr}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_check_warns_when_the_total_cap_lowers_a_creation_cap() {
    let dir = temp_config_dir("check-total-cap");
    let path = dir.join("dayfly.env");
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    std::fs::write(
        &path,
        "S3_ENDPOINT=https://s3.example.invalid\n\
         S3_BUCKET=bucket\n\
         S3_ACCESS_KEY_ID=key\n\
         S3_SECRET_ACCESS_KEY=secret\n\
         DAYFLY_MAX_TEXT_BYTES=1000\n\
         DAYFLY_MAX_FILE_BYTES=2000\n\
         DAYFLY_MAX_PASTE_BYTES=500\n",
    )
    .expect("the env file must be writable");

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    assert!(
        output.status.success(),
        "a lower total cap must warn, not fail: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("warning:"), "got: {stdout}");
    assert!(
        stdout.contains("DAYFLY_MAX_PASTE_BYTES (500)"),
        "the warning must name the total cap: {stdout}"
    );
    assert!(
        stdout.contains("DAYFLY_MAX_TEXT_BYTES (1000)"),
        "the warning must name the text cap: {stdout}"
    );
    assert!(
        stdout.contains("DAYFLY_MAX_FILE_BYTES (2000)"),
        "the warning must name the file cap: {stdout}"
    );
    assert_eq!(
        stdout.matches("The total paste cap wins").count(),
        2,
        "each incoherent pair must say which cap wins: {stdout}"
    );

    let strict = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .arg("--strict")
        .output()
        .expect("config check must run");
    assert!(
        !strict.status.success(),
        "--strict must fail on the total-cap warning"
    );
    let stderr = String::from_utf8_lossy(&strict.stderr);
    assert!(
        stderr.contains("warnings are faults under --strict"),
        "got: {stderr}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_check_missing_secret_file_names_the_path_and_not_the_secret() {
    let dir = temp_config_dir("check-missing-secret");
    let path = dir.join("dayfly.env");
    let missing = dir.join("missing-access-key");
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    std::fs::write(
        &path,
        format!(
            "S3_ENDPOINT=https://s3.example.invalid\nS3_BUCKET=bucket\nS3_ACCESS_KEY_ID_FILE={}\nS3_SECRET_ACCESS_KEY=top-secret-value\n",
            missing.display()
        ),
    )
    .expect("the env file must be writable");

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    assert!(!output.status.success(), "a missing secret file must fail");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        text.contains(missing.to_str().expect("path must be UTF-8")),
        "the error must name the path: {text}"
    );
    assert!(
        !text.contains("top-secret-value"),
        "the secret value must never appear: {text}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_check_accepts_relative_secret_files() {
    let dir = temp_config_dir("check-relative-valid");
    let path = dir.join("dayfly.env");
    let access_name = format!("access-key-{}", std::process::id());
    let secret_name = format!("secret-key-{}", std::process::id());
    let token_name = format!("bearer-token-{}", std::process::id());
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    std::fs::write(dir.join(&access_name), "relative-access-value\n")
        .expect("the access key file must be writable");
    std::fs::write(dir.join(&secret_name), "relative-secret-value\n")
        .expect("the secret key file must be writable");
    std::fs::write(dir.join(&token_name), "relative-token-value\n")
        .expect("the token file must be writable");
    std::fs::write(
        &path,
        format!(
            "S3_ENDPOINT=https://s3.example.invalid\n\
             S3_BUCKET=bucket\n\
             S3_ACCESS_KEY_ID_FILE={access_name}\n\
             S3_SECRET_ACCESS_KEY_FILE={secret_name}\n\
             DAYFLY_HTTP_BEARER_TOKEN_FILE={token_name}\n"
        ),
    )
    .expect("the env file must be writable");

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "a relative secret file must resolve against the env file directory: stdout={stdout} stderr={stderr}"
    );
    assert!(
        stdout.contains("configuration check: ok"),
        "a valid env file must pass: {stdout}"
    );
    for secret in [
        "relative-access-value",
        "relative-secret-value",
        "relative-token-value",
    ] {
        assert!(
            !stdout.contains(secret) && !stderr.contains(secret),
            "the check must not print a secret value: stdout={stdout} stderr={stderr}"
        );
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_check_reports_relative_secret_files_and_every_fault() {
    let dir = temp_config_dir("check-relative-faults");
    let path = dir.join("dayfly.env");
    let access_name = format!("access-key-{}", std::process::id());
    let missing_root = format!("missing-directory-{}", std::process::id());
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    std::fs::write(dir.join(&access_name), "relative-access-value\n")
        .expect("the access key file must be writable");
    std::fs::write(
        &path,
        format!(
            "S3_ENDPOINT=https://s3.example.invalid\n\
             S3_ACCESS_KEY_ID_FILE={access_name}\n\
             DAYFLY_TTL_CHOICES=0\n\
             DAYFLY_MCP_LOCAL_ROOT={missing_root}\n"
        ),
    )
    .expect("the env file must be writable");

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    assert!(!output.status.success(), "the faults must fail the check");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("S3_BUCKET"),
        "the missing bucket must be reported: {stderr}"
    );
    assert!(
        stderr.contains("DAYFLY_TTL_CHOICES"),
        "the invalid TTL choice must be reported in the same run: {stderr}"
    );
    assert!(
        stderr.contains("DAYFLY_MCP_LOCAL_ROOT"),
        "the missing local root must be reported in the same run: {stderr}"
    );
    assert!(
        !stderr.contains("cannot read S3_ACCESS_KEY_ID_FILE"),
        "the relative access key file must resolve against the env file directory: {stderr}"
    );
    assert!(
        !stderr.contains("S3_ACCESS_KEY_ID or S3_ACCESS_KEY_ID_FILE"),
        "the relative access key file must supply the access key: {stderr}"
    );
    assert!(
        !stderr.contains("relative-access-value"),
        "the check must not print a secret value: {stderr}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

fn write_auth_without_a_token_file(dir: &std::path::Path) -> PathBuf {
    std::fs::create_dir_all(dir).expect("the directory must be creatable");
    let path = dir.join("dayfly.env");
    std::fs::write(
        &path,
        "S3_ENDPOINT=https://s3.example.invalid\n\
         S3_BUCKET=bucket\n\
         S3_ACCESS_KEY_ID=key\n\
         S3_SECRET_ACCESS_KEY=secret\n\
         DAYFLY_WRITE_REQUIRES_TOKEN=true\n",
    )
    .expect("the env file must be writable");
    path
}

#[test]
fn config_check_refuses_write_auth_without_a_bearer_token() {
    let dir = temp_config_dir("check-write-auth");
    let path = write_auth_without_a_token_file(&dir);

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    assert!(
        !output.status.success(),
        "write auth without a bearer token must fail: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("DAYFLY_WRITE_REQUIRES_TOKEN"),
        "the error must name the setting: {stderr}"
    );
    assert!(
        stderr.contains("DAYFLY_HTTP_BEARER_TOKEN"),
        "the error must name the missing variable: {stderr}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_check_accepts_write_auth_with_a_bearer_token() {
    let dir = temp_config_dir("check-write-auth-token");
    std::fs::create_dir_all(&dir).expect("the directory must be creatable");
    let path = dir.join("dayfly.env");
    std::fs::write(
        &path,
        "S3_ENDPOINT=https://s3.example.invalid\n\
         S3_BUCKET=bucket\n\
         S3_ACCESS_KEY_ID=key\n\
         S3_SECRET_ACCESS_KEY=secret\n\
         DAYFLY_WRITE_REQUIRES_TOKEN=true\n\
         DAYFLY_HTTP_BEARER_TOKEN=secret-token\n",
    )
    .expect("the env file must be writable");

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("config")
        .arg("check")
        .output()
        .expect("config check must run");
    assert!(
        output.status.success(),
        "write auth with a bearer token must pass: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("DAYFLY_WRITE_REQUIRES_TOKEN: set"),
        "the check must report the setting: {stdout}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn startup_refuses_write_auth_without_a_bearer_token() {
    let dir = temp_config_dir("start-write-auth");
    let path = write_auth_without_a_token_file(&dir);

    let output = command()
        .arg("--config")
        .arg(&path)
        .arg("mcp")
        .output()
        .expect("dayfly must start");
    assert!(
        !output.status.success(),
        "write auth without a bearer token must stop startup: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("DAYFLY_WRITE_REQUIRES_TOKEN"),
        "the error must name the setting: {stderr}"
    );
    assert!(
        stderr.contains("DAYFLY_HTTP_BEARER_TOKEN"),
        "the error must name the missing variable: {stderr}"
    );
    let _ = std::fs::remove_dir_all(dir);
}
