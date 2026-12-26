//! dayfly: internal pastebin/file-share backed by a private
//! Garage bucket, with no database in v1.
//!
//! Two modes share one S3 core:
//! * MCP server over stdio (default, no subcommand) — primary interface.
//! * HTTP mode (`serve`) — plain-curl API, a small server-rendered human
//!   frontend (`/`, `/pastes`, `/view/<id>`), and the MCP server over
//!   streamable HTTP at `/mcp`.
//!
//! Logging goes to stderr only in both modes, so the MCP JSON-RPC
//! stream on stdout is never corrupted. Credentials come from
//! environment variables or credential files and are never logged.

use std::env;
use std::fmt::Write as _;
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};
use rmcp::transport::stdio;
use rmcp::ServiceExt;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::EnvFilter;

use dayfly::config::{
    bind_is_loopback, credential_warnings, ensure_bind_is_safe, environment_file_warnings,
    log_format_from_env_file, Config, ConfigSource, LogFormat, CONFIG_FIELDS,
};
use dayfly::http;
use dayfly::http::AppState;
use dayfly::mcp;
use dayfly::metrics::Metrics;
use dayfly::reload;
use dayfly::store::{log_paste_id, CleanupOptions, CleanupReport, Store, StoreHandle};

#[derive(Parser)]
#[command(
    name = "dayfly",
    version,
    about = "Internal pastebin backed by a private Garage bucket",
    after_help = "Precedence: process environment, then the --config file, then built-in defaults. RUST_LOG overrides --verbose."
)]
struct Cli {
    /// Environment file to read. DAYFLY_CONFIG sets the same path.
    #[arg(long, global = true, value_name = "PATH")]
    config: Option<PathBuf>,
    /// Show INFO logs. RUST_LOG overrides this flag.
    #[arg(long, global = true)]
    verbose: bool,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Run the MCP server over stdio (also the default with no subcommand).
    Mcp,
    /// Run HTTP mode: curl API, the human frontend, and MCP at /mcp.
    Serve {
        /// Bind address, overriding DAYFLY_HTTP_BIND.
        #[arg(long)]
        bind: Option<String>,
    },
    /// Manage the environment file.
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
    /// Apply a bucket lifecycle configuration.
    Lifecycle {
        #[command(subcommand)]
        action: LifecycleAction,
    },
    /// Delete expired objects and abort stale multipart uploads.
    Cleanup {
        /// Report the items without changing the bucket.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum LifecycleAction {
    /// Merge rules from a JSON document into the bucket lifecycle config.
    Apply {
        /// Path to the S3 lifecycle JSON document.
        #[arg(long, value_name = "PATH")]
        file: PathBuf,
        /// Print the plan without writing to the bucket.
        #[arg(long)]
        dry_run: bool,
        /// Allow an expiration at or below the maximum TTL.
        ///
        /// An object can then be deleted before its read-time expiry.
        #[arg(long)]
        allow_short_expiration: bool,
    },
}

#[derive(Subcommand)]
enum ConfigAction {
    /// Write a new environment file.
    Init {
        /// Write here instead of the --config or default path.
        #[arg(long)]
        out: Option<PathBuf>,
        /// Replace an existing file.
        #[arg(long)]
        force: bool,
    },
    /// Validate the environment file without starting a transport.
    Check {
        /// Treat warnings as faults.
        #[arg(long)]
        strict: bool,
    },
}

/// Name the bind state in one line for `config check`.
fn exposure_state(bind: &str, has_token: bool, allow_unauthenticated: bool) -> &'static str {
    if bind_is_loopback(bind) {
        "loopback"
    } else if has_token {
        "non-loopback with a token"
    } else if allow_unauthenticated {
        "non-loopback without a token, opted in"
    } else {
        "non-loopback without a token, refused"
    }
}

/// Validate the environment file and print one line per setting.
fn check_config_file(path: Option<PathBuf>, explicit: bool, strict: bool) -> anyhow::Result<()> {
    let existing_path = path.as_deref().filter(|path| path.exists());
    if explicit {
        if let Some(path) = path.as_deref().filter(|path| !path.exists()) {
            anyhow::bail!(
                "cannot read config file {}: file does not exist",
                path.display()
            );
        }
    }
    let source =
        ConfigSource::from_env_file(existing_path).map_err(|error| anyhow::anyhow!("{error}"))?;

    let mut warnings = Vec::new();
    if let Some(path) = existing_path {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Ok(metadata) = std::fs::metadata(path) {
                println!(
                    "env file: {} (mode {:04o})",
                    path.display(),
                    metadata.permissions().mode() & 0o777
                );
            }
        }
        #[cfg(not(unix))]
        println!("env file: {}", path.display());
        warnings.extend(environment_file_warnings(path));
    }
    for field in CONFIG_FIELDS {
        let file_value = match field.name {
            "S3_ACCESS_KEY_ID" => source.get_nonempty("S3_ACCESS_KEY_ID_FILE"),
            "S3_SECRET_ACCESS_KEY" => source.get_nonempty("S3_SECRET_ACCESS_KEY_FILE"),
            "DAYFLY_HTTP_BEARER_TOKEN" => source.get_nonempty("DAYFLY_HTTP_BEARER_TOKEN_FILE"),
            _ => None,
        };
        let value = source
            .get_nonempty(field.name)
            .or_else(|| file_value.clone());
        let status = match (&value, field.required, field.value) {
            (Some(_), _, _) => "set",
            (None, true, _) => "unset",
            (None, false, Some(_)) => "default",
            (None, false, None) => "unset",
        };
        if let Some(path) = &file_value {
            println!("{}: set (file {path})", field.name);
        } else {
            println!("{}: {status}", field.name);
        }
    }

    let validation = Config::validate_source(&source);
    let mut faults: Vec<String> = validation.faults.iter().map(ToString::to_string).collect();

    for file in [
        "S3_ACCESS_KEY_ID_FILE",
        "S3_SECRET_ACCESS_KEY_FILE",
        "DAYFLY_HTTP_BEARER_TOKEN_FILE",
    ] {
        if let Some(file_path) = source.get_nonempty(file) {
            warnings.extend(credential_warnings(&file_path));
        }
    }

    if faults.is_empty() {
        let config = &validation.config;
        let exposure = exposure_state(
            &config.http_bind,
            config.http_bearer_token.is_some(),
            config.allow_unauthenticated,
        );
        println!("bind exposure: {exposure}");
        if config.max_paste_bytes < config.max_text_bytes {
            warnings.push(format!(
                "DAYFLY_MAX_PASTE_BYTES ({}) is lower than DAYFLY_MAX_TEXT_BYTES ({}). \
                 The total paste cap wins: a text paste is limited to {} bytes.",
                config.max_paste_bytes,
                config.max_text_bytes,
                config.max_text_paste_bytes()
            ));
        }
        if config.max_paste_bytes < config.max_file_bytes {
            warnings.push(format!(
                "DAYFLY_MAX_PASTE_BYTES ({}) is lower than DAYFLY_MAX_FILE_BYTES ({}). \
                 The total paste cap wins: a file paste is limited to {} bytes.",
                config.max_paste_bytes,
                config.max_file_bytes,
                config.max_file_paste_bytes()
            ));
        }
        if let Err(error) = ensure_bind_is_safe(
            &config.http_bind,
            config.http_bearer_token.is_some(),
            config.allow_unauthenticated,
        ) {
            faults.push(error.to_string());
        } else if !bind_is_loopback(&config.http_bind) && config.http_bearer_token.is_none() {
            warnings.push(format!(
                "{}: unauthenticated service on a non-loopback bind, allowed by \
                 DAYFLY_ALLOW_UNAUTHENTICATED",
                config.http_bind
            ));
        }
    }

    for warning in &warnings {
        println!("warning: {warning}");
    }
    if strict && !warnings.is_empty() {
        faults.push("warnings are faults under --strict".to_string());
    }
    if !faults.is_empty() {
        for fault in &faults {
            eprintln!("error: {fault}");
        }
        anyhow::bail!("configuration check failed");
    }
    println!("configuration check: ok");
    Ok(())
}

/// Write a new environment file.
fn init_config_file(path: Option<PathBuf>, force: bool) -> anyhow::Result<()> {
    let path = path.ok_or_else(|| {
        anyhow::anyhow!("no config path: use --out or set HOME or XDG_CONFIG_HOME")
    })?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let parent_existed = parent.exists();
    std::fs::create_dir_all(parent)?;
    if !parent_existed {
        set_mode(parent, 0o700)?;
    }
    if path.exists() && !force {
        anyhow::bail!("config file already exists: {}", path.display());
    }
    std::fs::write(&path, config_template())?;
    set_mode(&path, 0o600)?;
    println!("Wrote {}", path.display());
    let required = CONFIG_FIELDS
        .iter()
        .filter(|field| field.required)
        .map(|field| field.name)
        .collect::<Vec<_>>()
        .join(", ");
    println!("Set real values for: {required}");
    Ok(())
}

/// The environment file template.
fn config_template() -> String {
    let mut out = String::from(
        "# dayfly environment file. Keep this file private.\n# A process environment variable wins over this file.\n",
    );
    for field in CONFIG_FIELDS {
        if field.required {
            writeln!(out, "# {}", field.help).expect("writing to a String cannot fail");
            writeln!(out, "{}={}", field.name, field.value.unwrap_or(""))
                .expect("writing to a String cannot fail");
        } else if let Some(value) = field.value {
            writeln!(out, "# {}\n# {}={}", field.help, field.name, value)
                .expect("writing to a String cannot fail");
        } else {
            writeln!(out, "# {}\n# {}=", field.help, field.name)
                .expect("writing to a String cannot fail");
        }
    }
    out.push_str(
        "#\n# Secret file alternatives. Do not set both forms for one credential.\n# S3_ACCESS_KEY_ID_FILE=/home/you/.config/dayfly/access-key-id\n# S3_SECRET_ACCESS_KEY_FILE=/home/you/.config/dayfly/secret-access-key\n# DAYFLY_HTTP_BEARER_TOKEN_FILE=/home/you/.config/dayfly/bearer-token\n",
    );
    out
}

#[cfg(unix)]
fn set_mode(path: &std::path::Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn set_mode(_path: &std::path::Path, _mode: u32) -> std::io::Result<()> {
    Ok(())
}

/// Resolve the environment file path and whether the caller named it.
fn resolve_config_path(flag: Option<PathBuf>) -> (Option<PathBuf>, bool) {
    if let Some(path) = flag {
        return (Some(path), true);
    }
    if let Some(path) = env::var_os("DAYFLY_CONFIG").filter(|value| !value.is_empty()) {
        return (Some(PathBuf::from(path)), true);
    }
    (default_config_path(), false)
}

/// The default user config path, when a home directory is known.
fn default_config_path() -> Option<PathBuf> {
    let base = env::var_os("XDG_CONFIG_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(|home| PathBuf::from(home).join(".config"))
        })?;
    Some(base.join("dayfly").join("dayfly.env"))
}

/// Build the stderr subscriber.
///
/// Stderr only: stdout belongs to MCP JSON-RPC in MCP mode. The default
/// level is WARN, so an unsafe credential file permission warning is
/// visible without RUST_LOG. RUST_LOG still sets the filter.
fn init_logging(format: LogFormat, verbose: bool) {
    let default_level = if verbose {
        LevelFilter::INFO
    } else {
        LevelFilter::WARN
    };
    let filter = EnvFilter::builder()
        .with_default_directive(default_level.into())
        .from_env_lossy();
    let builder = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter);
    match format {
        LogFormat::Text => builder.init(),
        LogFormat::Json => builder
            .json()
            .flatten_event(true)
            .with_current_span(false)
            .with_span_list(false)
            .with_timer(tracing_subscriber::fmt::time::ChronoUtc::rfc_3339())
            .init(),
    }
}

/// The interval between stale multipart sweeps.
const MULTIPART_SWEEP_INTERVAL: Duration = Duration::from_secs(3_600);

/// The maximum time that a shutdown waits for in-flight requests.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Wait until the shutdown flag is true.
async fn wait_for_shutdown(mut rx: tokio::sync::watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            break;
        }
        if rx.changed().await.is_err() {
            break;
        }
    }
}

/// Installed SIGINT/SIGTERM streams.
///
/// Install both before binding a listener. Registering inside an async
/// task that starts after the listener opens leaves a window where an
/// early signal uses the default disposition and kills the process
/// without the graceful drain.
struct ShutdownSignals {
    #[cfg(unix)]
    interrupt: Option<tokio::signal::unix::Signal>,
    #[cfg(unix)]
    terminate: Option<tokio::signal::unix::Signal>,
}

impl ShutdownSignals {
    fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let interrupt = signal(SignalKind::interrupt())
                .map(Some)
                .unwrap_or_else(|error| {
                    tracing::warn!("cannot listen for SIGINT: {error}");
                    None
                });
            let terminate = signal(SignalKind::terminate())
                .map(Some)
                .unwrap_or_else(|error| {
                    tracing::warn!("cannot listen for SIGTERM: {error}");
                    None
                });
            Self {
                interrupt,
                terminate,
            }
        }
        #[cfg(not(unix))]
        {
            Self {}
        }
    }

    /// Wait for one signal and return its name.
    async fn wait(mut self) -> &'static str {
        #[cfg(unix)]
        {
            match (self.interrupt.as_mut(), self.terminate.as_mut()) {
                (Some(interrupt), Some(terminate)) => {
                    tokio::select! {
                        _ = interrupt.recv() => "SIGINT",
                        _ = terminate.recv() => "SIGTERM",
                    }
                }
                (Some(interrupt), None) => {
                    let _ = interrupt.recv().await;
                    "SIGINT"
                }
                (None, Some(terminate)) => {
                    let _ = terminate.recv().await;
                    "SIGTERM"
                }
                (None, None) => {
                    let _ = tokio::signal::ctrl_c().await;
                    "SIGINT"
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            "interrupt"
        }
    }
}

/// Abort incomplete multipart uploads at startup and on a timer.
///
/// The first tick fires at once, so a restart cleans orphans from the
/// previous process. A failure logs and the next tick tries again.
fn spawn_multipart_sweeper(handle: StoreHandle) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(MULTIPART_SWEEP_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let store = handle.get();
            let age = Duration::from_secs(store.config.multipart_abort_after_seconds);
            match store.abort_stale_multipart_uploads(age).await {
                Ok(0) => {}
                Ok(count) => tracing::info!(count, "aborted stale multipart uploads"),
                Err(error) => {
                    tracing::warn!("cannot sweep stale multipart uploads: {error}");
                }
            }
        }
    });
}

/// Start the periodic cleanup loop when the interval is positive.
///
/// The first pass runs shortly after startup when
/// `DAYFLY_CLEANUP_ON_STARTUP` is set, or after one interval
/// otherwise. A zero interval leaves the loop off. The loop is an
/// alternative scheduler, not a replacement for `dayfly cleanup`.
fn maybe_spawn_cleanup_loop(handle: StoreHandle, metrics: Option<Arc<Metrics>>, config: &Config) {
    if config.cleanup_interval_seconds == 0 {
        if config.cleanup_on_startup {
            tracing::warn!(
                "DAYFLY_CLEANUP_ON_STARTUP is set but DAYFLY_CLEANUP_INTERVAL_SECONDS is 0; the cleanup loop stays off"
            );
        }
        return;
    }
    let first_pass_delay = if config.cleanup_on_startup {
        dayfly::cleanup_loop::CLEANUP_STARTUP_DELAY
    } else {
        Duration::from_secs(config.cleanup_interval_seconds)
    };
    dayfly::cleanup_loop::spawn_cleanup_loop(handle, metrics, first_pass_delay);
    tracing::info!(
        "cleanup loop: interval {} seconds, startup pass {}",
        config.cleanup_interval_seconds,
        config.cleanup_on_startup
    );
}

/// Print one line per cleanup item and a final count line.
///
/// Item lines hash keys and upload IDs by default. The operator can set
/// `DAYFLY_LOG_RAW_PASTE_IDS` to show the raw values.
fn print_cleanup_report(report: &CleanupReport, dry_run: bool, log_raw: bool) {
    let value = |item: &str| log_paste_id(item, log_raw);
    for item in &report.multipart.aborted {
        println!(
            "multipart upload_id={} key={} aborted",
            value(&item.upload_id),
            value(&item.key)
        );
    }
    for item in &report.multipart.would_abort {
        println!(
            "multipart upload_id={} key={} would-abort",
            value(&item.upload_id),
            value(&item.key)
        );
    }
    for failure in &report.multipart.failed {
        println!(
            "multipart upload_id={} key={} failed: {}",
            value(&failure.upload_id),
            value(&failure.key),
            failure.message
        );
    }
    for key in &report.pastes_deleted {
        println!("paste key={} deleted", value(key));
    }
    for key in &report.pastes_would_delete {
        println!("paste key={} would-delete", value(key));
    }
    for failure in &report.pastes_failed {
        println!(
            "paste key={} failed: {}",
            value(&failure.key),
            failure.message
        );
    }
    for key in &report.segments_deleted {
        println!("segment key={} deleted", value(key));
    }
    for key in &report.segments_would_delete {
        println!("segment key={} would-delete", value(key));
    }
    for failure in &report.segments_failed {
        println!(
            "segment key={} failed: {}",
            value(&failure.key),
            failure.message
        );
    }
    for key in &report.aliases_deleted {
        println!("alias key={} deleted", value(key));
    }
    for key in &report.aliases_would_delete {
        println!("alias key={} would-delete", value(key));
    }
    for failure in &report.aliases_failed {
        println!(
            "alias key={} failed: {}",
            value(&failure.key),
            failure.message
        );
    }
    println!(
        "cleanup: dry_run={dry_run} aborted={} would_abort={} \
         pastes_deleted={} pastes_would_delete={} segments_deleted={} \
         segments_would_delete={} aliases_deleted={} aliases_would_delete={} failed={}",
        report.multipart.aborted.len(),
        report.multipart.would_abort.len(),
        report.pastes_deleted.len(),
        report.pastes_would_delete.len(),
        report.segments_deleted.len(),
        report.segments_would_delete.len(),
        report.aliases_deleted.len(),
        report.aliases_would_delete.len(),
        report.failed()
    );
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let (config_path, explicit) = resolve_config_path(cli.config);
    // `config init` writes a new file and never reads the old one. Return
    // before the log format parser so a malformed old config cannot block
    // creating or replacing it.
    if let Some(Command::Config {
        action: ConfigAction::Init { out, force },
    }) = &cli.command
    {
        return init_config_file(out.clone().or(config_path.clone()), *force);
    }
    let checking = matches!(
        &cli.command,
        Some(Command::Config {
            action: ConfigAction::Check { .. }
        })
    );
    let log_format = match log_format_from_env_file(config_path.as_deref()) {
        Ok(format) => format,
        // The check reports this fault with the other faults.
        Err(_) if checking => LogFormat::Text,
        Err(error) => {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
    };
    init_logging(log_format, cli.verbose);
    if let Some(Command::Config { action }) = &cli.command {
        return match action {
            ConfigAction::Init { out, force } => {
                init_config_file(out.clone().or(config_path.clone()), *force)
            }
            ConfigAction::Check { strict } => {
                check_config_file(config_path.clone(), explicit, *strict)
            }
        };
    }
    if let Some(path) = config_path.as_ref().filter(|path| path.exists()) {
        for warning in environment_file_warnings(path) {
            tracing::warn!("{warning}");
        }
    }
    let config = if explicit || config_path.as_ref().is_some_and(|path| path.exists()) {
        Config::from_env_file(config_path.as_deref())?
    } else {
        Config::from_env()?
    };
    tracing::info!("dayfly starting: {}", config.safe_summary());
    // Resolve the serve bind before the store starts, so an unsafe bind is
    // refused for its own reason instead of failing on an S3 error first.
    let serve_bind = match &cli.command {
        Some(Command::Serve { bind }) => {
            Some(bind.clone().unwrap_or_else(|| config.http_bind.clone()))
        }
        _ => None,
    };
    if let Some(bind_addr) = &serve_bind {
        ensure_bind_is_safe(
            bind_addr,
            config.http_bearer_token.is_some(),
            config.allow_unauthenticated,
        )?;
        if !bind_is_loopback(bind_addr) && config.http_bearer_token.is_none() {
            tracing::warn!(
                "serving {bind_addr} without a bearer token: every host that reaches \
                 this port can read, append to, and delete every paste"
            );
        }
    }
    // The metrics registry exists only when serve mode starts a private
    // listener. A stdio process has no HTTP request to measure.
    let metrics = if serve_bind.is_some() && config.metrics_bind.is_some() {
        Some(Arc::new(Metrics::new()))
    } else {
        None
    };
    let store = Store::from_config_with_metrics(config.clone(), metrics.clone()).await?;
    // The watcher follows the same file that startup used and the secret
    // files that it names. A process with only process-environment
    // settings has nothing to watch.
    let reload_paths = config_path
        .filter(|path| path.exists())
        .map(|path| Config::watch_paths(&path))
        .unwrap_or_default();

    match cli.command {
        None | Some(Command::Mcp) => {
            spawn_multipart_sweeper(StoreHandle::new(store.clone()));
            let service = mcp::Pastebin::stdio(store).serve(stdio()).await?;
            service.waiting().await?;
        }
        Some(Command::Serve { bind }) => {
            let bind_addr = serve_bind.unwrap_or(bind.unwrap_or_else(|| config.http_bind.clone()));
            let shutdown_signals = ShutdownSignals::install();
            let cleanup_metrics = metrics.clone();
            let state = match metrics {
                Some(metrics) => AppState::with_metrics(store, metrics),
                None => AppState::new(store),
            };
            spawn_multipart_sweeper(state.store_handle());
            maybe_spawn_cleanup_loop(state.store_handle(), cleanup_metrics, &config);
            // Report the bucket lifecycle rules once. The check is best
            // effort and does not delay the listener.
            let lifecycle_state = state.clone();
            tokio::spawn(async move {
                lifecycle_state.store().log_lifecycle_rules().await;
            });
            let app = http::app_router(state.clone());
            let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
            tracing::info!("HTTP listening on {bind_addr}");
            let metrics_listener = match config.metrics_bind {
                Some(bind) => {
                    let listener = tokio::net::TcpListener::bind(bind).await.map_err(|error| {
                        anyhow::anyhow!("cannot bind the metrics listener on {bind}: {error}")
                    })?;
                    tracing::info!("metrics listening on {bind}");
                    Some(listener)
                }
                None => None,
            };
            reload::spawn_file_watcher(reload_paths, state.clone(), bind_addr.clone());
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let shutdown_wait = shutdown_rx.clone();
            tokio::spawn(async move {
                let reason = shutdown_signals.wait().await;
                tracing::info!("shutdown requested by {reason}");
                if shutdown_tx.send(true).is_err() {
                    tracing::warn!("shutdown flag has no receivers");
                }
            });
            let servers = async move {
                match metrics_listener {
                    Some(metrics_listener) => {
                        let http_server = axum::serve(
                            listener,
                            app.into_make_service_with_connect_info::<SocketAddr>(),
                        )
                        .with_graceful_shutdown(wait_for_shutdown(shutdown_rx.clone()))
                        .into_future();
                        let metrics_app = http::metrics_router(state);
                        let metrics_server = axum::serve(
                            metrics_listener,
                            metrics_app.into_make_service_with_connect_info::<SocketAddr>(),
                        )
                        .with_graceful_shutdown(wait_for_shutdown(shutdown_rx))
                        .into_future();
                        tokio::try_join!(http_server, metrics_server)?;
                    }
                    None => {
                        axum::serve(
                            listener,
                            app.into_make_service_with_connect_info::<SocketAddr>(),
                        )
                        .with_graceful_shutdown(wait_for_shutdown(shutdown_rx))
                        .await?;
                    }
                }
                Ok::<(), anyhow::Error>(())
            };
            tokio::pin!(servers);
            tokio::select! {
                result = &mut servers => result?,
                _ = wait_for_shutdown(shutdown_wait) => {
                    tracing::info!(
                        "shutdown: draining in-flight requests (timeout {} seconds)",
                        SHUTDOWN_TIMEOUT.as_secs()
                    );
                    match tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut servers).await {
                        Ok(Ok(())) => tracing::info!("shutdown: drain complete"),
                        Ok(Err(error)) => tracing::warn!(
                            "shutdown: listener stopped with an error during the drain: {error}"
                        ),
                        Err(_) => tracing::warn!(
                            "shutdown: drain timed out after {} seconds",
                            SHUTDOWN_TIMEOUT.as_secs()
                        ),
                    }
                }
            }
        }
        Some(Command::Cleanup { dry_run }) => {
            let options = CleanupOptions {
                dry_run,
                multipart_older_than: Duration::from_secs(config.multipart_abort_after_seconds),
            };
            let report = store.cleanup(options).await?;
            print_cleanup_report(&report, dry_run, store.config.log_raw_paste_ids);
            if report.failed() > 0 {
                anyhow::bail!("cleanup failed: {} item(s) failed", report.failed());
            }
        }
        Some(Command::Lifecycle { action }) => {
            let LifecycleAction::Apply {
                file,
                dry_run,
                allow_short_expiration,
            } = action;
            let text = std::fs::read_to_string(&file)
                .map_err(|error| anyhow::anyhow!("cannot read {}: {error}", file.display()))?;
            let document = dayfly::lifecycle::Document::parse(&text)
                .map_err(|error| anyhow::anyhow!("{error}"))?;
            if allow_short_expiration {
                tracing::warn!(
                    "lifecycle apply allows a short expiration; an object can be deleted before its read-time expiry"
                );
            }
            let configured = document
                .rules(config.max_ttl_days, allow_short_expiration)
                .map_err(|error| anyhow::anyhow!("{error}"))?;
            let existing = store.lifecycle_rules().await?;
            let merged = dayfly::lifecycle::merge(existing, configured);
            let total = merged.rules.len();
            let kept = merged.kept;
            for rule in &merged.rules {
                println!("{}", dayfly::lifecycle::describe(rule));
            }
            if dry_run {
                println!(
                    "dry run: bucket {} would hold {total} rule(s), {kept} kept",
                    store.bucket
                );
            } else {
                store.put_lifecycle_rules(merged.rules).await?;
                println!(
                    "applied {total} rule(s) to bucket {} ({kept} kept)",
                    store.bucket
                );
            }
        }
        Some(Command::Config { .. }) => {
            unreachable!("config commands return before the store starts")
        }
    }
    Ok(())
}
