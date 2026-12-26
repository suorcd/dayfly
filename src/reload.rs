//! Reload configuration from the environment file without a restart.
//!
//! The trigger is a file watch. Polling the modification time is simple,
//! works when no signal can reach the process (the container case), and
//! needs no extra dependency.
//!
//! A reload builds a new [`Store`] and swaps it in only after the new
//! configuration passes validation. A malformed file leaves the running
//! configuration in place. Each request takes one store snapshot, so a
//! reload affects the next request, not one in progress.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::config::{bind_is_loopback, ensure_bind_is_safe, environment_file_warnings, Config};
use crate::http::AppState;
use crate::store::Store;

/// The poll interval for the environment-file watch.
const WATCH_INTERVAL: Duration = Duration::from_secs(2);

/// One successful reload.
#[derive(Debug, Default)]
pub struct ReloadReport {
    /// Field names whose values changed. The names are safe to log; a
    /// value is never included.
    pub changed: Vec<&'static str>,
    /// Settings that need a restart. They were not applied.
    pub warnings: Vec<String>,
}

/// Reload from the environment file at `path`.
///
/// The caller passes the address the listener is bound to. A change to
/// `DAYFLY_HTTP_BIND` cannot move the listener, so it is ignored with one
/// warning. A new configuration that removes the bearer token from a
/// non-loopback listener is refused, and the old configuration stays.
pub async fn reload_from_file(
    path: &Path,
    state: &AppState,
    bound_addr: &str,
) -> Result<ReloadReport, String> {
    let config = Config::from_env_file(Some(path)).map_err(|error| error.to_string())?;
    let mut report = reload_with_config(state, config, bound_addr).await?;
    report.warnings.extend(environment_file_warnings(path));
    Ok(report)
}

/// Apply one already-parsed configuration.
///
/// Tests call this function directly, so no test depends on watcher
/// timing.
pub async fn reload_with_config(
    state: &AppState,
    new_config: Config,
    bound_addr: &str,
) -> Result<ReloadReport, String> {
    let old = state.store();
    let mut new_config = new_config;
    let mut warnings = Vec::new();

    // The listener is already bound. Keep the old value and report the
    // change, so the stored configuration describes the running service.
    if new_config.http_bind != old.config.http_bind {
        warnings.push(format!(
            "DAYFLY_HTTP_BIND changed from {} to {}. A restart is necessary to rebind. \
             The listener stays on {}.",
            old.config.http_bind, new_config.http_bind, bound_addr
        ));
        new_config.http_bind = old.config.http_bind.clone();
    }
    if new_config.allow_unauthenticated != old.config.allow_unauthenticated {
        warnings.push("DAYFLY_ALLOW_UNAUTHENTICATED changed. A restart is necessary.".to_string());
        new_config.allow_unauthenticated = old.config.allow_unauthenticated;
    }
    if new_config.mcp_local_root != old.config.mcp_local_root {
        warnings.push("DAYFLY_MCP_LOCAL_ROOT changed. A restart is necessary.".to_string());
        new_config.mcp_local_root = old.config.mcp_local_root.clone();
    }
    if new_config.log_format != old.config.log_format {
        warnings.push("DAYFLY_LOG_FORMAT changed. A restart is necessary.".to_string());
        new_config.log_format = old.config.log_format;
    }
    if new_config.metrics_bind != old.config.metrics_bind {
        warnings.push("DAYFLY_METRICS_BIND changed. A restart is necessary.".to_string());
        new_config.metrics_bind = old.config.metrics_bind;
    }
    if new_config.cleanup_interval_seconds != old.config.cleanup_interval_seconds {
        warnings
            .push("DAYFLY_CLEANUP_INTERVAL_SECONDS changed. A restart is necessary.".to_string());
        new_config.cleanup_interval_seconds = old.config.cleanup_interval_seconds;
    }
    if new_config.cleanup_on_startup != old.config.cleanup_on_startup {
        warnings.push("DAYFLY_CLEANUP_ON_STARTUP changed. A restart is necessary.".to_string());
        new_config.cleanup_on_startup = old.config.cleanup_on_startup;
    }
    // The in-flight semaphores are built at startup. A reload keeps the
    // old caps and reports the change, like the bind address. The
    // timeouts are read per request and the S3 timeouts ride with the
    // new store, so those apply at once.
    if new_config.http_max_in_flight != old.config.http_max_in_flight {
        warnings.push("DAYFLY_HTTP_MAX_IN_FLIGHT changed. A restart is necessary.".to_string());
        new_config.http_max_in_flight = old.config.http_max_in_flight;
    }
    if new_config.http_max_uploads != old.config.http_max_uploads {
        warnings.push("DAYFLY_HTTP_MAX_UPLOADS changed. A restart is necessary.".to_string());
        new_config.http_max_uploads = old.config.http_max_uploads;
    }
    if new_config.http_max_search_list != old.config.http_max_search_list {
        warnings.push("DAYFLY_HTTP_MAX_SEARCH_LIST changed. A restart is necessary.".to_string());
        new_config.http_max_search_list = old.config.http_max_search_list;
    }
    if new_config.http_max_buffered_bytes != old.config.http_max_buffered_bytes {
        warnings
            .push("DAYFLY_HTTP_MAX_BUFFERED_BYTES changed. A restart is necessary.".to_string());
        new_config.http_max_buffered_bytes = old.config.http_max_buffered_bytes;
    }

    // A token removal on a reachable listener needs the same guard as
    // startup. The new store is not built when this check fails.
    ensure_bind_is_safe(
        bound_addr,
        new_config.http_bearer_token.is_some(),
        new_config.allow_unauthenticated,
    )
    .map_err(|error| error.to_string())?;
    if !bind_is_loopback(bound_addr) && new_config.http_bearer_token.is_none() {
        warnings.push(format!(
            "serving {bound_addr} without a bearer token: every host that reaches this \
             port can read, append to, and delete every paste"
        ));
    }

    let changed = changed_fields(&old.config, &new_config);
    let mut new_store = Store::from_config_with_metrics(new_config, old.metrics_handle())
        .await
        .map_err(|error| error.to_string())?;
    new_store.adopt_active_uploads(&old);
    state.replace_store(new_store);
    // The new configuration selects the same bucket in most reloads. Log
    // the lifecycle rules again so a rule change made outside dayfly is
    // visible without a restart.
    let lifecycle_state = state.clone();
    tokio::spawn(async move {
        lifecycle_state.store().log_lifecycle_rules().await;
    });
    Ok(ReloadReport { changed, warnings })
}

/// Start the environment-file watch in `serve` mode.
///
/// A process that uses only process-environment settings has no file to
/// watch. It logs one line and starts no task.
pub fn spawn_file_watcher(paths: Vec<PathBuf>, state: AppState, bound_addr: String) {
    let Some(env_file) = paths.first().cloned() else {
        tracing::info!("configuration reload: no env file in use; nothing to reload");
        return;
    };
    tokio::spawn(async move {
        let mut watched = paths;
        let mut last = file_stamps(&watched);
        let mut interval = tokio::time::interval(WATCH_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let current = file_stamps(&watched);
            if current == last {
                continue;
            }
            let prior_watched = watched.clone();
            let prior_stamps = current;
            match reload_from_file(&env_file, &state, &bound_addr).await {
                Ok(report) => log_reload(&report, &state.store()),
                Err(error) => tracing::error!(
                    "configuration reload failed: {error}; the running configuration stays"
                ),
            }
            // A reload can change the set of secret files. Follow the new
            // set even when the reload failed, so a later fix is seen. For
            // paths that stay watched, keep the pre-reload stamp as the
            // baseline: a write that landed during the reload must trigger
            // another reload instead of being treated as handled.
            let next_watched = Config::watch_paths(&env_file);
            last = next_watch_baseline(&prior_watched, &prior_stamps, &next_watched);
            watched = next_watched;
        }
    });
}

fn log_reload(report: &ReloadReport, store: &Store) {
    let changed = if report.changed.is_empty() {
        "no field".to_string()
    } else {
        report.changed.join(", ")
    };
    tracing::info!(
        "configuration reloaded: changed {} ({})",
        changed,
        store.config.safe_summary()
    );
    for warning in &report.warnings {
        tracing::warn!("{warning}");
    }
}

/// The file state that triggers a reload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileStamp {
    modified: Option<SystemTime>,
    len: u64,
}

/// Build the stamp baseline after one reload attempt.
///
/// Paths that were already watched keep the stamp captured before the
/// reload, so a write that landed while the reload ran is detected on
/// the next tick. A newly watched path has no prior stamp; an existing
/// one gets a baseline that forces one more reload, so a change during
/// the transition is never missed.
fn next_watch_baseline(
    prior_watched: &[PathBuf],
    prior_stamps: &[Option<FileStamp>],
    next_watched: &[PathBuf],
) -> Vec<Option<FileStamp>> {
    next_watched
        .iter()
        .map(|path| {
            prior_watched
                .iter()
                .position(|prior| prior == path)
                .and_then(|prior_index| prior_stamps.get(prior_index).copied().flatten())
        })
        .collect()
}

fn file_stamp(path: &Path) -> Option<FileStamp> {
    let metadata = std::fs::metadata(path).ok()?;
    Some(FileStamp {
        modified: metadata.modified().ok(),
        len: metadata.len(),
    })
}

fn file_stamps(paths: &[PathBuf]) -> Vec<Option<FileStamp>> {
    paths.iter().map(|path| file_stamp(path)).collect()
}

fn changed_fields(old: &Config, new: &Config) -> Vec<&'static str> {
    let mut changed = Vec::new();
    if old.endpoint != new.endpoint {
        changed.push("S3_ENDPOINT");
    }
    if old.bucket != new.bucket {
        changed.push("S3_BUCKET");
    }
    if old.region != new.region {
        changed.push("S3_REGION");
    }
    if old.access_key_id != new.access_key_id || old.secret_access_key != new.secret_access_key {
        changed.push("S3 credentials");
    }
    if old.max_text_bytes != new.max_text_bytes {
        changed.push("DAYFLY_MAX_TEXT_BYTES");
    }
    if old.max_file_bytes != new.max_file_bytes {
        changed.push("DAYFLY_MAX_FILE_BYTES");
    }
    if old.max_paste_bytes != new.max_paste_bytes {
        changed.push("DAYFLY_MAX_PASTE_BYTES");
    }
    if old.multipart_abort_after_seconds != new.multipart_abort_after_seconds {
        changed.push("DAYFLY_MULTIPART_ABORT_AFTER");
    }
    if old.search_max_bytes != new.search_max_bytes {
        changed.push("DAYFLY_SEARCH_MAX_BYTES");
    }
    if old.search_prefix_max_bytes != new.search_prefix_max_bytes {
        changed.push("DAYFLY_SEARCH_PREFIX_MAX_BYTES");
    }
    if old.alias_words != new.alias_words {
        changed.push("DAYFLY_ALIAS_WORDS");
    }
    if old.default_ttl_days != new.default_ttl_days {
        changed.push("DAYFLY_DEFAULT_TTL_DAYS");
    }
    if old.retention_by_size != new.retention_by_size {
        changed.push("DAYFLY_RETENTION_BY_SIZE");
    }
    if old.retention_min_days != new.retention_min_days {
        changed.push("DAYFLY_RETENTION_MIN_DAYS");
    }
    if old.retention_max_days != new.retention_max_days {
        changed.push("DAYFLY_RETENTION_MAX_DAYS");
    }
    if old.show_words != new.show_words {
        changed.push("DAYFLY_SHOW_WORDS");
    }
    if old.show_internal_paths != new.show_internal_paths {
        changed.push("DAYFLY_SHOW_INTERNAL_PATHS");
    }
    if old.view_line_numbers != new.view_line_numbers {
        changed.push("DAYFLY_VIEW_LINE_NUMBERS");
    }
    if old.list_default_days != new.list_default_days {
        changed.push("DAYFLY_LIST_DEFAULT_DAYS");
    }
    if old.write_requires_token != new.write_requires_token {
        changed.push("DAYFLY_WRITE_REQUIRES_TOKEN");
    }
    if old.list_requires_token != new.list_requires_token {
        changed.push("DAYFLY_LIST_REQUIRES_TOKEN");
    }
    if old.list_enabled != new.list_enabled {
        changed.push("DAYFLY_LIST_ENABLED");
    }
    if old.min_ttl_days != new.min_ttl_days {
        changed.push("DAYFLY_MIN_TTL_DAYS");
    }
    if old.max_ttl_days != new.max_ttl_days {
        changed.push("DAYFLY_MAX_TTL_DAYS");
    }
    if old.ttl_choices != new.ttl_choices {
        changed.push("DAYFLY_TTL_CHOICES");
    }
    if old.rate_limit_per_minute != new.rate_limit_per_minute {
        changed.push("DAYFLY_RATE_LIMIT_PER_MINUTE");
    }
    if old.http_request_timeout_seconds != new.http_request_timeout_seconds {
        changed.push("DAYFLY_HTTP_REQUEST_TIMEOUT_SECONDS");
    }
    if old.http_body_read_timeout_seconds != new.http_body_read_timeout_seconds {
        changed.push("DAYFLY_HTTP_BODY_READ_TIMEOUT_SECONDS");
    }
    if old.http_body_write_timeout_seconds != new.http_body_write_timeout_seconds {
        changed.push("DAYFLY_HTTP_BODY_WRITE_TIMEOUT_SECONDS");
    }
    if old.s3_connect_timeout_seconds != new.s3_connect_timeout_seconds {
        changed.push("DAYFLY_S3_CONNECT_TIMEOUT_SECONDS");
    }
    if old.s3_read_timeout_seconds != new.s3_read_timeout_seconds {
        changed.push("DAYFLY_S3_READ_TIMEOUT_SECONDS");
    }
    if old.s3_operation_timeout_seconds != new.s3_operation_timeout_seconds {
        changed.push("DAYFLY_S3_OPERATION_TIMEOUT_SECONDS");
    }
    if old.trusted_proxies != new.trusted_proxies {
        changed.push("DAYFLY_TRUSTED_PROXIES");
    }
    if old.public_base_url != new.public_base_url {
        changed.push("DAYFLY_PUBLIC_BASE_URL");
    }
    if old.metrics_allowed_networks != new.metrics_allowed_networks {
        changed.push("DAYFLY_METRICS_ALLOWED_NETWORKS");
    }
    if old.favicon != new.favicon {
        changed.push("DAYFLY_FAVICON_PATH");
    }
    if old.robots_txt != new.robots_txt {
        changed.push("DAYFLY_ROBOTS_TXT_PATH");
    }
    if old.security_txt != new.security_txt {
        changed.push("DAYFLY_SECURITY_TXT_PATH");
    }
    if old.inline_pdf != new.inline_pdf {
        changed.push("DAYFLY_INLINE_PDF");
    }
    if old.paste_tokens != new.paste_tokens {
        changed.push("DAYFLY_PASTE_TOKENS");
    }
    if old.expose_creator_addr != new.expose_creator_addr {
        changed.push("DAYFLY_EXPOSE_CREATOR_ADDR");
    }
    if old.http_bearer_token != new.http_bearer_token {
        changed.push("DAYFLY_HTTP_BEARER_TOKEN");
    }
    if old.site_name != new.site_name {
        changed.push("DAYFLY_SITE_NAME");
    }
    if old.contact != new.contact {
        changed.push("DAYFLY_CONTACT");
    }
    if old.s3_force_path_style != new.s3_force_path_style {
        changed.push("S3_FORCE_PATH_STYLE");
    }
    if old.log_raw_paste_ids != new.log_raw_paste_ids {
        changed.push("DAYFLY_LOG_RAW_PASTE_IDS");
    }
    if old.aup_url != new.aup_url {
        changed.push("DAYFLY_AUP_URL");
    }
    changed
}
