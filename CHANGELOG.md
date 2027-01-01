# Changelog

All notable changes to Dayfly are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Dayfly uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
This file starts at 0.6.0. Earlier releases are on the
[GitHub releases page](https://github.com/suorcd/dayfly/releases).

## [Unreleased]

## [0.8.1] - 2027-01-01

### Fixed

- Fix the missing `dd` shortcut to delete the selected paste on the
  current pastes page
  ([#382](https://github.com/suorcd/dayfly/pull/382)).

## [0.8.0] - 2027-01-01

### Added

- Add vim-style keyboard shortcuts, a help pane, command mode, and
  in-paste find to the web UI
  ([#371](https://github.com/suorcd/dayfly/pull/371)).
- Add a `wrap` view display parameter and command mode controls for
  line numbers, wrapping, and syntax
  ([#371](https://github.com/suorcd/dayfly/pull/371)).
- Add a server-rendered text diff view at `GET /diff?a=<id>&b=<id>`
  ([#376](https://github.com/suorcd/dayfly/pull/376)).
- Add append and expiry forms to the paste view with `POST /ui/append`
  and `POST /ui/ttl`
  ([#378](https://github.com/suorcd/dayfly/pull/378)).

### Changed

- Update Rust dependencies, GitHub Actions pins, and the Nix flake
  lock ([#366](https://github.com/suorcd/dayfly/pull/366),
  [#367](https://github.com/suorcd/dayfly/pull/367)).

### Fixed

- Put focus in the text area when the new paste page loads
  ([#369](https://github.com/suorcd/dayfly/pull/369)).

### Upgrade notes

- The new `/ui/append` and `/ui/ttl` write routes use the origin
  check, bearer auth, and paste-token rules.
- The new view features need JavaScript. The plain forms and links
  still work without it.
- The container image tags for this release are `v0.8.0`, `sha-<short>`,
  and `latest`.

## [0.7.0] - 2026-12-26

### Added

- Add `DAYFLY_HTTP_MAX_BUFFERED_BYTES` to cap in-flight buffered HTTP
  work. The default `0` disables the cap, and a change needs a restart
  ([#329](https://github.com/suorcd/dayfly/pull/329)).
- Add a startup and reload warning and the
  `dayfly_lifecycle_short_expiration_rules` metric for short lifecycle
  rules ([#297](https://github.com/suorcd/dayfly/pull/297)).
- Add orphan segment cleanup with `segments_deleted`,
  `segments_would_delete`, and `segments_failed` counts
  ([#325](https://github.com/suorcd/dayfly/pull/325)).

### Changed

- Use one store snapshot per request for both authentication and the
  operation ([#328](https://github.com/suorcd/dayfly/pull/328)).
- Keep an expired alias taken until cleanup or the lifecycle rule
  deletes it ([#326](https://github.com/suorcd/dayfly/pull/326)).
- Make `DAYFLY_CLEANUP_INTERVAL_SECONDS` and
  `DAYFLY_CLEANUP_ON_STARTUP` restart-only settings. A reload keeps the
  old values and warns
  ([#296](https://github.com/suorcd/dayfly/pull/296)).
- Require a bearer token in the Compose example, publish dayfly on
  `127.0.0.1:8080`, and stop publishing Garage port 3900
  ([#315](https://github.com/suorcd/dayfly/pull/315)).
- Run the systemd unit with `--config /etc/dayfly/dayfly.env` and
  `StateDirectory=dayfly`. Document mode `0600` for deployment env files
  ([#348](https://github.com/suorcd/dayfly/pull/348)).
- Share one Cargo target directory per repository across linked
  worktrees in the dev shell
  ([#324](https://github.com/suorcd/dayfly/pull/324)).
- Update Rust dependencies, GitHub Actions pins, the Garage Compose
  image, and Renovate configuration
  ([#286](https://github.com/suorcd/dayfly/pull/286),
  [#287](https://github.com/suorcd/dayfly/pull/287),
  [#288](https://github.com/suorcd/dayfly/pull/288),
  [#332](https://github.com/suorcd/dayfly/pull/332)).

### Fixed

- Stop the Content-Type header overlapping the Size header in the
  current-pastes table
  ([#285](https://github.com/suorcd/dayfly/pull/285)).
- Scope `clean.sh` environment target deletion to the selected root,
  and keep `git` in the Nix check environment
  ([#350](https://github.com/suorcd/dayfly/pull/350),
  [#352](https://github.com/suorcd/dayfly/pull/352),
  [#362](https://github.com/suorcd/dayfly/pull/362)).
- Keep all search matches when a page ends within a line
  ([#316](https://github.com/suorcd/dayfly/pull/316)).
- Report listing scan-cap truncation and page the human `/pastes`
  table ([#317](https://github.com/suorcd/dayfly/pull/317)).
- Reject bare-ID paste token checks before the bucket scan. Accept only
  a full dated ID or a word alias
  ([#319](https://github.com/suorcd/dayfly/pull/319)).
- Return the paste end for tail reads above the text cap and report the
  earlier offset ([#320](https://github.com/suorcd/dayfly/pull/320)).
- Map custom HTTP methods to the `OTHER` metric label
  ([#321](https://github.com/suorcd/dayfly/pull/321)).
- Fix search windows, boundary lines, tail UTF-8 alignment, retention
  floors, listing cursor validation, and error mapping
  ([#346](https://github.com/suorcd/dayfly/pull/346)).
- Delete pastes above the read segment limit and reserve append slots
  for concurrent appends
  ([#327](https://github.com/suorcd/dayfly/pull/327)).
- Preserve writes and shared state across reloads, and report
  reload-only settings
  ([#341](https://github.com/suorcd/dayfly/pull/341)).
- Pin the local-file root and replace destination symlinks safely
  ([#342](https://github.com/suorcd/dayfly/pull/342)).
- Fix HEAD cap classification, IPv4-mapped IPv6 handling, body-stream
  error responses, and signal listener ordering
  ([#343](https://github.com/suorcd/dayfly/pull/343)).
- Apply UI security headers to fallback responses and preserve CRLF
  and line counts in text views
  ([#344](https://github.com/suorcd/dayfly/pull/344)).
- Validate credentials, S3 endpoints, and bind addresses. Let
  `config init` replace malformed files
  ([#345](https://github.com/suorcd/dayfly/pull/345)).
- Enforce UI body guards, byte budgets, and body-read deadlines before
  reading request bodies
  ([#347](https://github.com/suorcd/dayfly/pull/347)).
- Allow UI paste-token deletion with bearer auth, normalize multipart
  media types and missing-file errors, and map field-stream errors to
  `400 invalid_request`
  ([#362](https://github.com/suorcd/dayfly/pull/362)).
- Always enforce the MCP byte budget and add a request body cap.
  Replace quadratic UTF-8 truncation and preserve search and tail
  boundaries
  ([#363](https://github.com/suorcd/dayfly/pull/363)).

### Security

- Hash keys and upload IDs in cleanup output by default.
  `DAYFLY_LOG_RAW_PASTE_IDS=true` restores raw values
  ([#322](https://github.com/suorcd/dayfly/pull/322)).
- Hash upload IDs in store and cleanup-loop logs under default
  redaction ([#362](https://github.com/suorcd/dayfly/pull/362)).
- Create local download files and replaced destinations with
  owner-only mode `0600`
  ([#318](https://github.com/suorcd/dayfly/pull/318)).

### Documentation

- Add the public README front door with badges, quickstarts,
  screenshots, and MCP client configuration
  ([#299](https://github.com/suorcd/dayfly/pull/299)).
- Add the public launch plan, acceptable-use policy, and content
  removal process
  ([#331](https://github.com/suorcd/dayfly/pull/331)).
- Document supported multi-replica modes and the alias race outcome
  ([#330](https://github.com/suorcd/dayfly/pull/330)).
- Update deployment, systemd, cleanup, CI, release-tag, error-code,
  metric, reload, and timeout documentation
  ([#323](https://github.com/suorcd/dayfly/pull/323),
  [#348](https://github.com/suorcd/dayfly/pull/348),
  [#354](https://github.com/suorcd/dayfly/pull/354)).
- Update the Nix test totals
  ([#298](https://github.com/suorcd/dayfly/pull/298),
  [#364](https://github.com/suorcd/dayfly/pull/364)).

### Upgrade notes

- `DAYFLY_HTTP_MAX_BUFFERED_BYTES` is optional and defaults to `0`
  (off). Set it on memory-constrained hosts, and restart to apply it.
- The Compose example now requires `DAYFLY_HTTP_BEARER_TOKEN`, publishes
  dayfly only on `127.0.0.1:8080`, and stops publishing Garage port
  3900.
- `DAYFLY_CLEANUP_INTERVAL_SECONDS` and `DAYFLY_CLEANUP_ON_STARTUP`
  need a restart after a change. A reload keeps the old values and
  warns.
- Cleanup output and store logs hash upload IDs by default, along with
  keys and aliases. Set `DAYFLY_LOG_RAW_PASTE_IDS=1` only for
  debugging.
- Paste-token control accepts a full dated ID or a word alias. It
  rejects a bare random ID before the bucket scan.
- New downloads and replaced destination files use mode `0600`.
- An expired alias remains taken until cleanup or the lifecycle rule
  deletes it.
- The container image tags for this release are `v0.7.0`, `sha-<short>`,
  and `latest`.

## [0.6.0] - 2026-11-27

### Added

- Add an optional periodic cleanup loop for expired objects
  ([#251](https://github.com/suorcd/dayfly/pull/251)).
- Add Docker, Compose, and systemd deployment paths
  ([#253](https://github.com/suorcd/dayfly/pull/253)).
- Add virtual-hosted S3 endpoint support
  ([#254](https://github.com/suorcd/dayfly/pull/254)).
- Add request and S3 deadlines with in-flight request caps
  ([#268](https://github.com/suorcd/dayfly/pull/268)).
- Add `DAYFLY_LOG_RAW_PASTE_IDS` to opt in to raw paste IDs in logs for
  debugging ([#272](https://github.com/suorcd/dayfly/pull/272)).

### Changed

- Resolve bare IDs by the exact random component. Return an error for an
  ambiguous bare ID ([#265](https://github.com/suorcd/dayfly/pull/265)).
- Bound prefix scans for search and line ranges
  ([#267](https://github.com/suorcd/dayfly/pull/267)).
- Treat blank date filters as absent and allow one-sided date ranges
  ([#275](https://github.com/suorcd/dayfly/pull/275)).
- Fit the current-pastes table in the body width
  ([#281](https://github.com/suorcd/dayfly/pull/281)).
- Show a loading indicator during a file upload and block a second submit
  ([#283](https://github.com/suorcd/dayfly/pull/283)).

### Fixed

- Stop deriving public URLs from untrusted forwarded headers
  ([#266](https://github.com/suorcd/dayfly/pull/266)).
- Send `Cache-Control: no-store` on dynamic and token-bearing responses
  ([#269](https://github.com/suorcd/dayfly/pull/269)).
- Make rooted local-file access race-safe and downloads atomic
  ([#270](https://github.com/suorcd/dayfly/pull/270)).
- Check range response lengths against the planned length
  ([#271](https://github.com/suorcd/dayfly/pull/271)).
- Link the system AWS-LC library in the Nix build
  ([#278](https://github.com/suorcd/dayfly/pull/278)).

### Security

- Redact paste IDs and aliases from request logs by default
  ([#272](https://github.com/suorcd/dayfly/pull/272)).
- Redact paste IDs, aliases, and object keys from store logs by default
  ([#276](https://github.com/suorcd/dayfly/pull/276)).

### Documentation

- Add per-object lifecycle research
  ([#252](https://github.com/suorcd/dayfly/pull/252)).
- Record that `DAYFLY_PASTE_TOKENS` is not retroactive
  ([#279](https://github.com/suorcd/dayfly/pull/279)).

### Upgrade notes

- Logs no longer contain raw paste IDs, aliases, or object keys by
  default. Set `DAYFLY_LOG_RAW_PASTE_IDS=1` only for debugging.
- `DAYFLY_PASTE_TOKENS` does not protect a paste that existed before the
  setting was enabled. On an instance without a bearer token, anyone with
  the link can delete, append, or change the expiry of an old paste.
- The container image tags for this release are `v0.6.0`, `sha-<short>`,
  and `latest`.

[0.8.1]: https://github.com/suorcd/dayfly/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/suorcd/dayfly/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/suorcd/dayfly/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/suorcd/dayfly/compare/v0.5.0...v0.6.0
