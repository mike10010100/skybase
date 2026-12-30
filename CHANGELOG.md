# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.15] - 2026-12-29

### Changed

- **Test & Coverage Runner Standardization (`cargo-nextest`)**:
  - Added `.config/nextest.toml` (`retries = 2`, `fail-fast = true`).
  - Updated CI quality gate to install `cargo-nextest` via `taiki-e/install-action` and run `cargo llvm-cov nextest --all-targets --all-features --fail-under-lines 85`, `cargo test --doc --all-features`, and `cargo nextest run --lib --no-default-features`.
  - Updated `AGENTS.md` verification checklist to use `cargo-nextest`.
- **Dependency Updates**:
  - Includes updated Rust dependencies (`tokio 1.54.2`, `serde 1.0.230`, `tracing 0.1.45`, `rusqlite 0.44.0`) from `main`.

## [0.1.14] - 2026-12-10

### Changed

- **Dependency & Security Updates**:
  - Upgraded `skyauth` to `0.3.15`.
  - Upgraded `serde_json` to `1.0.157` (resolving `RUSTSEC-2026-0649`, `RUSTSEC-2026-0650`, and `RUSTSEC-2026-0659`), `rusqlite` to `0.43`, `tokio` to `1.54.1`, `regex` to `1.13.2`, `rustls-webpki` to `0.103.17`, `webpki-roots` to `1.0.12`, and `rustls-pki-types` to `1.16.0`.

## [0.1.13] - 2026-11-28

### Added

- **`PdsRepoClient::put_record_with_swap`** (`src/repo/client.rs`): Added optimistic compare-and-swap support (`swapRecord`) to `com.atproto.repo.putRecord`; `put_record` now delegates to `put_record_with_swap(..., None)`.
- **`PdsRepoClient::list_records`, `ListRecordEntry`, `ListRecordsPage`** (`src/repo/client.rs`, `src/repo/types.rs`, `src/repo/mod.rs`, `src/lib.rs`): Added DPoP-authenticated, SSRF-validated, 1 MiB-bounded pagination for `com.atproto.repo.listRecords` with `limit` clamped to `1..=100` and typed pagination DTOs.
- **`PdsRepoClient::with_ssrf_filter` & Timeout Constants** (`src/repo/client.rs`): Added `DEFAULT_PDS_CONNECT_TIMEOUT` (5s), `DEFAULT_PDS_REQUEST_TIMEOUT` (15s), and `with_ssrf_filter(SsrfFilter)` (rebuilding the internal pinned `reqwest::Client` without panics).
- **`From<skyauth::error::SsrfError> for SkybaseError`** (`src/error.rs`): Mapped SSRF validation errors into `SkybaseError::Auth`.
- **`MAX_APPVIEW_BODY_BYTES` (2 MiB)** (`src/appview.rs`): Exported constant bounding `AppViewClient::get` responses.

### Security & Hardening

- **SSRF & Timeout Hardening on `PdsRepoClient`** (`src/repo/client.rs`): Defaulted `PdsRepoClient` to `SsrfFilter::new(false)`, built its `reqwest::Client` via `SsrfFilter::build_http_client(DEFAULT_PDS_CONNECT_TIMEOUT, DEFAULT_PDS_REQUEST_TIMEOUT)`, and enforced `ssrf_filter.validate_url(&parsed_url)` before every XRPC request attempt inside `send_with_nonce_retry_content_type` (blocking IP literals, cloud metadata endpoints, non-HTTPS schemes, and DNS rebinding).
- **2 MiB Streaming Body Cap on `AppViewClient::get`** (`src/appview.rs`): Added `Content-Length` pre-check and incremental `bytes_stream()` byte counting capped at `MAX_APPVIEW_BODY_BYTES` (`2 * 1024 * 1024` bytes) to prevent unbounded memory allocation on oversized responses.

### Changed

- Upgraded `skyauth` requirement to `0.3.14` and bumped `tokio` minimum requirement to `1.53.3` in both `[dependencies]` and `[dev-dependencies]` (`Cargo.toml`, `Cargo.lock`).

## [0.1.12] - 2026-11-23

### Changed

- Updated `url` (`2.5.8` -> `2.5.9`) in `Cargo.lock` to resolve `RUSTSEC-2026-0592`.

### Fixed

- **Persistent Idle Read Deadline in `run_jetstream_streamer` (`src/ingest/streamer.rs`)**:
  - Replaced per-iteration `tokio::time::timeout(active_config.read_timeout, read_half.next())` inside the `tokio::select!` loop with a pinned `read_deadline` timer reset only upon receiving a WebSocket frame (`read_half.next()`), preventing periodic keepalive pings (`DEFAULT_PING_INTERVAL = 15s < DEFAULT_READ_TIMEOUT = 30s`) from resetting the idle timeout on silently stalled sockets.
  - Bounded `write_half.send(Message::Ping(...))` by `active_config.read_timeout` and configured `MissedTickBehavior::Skip` on `ping_timer`.
  - Added regression test `test_run_jetstream_streamer_idle_timeout_fires_despite_frequent_pings`.

## [0.1.11] - 2026-11-11

### Added

- **`ChatClient::base_url` Accessor** (`src/chat/client.rs`): Added `ChatClient::base_url(&self)` returning the active XRPC base URL for chat calls.

### Fixed

- **Authoritative PDS Proxy Discovery for App-Password Chat Sessions** (`src/chat/client.rs`, `tests/chat_tests.rs`):
  - `ChatClient::login_with_app_password` now extracts the account's authoritative `#atproto_pds` (`AtprotoPersonalDataServer`) `serviceEndpoint` from `createSession`'s `didDoc` when `chat_endpoint` is `api.bsky.chat` or the `bsky.social` entryway, routing `chat.bsky.convo.*` XRPC requests through the PDS with `atproto-proxy: did:web:api.bsky.chat#bsky_chat` instead of presenting PDS `at+jwt` tokens directly to `api.bsky.chat` (`401 BadJwtType`).
  - Automatically updates the active PDS `base_url` if `didDoc` migrates to a new PDS shard during `refreshSession` or App-Password re-login.
  - Prevented infinite `refreshSession` storms in `ChatClient::send_request` when an endpoint returns permanent token-type or scope rejections (`BadJwtType`, `BadTokenScope`).

## [0.1.10] - 2026-11-10

### Changed

- **Upgraded `skyauth` to `0.3.13` & `rusqlite` to `0.41`** (`Cargo.toml`):
  - Incorporates `skyauth 0.3.13` formal Verus/rustc clock-skew leeway kernel (`is_access_jwt_exp_valid`), required `iss`/`exp`/`aud` service-auth claims, strict `did:plc`/`did:web` syntax checks, and IPv6 literal SSRF validation.
  - Upgraded `rusqlite` from `0.40` to `0.41` (`libsqlite3-sys 0.37.0`) to resolve `RUSTSEC-2026-0459`.

### Fixed

- **Transactional Store & Query Invariants** (`src/index/store.rs`, `src/index/query.rs`):
  - Deferred `NotificationBus::notify` emissions until after the SQLite transaction commits in `IndexStore::apply_event` so subscribers never observe uncommitted state.
  - Guarded `indexed_at` advancement in `delete_record_tx` so stale out-of-order delete events do not overwrite newer tombstones.
  - Made `save_cursor` monotonic (`MAX(excluded.time_us, sync_cursors.time_us)`) across both `apply_event` and explicit checkpoints.
  - Preserved empty `.did("")` equality predicates in `RecordQuery` instead of dropping the `WHERE did = ?` clause.
- **Jetstream Consumer & Streamer Resilience** (`src/ingest/consumer.rs`, `src/ingest/streamer.rs`):
  - Handled UTF-8 JSON payloads delivered in WebSocket `Message::Binary` frames in `JetstreamConsumer::run_session` for parity with `run_jetstream_streamer`.
  - Wrapped `connect_async` in `tokio::select!` with `cancel.cancelled()` and guarded zero `ping_interval` in `run_jetstream_streamer`.
- **PDS Repo, Chat & AppView Client Hardening** (`src/repo/client.rs`, `src/repo/types.rs`, `src/chat/client.rs`, `src/appview.rs`, `src/lexicon/records.rs`):
  - Failed closed when a `401 use_dpop_nonce` challenge omits the `DPoP-Nonce` header in `PdsRepoClient`.
  - Added `#[serde(default)]` on `RecordView::cid` and tightened `split_at_uri` / `parse_at_post_uri` to reject trailing empty path segments and non-post collections.
  - Fixed `ChatClient::refresh_session_or_relogin` to fall back to `create_session` when no `refresh_jwt` is cached, and URL-encoded query parameters via `reqwest::RequestBuilder::query`.
  - Added `#[serde(rename_all = "camelCase")]` to `ActorProfile`, guarded against repeating pagination cursors in `AppViewClient::list_all_records`, and unified `SelfLabels::has_nsfw` with `Embed::extract_signals` via `NSFW_SELF_LABEL_VALUES`.

## [0.1.9] - 2026-11-03

### Changed

- **Upgraded `skyauth` to `0.3.12`** (`Cargo.toml`): Incorporates runtime-scoped connection-pooled `SsrfDnsResolver` (`reqwest::dns::Resolve`) eliminating per-request TLS client rebuilds across all SSRF-protected outbound requests.

## [0.1.8] - 2026-11-03

### Added

- **CI Code Coverage Gate & Expanded Test Suites** (`src/ingest/streamer.rs`, `src/lexicon/records.rs`, `src/chat/client.rs`, `src/appview.rs`, `.github/workflows/ci.yml`, `AGENTS.md`):
  - Added in-process WebSocket integration tests for `run_jetstream_streamer` (`92.33%` line coverage), `wiremock` integration tests for `ChatClient` (`85.03%`) and `AppViewClient` (`97.03%`), and comprehensive unit tests for `lexicon::records` (`99.16%`), raising crate-wide line coverage from `80.48%` to `90.85%`.
  - Added `cargo llvm-cov --all-targets --all-features --fail-under-lines 85` to `.github/workflows/ci.yml` and `AGENTS.md`.
- **Upgraded `skyauth` to `0.3.11`** (`Cargo.toml`): Incorporates Verus and Kani formal verification for `service_auth` Multikey and curve-to-JOSE-alg binding kernels.

## [0.1.7] - 2026-11-03

### Added

- **Storage-Agnostic Jetstream Streamer** (`src/ingest/streamer.rs`): Added `run_jetstream_streamer`, `StreamConfig`, `resolve_resume_cursor`, `CURSOR_REWIND_OVERLAP_US`, and `MAX_JETSTREAM_REPLAY_WINDOW_US` with 15-second keepalive pings, idle stall detection, binary UTF-8 frame fallback, and 5-second cursor rewind overlap.
- **AT-URI & TID Decoding Primitives** (`src/repo/types.rs`, `src/repo/tid.rs`): Added `split_at_uri`, `extract_did_from_at_uri`, `extract_did_for_collection`, `parse_at_post_uri`, `decode_tid_timestamp_us`, and `decode_tid_timestamp_secs`.
- **PDS Blob Upload** (`src/repo/client.rs`): Added `PdsRepoClient::upload_blob` (`com.atproto.repo.uploadBlob`) with RFC 9449 DPoP proof signing and single-retry `use_dpop_nonce` recovery.
- **Lexicon Self-Labels & Embed Gallery Extraction** (`src/lexicon/records.rs`, `src/lexicon/mod.rs`): Added `SelfLabel`, `SelfLabels` (`.has_nsfw()`, `.contains()`), `Embed::Gallery`, `Embed::extract_gallery_items`, and `format_unix_secs_iso8601`.
- **Optional `storage` Feature Flag** (`Cargo.toml`, `src/lib.rs`): Gated `rusqlite` and `index`/`consumer` behind `storage` (enabled by default) so in-memory services can depend on `skybase` with `default-features = false` without compiling SQLite.

### Fixed

- **ATProto Chat Deleted Message Tombstones** (`src/chat/types.rs`): Added `DeletedMessageView` and `ChatMessageView` union deserializers so `ConvoView::last_message` and `GetMessagesResponse::messages` gracefully filter `chat.bsky.convo.defs#deletedMessageView` tombstones without failing deserialization.

## [0.1.6] - 2026-10-26

### Security

- **Transitive Cryptographic & Runtime Advisory Remediation** (`Cargo.toml`, `Cargo.lock`, `deny.toml`): Bumped `skyauth` to `0.3.8`, upgraded `crypto-bigint` to `0.7.10` (`RUSTSEC-2026-0387`) and `ctutils` to `0.4.6` (`RUSTSEC-2026-0385`), and banned vulnerable prior releases (`crypto-bigint < 0.7.6`, `ctutils < 0.4.4`, `tokio < 1.53.3`) in `deny.toml`.

## [0.1.5] - 2026-10-21

### Security

- **eMudhra Intermediate CA Compromise Mitigation** (`Cargo.toml`, `Cargo.lock`, `deny.toml`, `tests/emudhra_tls_distrust_tests.rs`): Bumped `skyauth` to `0.3.7`, enforced `rustls-webpki >= 0.103.16` and `webpki-roots >= 1.0.10` in `[dependencies]`, and banned vulnerable versions (`rustls-webpki@<0.103.16`, `webpki-roots@<1.0.10`) in `deny.toml` so all outbound HTTPS/WSS connections (AppView, PDS XRPC, and Jetstream firehose ingestion) distrust the compromised eMudhra intermediate CAs across both `emSign` and Sectigo `AAA Certificate Services` cross-signed chains.

## [0.1.4] - 2026-10-18

### Added

- **Actor Typeahead & Profile Avatar Support** (`src/appview.rs`): Added `ActorSuggestion` and `AppViewClient::search_actors_typeahead` (`app.bsky.actor.searchActorsTypeahead`), enriched `ActorProfile` with `did` and `avatar`, and updated `AppViewClient::resolve_handle` to automatically assume `.bsky.social` for bare single-label handles.
- **Pre-Flight Login Identity Preview** (`src/lib.rs`): Added `LoginIdentityPreview` and `Skybase::preview_login` combining `skyauth`'s OAuth provider discovery (`OAuthLoginPreview`) with AppView profile enrichment.

## [0.1.3] - 2026-10-14

### Changed

- **Dependencies**: Upgraded `axum` (`0.8`), `thiserror` (`2.0`), `tokio-tungstenite` (`0.30`), and `rusqlite` (`0.39`) for compatibility with `skyauth 0.3.5`, and updated MSRV to Rust `1.89`.

## [0.1.2] - 2026-10-10

### Changed

- **Dependabot Configuration**: Added `.github/dependabot.yml` configured with weekly checks and grouped PR updates for `cargo` and `github-actions` dependencies.

## [0.1.1] - 2026-10-07

Release cut so downstream crates (`skybouncer`) can consume the read-only
AppView, chat, and lexicon primitives from crates.io rather than only from path
dependencies.

### Added

- **Read-only AppView client (`skybase::appview`)**: `AppViewClient` with
  `fetch_profile`, `fetch_post`, `fetch_follows`, `fetch_followers`,
  `fetch_follow_records`, `resolve_handle`, CDN image fetch, and the
  `ActorProfile` / `PostView` models.
- **ATProto Chat client (`skybase::chat`)**: `ChatClient` (login, list convos,
  send/update messages) and `ConvoView` / `MessageView` / `MessageSender` /
  `SendMessagePayload` models.
- **Lexicon models (`skybase::lexicon`)**: follow / list / listitem / listblock /
  modlist / post record types and facet helpers (`extract_link_facets`,
  `format_system_time_iso8601`, `now_iso8601`, and associated embed/facet types).
- **Error cause preservation**: `SkybaseError` variants for the AppView/chat
  paths.

### Changed

- No breaking API changes: additive modules only.

## [0.1.0] - 2026-10-03

Initial open-source production release of `skybase`: the turn-key Micro-AppView engine and developer platform for the AT Protocol (Firebase for ATProto, powered by `skyauth`).

### Added

- **Jetstream Firehose Ingestion (`skybase::ingest`)**:
  - Resilient WebSocket connection to ATProto Jetstream relays with exponential backoff and jitter.
  - Automatic collection filtering and zstandard decompression.
  - Persistent cursor tracking with SQLite storage to resume seamlessly across restarts.
  - High-throughput asynchronous event dispatcher with channel backpressure.

- **Sovereign PDS Operations (`skybase::repo`)**:
  - `PdsRepoClient` with DPoP-signed XRPC authentication via `skyauth`.
  - Full record lifecycle support: `create_record`, `put_record`, `get_record`, and `delete_record`.
  - Strongly typed repository error handling and CID validation.

- **Embedded Micro-AppView Indexing (`skybase::index`)**:
  - Embedded SQLite WAL engine with JSON1 support and automated schema migrations.
  - High-performance sharded read/write connection pooling.
  - Record indexing with deduplication, collection queries, and cursor pagination.

- **Security & Resilience Guarantees**:
  - 100% safe Rust: crate-level `#![forbid(unsafe_code)]` with zero `unsafe` blocks.
  - Strict clippy safety guard denying all unwraps, expects, panics, and missing documentation.
  - Zero-cost architecture with typed `Result<T, SkybaseError>` across all public APIs.
