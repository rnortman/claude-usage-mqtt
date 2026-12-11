# Changelog

All notable changes to claude-usage-mqtt are documented in this file.

## Unreleased

## 0.6.0 — 2026-12-11

- **Reading the retained tree no longer waits out a quiet period.**
  `claude-usage snapshot` and `get` used to wait until the broker had been
  silent for the quiet period (`quiesce`, 1.5 s by default) after the first
  message. They now finish when the daemon's retained `daemon/status`
  arrives, one broker round trip after connecting. This works because the
  client subscribes to that topic last, and the broker delivers a client's
  retained messages in the order it handled its subscriptions. The quiet
  period still applies when no daemon has ever run under the prefix. The
  library call behind both commands, `UsageClient::fetch_retained`, changed
  the same way. The README's "Reading the retained tree: an ordering barrier"
  describes the technique for other readers.
- **Breaking for library users: `AgentClient` is now `TreeClient`.**
  `AgentClient`, `AgentClientConfig` and `AgentError` in the client crate's
  `agents` module are now `TreeClient`, `TreeClientConfig` and `TreeError` in
  a module named `tree`. The new client keeps one connection open and caches
  the latest message on every topic its configured `filters` subscribe to,
  covering both the usage readings and every host's account-spend records.
  `usage()` and `accounts()` answer from that cache without going back to the
  broker. `usage()` returns the current state only, never a reset ping.
  `fetch_accounts` is gone, along with the old advice to publish your own
  level before reading. `ready()` resolves once the cache holds the broker's
  whole retained view: either a topic in `ready_topics` has arrived, or (with
  `sync` set) the client's own marker has come back. It never waits out a
  quiet period. Publishing (`put_session`, `end_session`, `put_account`,
  `flush`) works as before.
- **Breaking for library users:** `Topics::usage_filters()` now returns
  three filters, to be subscribed in this order: `profile/#`,
  `daemon/throttle`, `daemon/status`. It used to return `daemon/#` and
  `profile/#`. The daemon's internal `daemon/sync` topic is no longer
  covered.
- **Additive on the wire:** a new non-retained topic,
  `<prefix>/agents/<publisher>/<host>/sync`. A `TreeClient` with `sync` set
  publishes a marker there and waits for it to come back. Other readers
  should ignore it. No existing topic or payload changed.

## 0.5.0 — 2026-12-07

- **Precise utilization readings.** The usage endpoint now sends each window's
  utilization twice: a whole percent rounded **up** (`utilization`,
  `percent`), and the same reading to one decimal place
  (`utilization_precise`, `percent_precise`). The daemon publishes the precise
  figure wherever the response carries one — in the snapshot, on the scalar
  topics, in the retained bookkeeping and in the poll log's `windows` — and
  falls back to the whole percent, window by window, where it does not. A
  window at 45.9% now reads `45.9`, not `46`; one at 99.4% reads `99.4`, not
  `100`.
- **Scalar topic text changed.** `window/<key>/utilization` publishes the same
  text the snapshot writes for the number — the shortest decimal that
  round-trips, always with a decimal point — instead of fixed two-decimal
  text: `42.50` is now `42.5`, `46.00` is now `46.0`. A subscriber that parses
  the payload as a number (as `claude-usage-mqtt-client` does) is unaffected;
  one that string-matches it or expects two decimals is not.
- **Cadence between 99.1% and 99.9%.** The "at 100% wait for the reset" rule
  now reads the precise figure, so a 5-hour window at 99.x — which the
  endpoint's whole percent calls 100 — is polled at the 60s floor rather than
  held at up to the 480s ceiling until the reset, for as long as it sits
  there. Still subject to the global spacing and its 429 backoff.
- **The poll log.** After every usage-endpoint call the daemon appends one JSON
  line to `<log_dir>/YYYY-MM-DD.jsonl` (UTC date): the profile, the local time
  just before the request and just after the response, the outcome, the HTTP
  status, the response's `Date` header, the response body exactly as received,
  and the normalized windows. It is on by default, in
  `$XDG_STATE_HOME/claude-usage-mqtt/polls` or
  `~/.local/state/claude-usage-mqtt/polls`; two new `[poll]` keys, `log` and
  `log_dir`, turn it off or move it. Written before anything is published, it
  costs no API call and changes nothing the daemon does; a failed write is a
  warning. `--check` prints the directory. The README's "The poll log" gives
  the line format as a contract, and how to export the history that predates
  it from the journal. Nothing changes on the wire. If you run the daemon with
  a read-only home (the stricter sandbox, `refresh.enabled = false`), point
  `poll.log_dir` somewhere writable or set `poll.log = false`, or every poll
  logs a warning.
- **Breaking for library users:** `claude_usage_mqtt::usage::UsageClient::fetch`
  returns a `Fetched` — the classified `result` plus `requested_at`,
  `responded_at`, `http_status`, `server_date` and the raw `body` — instead of
  a bare `Result<UsageSnapshot, UsageError>`; the old value is its `result`.
- **Credential expiries in the snapshot.** The per-profile snapshot gains two
  optional RFC 3339 fields read from the profile's `.credentials.json`:
  `access_token_expires_at` (`expiresAt`; the short-lived access token, which
  renews itself — not something to alert on) and `refresh_token_expires_at`
  (`refreshTokenExpiresAt`; when the login itself expires and the profile
  will need an interactive re-login — the one to alert on). Each is absent
  when the file does not carry it. Additive on the wire: clients from 0.2.0
  on ignore them. Reading them costs no API call.
- **Breaking for library users:** code that constructs
  `claude_usage_mqtt_core::Snapshot` with a struct literal must name the two
  new fields, `access_token_expires_at` and `refresh_token_expires_at`.
- **Agent-tree contract clarified for brenn as a publisher.** The README now
  states two rules the contract relied on without saying: a publisher may withdraw a flag from its own account-spend
  record after a turn succeeds on the account (or once the flag's `until` has
  passed), without publishing `cleared_at`; and a session `id` that has ended
  may run again, with `started_at`, `ended_at`, `duration_ms`, `ok` and
  `cost_usd` describing one run. No wire or library change. Readers written
  from the README should not latch flags or retire ended ids.

## 0.4.0 — 2026-11-12

- **Bucket-specific exhausted flags in the agent tree.** An account-spend
  record can now flag one quota of an account rather than the whole account:
  `exhausted_buckets` maps a bucket name to a flag, and a flag can carry
  `until` (when the provider said the refusal ends; the flag is not in force
  from then on) and `kind` (the provider's name for the limit). The existing
  `exhausted` is the account-wide flag and `cleared_at` still clears every
  flag of the account. The README's "Account-spend record" gives the rule and
  the convention for subscription accounts (period `-`, buckets `five_hour`,
  `general`, `fable`). Records without the new fields read as before, and
  readers on 0.3.0 ignore them.
- **Breaking for library users:** `claude-usage-mqtt-core::exhausted` takes
  the bucket asked about (`None` for account-wide flags only) and the
  reader's clock: `exhausted(records, account, period, bucket, now)`. The new
  `exhausted_buckets(records, account, period, now)` lists every bucket with
  a flag of its own in force.

## 0.3.0 — 2026-11-10

- **New: the agent tree.** Tools that launch Claude agents (such as `ccc`)
  can now publish their running sessions and their spend per account under
  a new subtree, `<prefix>/agents/`, beside the daemon's `daemon/` and
  `profile/`. Other sessions read it back to see who is running where and
  whether an account's budget (for example an API key's monthly credit) is
  spent. The README's new section "The agent tree" is the wire contract for
  any publisher or reader, and gives a tightened broker ACL that confines
  the daemon and each tool to their own subtrees. The daemon never reads or
  clears `agents/`.
- **Upgrade your readers.** `UsageClient` now subscribes only to
  `<prefix>/daemon/#` and `<prefix>/profile/#` (from the new
  `Topics::usage_filters`) instead of `<prefix>/#`. Readers built on 0.2.1
  or earlier still subscribe to everything, so once tools publish into the
  agent tree, its heartbeats keep their `fetch_retained` reads open until
  the timeout.
- `claude-usage-mqtt-client` gains `AgentClient` (configured by
  `AgentClientConfig`) for publishers: it publishes sessions (retained with
  an expiry, heartbeated, republished on reconnect), their end events and
  account-spend levels, and reads all publishers' account levels back with
  `fetch_accounts`. `flush` reports publishes the broker refused or a
  reconnect lost. `UsageClient` stays read-only.
- `claude-usage-mqtt-core` gains the `agents` module: topic builders and
  subscription filters (`AgentTopics`), the payload types and the rules for
  combining spend and exhaustion across publishers. Existing `Topics` API
  unchanged.
- CI unloads Ubuntu 26.04's AppArmor profile for mosquitto so that the e2e
  suite can start its brokers, and the README says how to do the same
  locally.

## 0.2.1 — 2026-10-22

- The three crates are published on crates.io: the daemon
  (`cargo install --locked claude-usage-mqtt`), the `claude-usage` CLI
  (`cargo install --locked claude-usage-mqtt-client`), and the
  `claude-usage-mqtt-core` / `claude-usage-mqtt-client` libraries for other
  consumers of the topic tree. No code changed since 0.2.0.
- The README now opens with installation: a requirements list (Linux with
  `systemd --user` for the shipped unit, a Rust toolchain, a C compiler for the
  TLS stack, a reachable MQTT broker, the `claude` CLI for token refresh), the
  crates.io install lines, then the clone route, reloading and broker setup —
  ahead of the topic-tree reference.
- `make publish-check` dry-runs the whole workspace in one `cargo publish
  --workspace --dry-run --locked`, so it passes before any crate is on
  crates.io.
- The lockfile moves `chacha20` (pulled in by the MQTT client's TLS stack) off
  the yanked 0.10.1 release.

## 0.2.0 — 2026-10-18

- **Breaking** (payload, version 0.2.0): the per-profile snapshot topic
  (`profile/<name>/snapshot`) no longer carries `fresh` or `stale_since`.
  A reading is current when `stale_reason` is absent; when it is present, the
  numbers are carried forward and `updated_at` says when they were taken.
  **Deploy order matters:** a 0.1.0 `claude-usage` or `watchdog` cannot decode
  a 0.2.0 snapshot (the watchdog quietly stops reporting stale data), while
  0.2.0 clients read 0.1.0 snapshots fine — so upgrade the clients before the
  daemon. The watchdog's stale-data line now reports `updated_at` in place of
  `stale_since`.
- **Breaking** (library): `claude_usage_mqtt_client::ClientConfig` gains a
  public `keep_alive_s: u64` field; full struct literals must set it or spread
  `..ClientConfig::default()`. Values outside 5..=65535 make
  `UsageClient::connect` return the new `ClientError::InvalidConfig` variant
  (also breaking for exhaustive matches on `ClientError`).
- The `claude-usage` CLI now honors `[mqtt].keep_alive_s` from its config file,
  as the daemon always has. It was previously fixed at 30 s; the default is now
  the shared 60 s.
- `[mqtt].keep_alive_s` outside 5..=65535 is rejected at config load by both
  binaries, instead of crashing at connect (below 5) or being silently
  truncated (above 65535). Errors in the CLI's `[mqtt]` section now name the
  file they came from.

## 0.1.0 — 2026-10-13

Initial public release.
