# claude-usage-mqtt-client

Client library and `claude-usage` CLI for reading
[`claude-usage-mqtt`](https://github.com/rnortman/claude-usage-mqtt) data off
the broker without re-encoding the topic tree or payload structs.

The library exposes `UsageClient` (connect, `next_event`, `fetch_retained`) and
a typed `Event` per public topic. `UsageClient` is read-only and subscribes to
the usage tree only (`Topics::usage_filters`: `<prefix>/profile/#`,
`<prefix>/daemon/throttle`, then `<prefix>/daemon/status`).
`fetch_retained` returns as soon as the daemon's retained status arrives; its
quiet period is only the fallback when no daemon has ever run.

`TreeClient` is one connection, configured by `TreeClientConfig` (a
`ClientConfig`, `publisher`, `host`, `session_ttl_s` default 90, `filters`,
`ready_topics`, `sync`). It caches the latest message on every topic its
`filters` subscribe (in order, again on every reconnect), and reads that cache
without touching the network: `usage()` (the decoded usage-tree values; a
reset ping is an event, not state, and is left to `UsageClient::next_event`)
and `accounts()` (every publisher's and host's account records). `ready()`
resolves when the first view is complete: a topic of `ready_topics` (each
under the last filter alone, typically the daemon's status) has arrived, or
with `sync` the client's own marker on `<prefix>/agents/<pub>/<h>/sync` has
come back. Either means every earlier filter's retained messages have arrived;
no quiet period is waited out. It also publishes into the agent tree as one
publisher on one host: `put_session` (retained, with an MQTT 5 expiry,
heartbeated by the client every third of the TTL and republished on
reconnect), `end_session` (the final record on `ended`, then the retained
record withdrawn), `put_account` (retained, no expiry), `flush` (wait for
every PUBACK; `TreeError::Refused` when the broker refused a publish,
`TreeError::Lost` when a dropped connection took unacknowledged publishes with
it, which are not re-sent, `TreeError::Timeout` at the deadline) and
`disconnect`. The tree needs an MQTT 5 broker.

The `claude-usage` binary is a thin veneer for shell scripts:

```sh
claude-usage snapshot          # retained tree -> JSON
claude-usage get WINDOW        # bare utilization number, e.g.
                               #   claude-usage get five_hour
claude-usage watch             # events as JSON lines, forever
claude-usage wait-reset        # block until the reset ping (exit 0),
                               #   124 on timeout
claude-usage watchdog          # alert JSON lines as thresholds are crossed
```

`--profile <name>` and `--all` are global flags that pick which profile(s) a
command acts on; with neither, the profile is derived from `CLAUDE_CONFIG_DIR`.

The broker password comes only from `CLAUDE_USAGE_MQTT_PASSWORD`, never a flag.
See the [project README][repo] for installing the CLI, connection flags and
payload shapes.

[repo]: https://github.com/rnortman/claude-usage-mqtt
