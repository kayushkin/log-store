# log-store

Durable event log for the [llm-bridge](https://github.com/kayushkin/llm-bridge) ecosystem.

Persists every `msg.Event` from agent sessions into SQLite, the only record of what
happened. Each event is placed in its turn as it is stored, each turn's reading page
is built once and stored, and pages are served from those rows. It can forward result
statistics to [logstack](https://github.com/kayushkin/logstack), when
`LOG_STORE_LOGSTACK_URL` names one.

```
  llm-bridge-server (or any HTTP client)
            │ HTTP
  ┌─────────▼──────────────────────────────────────────────────────┐
  │ log-store                                                      │
  │   POST /events ─────────── store event + place it in its turn  │
  │   GET  /messages?limit= ── reading page, from stored turns     │
  │   GET  /messages/raw ───── every event of those turns          │
  │   GET  /entries/{id} ───── one entry with full tool payloads   │
  │   GET  /events?after=N ─── raw events, oldest first            │
  │            │                                                   │
  │   SQLite (WAL): events (the record) + derived, rebuildable:    │
  │   turn_index_sessions, event_turns, turns, turn_entries,       │
  │   dedup_candidates, sessions (per-session totals),             │
  │   session_api_call_usage (API calls per query source),         │
  │   session_usage_by_hour, session_api_call_usage_by_hour        │
  └────────────┬───────────────────────────────────────────────────┘
               │ result events
               ▼
            logstack
```

## Quick start

### Build and run

```bash
go build -o log-store ./cmd/log-store
./log-store
```

The server listens on `:8175` by default.

### Deploy as a systemd service

```bash
./deploy.sh
```

Builds the binary, installs to `~/bin/log-store`, and restarts the `log-store.service` unit.

### Ingest an event

```bash
curl -X POST http://localhost:8175/api/v1/events \
  -H 'Content-Type: application/json' \
  -d '{"session_id": "abc123", "type": "result", ...}'
```

### Read a session

```bash
# The newest 30 turns as a reading page; tool payloads shortened to 2 KB
curl 'http://localhost:8175/api/v1/sessions/abc123/messages?limit=30&payload=preview'

# One entry with its tool input and output in full
curl http://localhost:8175/api/v1/sessions/abc123/entries/4242

# Raw events, oldest first (after=0 for all of them)
curl 'http://localhost:8175/api/v1/sessions/abc123/events?after=42'
```

## API

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/v1/events` | Ingest a `msg.Event` (needs `bridge_session_id`). Returns `{"id": <rowID>}` (201) |
| `GET` | `/api/v1/sessions/{id}/messages?limit=&before=&payload=` | The reading page: `{model}` with the newest `limit` prompt turns, or those older than the turn holding event `before`. Duplicates dropped, no `raw`. `payload=preview` shortens tool strings to 2 KB. **`limit` or `before` is required** (400 otherwise) |
| `GET` | `/api/v1/sessions/{id}/messages/raw?limit=&before=` | Same turns, unprojected: every event as an entry with its `raw` source, duplicates annotated. At most 5,000 events: older turns are left out first |
| `GET` | `/api/v1/sessions/{id}/entries/{eventId}` | One entry of the reading page with full tool payloads; 404 if the event is not one |
| `GET` | `/api/v1/sessions/{id}/entries/{eventId}/images/{index}` | The bytes of one image a tool result carries, at its position in `tool_result.content` (an entry's `toolResultImages` lists them). PNG, JPEG, GIF and WebP are served as themselves, anything else as a download; always `nosniff` and a sandbox CSP |
| `GET` | `/api/v1/sessions/bundle?ids=&turns=&payload=` | Reading pages for several sessions |
| `GET` | `/api/v1/sessions/validators?ids=` | `{maxEventId, eventCount, updatedAt}` per session, from the turn index |
| `GET` | `/api/v1/sessions/{id}/events?after=N&types=` | Raw events with row id > N, `event_id` spliced in |
| `GET` | `/api/v1/sessions/{id}/turn-state` | Whether a turn is in flight |
| `GET` | `/api/v1/sessions/search?q=` | Sessions whose events contain `q` |
| `GET` | `/api/v1/sessions/aggregates?since=` | Per-session turn, duration and token totals from two records: the result events' input, output, cache read and cache write tokens (the main conversation's finished turns), and `api_call_usage`, the `api_call` events summed per `query_source` (every model call the harness reported, a subagent's included). With no `since`: every session's whole-life totals, and no cost — a session's whole-life cost is llm-bridge-server's `spend_usd`. With `since` (an RFC 3339 time): only the sessions that used anything from the clock hour holding that time on, with what each did from then on and `session_cost_usd`, how much its `session_cost` total grew in the window; 400 for a `since` that does not parse |
| `GET` | `/api/v1/sessions/by-harness-id?harness_session_id=` | Sessions holding a harness session id |
| `GET` | `/health` | `{"status": "ok"}` plus forwarder state |
| `GET` | `/settings` | Every environment variable the service reads, with the value in force and its source; read-only |

### Stored turns

Pages are not rebuilt from events on each read. `internal/store/turn_index.go` places
every event in its turn when it is stored; `internal/server/stored_turns.go` builds a
turn once with the builder in `turnmodel.go`, stores the projected result, and rebuilds
it only when the turn gains an event, a dual-emitted copy changes what it pairs with
(`dedup.go`), or `materializerVersion` changes. Everything but `events` is derived and
can be dropped and rebuilt; sessions written before the index are indexed in the
background at startup, newest first.

### Per-session token totals

`sessions` holds each session's result-event sums and `session_api_call_usage` its
`api_call` events summed per query source; `StoreEvent` adds each new event to both
(`internal/store/token_usage.go`). The cache columns and the API call table were added
after millions of events were stored, so one background pass at startup adds the older
events: `projection_backfills` holds the event id it works up to and when it finished.
Until it finishes, older sessions' aggregates are short of their cache tokens and API
call totals. It reads for about a minute on a 20 GB database and runs beside the
service, never before it, because llm-bridge-server drops an event it has failed to
push for 30 seconds.

Those totals are since a session began, so they cannot say what was used in the last
day. `session_usage_by_hour` and `session_api_call_usage_by_hour` hold the same counts
per session and clock hour (`internal/store/usage_by_hour.go`), plus the highest
`session_cost` total seen in the hour, and `?since=` sums them. An event belongs to the
hour of its `events.created_at`. They are filled the same way: `StoreEvent` adds each
new event, and a second background pass, after the first, adds the older ones. That
pass writes a few hundred sessions per transaction and records the last session it
wrote, so the single writer is never held for long and an interrupted pass is taken up
where it stopped.

## Configuration

All configuration is via environment variables.

| Variable | Default | Description |
|----------|---------|-------------|
| `LOG_STORE_LISTEN_ADDR` | `:8175` | HTTP listen address |
| `LOG_STORE_DB_PATH` | `~/.config/log-store/events.db` | SQLite database path |
| `LOG_STORE_LOGSTACK_URL` | empty | Logstack URL for forwarding result statistics; empty forwards nothing |

All three are declared once in `internal/config` with llm-bridge `servicesettings`, and
`GET /settings` describes them with the value in force. A new variable is declared there or
`TestEveryEnvironmentVariableTheServiceReadsIsDeclared` fails. A set variable that starts with
`LOG_STORE_LISTEN`, `LOG_STORE_DB` or `LOG_STORE_LOGSTACK` and is not one of the three is a
misspelling, and stops the service at startup; `deploy.sh` checks the running service's
environment for one before it stops it. Declare nothing `Editable` and no secret: every route
here is open.

> **The default forwards nothing.** It used to be logstack's *code* default, `8081`,
> which on a host that moved logstack pointed log-store at another service:
> 8,088 result events were POSTed to it and 404'd away between 2026-09-02 and
> 2026-09-04. When `LOG_STORE_LOGSTACK_URL` is set, startup runs a preflight probe that
> says so loudly if the configured URL is not a logstack.

## Storage

`events` is the record: one row per event, stored verbatim, indexed by `session_id`
and `(session_id, type)`. The other tables are derived from it — see
[Stored turns](#stored-turns).

## Client library

The `client` package provides an HTTP client for pushing events:

```go
import "github.com/kayushkin/log-store/client"

c := client.New("http://localhost:8175")
id, err := c.PushEvent(event)
```

## Part of the llm-bridge ecosystem

log-store is an optional store in the [llm-bridge](https://github.com/kayushkin/llm-bridge) ecosystem. llm-bridge-server proxies the messages, raw and entry endpoints to log-store when `LLMBRIDGE_LOG_STORE_URL` is configured. See the [llm-bridge README](https://github.com/kayushkin/llm-bridge) for the full picture.
