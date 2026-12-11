# bt-daemon wire protocol (v1)

Status: **frozen for the prototype.** This is the contract between plugin shims
(`hook` clients) and the daemon (`serve`), and between the embedded-in-`bt`
front-end and the standalone test binary.

Hook clients use an agent-specific non-credential `braintrust.json` file. Codex,
Claude Code, OpenCode, and Pi therefore retain independent persistent profile,
organization, and destination selections. `$BRAINTRUST_DAEMON_CONFIG` may
explicitly override the file path. The hook front-end applies
`trace_to_braintrust` and the stored `route` before sending an event. A managed
run sets `BT_TRACE_INVOCATION_SETTINGS` for only its child process tree, keeping
global agent configuration and generated hook commands unchanged.
The profile is optional and defaults through `bt`. Credentials and backend
URLs are resolved and refreshed inside the daemon and never enter this file.

`PROTOCOL_VERSION = 1`.

## Transport

- **Unix domain socket (Linux/macOS).** Default path resolution (first match wins):
  1. `--socket <path>` flag / `BRAINTRUST_DAEMON_SOCKET` env (explicit
     override; used by tests to sandbox a daemon per test).
  2. `$XDG_RUNTIME_DIR/braintrust/daemon.sock` if `XDG_RUNTIME_DIR` is set.
  3. `$HOME/.braintrust/run/daemon.sock`.
  The containing directory is created mode `0700`. macOS caps `sockaddr_un`
  paths at 104 bytes; all defaults stay well under.
- **Framing: newline-delimited JSON.** Exactly one JSON value per line,
  terminated by `\n`. `serde_json` never emits a bare newline inside a value,
  so `\n` is an unambiguous frame delimiter. Max line length is bounded
  (default 64 MiB) to cap memory on a malformed/huge payload; over-length lines
  are a protocol error and close the connection.
- **Windows named pipe.** `--socket` / `BRAINTRUST_DAEMON_SOCKET` may provide an
  explicit full pipe name. Otherwise the daemon uses
  `\\.\pipe\braintrust-bt-daemon-<user-hash>`, where the suffix is derived
  from the Windows domain and user name so concurrent users do not share a
  daemon. The pipe is byte-mode, so framing is identical to Unix.

## RPC: JSON-RPC 2.0

Each frame is a JSON-RPC 2.0 Request, Response, or Notification.

Request:
```json
{ "jsonrpc": "2.0", "id": 1, "method": "event.log", "params": { ... } }
```
Response (success):
```json
{ "jsonrpc": "2.0", "id": 1, "result": { ... } }
```
Response (error):
```json
{ "jsonrpc": "2.0", "id": 1, "error": { "code": -32602, "message": "...", "data": { ... } } }
```
Notification (no `id`, no response):
```json
{ "jsonrpc": "2.0", "method": "event.log", "params": { ... } }
```

`id` is an integer or string. Error `code` uses the JSON-RPC reserved ranges
for protocol errors (`-32700` parse, `-32600` invalid request, `-32601` method
not found, `-32602` invalid params, `-32603` internal); application errors use
`-32000 … -32099`.

### Ordering & delivery

A capture adapter sends `event.log` as a **request** and waits only for the raw
event and any transcript high-water reference to be committed to the daemon's
session storage. The daemon then queues correlation, translation, and reporting on its
own workers. Per-session captures are serialized, and the daemon keeps
derived processing ordered without making the hook wait for it. Subprocess
shims may exit as soon as they receive the response; long-lived in-process
clients use the same request boundary.

## Methods

### `initialize` (request)

First message on every connection.

Params:
```json
{
  "protocol_version": 1,
  "client": {
    "source": "codex",
    "daemon_version": "0.20.0",
    "plugin_version": "1.2.3",
    "pid": 12345
  }
}
```
Result:
```json
{
  "protocol_version": 1,
  "daemon_version": "0.1.0",
  "capabilities": { "sources": ["codex", "claude-code", "opencode", "pi", "debug"] }
}
```
If `protocol_version` is incompatible the daemon returns an application error.
Daemon versions move forward: an older client uses a newer compatible daemon,
while a newer client drains and replaces an older daemon once.

### `event.log` (request)

The hot path. Params are the **Envelope** (see below). Request result:
```json
{ "accepted": true }
```
`accepted: true` means the raw capture is durably recorded in the source
session's storage. It does not mean authentication, correlation, translation, session
queueing, or Braintrust delivery has completed. Those steps run out-of-band;
errors are surfaced via `status.get`. Before correlating a new session, the
daemon settles previously dispatched parent events. Command-hook correlation
may briefly hold events while a second distinct hook identifies the agent
process. This discovery window ends after five seconds or three events, whichever
comes first; insufficient evidence falls back to the original standalone route.
A timer enforces the deadline even if no further events arrive. Pending
sessions remain visible in status with a nonzero `queued` count and an
explanation in `last_error`. On restart, captured events not yet delivered are
queued again automatically. Explicit status and flush requests act as
daemon-worker barriers, but hook capture never does.

For Claude Code and Codex turn-end (`Stop`) hooks, a successful response can also
include `warning: "credentials"` or `warning: "delivery"` if the daemon already
knows of a failure on that hook's session and route. The warning is advisory.
The daemon still acknowledges durable capture and does not wait for delivery.

During version handover, the draining daemon still acknowledges durable capture
and processes late captures before releasing the endpoint. Session and managed
run flushes return an application error during the drain. If the daemon returns
`{ "accepted": false }` while closing the endpoint, the client connects to the
replacement and retries the same envelope. Capture adapters must use requests
because a JSON-RPC notification has no acknowledgement.

### `session.flush` (request)

Block until every route's spans for the session are delivered, or `timeout_ms`
elapses. A session_id may have opened more than one route (see "Multiple
routes per session" below); this flushes all of them.

Params:
```json
{ "session_id": "…", "timeout_ms": 10000 }
```
Result:
```json
{ "flushed": true, "pending": 0, "accepted_sessions": 1 }
```
`flushed: false` with `pending > 0` means the timeout was hit with work
outstanding across one or more routes. `accepted_sessions` counts how many
independent routes this session_id has open. Used by session-end hooks and
flush-on-turn-end mode.

Explicit session and managed-run flushes resolve any remaining parent discovery
for their target sessions to standalone before flushing delivery. They cannot
report successful empty work merely because correlation has not created an
actor yet. Graceful shutdown also drains pending discovery as standalone.

### `managed_run.flush` (request)

Block until every session accepted from one `bt trace run` child process tree
has flushed. Params:
```json
{ "managed_run_id": "…", "timeout_ms": 10000 }
```
The result has the same shape as `session.flush`. The managed-run identifier is
invocation-local and prevents the shared daemon from flushing unrelated agent
sessions.

### `import.finish` (request)

Transcript import is a daemon client. It starts or upgrades the daemon exactly
as hook capture does, sends every synthesized lifecycle event with `event.log`
over one connection, then finishes each imported session with this request.
`session_id` is the import run's daemon-side session (see Durability &
idempotence), not the native session id.
The daemon waits for those captures to reach every delivery route of the
session matching `route`. With `finalize: true` it first closes the session's
open spans, as a completed transcript does; `false` only flushes, as when
`--attach` detaches. Params:
```json
{ "source": "codex", "session_id": "…", "route": { … }, "finalize": true, "timeout_ms": 120000 }
```
Result:
```json
{ "flushed": true, "pending": 0, "root_span_id": "…", "span_count": 12 }
```
`span_count` counts distinct spans the route has delivered since its actor
started. An attached import reports its parent's root span. A session that
was never accepted for delivery, for example because its credentials could not
be resolved, is an error.

### `import.reset` (request)

`{ "source": "…", "session_id": "…" }`. The native transcript was rewritten
rather than appended. After every earlier capture, translation for the source
session restarts from fresh state; output already delivered is unaffected.

### `status.get` (request)

Params: `{ "session_id": "…" }` (omit `session_id` for daemon-wide status).
Result:
```json
{
  "daemon_version": "0.1.0",
  "uptime_ms": 123456,
  "sessions": [
    {
      "session_id": "…",
      "source": "codex",
      "route": {
        "auth": { "profile": "work", "org_name": "acme" },
        "destination": { "type": "project_logs", "project_name": "codex" }
      },
      "queued": 0,
      "spans_emitted": 42,
      "permalink": "https://www.braintrust.dev/app/acme/p/codex/logs?r=…",
      "last_error": null
    }
  ]
}
```
`sessions` lists one entry **per route**, not per session_id: a session_id
reporting to two destinations appears twice, each entry carrying its own
`route`, counters, and permalink. `permalink` opens the route's most recently
delivered trace once a flush succeeds. It stays `null` for experiment and
parent-span destinations, for project logs addressed only by `project_id`, and
when the route has no `org_name`. Powers a `status` CLI and pi's trace-link
widget.

### `auth.diagnose` (request)

Resolve a route's auth selection through the daemon's own `AuthProvider`,
exactly as event delivery would, and report the outcome without the
credential. Used by `doctor`, whose process can see a different credential
store or environment than the daemon.

Params: `{ "auth": { "profile_id": "…", "profile": "work", "org_name": "acme" } }`.
Result:
```json
{
  "selection": { "source": "saved_profile", "profile_id": "…", "profile": "work", "org_name": "acme" },
  "org_name": "acme",
  "expires_at_ms": 1753639552123
}
```
On failure, the result carries only `error`, explaining why. Daemons that predate
this method answer with `-32601` (method not found).

### `daemon.shutdown` (request)

Graceful: reject new events, wait for captures already being journaled, drain all
session queues, and flush sinks. Result `{ "ok": true }` is sent only after the
drain completes; the daemon then releases the local endpoint and exits. Used
for version handover and explicit stop commands. A client whose declared daemon
version is older than the running daemon receives `{ "ok": false }` and cannot
downgrade it.

## Envelope (`event.log` params)

```json
{
  "source": "codex",
  "source_version": "1.2.3",
  "session_id": "0f9d…",
  "event": "PostToolUse",
  "ts_ms": 1753639552123,
  "managed_run_id": "invocation-uuid",
  "payload": { "…raw agent-native hook payload…": true },
  "route": {
    "auth": {
      "profile": "work",
      "org_name": "acme"
    },
    "destination": {
      "type": "project_logs",
      "project_id": "project-uuid",
      "project_name": "codex"
    },
    "flush_mode": "fire_and_forget",
    "additional_metadata": { "…": "…" },
    "span_plugins": ["/absolute/path/redact.mjs"]
  }
}
```

The shared delivery path snapshots provenance independently on every coding-agent
span, including session roots, turns, LLM, tool, compaction, and subagent spans:
`context.span_origin.name = "braintrust.plugin.<source>"`,
`context.span_origin.version` is the span-creating event's capture package
version, `context.span_origin.<source>.version` is its coding-agent
`source_version`, and `context.span_origin.bt.version` is the daemon version at
span creation. `<source>` is the canonical name, such as `codex` or `claude-code`,
not a literal `agent` key. Unknown plugin and agent versions are explicit JSON
`null`; they never fall back to another component's version. The
session's storage records each snapshot when its span is created, before
delivery; later updates, resume, and replay reuse it unchanged, even across
upgrades.
New spans capture new snapshots instead of inheriting the root's versions.
Provisional roots retain their original snapshot while waiting for work.
An unmaterialized span replayed for a new destination uses its
span-creating journaled event, not the event that triggered recovery. No
coding-agent span falls back to Rust SDK provenance. Transcript backfills capture
versions available at materialization, not unrecorded historical versions. See the
[span-origin contract](../../docs/coding-agent-tracing-plugin-spec.md#621-span-origin-versions).

Pi-compatible hosts retain the canonical transport source `pi` so they share its
translator. The Pi extension sends the running host package's version as
`source_version` and its package name as `payload.host_name`. The translator records
`metadata.host_name`; the session-root label remains `Pi` for every Pi-compatible host.

For spans an earlier daemon acknowledged without saving snapshots, stateless
updates omit `context.span_origin` entirely, including SDK defaults and inherited
parent origin fields. This preserves existing backend provenance without guessing
historical versions; output, timing, and unrelated propagated context still merge
normally. New spans receive fresh snapshots.

Field notes:

- **`source`** selects the daemon-side translator. `debug` is a built-in
  pass-through translator used by the prototype and tests.

- **`session_id`** identifies the source agent session. Combined with `route`
  it forms the queue + state key (see "Multiple routes per session" below).
  The shim extracts it from the payload (default JSON field `session_id`,
  overridable with `--session-id-field`); both Claude Code and Codex use
  `session_id`.
- **`event`** is the agent-native hook name (not normalized). Extracted from
  the payload (default field `hook_event_name`, overridable with `--event`).
- **`ts_ms`** is stamped by the shim **at capture time** (epoch millis),
  because the daemon processes later than the hook fired. Never stamped by the
  daemon.
- **`payload`** is opaque to transport and to everything except the translator
  for `source`.
- **`managed_run_id`** is present only for events inherited from a
  `bt trace run` process tree. It groups native sessions for the final
  invocation flush and is not trace metadata.
- **`capture`** is optional daemon-owned process evidence. After
  `initialize`, the daemon snapshots the connecting client's PID and
  ancestry as PID/start-time pairs and adds it before journaling. Hooks do not
  construct this field and it contains no command line, environment, or
  working-directory data. Command hooks use two distinct captures within one
  native session-start generation to identify their nearest stable agent process;
  in-process adapters identify their own process directly. A resumed session
  relearns its process without changing already-decided parentage; its
  previous agent stays registered until the replacement is confirmed, so a
  compaction in the same process does not interrupt linkage. Retiring an idle
  pipeline keeps its agent registered until that process exits.

  Only a registered agent process in the child's strict ancestry can provide
  an automatic parent. A shared shell or SSH service is not evidence of
  parenthood. The nearest registered agent is a hard boundary: if multiple
  open native sessions share it, the child stays standalone. Independent delivery
  routes for the same `(source, session_id)` count as one native session. Exactly
  one of its open routes must be compatible with the child's profile, organization,
  and destination; zero or multiple compatible routes leave the child standalone.
  Sessions whose root span has ended and that have no open tools do not count.
  Within the selected route, one open tool is selected; concurrent tools fall
  back to the active session span. No prompt, output, executable name, or timing
  heuristic chooses a tool.
  The candidate is frozen at the first observation; later tool completion cannot
  select a replacement. Missing initial evidence stays standalone rather than
  reconsidering an already delivered trace.

  Explicit parent spans take precedence. Automatic linking cannot override a
  different profile, organization, or destination, and retains the child's
  metadata, tags, span plugins, and flush mode. Native subagent relationships
  remain the responsibility of each translator and do not use this fallback.

  Active parent state is snapshotted under `<data_dir>/correlation/parents`
  by the session actor. Version 4 snapshots contain process identities, span
  attachment components, and non-secret routing, not payload fingerprints.
  Earlier parent snapshots are not trusted. An unversioned link that was
  already decided is kept, because its earlier rows are already in that
  parent's trace. Legacy undecided events recover under their original routes
  as standalone;
  current pending state preserves the original discovery deadline across
  restart. This does not delete previously uploaded misattributed spans.
- **`route`** carries non-secret auth selection and trace settings. `profile`
  is optional and resolves through `bt`'s default profile when absent;
  `org_name` optionally constrains organization selection. The daemon resolves
  the live credential, pins the returned canonical profile for the lifetime
  of that route's pipeline, and refreshes an expiring lease without changing
  the route. `destination` is required so setup/run must make project or
  parent selection explicit. `flush_mode` ∈ `fire_and_forget` |
  `flush_on_turn_end`. New front-ends set the typed `destination`:
  `project_logs` accepts a project id and/or name, `experiment` accepts an
  experiment id, and `parent_span` carries the complete exported
  `SpanComponents` object.
- **Multiple routes per session.** `session_id` plus the exact `route` forms
  one independent delivery pipeline: its own auth resolution, translator,
  sink, and queue. A session_id is not pinned to a single route — events for
  the same session_id but a different route open a second, fully independent
  pipeline rather than replacing or rejecting the first. This lets one source
  session report concurrently to multiple destinations, including multiple
  organizations (e.g. two `bt trace import` runs, or an active hook capture
  alongside a concurrent import, targeting different projects or orgs for the
  same underlying session).

### Redaction

Live credentials returned by the host provider are **never** written to
session storage, logs, status, or RPC response. Stored envelopes keep only their non-secret
`route`, allowing restart recovery to resolve a fresh lease. Span plugins read
an environment snapshot captured inside their daemon worker process; it is not
part of the envelope or journal schema.

## Daemon lifecycle

- **Spawn-on-demand.** The shim connects; when no endpoint is available it
  spawns the daemon detached (a separate process group on Unix; a detached
  process group on Windows; stdio → log file) using a host-supplied argv
  (`[bt, daemon, serve]` when embedded; `[bt-daemon, serve]` standalone), then
  retries connect with backoff (~50 × 20 ms). `--no-spawn` turns spawning off
  (tests / diagnostics) and makes a missing daemon a hard error.
- **Bind race.** Two shims may spawn simultaneously. The daemon claims the
  endpoint exclusively and probes a rival with `initialize`. Unix removes an
  unresponsive stale socket before rebinding. Windows uses
  `FILE_FLAG_FIRST_PIPE_INSTANCE`; named-pipe names disappear with their last
  handle, so it retries the exclusive claim without filesystem cleanup.
- **Idle exit.** The daemon exits after `--idle-timeout` (default 300 s) with
  zero active sessions and empty queues.
- **Session retirement.** A delivery pipeline with no traffic for
  `--session-idle-timeout` (default 300 s) and an empty queue is flushed and
  dropped: its translator state, sink handles, credential lease, and storage
  handle are released rather than held for the daemon's lifetime. A later
  event resumes it from session storage, and deterministic span ids merge the
  re-emitted rows. This matters because the idle exit above requires *every*
  session to be quiet, which for a continuously active user never happens.
- **Version handover.** `initialize` compares versions. Older clients use a
  newer compatible daemon. A newer hook client captures its event before
  requesting `daemon.shutdown`. The old daemon acknowledges shutdown and
  drains in the background. Once it exits, the client can start the replacement,
  which recovers pending events and delivery work from session storage. This makes
  upgrades monotonic instead of allowing mixed-version clients to repeatedly
  replace each other.

## Durability & idempotence

Transcript import and hook capture share one pipeline. The
`import <codex|claude> <session-id> [project_logs:<project-id> |
experiment:<experiment-id>]` command locates the selected agent's native
transcript and captures synthetic lifecycle events with the daemon, which
translates and delivers them like hook events (see `import.finish`). Each
import run captures into its own daemon-side session, separate from the native
session's live capture and from earlier imports, and translates the native
session from fresh state under the native session's identity. It therefore
reproduces the native session's deterministic span ids and delivers every span
to its destination, including one that already received the session elsewhere.
Importing a session again re-delivers its rows under the same ids; an import
older than what a destination already holds may replace newer content on the
spans they share. Within one session, capture is idempotent while its storage
exists: the same event captured again for the same route, such as a hook
retried across a daemon handover, is acknowledged without being recorded
twice. `--parent
<SpanComponents>` attaches it below an exported span and is mutually exclusive
with an object destination.

`--attach` keeps capturing new native records as the transcript grows, and
detaches on Ctrl-C without closing the native session's open spans.
`run <codex|claude|opencode|pi> [ARGS...]` launches the selected agent with
inherited stdio and injects its tracing integration for that invocation, so it
works without plugin setup. Codex and Claude receive live hook configuration;
OpenCode receives its npm plugin through inline OpenCode configuration; Pi
receives its npm extension through `-e`. A private
inherited environment marker makes installed Braintrust plugin hooks no-op for
that managed child, while a private hook flag authorizes the injected hook process.
Codex does not bypass hook trust: the user reviews the injected hook once through
`/hooks`, and Codex reuses its hash-based trust while the definition is unchanged.
The resulting native hook events follow the regular capture, translator, and
sink path; transcript tailing remains specific to `import --attach`.
The managed child inherits a non-secret invocation-settings value containing
`trace_to_braintrust: true` and its immutable `SessionRoute`. This overrides the
persistent setup route only within that process tree. Other agent processes
continue using setup settings, and concurrent managed runs can select distinct
profiles, organizations, and destinations while sharing one daemon.

- **Session storage.** Each source session has one SQLite database,
  `<data_dir>/pipeline/<stable-id>.sqlite`, shared by every route that session
  has opened. `data_dir` defaults to `$XDG_STATE_HOME/braintrust/bt-daemon` or
  `$HOME/.braintrust/state/bt-daemon` on Unix, and
  `%LOCALAPPDATA%\Braintrust\bt-daemon` on Windows. Capture inserts each
  accepted event (auth-redacted) before acknowledging it. Translation removes
  consumed events in the same transaction that stores their SpanOps and the
  translator's continuation, so a crash either keeps the event or keeps its
  output, never neither. An event whose output is large, such as a long
  turn's model calls, is handed over in parts of bounded size, each with the
  translator state that resumes it; the event is removed with its last part,
  and a restarted daemon continues from the last part rather than translating
  the event again. Each route has a durable head; a SpanOp is removed
  once every route has delivered it. Deterministic ids mean a route resuming
  after a crash may resubmit rows that target the same backend rows, never
  duplicate spans, and a route never receives another route's rows. What
  remains after delivery is only the continuation and small per-span metadata
  a resumed session needs; storage of a session that owes nothing is deleted
  once it has been inactive for the retention period (`--retention`, or
  `BT_TRACE_RETENTION`, a duration such as `7d`, `12h` or `90m`; default 7
  days). GC runs hourly. A route that has
  delivered nothing for that long, such as one whose destination keeps
  rejecting its spans, is stopped and its undelivered SpanOps are discarded;
  a later event starts it again from the current output. GC returns the space
  of deleted rows to the file system. Activity is recorded by capture,
  translation and delivery, never by opening storage. NDJSON journals written
  by earlier daemons are read only to import them, at their original
  positions, and are then deleted; their delivery ledgers are deleted.
- **Transcript mirrors.** Claude transcript files are external mutable state,
  so a lifecycle event must stay replayable after the agent rewrites the path
  it came from. The daemon appends new transcript bytes to
  `<data_dir>/transcripts/<uuid>.jsonl` — one mirror per
  (session_id, transcript path) — and the captured event carries only
  `_bt_transcript_mirror: {path, mirror, through}`. `through` is the mirror's
  high-water offset at acceptance, which bounds replay to exactly the bytes
  the live run saw. Storing each byte once keeps captured input proportional to a
  session's transcript rather than to its transcript times its turn count.
  Entries written before mirroring instead carry the whole transcript inline
  as `_bt_transcript_snapshot`, which translators still accept. Mirrors are
  GC'd after the retention period once no retained session references them.
- **Codex thread names.** Codex records thread names, including automatic
  titles and explicit renames, only in its shared, append-only
  `$CODEX_HOME/session_index.jsonl`, where the latest line for a thread id
  wins. `bt trace hook` reads that line backwards from the end of the file
  (bounded to the last 4 MiB) and stamps
  `_bt_codex_thread_name: {thread_id, name, updated_at?}` on the payload, where
  `updated_at` is the index entry's timestamp, so renaming back to an earlier
  name is not deduplicated as a replay of that capture; transcript import
  does the same from the rollout's Codex home. The translator reads only that
  field, so replay never consults the mutable index. When the captured name
  differs from the last one written, the session root is renamed with a
  `Merge`. A name Codex writes after a hook is applied at the next hook.
- **Managed-run acceptance records.** Alongside session storage, each accepted
  event that carries a `managed_run_id` also appends `{session_id, route}` to
  `<data_dir>/managed-runs/<managed_run_id>.ndjson`. `managed_run.flush` reads
  this record when the daemon that accepted the events has since restarted or
  idle-exited, so flush accounting for a child process tree survives a daemon
  generation change. GC'd after the retention period.
- **Deterministic span ids.** Translators derive span ids as UUIDv5 over stable
  keys (`session_id`, `turn_id`, `call_id`, …) so a replayed re-emit merges
  server-side (`_is_merge`) instead of duplicating.
