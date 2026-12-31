# bt-daemon

The Rust tracing daemon embedded in `bt`. Plugins send it native agent events;
it builds spans, journals events for recovery, and uploads traces to Braintrust.
See [the protocol](docs/protocol.md) for the wire contract.

## Layout

The daemon is one self-contained Cargo crate:

- `src/wire` — the wire protocol module: envelope types + JSON-RPC framing.
- `src/translate` and `src/sink` — agent state machines and Braintrust output.
- `src/lib.rs` — command arguments and async entry points, including
  `run_serve`, `run_hook`, `run_status`, `run_import`, and `run_traced`.
- `src/trace_command.rs`, `src/trace_runtime.rs`, and `src/setup.rs` — the
  complete mounted `bt trace` command schema, dispatch, daemon lifecycle, and
  agent-specific persistent setup behavior. Hosts supply only credential and
  destination-resolution services.
- `src/main.rs` — the standalone **`bt-daemon` binary**, compiled only with
  the `cli` feature for isolated testing/development. Env/flag static-token
  auth only; not an end-user artifact.

## Authentication

Hooks send only a non-secret `SessionRoute`: an optional profile and
organization selection plus the trace destination. The long-lived daemon asks
its host's `AuthProvider` for a credential lease, pins the returned canonical
profile to that session, and refreshes expiring leases as needed. Independent
sessions can therefore use different `bt` profiles without exposing tokens to
hook processes or JavaScript plugins.

1. **Embedded in `bt`** (production): the provider uses `bt`'s existing
   profile, OAuth, refresh, keychain, organization, and backend URL machinery.
2. **Standalone binary** (testing): the provider uses `BRAINTRUST_API_KEY` and
   related environment variables.

The daemon resolves credentials in its own process. A hook may start it under
a different credential store or environment than the user's shell, for example
when a packaged Windows desktop app virtualizes `%APPDATA%`. `bt trace doctor <agent>`
therefore reports the local view and asks the running daemon to resolve the
same route through `auth.diagnose`. It also shows the latest session errors the
daemon recorded, and warns when the two views disagree.

### Hook exit status

`bt trace hook` reports errors that occur before the daemon acknowledges the
event: unreadable or malformed tracing settings, invalid hook input, an
unresolved destination, an unreachable daemon, an unsupported source, or a
journal write failure. It exits nonzero and normally writes the error to stderr
(`bt --json` prints a structured error to stdout). An
explicitly disabled tracing configuration exits successfully without sending
an event. Command syntax errors are reported by the CLI's argument parser.

A successful hook exit means the daemon durably captured the event; it does not
confirm that a trace reached Braintrust. Authentication, translation, and upload
run later. Check `bt trace status --session-id <ID>` for daemon session errors,
or `bt trace doctor <agent>` for configuration, authentication, and recent
session diagnostics. Hook exit codes can be observed by the caller while the
coding agent decides whether to continue its turn.

Run `bt trace doctor` without an agent to inspect every agent with saved user
tracing settings, including disabled or invalid settings. Shared project settings
are included in each report but do not identify an agent on their own. If
`BRAINTRUST_DAEMON_CONFIG` overrides the settings path, specify the agent.

## Project-scoped tracing

Each developer installs the agent integration once. To trace only repositories
that opt in, install it with tracing disabled by default:

```bash
bt trace install claude --disable --project my-default-project
```

A repository owner can configure tracing from anywhere inside the Git repository:

```bash
bt trace install claude --scope project --project my-repository-project
bt trace disable claude --scope project
bt trace enable claude --scope project
bt trace uninstall claude --scope project
```

Project install writes `.braintrust.json` at the Git repository root. The same
file applies to every coding-agent integration. It contains the tracing switch
and explicitly supplied settings; commit it to share the opt-in. Each developer
still needs a user-level installation and usable credentials. Credentials are
never stored in project files. Project-scoped uninstall deletes the entire shared
`.braintrust.json`; user-level installations and settings remain in place.

Project settings overlay user settings recursively: missing fields inherit,
objects merge by field, arrays append, and explicit scalar values replace
inherited values. Tags are deduplicated. Project span plugins are run after
user-level plugins, and their paths are relative to `.braintrust.json`:

```bash
bt trace install claude --scope project --plugin ./scripts/redact.mjs
```

Use `--no-inherit-user-plugins` to omit the user-level plugins; use
`--inherit-user-plugins` to restore the default. The project setting is
`inherit_user_plugins`; the earlier `inherit_plugins` spelling remains supported.
If both are present, `inherit_user_plugins` takes precedence. Setup writes both
names so older installations honor the same choice. The earlier
`--no-inherit-plugins` and `--inherit-plugins` flags are also aliases.
A project configuration can execute
the JavaScript plugins it names when tracing runs, so review them before using
tracing in a repository.

Managed `bt trace run` takes precedence over user and project settings. For example,
`bt trace run codex --inherit` starts from user and project settings before
applying invocation options; `--no-inherit-plugins` replaces the inherited
plugin chain for that invocation. `bt trace doctor <agent>` shows the current
repository's effective configuration. For multi-root Cursor and Antigravity
workspaces, the first root with a project file supplies the settings. `setup`
remains an alias for `install`.

## Per-agent plugin settings

Each coding agent reads an independent non-credential `braintrust.json` file:

- Codex: `~/.codex/braintrust.json`
- Muse Code: `$XDG_CONFIG_HOME/muse/braintrust.json`, falling back to
  `~/.config/muse/braintrust.json`
- Claude Code: `~/.claude/braintrust.json`
- OpenCode: `$XDG_CONFIG_HOME/opencode/braintrust.json`, falling back to
  `~/.config/opencode/braintrust.json`
- Pi: `~/.pi/agent/braintrust.json`
- Grok Build desktop (`cursor`): `~/.cursor/braintrust.json`
- Grok Build TUI (`grok`): `~/.grok/braintrust.json`
- Antigravity: `~/.gemini/config/braintrust.json`

`BRAINTRUST_DAEMON_CONFIG` can override the path for isolated tests and managed
hosts.

Tracing env vars use the `BRAINTRUST_` prefix. The old `BT_` names (for example
`BT_DAEMON_CONFIG`) are deprecated but still work; the `BRAINTRUST_` name wins
when both are set.

See [`config.json.example`](config.json.example). `trace_to_braintrust` controls
enablement and `route` stores the selected profile, organization, typed
destination, flush mode, and metadata. Setup saves a stable `route.auth.profile_id`; older files can use
`route.auth.profile`. If neither is set, `bt` resolves the default profile. Credentials and backend URLs are never stored here;
production resolves and refreshes them through `bt`. `bt trace run` supplies a
process-local settings overlay and never changes any of these files.

### Global span plugins

Administrators can configure global span plugins for all users, agents, projects,
and invocations in `/etc/braintrust/trace.json` (macOS and Linux) or
`%ProgramData%\Braintrust\trace.json` (Windows):

```json
{
  "span_plugins": ["/opt/company/braintrust/redact.mjs"]
}
```

Paths may be absolute or relative to this file. Global plugins run first,
followed by route plugins; project and invocation options cannot remove them.
Protect the configuration and plugin files with system permissions. Configuration
changes are loaded automatically; deliveries already in progress may finish
under the previous configuration. `bt trace doctor <agent>` shows the configured
global plugins. An invalid or unreadable configuration or a plugin failure holds
delivery until it is fixed.
An absent file leaves existing behavior unchanged. This protects delivery through
Braintrust tracing, not against a user who can bypass or replace the software.
Raw events and translated operations are stored locally before plugins run.

### JavaScript span plugins

`--plugin PATH` registers a synchronous ES module that transforms each
sink-neutral span row after translation and immediately before delivery. Repeat
the flag to compose plugins from left to right. `enable` persists its ordered list
for ordinary agent sessions. Managed runs and imports are isolated from that
list and use the `--plugin` flags passed to their command as route plugins.
Global plugins still run first. Each path is
canonicalized to an absolute path before it is validated or stored.

Each module must default-export a synchronous function. It receives a span and
`{ operation, source, session_id, env }`, and must return a JSON-compatible span
object. Span, root, and parent identities cannot be changed:

```js
// redact.mjs
function redact(value) {
  if (typeof value === "string") {
    return value.replace(/sk-[A-Za-z0-9_-]+/g, "[REDACTED]");
  }
  if (Array.isArray(value)) return value.map(redact);
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).map(([key, child]) => [key, redact(child)]),
    );
  }
  return value;
}

export default function redactSpan(span) {
  const next = { ...span };
  for (const field of ["input", "output", "error"]) {
    if (field in next) next[field] = redact(next[field]);
  }
  return next;
}
```

The context can drive a second transform without changing the first one:

```js
// tag-ci.mjs
export default function tagCi(span, context) {
  if (!context.env.CI) return span;

  return {
    ...span,
    tags: [...new Set([...(span.tags ?? []), "ci"])],
    metadata: {
      ...(span.metadata ?? {}),
      deployment: context.env.DEPLOYMENT_ENV ?? "unknown",
      trace_source: context.source,
    },
  };
}
```

Register both transforms persistently for ordinary Codex sessions. The
redactor runs first and its returned span becomes the tagger's input:

```bash
bt trace install codex --plugin ./redact.mjs --plugin ./tag-ci.mjs
```

`run` and `import` plugins apply only to that command. They replace, rather than
merge with, plugins saved by `enable`:

```bash
# local.mjs replaces the user-level redact.mjs and tag-ci.mjs for this run.
bt trace run --plugin ./local.mjs codex -- "summarize this change"

# sanitize-history.mjs runs after any global plugins for this import.
bt trace import codex SESSION_ID --plugin ./sanitize-history.mjs
```

The daemon journals raw input events and canonical SpanOps produced by translation.
Route settings and plugins are applied after SpanOp persistence, so routing retries
reuse the saved operations without rerunning translation. Ordinary sessions use
their configured plugins; managed sessions retain their run's isolated plugin chain.

`context.operation` is `"insert"` or `"merge"`; `context.source` and
`context.session_id` identify the translated event stream; and `context.env`
contains the daemon process environment. Environment variable names are
uppercased on Windows so common lookups such as `context.env.PATH` remain
portable.

The environment map is captured from the daemon process when each worker-local
span processor is constructed. Plugins execute in bounded, thread-local
QuickJS runtimes with no filesystem or network host APIs. Modules must be
self-contained and transforms must be stateless: each plugin has its own JavaScript
context, and module globals belong to a worker thread, not a session. Every configured plugin is mandatory. A plugin
failure holds the affected route at its earliest unresolved SpanOp; other routes
continue independently. Calls have a one-second total budget, including input
conversion, synchronous execution, and output conversion. Timeout diagnostics
identify the phase and include timings alongside the original exception.
Timeouts receive at most two automatic retries with backoff from the same
durable SpanOp position; unredacted operations are never delivered. Exhausted
timeouts can recover after a runtime upgrade or a relevant plugin change.
For other plugin errors, the daemon persists the failure and waits for the failed
file or another plugin in its configured chain to change, or for the chain itself
to change. It then retries from the SpanOp journal without requiring a restart or
another agent event. Restarting alone does not retry an unchanged failing chain.

A plugin can permanently stop reporting the current session route by throwing
`new StopTracingError()`. This built-in error is a control signal and is not
recorded as a plugin failure. The triggering batch and all future operations
for that route are discarded, including after a daemon restart or plugin edit.
Other routes consuming the session continue normally. Previously submitted data
is not retracted, and raw source events may still be journaled locally.

```js
export default function guard(span) {
  if (span.metadata?.sensitive) throw new StopTracingError();
  return span;
}
```

Plugin failures are deduplicated in the daemon's private local state, including
the raw QuickJS exception and stack. Inspect them with:

```bash
bt trace doctor codex
```

The doctor output separates historical plugin errors (path, exception, recorded
occurrence count, and timestamps) from active delivery holds (session, stage,
queued span operations, retry attempts, and recovery condition). Recorded
occurrences do not count affected spans; queued span operations can include
multiple updates to the same span. Managed-run diagnostics are copied out of their temporary daemon
directory before it is removed.
Plugins are trusted local code: although they have no host APIs, they can copy
environment values into spans that are delivered to Braintrust. Read only the
specific variables needed by the transform; never attach `context.env` itself.

### Additional root metadata

`additional_metadata` is a JSON object merged into each traced session's root
span. Standard agent metadata (such as the session id, source, and workspace)
takes precedence over keys supplied by users. Set it persistently during setup
or provide it for one invocation with `bt trace run`. Both accept
`--additional-metadata` or `BRAINTRUST_ADDITIONAL_METADATA`:

```bash
bt trace install claude --additional-metadata '{"team":"platform"}'
BRAINTRUST_ADDITIONAL_METADATA='{"ci":true,"run_id":"'"$JOB_ID"'"}' \
  bt trace run codex -- "summarize this change"
```

`bt trace install`, `bt trace run`, and `bt trace import` are explicit,
user-invoked commands, so all three accept routing (profile, organization,
project, destination) and `additional_metadata` from either a flag or the
matching `BRAINTRUST_*` environment variable, with the flag winning if both
are set. `bt trace hook` is different: it fires automatically on every event,
so it never reads the environment directly — its route comes only from the
agent's persisted `braintrust.json`, or, for a child launched by `bt trace
run`, from that invocation's settings. An explicit `--additional-metadata`
flag or environment variable on `bt trace run` overrides the persisted route
for that invocation only, without mutating the file.

### Root-span tags

Use repeatable `--tag` options to add filterable Braintrust tags to every root
span produced by a route. The option is available on persistent setup, one-off
runs, and transcript imports.

```bash
bt trace install claude --tag ci --tag release-validation
bt trace run codex --tag ci -- "summarize this change"
bt trace import claude session-id --tag historical-import
```

For automation, set `BRAINTRUST_TAGS` to a comma-separated list before running
one of those commands:

```bash
BRAINTRUST_TAGS=ci,release-validation bt trace run codex -- "summarize this change"
```

Use `bt trace disable <agent>` to pause tracing while keeping the plugin and settings.
Use `bt trace enable <agent>` to resume. If there is no saved configuration, or you provide
explicit configuration options, `enable` runs installation and reports the result. Environment
defaults do not change an existing configuration during a plain `enable`.
Use `bt trace uninstall <agent>` to remove
the plugin and its Braintrust settings. Use `bt trace install <agent>` to install or
change the configuration.

## Import consolidated ATIF v2 traces

```sh
bt trace import atif trajectory.atif.jsonl --project my-project
bt trace import atif trajectory.atif.jsonl --dry-run --json
```

A consolidated ATIF v2 JSONL file imports as trajectory, step, and action
spans in project logs. Recorded timings, branch lineage, and inclusive token
counts are preserved. The same source identities produce the same span IDs
when retried. Dry-run validates the file and reports counts and root span IDs
offline. Before uploading, the importer runs the global span plugins across
the whole file. A configuration or plugin failure stops the upload. Input
limits are 16 MiB per line, 64 MiB per file, and 50,000 spans.

## Build and test

```bash
cd bt-daemon
cargo test --locked                             # Library and pipeline tests
cargo test --all-features --locked              # Include the standalone CLI
cargo build --features cli --locked --bin bt-daemon
```

CI runs the all-feature build and test suite on Linux, macOS, and Windows, and
Clippy on Linux and Windows. The pipeline integration tests use Unix-domain sockets on Unix and
real Windows named pipes on Windows. Real-agent tests are separate from the
default suite; see the [test harness guide](tests/support/README.md).

## Local debugging

From the monorepo root, in a Unix shell:

```bash
export BRAINTRUST_DAEMON_SOCKET=/tmp/btd.sock BRAINTRUST_DAEMON_DATA_DIR=/tmp/btd BRAINTRUST_DAEMON_CONFIG=/tmp/btd-config.json
printf '%s\n' '{"trace_to_braintrust":true,"route":{"destination":{"type":"project_logs","project_name":"debug"}}}' > "$BRAINTRUST_DAEMON_CONFIG"
cargo build --manifest-path bt-daemon/Cargo.toml --features cli --locked --bin bt-daemon
echo '{"session_id":"s1","hook_event_name":"SessionStart"}' | ./bt-daemon/target/debug/bt-daemon hook --source debug
echo '{"session_id":"s1","hook_event_name":"Stop"}'         | ./bt-daemon/target/debug/bt-daemon hook --source debug
./bt-daemon/target/debug/bt-daemon status
# Inspect journal/ and spans/ under $BRAINTRUST_DAEMON_DATA_DIR
```

The first `hook` spawns the daemon detached; it idles out after 5 minutes.
The daemon logs newline-delimited JSON to `daemon.log` in the data directory
at `debug`, and plain text to standard error at `warn` (`debug` with
`--verbose`). A spawned daemon's standard error is `serve.log`, so that file
holds only warnings and anything printed before logging starts.
`BT_TRACE_LOG_LEVEL` and `BT_TRACE_STDERR_LEVEL` override either filter in
`RUST_LOG` syntax. Each file is renamed to `<name>.1`, replacing the previous
generation, once it would pass 10 MiB (`BT_TRACE_LOG_MAX_MB`), so the two
together hold the latest log in order.

`import <codex|claude|antigravity|muse> <session-id>` has a different purpose from restart
recovery. It locates the native transcript in the selected agent's standard
session store, synthesizes the lifecycle triggers that can be recovered from
that transcript, and sends them through the normal translator and sink to
create a trace for the past session. Hook-only facts absent from a native
transcript are not invented.

`import github-agentic-workflows PATH [PATH ...]` reads completed
`agent-session.jsonl` files from GitHub Agentic Workflows' `agent` artifact.
It imports the main conversation, observed tool calls, and available session
totals. Explicit `context.inference` records produce model-call spans with
their reported usage. Coverage depends on what the engine and GitHub Agentic
Workflows recorded. The command accepts `gh-aw` as an alias.

Muse Code 1.3+ supports live tracing, managed runs, session import, and attach
on macOS and Linux. Use `import muse --all` to import completed sessions.

Muse image attachments appear in the Turn input when the local session log and
its `input-assets/v1/sha256` files are retained (verified with Muse 1.4.14).
Capture reads the last 8 MiB of the session log and includes up to 8 MiB of image
bytes per turn, verifying each asset's size and SHA-256 digest. Images use the
same data URL format as the other agent translators, allowing Braintrust's
backend attachment conversion to produce previews. Missing, corrupt, oversized,
or unavailable assets leave the text prompt intact. Export JSON alone does not
include asset bytes; import and attach need the original local Muse session
store. Muse's LLM hook summaries still contain image placeholders.

Add `--attach` to keep following an active Codex, Claude, Antigravity, or Muse
session until Ctrl-C. Detaching from Muse leaves the session running; attach
again or import it later to collect its completion.

`run <codex|muse|claude|opencode|pi> [ARGS...]` launches the selected agent with
inherited stdio and injects Braintrust hooks or an adapter for that invocation, so it
does not depend on the tracing plugin being installed or enabled. Managed runs
suppress inherited Braintrust plugin hooks to avoid logging the same session
twice; the injected hooks still use the normal daemon translator and sink.
Codex applies its normal hook-review flow, so the first run requires trusting
the injected Braintrust hook through `/hooks`; later runs reuse that trust while
the hook definition remains unchanged.

Managed-run settings are scoped to the launched agent process tree. They enable
tracing for that invocation and override the persistent setup route without
rewriting it, so ordinary agent sessions and concurrent managed runs may use
different profiles, organizations, projects, experiments, or parent spans.

## Recovery and storage

The daemon saves captured events locally before acknowledging them, then uploads
traces in the background. Pending work resumes after a daemon restart without
requiring another event from the agent. Retries update the same spans rather than
creating duplicate traces.

Authentication, configuration, or plugin failures can delay uploads. The daemon
retries when credentials or settings change, or after a retry delay for temporary
failures. Run `bt trace doctor <agent>` to see what needs attention. Delivery to each
destination recovers independently. To send older, completed session history to a
new destination, use transcript import.

If an attachment key is already reserved, the daemon reuses the object only
when the service reports a completed upload with the expected byte count. It
rechecks pending uploads with backoff. If an upload stays unfinished, fails,
or has the wrong size, the daemon tries the saved bytes under one replacement
key per session and attachment. If both reservations remain unusable, the
batch stays queued under the usual retention policy. Run `bt trace status`
to see the reason and next retry. Contact Braintrust support to repair stuck
reservations before the retention period expires.

Uploads are batched for up to 30 seconds, with earlier uploads when the batch
reaches its size limit. Turn endings, explicit flushes, and daemon shutdown drain
available traces without waiting for that interval.

Local event logs and transcript copies contain conversation content. Credentials
are excluded from saved routing settings. Storage holds events until they are
translated and spans until every destination accepts them; space they used is
returned to the file system. Spans a destination has accepted none of for the
retention period, such as spans it keeps rejecting, are discarded, as is the
storage of a completed session left unchanged that long. Retention defaults to
seven days; set `BT_TRACE_RETENTION` (or `serve --retention`) to a duration
such as `12h`, `2d` or `1h 30m` to bound disk use more tightly. Cleanup runs
hourly, so expired data is removed by the next pass after it expires.

## Platform and integration coverage

The daemon supports Linux, macOS, and Windows, using Unix sockets or Windows
named pipes. Translators exist for Antigravity, Claude Code, Codex, Cursor, Grok,
OpenCode, and Pi. CI runs packaged Claude Code, Codex, OpenCode, and Pi against
mock inference and mock Braintrust ingest on all three platforms.

The Rust SDK is pinned to an exact Git revision in [Cargo.toml](Cargo.toml).
Use `--locked` for reproducible builds.
