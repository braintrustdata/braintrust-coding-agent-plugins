# @braintrust/pi-extension

[![npm version](https://img.shields.io/npm/v/%40braintrust%2Fpi-extension)](https://www.npmjs.com/package/@braintrust/pi-extension)

Trace [Pi](https://github.com/earendil-works/pi-coding-agent) sessions in
Braintrust. The extension sends events to the local `bt` daemon, which builds
and uploads traces. Pi keeps running if tracing fails.

## What gets traced

- **Session spans**: one root span per Pi session with at least one turn, named after the session. The root is called `Pi: <session id>`, using Pi's session UUID, until the session has a name; a `--name` flag, `/name`, or `pi.setSessionName()` renames it, and the latest name wins. Clearing the name restores `Pi: <session id>`
- **Turn spans**: one span per user prompt / agent run
- **LLM spans**: one span per model response inside a turn, with token usage, cache usage, reasoning tokens, estimated cost, time to first token, and the tool definitions available to that request. With a virtual model, the span names the physical model and thinking level that answered and records the selected virtual model as `selected_model`
- **Tool spans**: one span per tool execution, including dynamically loaded tools. Tool calls that another tool makes, such as a codemode script's `tools.<name>()` calls, are nested under the calling tool's span
- **Compaction spans**: one span per session compaction, including trigger/retry metadata when available
- **Branch summary spans**: one span per summarized `/tree` navigation branch

Images attached to prompts, included in model context, or returned by tools are
uploaded as Braintrust attachments. Turn inputs, LLM inputs, and tool outputs
reference the uploaded images.

Trace shape:

```text
Session (task)
├── Turn 1 (task)
│   ├── anthropic/claude-sonnet-4 (llm)
│   │   ├── read: package.json (tool)
│   │   └── bash: pnpm test (tool)
│   └── anthropic/claude-sonnet-4 (llm)
├── Compaction (task)
├── Branch Summary (task)
└── Turn 2 (task)
```

## Quickstart

Install Pi and the
[Braintrust CLI](https://docs.braintrust.dev/reference/cli/quickstart), then run:

```bash
bt login
bt trace install pi --project my-coding-agent
pi
```

This installs the extension and saves its configuration. Use `--profile` or
`--org` to choose a profile or organization. Restart Pi if it is already open.
The footer shows tracing status and a link to the trace when available.

To install the npm extension separately, use
`pi install npm:@braintrust/pi-extension`, then configure tracing with
`bt trace install pi`.

For one invocation without changing global tracing configuration:

```bash
bt trace run --project my-coding-agent pi -- -p "summarize this repository"
```

The `bt trace run` routing and metadata flags also accept their matching
`BRAINTRUST_*` environment variables; a plain `pi` session's extension does not.
Historical import and live attach are not supported for Pi. Upgrading an active
session from the pre-daemon extension is supported: when its local legacy state
file is still present, the daemon continues the existing Braintrust root and
turn sequence. If that state was removed or is invalid, tracing safely starts a
new daemon session instead.

## Compatibility

CI runs a traced Pi session with the packed extension against the latest patch
from each of the last five stable Pi release lines and the last three stable
Oh My Pi release lines. The compatibility job resolves these versions on each
run, including releases from Pi's former npm package name when needed.

Package detection prefers the running CLI to an extension-local peer dependency.
Pi-compatible hosts are recognized by a `piConfig` field or a known package name,
including Oh My Pi (`@oh-my-pi/pi-coding-agent`). The trace records the host
package name in `metadata.host_name` and its version in `metadata.pi_version`.

## Configuration

Settings load in this order, with later values taking precedence:

1. Defaults
2. `~/.pi/agent/braintrust.json`
3. `.braintrust.json` at the Git root, or in the working directory outside Git

An explicit tracing opt-out in the legacy `.pi/braintrust.json` (or the host's
configured project config directory) still disables tracing, even if
`.braintrust.json` enables it. The extension checks the working directory and
the Git root for legacy opt-outs and uses only the tracing flag from those
files. To migrate an opt-out, set `"trace_to_braintrust": false` in
`.braintrust.json`. `bt trace run` can override these settings for one
invocation.

Example:

```json
{
  "trace_to_braintrust": true,
  "route": {
    "auth": { "profile": "work", "org_name": "acme" },
    "destination": { "type": "project_logs", "project_name": "pi" },
    "additional_metadata": { "team": "platform" }
  }
}
```

### Settings

| Config key | Default | Purpose |
|---|---|---|
| `trace_to_braintrust` | `false` | Enable tracing |
| `route.auth.profile_id` | unset | Saved profile ID written by `bt` setup |
| `route.auth.profile` | default `bt` profile | Select a profile by name |
| `route.auth.org_name` | profile default | Select an organization |
| `route.destination` | project logs in `pi` | Select the trace destination |
| `route.additional_metadata` | unset | Add root-span metadata |
| `route.flush_mode` | `flush_on_turn_end` in the default route | Control delivery flushing |
| `show_ui` | `true` | Show the status indicator; override with `BRAINTRUST_SHOW_UI` |
| `show_trace_link` | `true` | Show the trace link; override with `BRAINTRUST_SHOW_TRACE_LINK` |

Older files can still use top-level `profile`, `org_name`, `project`, and
`additional_metadata`. For new files, use `bt trace install` or the nested
`route` format above. Include a destination when supplying a route.

Only the display settings read environment variables directly. Tracing settings
come from these files or `bt trace run`. Credentials are managed by `bt`.

Provider request metadata is limited to model, thinking, output-limit, and
tool-count settings. Full provider payloads and thinking signatures are omitted.

## Manage tracing

```bash
bt trace doctor pi
bt trace status
bt trace update pi
bt trace disable pi
```

## Local development

From the monorepo root, build the extension before loading it locally:

```bash
make build-pi
pi -e ./dist/pi/dist/index.mjs
```

This loads the extension for one run; it still needs an enabled Braintrust
configuration. Run `make validate-pi` for package checks. See the
[contribution guide](https://github.com/braintrustdata/braintrust-coding-agent-plugins/blob/main/src/plugins/pi/content/CONTRIBUTING.md)
for source development instructions.
