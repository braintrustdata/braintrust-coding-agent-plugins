# Braintrust coding-agent plugins

Trace coding-agent sessions in [Braintrust](https://www.braintrust.dev).
This monorepo contains the plugins and the shared Rust tracing daemon embedded
in the Braintrust CLI (`bt`). Plugins forward native events locally; the daemon
builds traces, journals events for recovery, and delivers spans to Braintrust.

This repository also packages the [Braintrust
plugin](src/plugins/codex/content/plugins/braintrust/README.md) for submission to
the official ChatGPT and Codex plugin directory. It connects to Braintrust's
hosted MCP server through OAuth and requires no `bt` installation. Installing it
does not enable session tracing. The [Antigravity MCP plugin](src/plugins/antigravity/content/plugins/braintrust/README.md)
connects to the same hosted server and is packaged for Google Marketplace submission.
Both Antigravity plugins ship from the existing Antigravity distribution repository.

## Devin plugins

The [Braintrust MCP plugin](src/plugins/devin/content/plugins/braintrust/README.md)
connects Devin to the hosted US MCP server through OAuth and requires no `bt`
installation. The separate
[`braintrust-trace-devin` scaffold](src/plugins/devin/content/plugins/braintrust-trace-devin/README.md)
reserves the tracing package with an empty `hooks.json`; it does not capture
events yet. Build and validate both packages with `make validate-devin`.

Devin's marketplace references `src/plugins/devin/content/plugins/braintrust`
at an exact source commit. It does not require a separate distribution repo.

## Get started

Install your coding agent and the
[Braintrust CLI](https://docs.braintrust.dev/reference/cli/quickstart),
then authenticate and enable tracing. For example:

```bash
bt login
bt trace install claude --project my-coding-agent
```

Replace `claude` with your agent's CLI name below. Restart the agent after
installation and follow any plugin or hook trust prompts. To opt a Git repository
in or out independently, run `bt trace enable claude --scope project` or
`bt trace disable claude --scope project` inside it. The repository's `.braintrust.json` applies to every agent; its settings
override user settings, and `bt trace run` overrides both.

## Supported agents

All support `bt trace install`, `enable`, `update`, `disable`, and `doctor`.

| Agent and setup guide | CLI name | One-off traced run | Import / live attach | Distribution |
|---|---|---|---|---|
| [Google Antigravity](src/plugins/antigravity/content/README.md) | `antigravity` | — | Yes | [GitHub](https://github.com/braintrustdata/braintrust-antigravity-plugin) |
| [Claude Code](src/plugins/claude/content/README.md) | `claude` | Yes | Yes | [GitHub](https://github.com/braintrustdata/braintrust-claude-plugin) |
| [Codex](src/plugins/codex/content/README.md) | `codex` | Yes | Yes | [GitHub](https://github.com/braintrustdata/braintrust-codex-plugin) |
| [Grok Build desktop / Cursor](src/plugins/cursor/content/README.md) | `grok-build-desktop` (`cursor`) | Legacy Cursor CLI only | Yes, Cursor-format transcripts | [GitHub](https://github.com/braintrustdata/braintrust-cursor-extension) |
| [Grok Build TUI / legacy Grok](src/plugins/grok/content/README.md) | `grok-build` (`grok`) | — | — | [GitHub](https://github.com/braintrustdata/braintrust-grok-plugin) |
| [OpenCode](src/plugins/opencode/content/README.md) | `opencode` | Yes | — | [npm](https://www.npmjs.com/package/@braintrust/trace-opencode) |
| [Pi](src/plugins/pi/content/README.md) | `pi` | Yes | — | [npm](https://www.npmjs.com/package/@braintrust/pi-extension) |

Use `run` to trace one invocation, `import` to trace a saved session, or
`import --attach` to follow an active transcript:

```bash
bt trace run --project my-coding-agent claude -- -p "summarize this repository"
bt trace import claude SESSION_ID
bt trace import claude SESSION_ID --attach
bt trace run --project my-coding-agent cursor
bt trace import grok-build-desktop SESSION_ID --attach
```

See the agent guides for limitations.

### Import GitHub Agentic Workflows sessions

Use a `bt` build with GitHub Agentic Workflows import support. Authenticate
once, then download the completed run's `agent` artifact and import its redacted
`agent-session.jsonl`.

```bash
gh auth login
bt login

gh run download RUN_ID --name agent --dir agent-artifact
bt trace import github-agentic-workflows agent-artifact/agent-session.jsonl \
  --project my-coding-agent
```

In CI, supply `GH_TOKEN` with Actions read access and set
`BRAINTRUST_API_KEY` from a secret. Run the download and import commands
after the GitHub Agentic Workflows run completes.
[GitHub artifact permissions](https://docs.github.com/en/rest/actions/artifacts#download-an-artifact) ·
[Braintrust CLI authentication](https://docs.braintrust.dev/reference/cli/quickstart#authenticate-and-set-context)

Use the artifact name shown on the run if a reusable workflow adds a prefix.
The import command also accepts `gh-aw` as a source alias.
The same command works across engines that produce the canonical agent
artifact, including Copilot, Claude, Codex, and Pi. The downloaded JSONL
is the only transcript required. See the
[Unified Agent Session specification](https://github.github.com/gh-aw/specs/unified-agent-session-specification/).

## Manage tracing

```bash
bt trace doctor claude
bt trace status
bt trace update claude
bt trace disable claude
```

`doctor` shows which configuration is in use and whether the running tracing
daemon can authenticate it. `status` reports trace delivery.
`disable` pauses tracing and keeps your settings. Use `enable` to resume; it also sets up tracing when needed or when you pass new settings. Use `uninstall` to remove the plugin and its settings.

For command hooks, `bt trace hook` exits nonzero when it cannot capture an
event. Exit `0` means the daemon accepted the event into its journal; delivery
can still fail later. Use `bt trace status --session-id <ID>` or `doctor` to
inspect those later failures. See [hook exit status](bt-daemon/README.md#hook-exit-status)
for the full contract.

## Development

```text
src/plugins/<agent>/content/   Plugin source copied into distribution builds
src/runtime/js-daemon-client/  Shared JavaScript event-forwarding client
src/skills/                   Shared skills included in plugin builds
bt-daemon/                    Rust daemon, translators, and integration tests
scripts/                      Shared build and publishing tools
.github/workflows/            CI and release automation
```

Use Bash and Python 3 for plugin scripts, Node.js 24 and pnpm 11.21.0 for the
JavaScript packages, and stable Rust for the daemon. Run from the monorepo root:

```bash
make build                 # Build all plugins into dist/<agent>
make build-codex            # Build one plugin
make codex-submission      # Validate and build the MCP-only OpenAI ZIP
make antigravity-submission # Validate and build the Antigravity MCP-only ZIP
make test-antigravity-packaging # Test MCP isolation and reviewed versioning
make test-antigravity-mcp-loading # Check MCP loading with a local Antigravity CLI
make test-codex-packaging  # Test Codex packaging and release contracts
make test-codex-mcp-loading # Check installed MCP loading with a local Codex CLI
make test                  # Build and validate plugin packages and forwarders
cargo test --manifest-path bt-daemon/Cargo.toml --all-features --locked
```

Real-agent tests require installed agents and are run separately; see the
[test harness guide](bt-daemon/tests/support/README.md). See the
[daemon README](bt-daemon/README.md) for architecture and local debugging.

## Releases and contributions

Edit plugin sources here. The per-agent GitHub distribution repositories and
npm packages are generated artifacts. See [AGENTS.md](AGENTS.md) for the release
PR and approval workflow, sandbox publishing, and npm release workflows.
