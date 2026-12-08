# Braintrust coding-agent plugins — monorepo

This repo is the single source of truth for Braintrust's coding-agent plugins.
Plugins are developed here and built for their agent's distribution format.
Most deploy to a per-agent distribution repository that its marketplace installs
from. Devin's marketplace references plugin subdirectories in this monorepo at
an exact commit; it does not need a generated distribution repository.

## Layout

```text
src/plugins/<agent>/         one directory per agent
  content/                   the deployable plugin tree, verbatim
  build.sh <dir>             assemble the deployable tree into <dir>
  validate.sh <dir>          validate manifests and required files
  publish.sh                 optional deployment to a distribution repo
scripts/publish.sh           dispatch PUBLISH_TARGETS to each plugin
bt-daemon/                   shared Rust tracing crate embedded by bt
Makefile                     build, test, and publish entry points
.github/workflows/           CI and release automation
```

Everything an agent installs lives under `src/plugins/<agent>/content/`.
Plugin hooks are thin fail-open shell launchers that invoke
`bt trace hook`; they do not contain or compile a second tracing runtime.

## Adding a coding-agent integration

For a complete integration, `$add-coding-agent-integration` maps the tracing
audit, translator, capture, setup, managed run, import/attach, testing, and
shipping work to the repo-local skill for each part. For focused work, use the
component skill directly. Every integration uses one source identity and daemon
translator; hooks and plugins remain thin, fail-open, credential-free forwarders.

Follow the [Braintrust instrumentation specification](https://github.com/braintrustdata/braintrust-spec/blob/main/skills/instrumentation-spec/SKILL.md)
for trace hierarchy, message/tool-call formats, metadata allowlists, and token
metrics. When native hooks cannot expose required per-call data, document the
limitation and preserve known parent totals rather than inventing attribution.

## Local development

Use concrete Rust types for every known schema, so the compiler checks each
field access and each schema is defined once. Decode JSON at the input
boundary, then pass typed structs and enums through the implementation; serialize
them at the output boundary. Share schema types across hooks, setup, managed
runs, transcript import, replay, and other consumers of the same data instead of
defining parallel shapes. Known IDs, flags, counters, messages, tool-call
envelopes, and configuration fields must not be stored or traversed as
`serde_json::Value`, including through string-keyed `.get()` or indexing.
Reserve `Value` for encoding boundaries and genuinely open-ended data such as
metadata, arbitrary tool arguments/results, JSON schemas, and unknown extension
fields that must round-trip. Document why each remaining dynamic field needs
that flexibility; do not use an opaque JSON fallback for a known schema merely
to avoid modeling it. Preserve native format variants and unknown extensions
explicitly when introducing shared types.

For responses and configuration owned by an external agent, model only the
fields we read, as optional typed fields, and let Serde skip the rest. Never
decode an agent-owned open-ended collection into a closed type such as
`BTreeMap<String, bool>`: a single new key or value type in an agent release,
such as a `null`, then fails the whole response.

Put shared schema interpretation, validated lookup, lossless edits, and common
projections on the type that owns those rules. Keep filesystem, credential,
process, and event-ordering policy in the services that coordinate them. Organize
shared schemas around one primary owner per file, with small private companion
types alongside that owner. Keep single-use transport shapes data-only when
methods would merely duplicate field access.

Install the pinned tools with [mise](https://mise.jdx.dev). `mise install`
reads `.tool-versions` and `mise.toml`, then runs `make install-deps`:

```bash
mise install
make build
make build-codex
make test
cargo test --manifest-path bt-daemon/Cargo.toml --all-features
```

Background subprocesses must use `bt-daemon/src/subprocess.rs` (Rust) or
`src/runtime/js-daemon-client/src/background-process.ts` (JavaScript), not raw
process APIs. These helpers prevent Windows console flashes. Foreground commands
and daemon detachment have explicit exceptions; do not reuse them for background
work. Clippy and Oxlint enforce use of these helpers in CI.

User-facing environment variables must use the `BRAINTRUST_` prefix (for
example `BRAINTRUST_DAEMON_SOCKET`), matching `bt` and the Braintrust SDKs.
Variables that tune the trace daemon itself use the `BT_TRACE_` prefix (for
example `BT_TRACE_LOG_MAX_MB`) and are listed in `DAEMON_TUNING_ENV_VARS`. Do
not add other `BT_*` names. Read every variable through `bt-daemon/src/env.rs`;
`DEPRECATED_BT_ENV_VARS` there only keeps old names working.
`BT_TRACE_MANAGED_RUN_ID` and `BT_TRACE_INVOCATION_SETTINGS` remain the
internal protocol between `bt trace run` and its child processes.

## Versioning and distribution

Versioning is per distribution. Claude, Codex, Cursor, and Grok plugins carry
their version in their plugin manifests. `scripts/set-plugin-version.py`
updates those manifests for a release. Antigravity's MCP version lives in
`src/plugins/antigravity/content/plugins/braintrust/plugin.json`; the existing
root tracing manifest remains unversioned. Both ship in the same Antigravity
distribution, versioned by repository tags and GitHub Releases.
Claude's marketplace manifest carries a separate catalog version; bump it
independently for breaking marketplace changes. The Codex marketplace manifest
is unversioned.

| Agent | Distribution repository |
|---|---|
| antigravity | `braintrustdata/braintrust-antigravity-plugin` |
| claude | `braintrustdata/braintrust-claude-plugin` |
| codex | `braintrustdata/braintrust-codex-plugin` |
| cursor | `braintrustdata/braintrust-cursor-extension` |
| grok | `braintrustdata/braintrust-grok-plugin` |

Devin packages live under `src/plugins/devin/content/plugins/`: `braintrust`
provides hosted MCP access, and `braintrust-trace-devin` is an inactive tracing
scaffold with an empty `hooks.json`. Devin tracing and daemon support are not
implemented yet. Submit the MCP package's subdirectory to the Devin marketplace;
keep the tracing scaffold out of the marketplace until capture is implemented
and verified. Neither package needs version stamping or a publishing workflow;
the marketplace pins an exact source commit.

A distribution repository is a generated artifact. Each deploy clones it,
replaces the tracked tree with a fresh build, and pushes the result.
`braintrustdata/test-coding-agent-dist` is the shared release sandbox.

To deploy manually, provide a comma-separated `plugin:repo` map:

```bash
PUBLISH_TARGETS="codex:braintrustdata/test-coding-agent-dist" make publish
DRY_RUN=1 PUBLISH_TARGETS="codex:braintrustdata/test-coding-agent-dist" make publish
```

Cross-repository pushes use `GH_TOKEN` or ambient Git credentials.

## Releasing

Run **Release Plugin** (`release.yml`) on `main` with a plugin and
version. It opens or updates `release/<plugin>/v<version>` using Braintrust Bot,
with the manifest changes and a monorepo-only
`.github/release-versions/<plugin>` approval record. The record and plugin manifests
provide the reviewable version diff, including Antigravity's nested MCP manifest.
Preparation never tags or deploys.

A human approves and merges the PR under the existing branch protection rules.
That merge starts a new run of **Release Plugin** (`release.yml`), which calls
`_release.yml` with the PR's exact merge SHA, verifies the reviewed versions,
creates `v<version>-<plugin>` and its GitHub Release, deploys the distribution,
and creates its `v<version>` tag/release. Preparation and publication are
separate event-driven runs under one workflow entry, named `Prepare …` and
`Publish …`; no runner waits for review. Closing a PR without merging skips
publication. It never pushes source changes to `main`. CI runs on release PRs;
the current rules require one approval but do not require passing CI.

Cursor production releases then package and publish `braintrustdata.braintrust`
to Open VSX with GitHub Actions OIDC in the `openvsx-cursor` environment. Register
the monorepo's `release.yml` as the trusted publisher; see
[`src/plugins/cursor/content/CONTRIBUTING.md`](src/plugins/cursor/content/CONTRIBUTING.md#one-time-open-vsx-trusted-publishing-setup)
for the exact configuration. Sandbox releases and manual distribution pushes
do not publish to Open VSX. No Open VSX access-token secret is required.

If publishing is interrupted, rerun the **publication run** in Release Plugin
rather than manually preparing the merged version again. An existing source tag must match the
approved merge SHA; an existing distribution tag still rejects publication.
Antigravity releases attach an MCP-only ZIP for manual Google Marketplace
submission; install its MCP plugin using the distribution's
`tree/main/plugins/braintrust` URL. The root remains the tracing plugin.
If only the Cursor Open VSX job failed after distribution publication succeeded,
use **Re-run failed jobs** to preserve the completed distribution release.

The manual `test-release.yml` workflow calls `_release.yml` at the selected
commit, stamps versions only on the runner, and **overwrites the shared test
distribution repository** without committing source changes or creating tags
or releases. It does not require a PR.

Pi and OpenCode release through their npm workflows, dispatched against a
merged version-bump SHA. Their configure job records the first remote branch
that contains that SHA, and validation fails unless it is `main`, so any other
branch containing the SHA can block the release. Prepare a separate
version-bump PR for each release on a branch outside `release/`, which is
reserved for the distribution release workflow. After merging, delete the
branch, dispatch the npm workflow against the merge SHA, and wait for configure
to finish before creating another branch. If validation fails, configure's
`branch` output shows which branch it found.

Codex and Cursor deployments can run their installed-plugin smoke workflows,
which trace a real CLI session through the daemon when `OPENAI_API_KEY` or
`CURSOR_API_KEY` is available. Cursor's generated distribution is separate from
the existing Braintrust MCP extension; users may install either or both.

The root `.tool-versions` pins Node, pnpm, Rust, and vite-plus for local
development; CI reads its Node, pnpm, and Rust pins without mise through
`actions/setup-node`, `.github/actions/setup-node-pnpm`, and
`.github/actions/setup-rust`. Bump versions there rather than in individual
workflows. `mise.toml` holds local-only mise hooks.

CI builds and validates the plugin packages on Linux. It runs the JavaScript
daemon client and the Pi and OpenCode unit tests, and builds, tests, and lints
the Rust daemon, on Linux, macOS, and Windows. Pushes to `main` and manual runs
refresh the Rust build cache that pull requests restore. Every push to `main`
runs independently; superseded pull request runs are cancelled.

## Secrets

- `BRAINTRUST_BOT_APP_ID` / `BRAINTRUST_BOT_PRIVATE_KEY` are the
  `braintrustdata/braintrust-bot` GitHub App credentials. Preparation mints a
  monorepo-scoped token with `contents:write` and `pull_requests:write` so
  bot-created PRs trigger CI. The app must be installed on this monorepo with
  both permissions. Deployment separately mints a token scoped to
  `contents:write` on the one distribution repository being deployed; the app
  must also be installed there. Missing installation or permissions fail the
  token step; do not bypass branch protection. Source tags use `GITHUB_TOKEN`.
- `OPENAI_API_KEY` enables the optional real Codex smoke test.

Braintrust authentication is deliberately not stored in plugin or daemon
settings. The embedding `bt` CLI owns profiles, OAuth, keychain access, API
keys, token refresh, and backend URL resolution.

## bt-daemon

`bt-daemon/` is one self-contained Rust crate. The library is embedded by `bt`;
the feature-gated standalone binary exists for development and integration
tests. It owns event journaling, agent-specific translation, span construction,
recovery, transport, and delivery. See `bt-daemon/README.md`.
