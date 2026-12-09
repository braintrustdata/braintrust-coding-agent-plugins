# Braintrust tracing for the Grok Build TUI

> **This repository is generated.** It is built from
> [braintrustdata/braintrust-coding-agent-plugins](https://github.com/braintrustdata/braintrust-coding-agent-plugins).
> Don't edit files here — make changes and file issues in that repository, and they
> will be rebuilt into this one.

Trace coding sessions from the Grok Build TUI or legacy Grok CLI in Braintrust.
For the desktop app, use the [Grok Build desktop integration](https://github.com/braintrustdata/braintrust-cursor-extension).

## Quickstart

Prerequisites:

- The [Grok Build TUI (`grok`)](https://docs.grok.com/build/overview)
- The [Braintrust CLI (`bt`)](https://docs.braintrust.dev/reference/cli/quickstart)

Install:

```bash
bt login
bt trace install grok-build --project my-coding-agent
```

Setup installs and enables the published plugin and saves non-secret routing
settings in `~/.grok/braintrust.json`. Use `--profile` or `--org` to select a
Braintrust profile or organization. Restart Grok after setup.

If the plugin is enabled but hooks do not fire, try `/reload-plugins` at the
start of the session. Grok 1.0.3 has a reported plugin-hook dispatch issue;
see [the upstream report](https://github.com/xai-org/plugin-marketplace/issues/236)
for details.

## What is captured

The unified Grok Build TUI records sessions, prompts, final assistant responses,
and tool calls and results from its hooks. Trace capture starts once the TUI
reports its conversation transcript path. The TUI hooks do not provide model
call boundaries or usage metrics.

Legacy Grok reconstructs traces from its stream transcripts. Each traced session includes:

- a root span for the Grok session, named after the session's title once Grok
  generates one. A later automatic title or a `/rename` renames the span again;
- a turn span for each user request and visible assistant response;
- reconstructed LLM spans with available model output and reasoning;
- tool spans with observable inputs, outputs, duration, outcome, and errors;
- per-turn token, cache, reasoning, model-call, API-duration, and raw cost
  metrics when Grok records them;
- the system prompt and first user message on the first LLM span when available;
- session metadata such as Grok and plugin versions, working directory,
  workspace, and native session ID.

The plugin invokes `bt` for each event. `bt` handles credentials, daemon startup,
and trace delivery, and records the plugin and agent versions when available.

## Caveats

Legacy Grok's hooks and transcripts do not expose the complete provider request or
native boundaries for every model call. As a result:

- token and usage totals are accurate at the **turn** level, but are not
  available for each individual LLM call; the turn aggregate is also attached
  to the final reconstructed LLM span and labeled as turn-level usage;
- exact model input is available only for the first reconstructed LLM span when
  the system prompt and first user message can be recovered;
- LLM boundaries are reconstructed from Grok stream timing and may not match
  provider-side spans exactly;
- permission, compaction, and subagent activity do not receive dedicated span
  hierarchies, and web or MCP operations may appear as generic tools;
- the session title is read when a hook fires, so a rename appears on the next
  hook (usually the next prompt or tool call, or session end).

The TUI integration does not rename its root span: its title storage is not yet
documented.

Managed runs and historical imports are unavailable for the TUI integration.

Grok keeps running if tracing fails.

## Manage tracing

`grok` remains an alias for `grok-build` in setup and management commands.
Both use `~/.grok/braintrust.json`.

```bash
bt trace doctor grok-build
bt trace status
bt trace update grok-build
bt trace disable grok-build
```
