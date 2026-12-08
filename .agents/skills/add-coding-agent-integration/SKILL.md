---
name: add-coding-agent-integration
description: Plan a complete Braintrust coding-agent integration across feasibility, daemon translation, event capture, setup, managed run, transcript import, verification, and shipping, using the specialized repo-local skill for each part. Use for end-to-end support for a new agent or a completeness audit of an existing integration; use the component skills directly for focused work.
---

# Orchestrate a coding-agent integration

A complete integration traces an agent through every surface it can support and
ships through a releasable distribution. Each part has a repo-local skill with
its own requirements and completion criteria; this skill covers how the parts
depend on each other and when the whole integration is done.

## Workstreams

| Workstream | Skill | Needs first |
|---|---|---|
| Feasibility of hooks, an in-process plugin API, or transcripts | `audit-agent-tracing-support` | — |
| Canonical source identity and production daemon translator | `add-coding-agent-translator` | Audit verdict |
| Live native events through command hooks or an in-process plugin | `add-coding-agent-capture` | Translator |
| Persistent installation and configuration | `add-coding-agent-setup` | Translator, capture adapter |
| Invocation-local launching | `add-coding-agent-run` | Translator, injectable capture |
| Historical import and live transcript following | `add-coding-agent-import` | Translator, viable transcript |
| Verification of every implemented surface and the combined path | `test-coding-agent-integration` | The surfaces under test |
| Packaging and release | `ship-coding-agent-integration` | Verification evidence |

The translator comes first because every other surface emits events for its
source identity. Setup, run, and import do not depend on each other and can
proceed in any order or in parallel. Skip the skills for workstreams that are
out of scope.

## Maintain the shared contract

Keep one stable source identity across the translator, capture adapter, setup,
run, import, status, tests, and documentation. Keep plugins and hooks thin,
fail-open, credential-free forwarders; the daemon owns correlation, trace
construction, recovery, routing, and delivery.

## Completion criteria

Treat a missing capability as `blocked` or explicitly `not applicable` with
evidence, never as silently complete. The integration is complete when each
applicable component skill has produced implementation and test evidence and
the shipping skill has confirmed a releasable distribution path.

## Hand off

Report a compact matrix with one row per workstream: status, source evidence,
test evidence, blockers or fidelity loss, and remaining release work.
