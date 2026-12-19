# ATIF v2 import proposal

This is a design proposal, not implemented support. It describes how to import
files from different agent harnesses as Braintrust traces. It is based on
[ATIF RFC 0004 at `3e5af0b`](https://github.com/harbor-framework/harbor/blob/3e5af0ba5fa57b180c8b1b088aac24e4f3501958/rfcs/0004-trajectory-format-v2.md).

## File formats and scope

ATIF 2 has two JSON Lines document types, identified by the first `meta` row's
`document_type`, not by the filename. `trajectories` contains session,
trajectory and step rows; `events` is an append-only stream whose records must
be consolidated into trajectories. One file can contain multiple sessions,
interleaved trajectories, subagents, retries and forks. Session IDs are
optional; trajectory IDs are required and unique within the file.

Start with explicit paths to completed, consolidated `trajectories` documents.
Reject `events`, archives and `--attach` with actionable errors until each has a
complete implementation. Do not treat an events file as a trajectory file or
silently import only its first trajectory. The proposed interface is
`bt trace import atif PATH [PATH ...]`, with existing destination, parent,
metadata, tags and plugin options. ATIF is a format rather than a locally
discoverable agent, so `--all` has no well-defined search location.

The RFC says readers must handle lines of at least 16 MiB, skip unknown row
types, ignore unknown meta fields, and should accept newer v2 minor versions
and transparently decompress gzip and zstd. An initial uncompressed-only
implementation would therefore be a documented subset, not a fully conforming
ATIF reader. Reject other major versions and identify unsupported input with the
path and line number. Tolerate unknown optional fields and extension rows.

## Integration in this repository

* `src/args.rs` defines `ImportSource` and the shared CLI options. Add a
  format source and document that its arguments are paths.
* `src/transcript_import/pipeline.rs` resolves native sessions, handles the
  GitHub Agentic Workflows path-based special case, applies route overrides,
  and sends envelopes through `ImportProcessor`. Add a path-based ATIF reader
  here, reusing that delivery and finalization path. Validate the whole file's
  relationships before emitting spans, so malformed files do not leave a
  partially imported trace. Large-file memory and transactional delivery need
  an explicit design; full prevalidation alone does not make delivery atomic.
* `src/agents/` registers source identities and translator factories. ATIF
  needs a format-level identity and production translator; the agent name and
  version in the document remain provenance, not a claim that the file is a
  native hook transcript. `src/translate/mod.rs` defines the translator and
  its persisted state. Feed typed ATIF records through the normal daemon
  pipeline rather than building a separate sink or impersonating another agent.
* Add typed wire models for the known ATIF records and fields used by the
  translator. Keep arbitrary tool arguments, structured data and namespaced
  extensions open-ended. Keep the envelope's IDs authoritative and preserve
  unknown content where it can be represented without inventing semantics.
* `src/trace_runtime.rs` already resolves host configuration and applies route
  metadata and tags before calling `run_import`; retain these semantics and
  test parent attachment through the production route.

Paths in this section are relative to `bt-daemon/`.

## Trace mapping and fidelity

Create deterministic IDs from a stable format namespace plus trajectory,
step and action identities. Resolve the collision policy for independent
files with the same trajectory ID before shipping: IDs are only required to be
unique within a file. Reimporting the same artifact must converge, and child
span ancestry must be correct on first insertion. A file path alone is not a
stable artifact identity when a file is moved.

Map each root trajectory to an agent task span, user turns to task spans, agent
inferences to LLM spans, and actions to tool spans where their type supports
that interpretation. Preserve timestamps, models, action arguments, output,
error and approval information when present. Map nested actions using
`parent_action_id` and subagents using `parent_action_id` or the most specific
available parent reference. Preserve content order, reasoning, structured data,
compaction and media without inventing unavailable model input or timing.
Specify how non-tool actions, missing parent references and partial exports are
represented, and do not pretend that a referenced external parent was loaded.

Retries, rewinds, candidates, continuations and forks are not all subagents.
Represent their lineage explicitly, distinguish copied context via
`original_trajectory_id`, and avoid duplicating inherited prefix steps or
attributing them as newly executed calls. Delta branches may omit an inherited
prefix; resolve it from the parent chain as needed for context. The exact
branch visualization and behavior when a referenced parent is missing remain
design decisions.

ATIF step input and output token totals already include cache and reasoning
subsets. Map totals and subsets to the corresponding Braintrust metrics without
adding the subsets again. Keep trajectory/session final metrics scoped to their
actual owners; do not add rollups to per-call values or count copied steps and
subagent usage twice. Preserve reported versus estimated cost where supported.
Missing timestamps, metrics, inputs and results stay missing.

## Later support

* **Events and attach:** Implement the RFC's consolidation rules, including
  response-ID grouping, cumulative metric replacement, action updates,
  branches and late records. Share the same parser and translator between
  completed events imports and incremental attach; handle partial final lines,
  checkpoints, interruption and deterministic replay. Test against upstream
  consolidation fixtures before claiming equivalence.
* **Bundles and blobs:** Support `.atif.tar.zst`, relative blob references and
  the existing attachment pipeline. Validate digest and size against logical
  bytes and reject absolute paths, traversal, links and device entries as the
  RFC requires. Define resource limits and missing-blob behavior; report when
  only a truncated preview is available. Do not fetch external URLs implicitly.
* **Compression and compatibility:** Add gzip/zstd readers, test unknown rows
  and future v2 minors, and decide separately whether v1 upgrade belongs here.

## Validation before shipping

Use real or upstream-generated v2 fixtures, with expected Braintrust span
trees, in addition to parser tests. Cover multi-session and interleaved rows;
multiple user turns; nested and failed actions; subagents; retries and delta
branches; copied context; missing session IDs; incomplete or absent times;
inclusive token accounting; multimodal parts; and extension/unknown rows.
Exercise malformed headers and records, invalid references, empty files,
large lines, duplicate IDs, deterministic reimport and journal replay, route
and exported-parent attachment, and daemon delivery. Add archive traversal,
blob integrity, partial writes and event-consolidation tests when those forms
are implemented. Compare native producer output and upstream schema fixtures
at a pinned revision, not just synthetic examples.
