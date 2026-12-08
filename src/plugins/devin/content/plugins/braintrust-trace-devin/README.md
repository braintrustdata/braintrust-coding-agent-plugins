# Braintrust Trace Devin

Capture local Devin CLI sessions in Braintrust, including user prompts,
assistant replies, tool inputs and results, and permission requests.

## Try it locally

The experimental setup below targets macOS and Linux. You need a signed-in
Devin CLI and a `bt` build that includes this daemon's Devin translator. Authenticate `bt` with your usual Braintrust account.

### Enable Devin CLI plugins

For plugin installation, including `--local`, ask a Devin admin to turn on
**Devin CLI plugins** under **Settings → Enterprise → Devin Desktop**. If your
enterprise uses organization overrides, the effective setting comes from your
primary billing organization. Allow up to 15 minutes after a settings change
before retrying the install. [Devin admin controls](https://docs.devin.ai/desktop/controls.md#features) · [Organization overrides](https://docs.devin.ai/enterprise/local/controls.md#which-organizations-controls-apply-to-a-user)

From this repository, build and link the local plugin:

```bash
make validate-devin
devin plugins install --local ./dist/devin/plugins/braintrust-trace-devin
```

To opt a Git repository into tracing, set these fields in its root
`.braintrust.json` and substitute your Braintrust project ID:

```json
{
  "trace_to_braintrust": true,
  "route": {
    "destination": {
      "type": "project_logs",
      "project_id": "YOUR_PROJECT_ID"
    }
  }
}
```

If your Devin organization disables plugins but permits repository hooks,
you can configure the hooks directly. For a new hook configuration, copy the
built plugin's `hooks.json` to `.devin/hooks.v1.json`. If that file already exists,
add the Braintrust command to your existing event groups.

Start a new local `devin` session in that repository. Set
`"trace_to_braintrust": false` to disable capture for the repository, or run
`devin plugins remove braintrust-trace-devin --local` to unlink the plugin.

## Model data

For local sessions, opt in to Devin's ATIF export by giving both Devin and the
Braintrust hook the same private, invocation-specific path.

```bash
trace_dir=$(mktemp -d)
BRAINTRUST_DEVIN_ATIF_PATH="$trace_dir/trajectory.json" \
  devin --export "$trace_dir/trajectory.json"
```

Exit the session to capture the export. For matching turns, Braintrust adds
model names, reported token and cache counts, responses, and model-to-tool
correlation. Model input is reconstructed from visible messages within the turn.
ATIF supplies a single timestamp per model step. Its spans show that point on
the timeline. The export contains conversation data and can be deleted after
the session exits.

## Hook fidelity

Each hook gives `bt` up to eight seconds to capture the event. Devin can
continue if capture times out. Events that the daemon has yet to journal can
be missing from the trace.

The hook timestamps reflect when `bt` captured each event. Devin supplies the
workspace through `DEVIN_PROJECT_DIR`. The translator records startup or resume,
prompt source, shutdown reason, and native tool call IDs when present. For
shell calls, it reads the exit code from Devin's formatted result when a typed
exit code is absent.

Full-fidelity tracing still needs paired native model request boundaries and
request data, structured tool and permission outcomes, and parent IDs and
lifecycle events for subagents. In a Devin CLI `3000.16.16` probe, a child file
read shared its parent turn ID, and the ATIF export included the spawn call
only. The local export supplies version and model usage when available.

[Devin lifecycle hooks](https://docs.devin.ai/cli/extensibility/hooks/lifecycle-hooks.md)
