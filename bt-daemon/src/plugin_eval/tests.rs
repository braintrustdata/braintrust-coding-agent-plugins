#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Test assertions and fixtures fail immediately on unexpected values."
)]

use super::claude_result::{Arm, EvalResult};
use super::output::EvalSyncSummary;
use super::plan::{PlanOptions, PluginSync, RunArtifacts, SyncPlan, TraceUnavailable, RUN_SCORE};
use super::{sandbox, sync};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// A real `claude plugin eval` result (Claude Code 2.1.333): two cases, one
/// run per arm, with `llm`, `regex`, and `tool_used: Skill` graders.
const FIXTURE: &str =
    include_str!("../../tests/fixtures/claude-plugin-eval/aggregate-result-2.1.333.json");

fn fixture() -> EvalResult {
    EvalResult::parse(FIXTURE.as_bytes(), Path::new("fixture.json")).unwrap()
}

fn rows_named<'a>(rows: &'a [Value], name: &str) -> Vec<&'a Value> {
    rows.iter()
        .filter(|row| row["span_attributes"]["name"] == name)
        .collect()
}

#[test]
fn rejects_other_schema_versions_and_cases_sharing_an_identity() {
    let error = EvalResult::parse(br#"{"schemaVersion":2,"cases":[]}"#, Path::new("r.json"))
        .unwrap_err()
        .to_string();
    assert!(error.contains("unsupported"), "{error}");
    assert!(EvalResult::parse(br#"{"cases":[]}"#, Path::new("r.json")).is_err());

    // Rows are keyed by case identity, so two cases with one key would
    // silently merge into the same dataset record and eval rows.
    for cases in [
        json!([{"name": "greets"}, {"name": "greets"}]),
        json!([{"dir": "evals/greets"}, {"name": "evals/greets"}]),
    ] {
        let bytes = serde_json::to_vec(&json!({"schemaVersion": 1, "cases": cases})).unwrap();
        let error = EvalResult::parse(&bytes, Path::new("r.json"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("more than one case"), "{error}");
    }
}

#[test]
fn entries_without_names_are_skipped_instead_of_rejecting_the_result() {
    let document = json!({
        "schemaVersion": 1,
        "suite": {"plugins": [{"version": "1.0.0"}]},
        "cases": [
            {"graders": []},
            {"dir": "evals/only-dir", "arms": {"with": [{"score": 1, "graders": [
                {"passed": true},
                {"name": "named", "passed": true}
            ]}]}}
        ]
    });
    let bytes = serde_json::to_vec(&document).unwrap();
    let result = EvalResult::parse(&bytes, Path::new("r.json")).unwrap();
    assert_eq!(result.skipped_cases, 1);
    assert_eq!(result.cases[0].name(), "evals/only-dir");
    let options = PlanOptions::default();
    let plan = SyncPlan::new(&result, &options, &bytes);
    assert!(plan
        .experiment_name(Arm::WithPlugin)
        .starts_with("claude-plugin-eval · "));
    let rows = plan
        .experiment_rows(Arm::WithPlugin, "exp", None, &BTreeMap::new())
        .unwrap();
    // The root, its run score, and the one named verdict.
    assert_eq!(rows.len(), 3);
    assert_eq!(rows_named(&rows, "named").len(), 1);
}

#[test]
fn sandboxes_are_kept_when_their_traces_were_not_imported() {
    // Both sit directly in a temp root, so either could be deleted.
    let sandbox = || {
        let root = tempfile::Builder::new()
            .prefix("e-")
            .tempdir_in(std::env::temp_dir())
            .unwrap()
            .keep();
        std::fs::create_dir_all(root.join("out")).unwrap();
        root
    };
    let imported = sandbox();
    let failed = sandbox();
    let mut result = fixture();
    result.cases[0].arms.with[0].trace_path = Some(imported.join("out/trace.jsonl"));
    result.cases[1].arms.with[0].trace_path = Some(failed.join("out/trace.jsonl"));
    let document = (result, PathBuf::from("aggregate-result.json"), Vec::new());
    let summary = || EvalSyncSummary {
        kind: "claude plugin eval",
        results_path: PathBuf::new(),
        partial: false,
        project_id: String::new(),
        project_name: None,
        dataset: None,
        experiments: Vec::new(),
        rows: 0,
        traces_imported: 1,
        warnings: Vec::new(),
        failed_transcripts: vec![failed.join("config/projects/p/s.jsonl")],
    };

    let mut failed_sync: anyhow::Result<EvalSyncSummary> = Err(anyhow::anyhow!("offline"));
    super::clean_up_sandboxes(&document, &mut failed_sync);
    assert!(
        imported.exists() && failed.exists(),
        "a failed sync keeps every sandbox"
    );

    let mut synced = Ok(summary());
    super::clean_up_sandboxes(&document, &mut synced);
    assert!(!imported.exists());
    assert!(failed.exists());
    let warnings = synced.unwrap().warnings;
    assert!(
        warnings[0].contains("--from aggregate-result.json"),
        "{warnings:?}"
    );
}

#[test]
fn baseline_is_registered_first_and_is_the_with_plugin_base() {
    let result = fixture();
    let options = PlanOptions::default();
    let plan = SyncPlan::new(&result, &options, FIXTURE.as_bytes());
    assert_eq!(plan.arms(), vec![Arm::Baseline, Arm::WithPlugin]);
    let key = &plan.run_key[..8];
    assert_eq!(
        plan.experiment_name(Arm::WithPlugin),
        format!("demo-plugin · with plugin · haiku · {key}")
    );
    assert_eq!(
        plan.base_experiment(Arm::WithPlugin),
        Some(plan.experiment_name(Arm::Baseline))
    );
    assert_eq!(plan.base_experiment(Arm::Baseline), None);
    assert_eq!(
        plan.dataset_name().as_deref(),
        Some("claude-plugin-eval · demo-plugin")
    );

    let options = PlanOptions {
        base_experiment: Some("main".into()),
        experiment_prefix: Some("ci".into()),
        no_dataset: true,
        ..PlanOptions::default()
    };
    let plan = SyncPlan::new(&result, &options, FIXTURE.as_bytes());
    assert_eq!(
        plan.base_experiment(Arm::WithPlugin).as_deref(),
        Some("main")
    );
    assert!(plan
        .experiment_name(Arm::Baseline)
        .starts_with("ci · baseline · "));
    assert_eq!(plan.dataset_name(), None);
}

#[test]
fn identities_are_stable_for_a_result_and_distinct_across_runs() {
    let result = fixture();
    let options = PlanOptions::default();
    let first = SyncPlan::new(&result, &options, FIXTURE.as_bytes());
    let again = SyncPlan::new(&result, &options, b"different bytes, same identity");
    assert_eq!(first.run_key, again.run_key);
    assert_eq!(
        first.dataset_rows("ds").unwrap()[0]["id"],
        again.dataset_rows("ds").unwrap()[0]["id"]
    );
    let case = &result.cases[0];
    assert_eq!(
        first.root_span_id(case, Arm::WithPlugin, 0),
        again.root_span_id(case, Arm::WithPlugin, 0)
    );
    assert_ne!(
        first.root_span_id(case, Arm::WithPlugin, 0),
        first.root_span_id(case, Arm::Baseline, 0)
    );

    let mut later = fixture();
    later.started_at = Some("2026-12-02T00:00:00.000Z".into());
    let later = SyncPlan::new(&later, &options, FIXTURE.as_bytes());
    assert_ne!(first.run_key, later.run_key);
    // Dataset records are per case, not per suite run: reruns upsert them.
    assert_eq!(
        first.dataset_rows("ds").unwrap()[0]["id"],
        later.dataset_rows("ds").unwrap()[0]["id"]
    );
}

#[test]
fn with_plugin_rows_are_eval_roots_with_one_score_span_per_verdict() {
    let result = fixture();
    let options = PlanOptions {
        tags: vec!["ci".into()],
        ..PlanOptions::default()
    };
    let plan = SyncPlan::new(&result, &options, FIXTURE.as_bytes());
    let case = &result.cases[0];
    let root_id = plan.root_span_id(case, Arm::WithPlugin, 0);
    let artifacts = BTreeMap::from([(
        root_id.clone(),
        RunArtifacts {
            session_id: Some("f47d3b30-74fb-4c9e-b178-6a2028a09fc7".into()),
            final_message: Some("Ahoy, friend!".into()),
            transcript: Ok(PathBuf::from("/t.jsonl")),
        },
    )]);
    let rows = plan
        .experiment_rows(Arm::WithPlugin, "exp-1", Some("ds-1"), &artifacts)
        .unwrap();
    // greets: root, run score, three graders; other: root, run score, one grader.
    assert_eq!(rows.len(), 8);
    assert!(rows.iter().all(|row| row["experiment_id"] == "exp-1"));

    let roots = rows_named(&rows, "eval");
    assert_eq!(roots.len(), 2);
    let root = roots[0];
    assert_eq!(root["id"], root_id.as_str());
    assert_eq!(root["span_id"], root_id.as_str());
    assert_eq!(root["root_span_id"], root_id.as_str());
    assert!(root.get("span_parents").is_none());
    assert_eq!(
        root["span_attributes"],
        json!({"name": "eval", "type": "eval"})
    );
    assert_eq!(root["output"], "Ahoy, friend!");
    assert_eq!(root["tags"], json!(["ci"]));
    assert_eq!(root["origin"]["object_type"], "dataset");
    assert_eq!(root["origin"]["object_id"], "ds-1");
    let records = plan.dataset_rows("ds-1").unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(root["origin"]["id"], records[0]["id"]);
    assert_eq!(records[0]["input"], root["input"]);
    assert_eq!(
        records[0]["input"],
        json!({"case": "greets", "prompt": "Please greet me."})
    );
    let graders = &records[0]["metadata"]["claude_plugin_eval"]["graders"];
    assert_eq!(graders[1]["config"]["pattern"], "Ahoy");
    assert!(records[0].get("expected").is_none());
    assert!(root.get("scores").is_none());
    let metrics = &root["metrics"];
    assert_eq!(
        metrics["end"].as_f64().unwrap() - metrics["start"].as_f64().unwrap(),
        5.0
    );
    assert_eq!(metrics["turns"], 3.0);
    let metadata = &root["metadata"]["claude_plugin_eval"];
    assert_eq!(metadata["case_dir"], "evals/greets");
    assert_eq!(metadata["run_index"], 0);
    assert_eq!(
        metadata["session_id"],
        "f47d3b30-74fb-4c9e-b178-6a2028a09fc7"
    );
    assert!(metadata.get("agent_trace_unavailable").is_none());

    let run_score = rows_named(&rows, RUN_SCORE)[0];
    assert_eq!(run_score["scores"], json!({RUN_SCORE: 1.0}));
    assert_eq!(run_score["span_parents"], json!([root_id]));
    assert_eq!(run_score["root_span_id"], root_id.as_str());
    assert_eq!(
        run_score["span_attributes"],
        json!({"name": RUN_SCORE, "type": "score", "purpose": "scorer"})
    );
    assert_eq!(run_score["metrics"]["start"], metrics["end"]);

    let judged = rows_named(&rows, "friendly")[0];
    assert_eq!(judged["scores"], json!({"friendly": 1.0}));
    assert_eq!(judged["input"]["type"], "llm");
    assert_eq!(judged["output"]["judge_votes"], json!([true, true, true]));
    assert_eq!(judged["output"]["evidence"], "Ahoy, friend!");

    // Plugin-fired indicators are recorded, with Claude Code's exclusion.
    let fired = rows_named(&rows, "skill-fired")[0];
    assert_eq!(fired["scores"], json!({"skill-fired": 1.0}));
    assert_eq!(fired["output"]["scored"], false);
    assert_eq!(fired["output"]["with_only"], true);

    let ids = rows
        .iter()
        .map(|row| row["id"].clone())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(ids.len(), rows.len(), "row ids must be unique");
}

#[test]
fn baseline_rows_record_failed_verdicts_and_missing_traces() {
    let result = fixture();
    let options = PlanOptions::default();
    let plan = SyncPlan::new(&result, &options, FIXTURE.as_bytes());
    // The fixture's sandboxes no longer exist; one run's trace is unreadable.
    let mut artifacts = plan.artifacts(sandbox::run_artifacts);
    let unreadable = plan.root_span_id(&result.cases[1], Arm::Baseline, 0);
    artifacts.insert(
        unreadable,
        RunArtifacts::unavailable(TraceUnavailable::Unreadable("truncated trace".into())),
    );
    let rows = plan
        .experiment_rows(Arm::Baseline, "exp-0", None, &artifacts)
        .unwrap();
    // greets: root, run score, two graders; other: root, run score, one grader.
    assert_eq!(rows.len(), 7);
    let roots = rows_named(&rows, "eval");
    let root = roots[0];
    assert!(root.get("origin").is_none());
    // Root rows merge, so a re-sync without the sandbox keeps the output and
    // session an earlier sync stored, and does not mark its trace missing.
    assert_eq!(root["_is_merge"], true);
    assert!(root.get("output").is_none());
    assert!(root["metadata"]["claude_plugin_eval"]
        .get("agent_trace_unavailable")
        .is_none());
    assert_eq!(
        roots[1]["metadata"]["claude_plugin_eval"]["agent_trace_unavailable"],
        "truncated trace"
    );
    let verdict = rows_named(&rows, "says-ahoy")[0];
    assert_eq!(verdict["scores"], json!({"says-ahoy": 0.0}));
    assert!(verdict.get("_is_merge").is_none());
    let run_score = rows_named(&rows, RUN_SCORE)[0];
    assert!((run_score["scores"][RUN_SCORE].as_f64().unwrap() - 2.0 / 3.0).abs() < 1e-9);
    assert!(rows_named(&rows, "skill-fired").is_empty());
}

#[test]
fn errors_and_mock_aborts_become_row_errors() {
    let mut result = fixture();
    result.cases[0].arms.with[0].error = Some("timed out after 300s".into());
    result.cases[1].arms.with[0].aborted = serde_json::from_value(json!({
        "server": "github", "tool": "create_issue", "reason": "priority must be low|medium|high"
    }))
    .unwrap();
    let options = PlanOptions::default();
    let plan = SyncPlan::new(&result, &options, FIXTURE.as_bytes());
    let rows = plan
        .experiment_rows(Arm::WithPlugin, "exp", None, &BTreeMap::new())
        .unwrap();
    let roots = rows_named(&rows, "eval");
    assert_eq!(roots[0]["error"], "timed out after 300s");
    assert_eq!(
        roots[1]["error"],
        "aborted by mock github/create_issue: priority must be low|medium|high"
    );
}

#[test]
fn artifacts_come_from_a_kept_sandbox() {
    let temp = tempfile::tempdir().unwrap();
    let sandbox = temp.path().join("e-test");
    let session = "f47d3b30-74fb-4c9e-b178-6a2028a09fc7";
    std::fs::create_dir_all(sandbox.join("out")).unwrap();
    std::fs::write(
        sandbox.join("out/trace.jsonl"),
        // Message records are skipped and a record cut off by a timeout is
        // ignored.
        format!(
            "{}\n{}\n{}\n{}",
            json!({"type": "system", "subtype": "init", "session_id": session}),
            json!({"type": "assistant", "message": {"content": []}, "session_id": session}),
            json!({"type": "result", "result": "done", "session_id": session}),
            r#"{"type":"result","subtype":"suc"#
        ),
    )
    .unwrap();
    let project = sandbox.join("config/projects/-tmp-e-test-home-cwd");
    std::fs::create_dir_all(&project).unwrap();
    let transcript = project.join(format!("{session}.jsonl"));
    std::fs::write(
        &transcript,
        format!("{}\n", json!({"type": "user", "sessionId": session})),
    )
    .unwrap();

    let mut result = fixture();
    for case in &mut result.cases {
        for run in case
            .arms
            .with
            .iter_mut()
            .chain(case.arms.without.iter_mut())
        {
            run.trace_path = Some(sandbox.join("out/trace.jsonl"));
        }
    }
    let options = PlanOptions::default();
    let plan = SyncPlan::new(&result, &options, FIXTURE.as_bytes());
    let artifacts = plan.artifacts(sandbox::run_artifacts);
    let found = &artifacts[&plan.root_span_id(&result.cases[0], Arm::WithPlugin, 0)];
    assert_eq!(found.session_id.as_deref(), Some(session));
    assert_eq!(found.final_message.as_deref(), Some("done"));
    assert_eq!(found.transcript.as_deref(), Ok(transcript.as_path()));
    assert_eq!(sandbox::sandboxes(&result).len(), 1);
}

mod backend {
    use super::*;
    use crate::client::HostInfo;
    use crate::transcript_import::ImportTarget;
    use crate::wire::{BackendAuth, SessionRoute};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    fn registered(kind: &str, id: &str, name: &str) -> Value {
        json!({ "project": {"id": "project-1", "name": "Plugins"}, (kind): {"id": id, "name": name} })
    }

    #[tokio::test]
    async fn sync_registers_objects_and_writes_rows() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/project/register"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"project": {"id": "project-1", "name": "Plugins"}})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/dataset/register"))
            .respond_with(ResponseTemplate::new(200).set_body_json(registered(
                "dataset",
                "dataset-1",
                "claude-plugin-eval · demo-plugin",
            )))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/experiment/register"))
            .respond_with(|request: &Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                let name = body["experiment_name"].as_str().unwrap().to_owned();
                let id = if name.contains("baseline") {
                    "exp-base"
                } else {
                    "exp-with"
                };
                ResponseTemplate::new(200).set_body_json(registered("experiment", id, &name))
            })
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/logs3"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let result = fixture();
        let options = PlanOptions {
            additional_metadata: Some(Map::from_iter([("commit".into(), json!("abc123"))])),
            ..PlanOptions::default()
        };
        let target = sync::SyncTarget {
            auth: BackendAuth {
                token: "token".into(),
                api_url: Some(server.uri()),
                app_url: Some(server.uri()),
                org_name: Some("Acme".into()),
                org_id: None,
            },
            project: sync::ProjectSelection::Name("Plugins".into()),
            import: ImportTarget {
                socket: PathBuf::from("/nonexistent.sock"),
                host: HostInfo {
                    serve_argv: Vec::new(),
                    version: "test".into(),
                },
                route: SessionRoute::default(),
                no_spawn: true,
            },
            transcript_source: crate::args::ImportSource::Claude,
        };
        let plan = SyncPlan::new(&result, &options, FIXTURE.as_bytes());
        let run_key = plan.run_key.clone();
        let artifacts = plan.artifacts(sandbox::run_artifacts);
        let summary = sync::sync_result(
            &PluginSync { plan, artifacts },
            Path::new("aggregate-result.json"),
            target,
        )
        .await
        .unwrap();

        assert_eq!(summary.project_name.as_deref(), Some("Plugins"));
        assert_eq!(summary.dataset.as_ref().unwrap().id, "dataset-1");
        assert_eq!(
            summary
                .experiments
                .iter()
                .map(|experiment| experiment.arm.as_str())
                .collect::<Vec<_>>(),
            vec!["without", "with"]
        );
        assert_eq!(summary.rows, 15);
        assert_eq!(summary.traces_imported, 0);
        assert_eq!(summary.warnings.len(), 1, "{:?}", summary.warnings);
        let url = summary.experiments[1].url.as_deref().unwrap();
        assert!(url.starts_with(&format!(
            "{}/app/Acme/p/Plugins/experiments/demo-plugin",
            server.uri()
        )));

        let requests = server.received_requests().await.unwrap();
        let bodies = |route: &str| {
            requests
                .iter()
                .filter(|request| request.url.path() == route)
                .map(|request| serde_json::from_slice::<Value>(&request.body).unwrap())
                .collect::<Vec<_>>()
        };
        let experiments = bodies("/api/experiment/register");
        assert_eq!(experiments[0]["project_id"], "project-1");
        assert_eq!(experiments[0]["update"], true);
        assert_eq!(experiments[0]["dataset_id"], "dataset-1");
        assert!(experiments[0].get("base_experiment").is_none());
        assert_eq!(
            experiments[1]["base_experiment"],
            experiments[0]["experiment_name"]
        );
        let metadata = &experiments[1]["metadata"];
        assert_eq!(metadata["commit"], "abc123");
        let eval = &metadata["claude_plugin_eval"];
        assert_eq!(eval["arm"], "with");
        assert_eq!(
            eval["plugin"],
            json!({"name": "demo-plugin", "version": "0.0.1"})
        );
        assert_eq!(eval["cases_passed"], 2);
        assert_eq!(eval["run_id"], run_key.as_str());

        let rows = bodies("/logs3")
            .into_iter()
            .flat_map(|body| {
                assert_eq!(body["api_version"], 2);
                body["rows"].as_array().unwrap().clone()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            rows.iter()
                .filter(|row| row.get("dataset_id").is_some())
                .count(),
            2
        );
        assert_eq!(
            rows.iter()
                .filter(|row| row["experiment_id"] == "exp-base")
                .count(),
            7
        );
        assert_eq!(
            rows.iter()
                .filter(|row| row["experiment_id"] == "exp-with")
                .count(),
            8
        );
        assert!(requests
            .iter()
            .filter(|request| request.url.path() == "/logs3")
            .all(|request| request.headers.get("x-bt-org-name").unwrap() == "Acme"));
    }
}
