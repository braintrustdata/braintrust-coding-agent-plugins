#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Test assertions and fixtures fail immediately on unexpected values."
)]

use super::benchmark::PASS_RATE_SCORE;
use super::trigger::{ACCURACY_SCORE, PASSED_SCORE};
use super::*;
use crate::plugin_eval::plan::PlanOptions;
use crate::plugin_eval::sync::SyncSource;
use crate::plugin_eval::Document;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

const PARENT_SESSION: &str = "5cb9368a-d3c1-4d19-a6b8-783c5df482ee";

fn write(path: &Path, contents: impl AsRef<[u8]>) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, contents).unwrap();
}

fn write_json(path: &Path, value: &Value) {
    write(path, serde_json::to_vec_pretty(value).unwrap());
}

fn rows_named<'a>(rows: &'a [Value], name: &str) -> Vec<&'a Value> {
    rows.iter()
        .filter(|row| row["span_attributes"]["name"] == name)
        .collect()
}

/// A `demo-skill` workspace iteration as skill-creator lays it out: one eval
/// with flat run directories and a `benchmark.json`, one with `run-<k>`
/// directories and no grading for its baseline.
fn workspace(root: &Path) -> PathBuf {
    let iteration = root.join("demo-skill-workspace/iteration-2");
    write_json(
        &iteration.join(BENCHMARK_FILE),
        &json!({
            "metadata": {
                "skill_name": "<skill-name>",
                "skill_path": "<path/to/skill>",
                "executor_model": "claude-opus-5-5",
                "timestamp": "2026-12-01T10:30:00Z",
                "runs_per_configuration": 1
            },
            "run_summary": {
                "with_skill": {"pass_rate": {"mean": 1.0}},
                "without_skill": {"pass_rate": {"mean": 0.5}},
                "delta": {"pass_rate": "+0.50"}
            },
            "notes": ["Skill adds 4s but fixes the greeting."]
        }),
    );

    let greets = iteration.join("pirate-greeting");
    write_json(
        &greets.join("eval_metadata.json"),
        &json!({
            "eval_id": 0,
            "eval_name": "pirate-greeting",
            "prompt": "Greet me like a pirate.",
            "assertions": ["Says ahoy", "Is one sentence"]
        }),
    );
    write_json(
        &greets.join("with_skill/grading.json"),
        &json!({
            "expectations": [
                {"text": "Says ahoy", "passed": true, "evidence": "Ahoy, friend!"},
                {"text": "Is one sentence", "passed": true, "evidence": "One sentence."}
            ],
            "summary": {"passed": 2, "failed": 0, "total": 2, "pass_rate": 1.0},
            "execution_metrics": {"tool_calls": {"Write": 1}, "total_tool_calls": 1, "errors_encountered": 0},
            "user_notes_summary": {"uncertainties": [], "needs_review": [], "workarounds": []},
            "unknown_future_field": {"kept": "out"}
        }),
    );
    write_json(
        &greets.join("with_skill/timing.json"),
        &json!({
            "total_tokens": 84852,
            "duration_ms": 23332,
            "total_duration_seconds": 23.3,
            "executor_start": "2026-12-01T10:30:00Z",
            "executor_end": "2026-12-01T10:30:20Z"
        }),
    );
    write(
        &greets.join("with_skill/outputs/greeting.txt"),
        "Ahoy, friend!",
    );
    write_json(
        &greets.join("without_skill/grading.json"),
        &json!({
            "expectations": [
                {"text": "Says ahoy", "passed": false, "evidence": "Said hello."},
                {"text": "Is one sentence", "passed": true, "evidence": "One sentence."}
            ]
        }),
    );
    write(&greets.join("without_skill/outputs/greeting.txt"), "Hello!");

    let farewell = iteration.join("eval-1");
    write_json(
        &farewell.join("eval_metadata.json"),
        &json!({"eval_id": 1, "prompt": "Say goodbye like a pirate."}),
    );
    for run in ["run-1", "run-2"] {
        write_json(
            &farewell.join("with_skill").join(run).join("grading.json"),
            &json!({"expectations": [{"text": "Says arr", "passed": run == "run-1"}]}),
        );
    }
    write(
        &farewell.join("without_skill/run-1/outputs/farewell.txt"),
        "Bye",
    );
    // Not configurations: files the eval was given, and a non-eval directory.
    write(&farewell.join("inputs/notes.md"), "notes");
    write(
        &iteration.join("skill-snapshot/SKILL.md"),
        "---\nname: demo\n---",
    );
    iteration
}

/// A skill-creator executor subagent transcript whose launch prompt names
/// `outputs`, as `<session>/subagents/agent-<id>.jsonl`.
fn executor_transcript(
    projects: &Path,
    agent_id: &str,
    cwd: &Path,
    outputs: &str,
    reply: &str,
) -> PathBuf {
    let path = projects
        .join("-tmp-project")
        .join(PARENT_SESSION)
        .join("subagents")
        .join(format!("agent-{agent_id}.jsonl"));
    let prompt = format!(
        "Execute this task:\n- Skill path: /skills/demo-skill\n- Task: Greet me like a pirate.\n- Input files: none\n- Save outputs to: {outputs}\n- Outputs to save: the greeting"
    );
    let records = [
        json!({
            "parentUuid": null, "isSidechain": true, "agentId": agent_id,
            "sessionId": PARENT_SESSION, "type": "user", "cwd": cwd,
            "timestamp": "2026-12-01T10:30:01Z", "uuid": format!("{agent_id}-u1"),
            "message": {"role": "user", "content": prompt}
        }),
        json!({
            "parentUuid": format!("{agent_id}-u1"), "isSidechain": true, "agentId": agent_id,
            "sessionId": PARENT_SESSION, "type": "assistant", "cwd": cwd,
            "timestamp": "2026-12-01T10:30:09Z", "uuid": format!("{agent_id}-a1"),
            "message": {
                "id": format!("msg_{agent_id}"), "role": "assistant", "model": "claude-opus-5-5",
                "content": [{"type": "text", "text": reply}],
                "usage": {"input_tokens": 10, "output_tokens": 5}
            }
        }),
    ];
    write(
        &path,
        records
            .iter()
            .map(|record| format!("{record}\n"))
            .collect::<String>(),
    );
    path
}

#[test]
fn reads_an_iteration_in_either_run_layout() {
    let temp = tempfile::tempdir().unwrap();
    let dir = workspace(temp.path());
    assert!(Workspace::is_iteration(&dir));
    let workspace = Workspace::read(&dir).unwrap();
    assert!(workspace.problems.is_empty(), "{:?}", workspace.problems);
    // Placeholders aggregate_benchmark.py writes read as absent.
    assert_eq!(workspace.skill_name().as_deref(), Some("demo-skill"));
    assert_eq!(workspace.iteration(), "iteration-2");
    let metadata = &workspace.benchmark.as_ref().unwrap().metadata;
    assert_eq!(metadata.skill_path(), None);
    assert_eq!(metadata.executor_model(), Some("claude-opus-5-5"));
    assert_eq!(
        workspace.configurations(),
        vec!["without_skill".to_owned(), "with_skill".to_owned()]
    );

    let names = workspace
        .evals
        .iter()
        .map(|eval| eval.name())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["eval-1", "pirate-greeting"]);
    let farewell = &workspace.evals[0];
    let runs = farewell
        .configurations
        .iter()
        .map(|config| {
            (
                config.name.as_str(),
                config.runs.iter().map(|run| run.number).collect::<Vec<_>>(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        runs,
        vec![("with_skill", vec![1, 2]), ("without_skill", vec![1])]
    );
    assert!(!farewell.configurations[1].runs[0].graded());

    let greets = &workspace.evals[1].configurations[0];
    assert_eq!(greets.name, "with_skill");
    let run = &greets.runs[0];
    assert_eq!(run.output_files, vec!["greeting.txt"]);
    assert_eq!(run.grading.as_ref().unwrap().pass_rate(), Some(1.0));
    assert_eq!(run.timing.as_ref().unwrap().duration_seconds(), Some(23.3));
    // Without a summary, the pass rate is counted from the verdicts.
    let baseline = &workspace.evals[1].configurations[1].runs[0];
    assert_eq!(baseline.grading.as_ref().unwrap().pass_rate(), Some(0.5));
}

#[test]
fn unreadable_files_are_reported_and_duplicate_evals_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let dir = workspace(temp.path());
    write(
        &dir.join("eval-1/with_skill/run-1/grading.json"),
        "{not json",
    );
    let workspace = Workspace::read(&dir).unwrap();
    assert_eq!(workspace.problems.len(), 1);
    assert!(workspace.problems[0].contains("grading.json"));

    write_json(
        &dir.join("eval-9/eval_metadata.json"),
        &json!({"eval_name": "pirate-greeting"}),
    );
    write(&dir.join("eval-9/with_skill/outputs/x.txt"), "x");
    let error = Workspace::read(&dir).unwrap_err().to_string();
    assert!(error.contains("more than one eval named"), "{error}");
}

#[test]
fn runs_match_the_newest_executor_transcript_that_names_their_outputs() {
    let temp = tempfile::tempdir().unwrap();
    let dir = workspace(temp.path());
    let workspace = Workspace::read(&dir).unwrap();
    let projects = temp.path().join("claude/projects");
    let with_skill = dir.join("pirate-greeting/with_skill");
    // Newest first, as discovery orders them.
    let candidates = vec![
        // Relative to the session's working directory, with a trailing slash.
        executor_transcript(
            &projects,
            "a2",
            &dir,
            "pirate-greeting/with_skill/outputs/",
            "Ahoy, friend!",
        ),
        // An older run of the same eval loses to the newer one.
        executor_transcript(
            &projects,
            "a1",
            Path::new("/"),
            &format!("{}/outputs", with_skill.display()),
            "stale",
        ),
        executor_transcript(
            &projects,
            "a3",
            Path::new("/"),
            &format!(
                "`{}/run-2/outputs/`",
                dir.join("eval-1/with_skill").display()
            ),
            "Arr, farewell.",
        ),
        // A subagent for a run that is not in this iteration.
        executor_transcript(
            &projects,
            "a4",
            Path::new("/"),
            "/elsewhere/eval-0/with_skill/outputs",
            "unrelated",
        ),
    ];
    let found = workspace.match_transcripts(candidates.clone());
    assert_eq!(found.len(), 2, "{found:?}");
    assert_eq!(found[&with_skill], candidates[0]);
    assert_eq!(found[&dir.join("eval-1/with_skill/run-2")], candidates[2]);
}

#[test]
fn benchmark_rows_compare_the_skill_to_its_baseline() {
    let temp = tempfile::tempdir().unwrap();
    let dir = workspace(temp.path());
    let workspace = Workspace::read(&dir).unwrap();
    let projects = temp.path().join("claude/projects");
    let with_skill = dir.join("pirate-greeting/with_skill");
    let transcript = executor_transcript(
        &projects,
        "a1",
        Path::new("/"),
        &format!("{}/outputs/", with_skill.display()),
        "Ahoy, friend!",
    );
    let options = PlanOptions {
        tags: vec!["ci".into()],
        ..PlanOptions::default()
    };
    let sync = BenchmarkSync::new(
        &workspace,
        &options,
        BTreeMap::from([(with_skill.clone(), transcript.clone())]),
    );

    let experiments = sync.experiments().unwrap();
    let key = &sync.run_key[..8];
    assert_eq!(
        experiments
            .iter()
            .map(|experiment| experiment.name.as_str())
            .collect::<Vec<_>>(),
        vec![
            format!("demo-skill · without skill · iteration-2 · {key}"),
            format!("demo-skill · with skill · iteration-2 · {key}"),
        ]
    );
    assert_eq!(experiments[0].base_experiment, None);
    assert_eq!(
        experiments[1].base_experiment.as_deref(),
        Some(experiments[0].name.as_str())
    );
    assert_eq!(experiments[1].role, "with_skill");
    assert_eq!(experiments[1].label, "with skill");
    let metadata = &experiments[1].metadata[METADATA_KEY];
    assert_eq!(metadata["kind"], "benchmark");
    assert_eq!(metadata["iteration"], "iteration-2");
    assert_eq!(metadata["executor_model"], "claude-opus-5-5");
    assert_eq!(metadata["run_summary"]["pass_rate"]["mean"], 1.0);
    assert_eq!(metadata["delta"]["pass_rate"], "+0.50");
    assert!(metadata.get("skill_path").is_none());
    assert!(experiments[0].metadata[METADATA_KEY].get("delta").is_none());

    let records = sync.dataset_rows("ds").unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(
        records[1]["input"],
        json!({"eval": "pirate-greeting", "prompt": "Greet me like a pirate."})
    );
    assert_eq!(
        records[1]["metadata"][METADATA_KEY]["assertions"],
        json!(["Says ahoy", "Is one sentence"])
    );

    let rows = sync
        .experiment_rows(&"with_skill".into(), "exp-with", Some("ds"))
        .unwrap();
    // eval-1: two runs, each a root, pass rate, and one expectation;
    // pirate-greeting: root, pass rate, and two expectations.
    assert_eq!(rows.len(), 10);
    let roots = rows_named(&rows, "eval");
    assert_eq!(roots.len(), 3);
    let greets = roots[2];
    assert_eq!(greets["_is_merge"], true);
    assert_eq!(greets["output"], "Ahoy, friend!");
    assert_eq!(greets["input"], records[1]["input"]);
    assert_eq!(greets["origin"]["id"], records[1]["id"]);
    assert_eq!(greets["tags"], json!(["ci"]));
    assert_eq!(
        greets["metrics"]["end"].as_f64().unwrap() - greets["metrics"]["start"].as_f64().unwrap(),
        20.0
    );
    let run = &greets["metadata"][METADATA_KEY];
    assert_eq!(run["configuration"], "with_skill");
    assert_eq!(run["run_dir"], "pirate-greeting/with_skill");
    assert_eq!(run["total_tokens"], 84852.0);
    assert_eq!(run["total_tool_calls"], 1.0);
    assert_eq!(run["tool_calls"], json!({"Write": 1}));
    assert_eq!(run["output_files"], json!(["greeting.txt"]));
    assert_eq!(
        run["agent_transcript"],
        transcript.to_string_lossy().as_ref()
    );
    // Runs without timing take their times from their transcript, or have none.
    assert!(roots[0].get("metrics").is_none());
    assert!(roots[0].get("output").is_none());

    let ahoy = rows_named(&rows, "Says ahoy")[0];
    assert_eq!(ahoy["scores"], json!({"Says ahoy": 1.0}));
    assert_eq!(ahoy["span_parents"], json!([greets["id"]]));
    assert_eq!(ahoy["output"]["evidence"], "Ahoy, friend!");
    assert_eq!(
        ahoy["span_attributes"],
        json!({"name": "Says ahoy", "type": "score", "purpose": "scorer"})
    );
    let pass_rates = rows_named(&rows, PASS_RATE_SCORE);
    assert_eq!(
        pass_rates
            .iter()
            .map(|row| row["scores"][PASS_RATE_SCORE].as_f64().unwrap())
            .collect::<Vec<_>>(),
        vec![1.0, 0.0, 1.0]
    );
    let arr = rows_named(&rows, "Says arr");
    assert_eq!(arr[1]["scores"], json!({"Says arr": 0.0}));
    let ids = rows
        .iter()
        .map(|row| row["id"].clone())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(ids.len(), rows.len(), "row ids must be unique");

    assert_eq!(
        sync.traces(&"with_skill".into()),
        vec![(greets["id"].as_str().unwrap().to_owned(), transcript)]
    );
    assert!(sync.traces(&"without_skill".into()).is_empty());
    let warnings = sync.warnings();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    assert!(warnings[0].starts_with("1 run(s) have no grading.json"));
    assert!(warnings[1].starts_with("4 run(s) have no agent trace"));

    // An ungraded run is a root without scores.
    let baseline = sync
        .experiment_rows(&"without_skill".into(), "exp-base", None)
        .unwrap();
    assert_eq!(baseline.len(), 5);
    assert!(rows_named(&baseline, "eval")[0].get("origin").is_none());
}

#[test]
fn benchmark_identities_are_stable_per_iteration() {
    let temp = tempfile::tempdir().unwrap();
    let dir = workspace(temp.path());
    let workspace = Workspace::read(&dir).unwrap();
    let options = PlanOptions::default();
    let first = BenchmarkSync::new(&workspace, &options, BTreeMap::new());
    let again = BenchmarkSync::new(&workspace, &options, BTreeMap::new());
    assert_eq!(first.run_key, again.run_key);
    let rows = |sync: &BenchmarkSync| {
        sync.experiment_rows(&"with_skill".into(), "exp", None)
            .unwrap()
            .into_iter()
            .map(|row| row["id"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(rows(&first), rows(&again));

    // A symlinked path to the iteration is the same sync.
    #[cfg(unix)]
    {
        let link = temp.path().join("linked-iteration");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        let linked = Workspace::read(&link).unwrap();
        let linked = BenchmarkSync::new(&linked, &options, BTreeMap::new());
        assert_eq!(first.run_key, linked.run_key);
        std::fs::remove_file(&link).unwrap();
    }

    // Regrading in another order updates each expectation's score.
    let grading = dir.join("pirate-greeting/with_skill/grading.json");
    let mut graded: Value = serde_json::from_slice(&std::fs::read(&grading).unwrap()).unwrap();
    graded["expectations"].as_array_mut().unwrap().reverse();
    write_json(&grading, &graded);
    let regraded = Workspace::read(&dir).unwrap();
    let regraded = BenchmarkSync::new(&regraded, &options, BTreeMap::new());
    let mut before = rows(&first);
    let mut after = rows(&regraded);
    before.sort_by_key(ToString::to_string);
    after.sort_by_key(ToString::to_string);
    assert_eq!(before, after);

    // Another iteration gets new experiments, but shares dataset records.
    let next = temp.path().join("demo-skill-workspace/iteration-3");
    std::fs::rename(&dir, &next).unwrap();
    let moved = Workspace::read(&next).unwrap();
    let later = BenchmarkSync::new(&moved, &options, BTreeMap::new());
    assert_ne!(first.run_key, later.run_key);
    assert_eq!(
        first.dataset_rows("ds").unwrap()[0]["id"],
        later.dataset_rows("ds").unwrap()[0]["id"]
    );

    let options = PlanOptions {
        experiment_prefix: Some("ci".into()),
        base_experiment: Some("main".into()),
        no_dataset: true,
        ..PlanOptions::default()
    };
    let custom = BenchmarkSync::new(&moved, &options, BTreeMap::new());
    assert!(custom
        .experiment_name("with_skill")
        .starts_with("ci · with skill · iteration-3 · "));
    assert_eq!(
        custom.base_experiment("with_skill").as_deref(),
        Some("main")
    );
    assert_eq!(custom.base_experiment("without_skill"), None);
    assert!(custom.dataset().unwrap().is_none());
}

fn run_eval_output() -> Value {
    json!({
        "skill_name": "demo-skill",
        "description": "Greets users like a pirate.",
        "results": [
            {"query": "say hi to me like a pirate would", "should_trigger": true,
             "trigger_rate": 0.6666666666666666, "triggers": 2, "runs": 3, "pass": true},
            {"query": "what's a good pirate movie", "should_trigger": false,
             "trigger_rate": 0.6666666666666666, "triggers": 2, "runs": 3, "pass": false},
            {"should_trigger": true}
        ],
        "summary": {"total": 2, "passed": 1, "failed": 1}
    })
}

#[test]
fn a_trigger_eval_is_one_experiment_with_a_row_per_query() {
    let bytes = serde_json::to_vec(&run_eval_output()).unwrap();
    let result = TriggerResult::parse(&bytes, Path::new("trigger.json")).unwrap();
    let options = PlanOptions::default();
    let sync = TriggerSync::new(&result, &options, &bytes);
    let experiments = sync.experiments().unwrap();
    assert_eq!(experiments.len(), 1);
    let key = &sync.run_key[..8];
    assert_eq!(experiments[0].name, format!("demo-skill · trigger · {key}"));
    assert_eq!(experiments[0].role, "trigger");
    assert_eq!(experiments[0].base_experiment, None);
    assert_eq!(
        experiments[0].metadata[METADATA_KEY]["description"],
        "Greets users like a pirate."
    );
    assert_eq!(
        sync.dataset().unwrap().unwrap().name,
        "claude-skill-trigger-eval · demo-skill"
    );

    let records = sync.dataset_rows("ds").unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[1]["expected"], false);

    let rows = sync.experiment_rows(&0, "exp", Some("ds")).unwrap();
    assert_eq!(rows.len(), 2);
    let hit = &rows[0];
    assert_eq!(
        hit["input"],
        json!({"query": "say hi to me like a pirate would"})
    );
    assert_eq!(hit["expected"], true);
    assert_eq!(hit["output"]["triggered"], true);
    assert_eq!(hit["scores"][PASSED_SCORE], 1.0);
    assert!((hit["scores"][ACCURACY_SCORE].as_f64().unwrap() - 2.0 / 3.0).abs() < 1e-9);
    assert_eq!(hit["origin"]["id"], records[0]["id"]);
    let miss = &rows[1];
    // It should not have triggered, but did two times in three.
    assert_eq!(miss["output"]["triggered"], true);
    assert_eq!(miss["expected"], false);
    assert_eq!(miss["scores"][PASSED_SCORE], 0.0);
    assert!((miss["scores"][ACCURACY_SCORE].as_f64().unwrap() - 1.0 / 3.0).abs() < 1e-9);
    assert!(sync.traces(&0).is_empty());
    assert_eq!(sync.warnings().len(), 1, "{:?}", sync.warnings());

    let options = PlanOptions {
        base_experiment: Some("main".into()),
        ..PlanOptions::default()
    };
    let compared = TriggerSync::new(&result, &options, &bytes);
    assert_eq!(
        compared.experiments().unwrap()[0]
            .base_experiment
            .as_deref(),
        Some("main")
    );
}

#[test]
fn a_trigger_loop_compares_each_description_to_the_original() {
    let train = |rate: f64| {
        json!([{"query": "say hi like a pirate", "should_trigger": true,
                "trigger_rate": rate, "triggers": 0, "runs": 3, "pass": rate >= 0.5}])
    };
    let document = json!({
        "exit_reason": "all_passed (iteration 2)",
        "original_description": "Pirate greetings.",
        "best_description": "Greets users like a pirate when asked.",
        "best_score": "1/1",
        "best_train_score": "1/1",
        "best_test_score": "1/1",
        "iterations_run": 2,
        "holdout": 0.4,
        "train_size": 1,
        "test_size": 1,
        "history": [
            {"iteration": 1, "description": "Pirate greetings.", "train_results": train(0.0),
             "test_results": [{"query": "talk like a pirate", "should_trigger": true,
                               "trigger_rate": 0.0, "pass": false}]},
            {"iteration": 2, "description": "Greets users like a pirate when asked.",
             "train_results": train(1.0), "test_results": null}
        ]
    });
    let bytes = serde_json::to_vec(&document).unwrap();
    let result = TriggerResult::parse(&bytes, Path::new("results.json")).unwrap();
    let options = PlanOptions::default();
    let sync = TriggerSync::new(&result, &options, &bytes);
    let experiments = sync.experiments().unwrap();
    let key = &sync.run_key[..8];
    assert_eq!(
        experiments
            .iter()
            .map(|experiment| (experiment.role.as_str(), experiment.name.as_str()))
            .collect::<Vec<_>>(),
        vec![
            (
                "iteration-1",
                format!("claude-skill-trigger-eval · trigger · iteration 1 · {key}").as_str()
            ),
            (
                "iteration-2",
                format!("claude-skill-trigger-eval · trigger · iteration 2 · {key}").as_str()
            ),
        ]
    );
    assert_eq!(
        experiments[1].base_experiment.as_deref(),
        Some(experiments[0].name.as_str())
    );
    let first = &experiments[0].metadata[METADATA_KEY];
    assert_eq!(first["original"], true);
    assert!(first.get("best").is_none());
    assert_eq!(first["summary"]["exit_reason"], "all_passed (iteration 2)");
    assert_eq!(experiments[1].metadata[METADATA_KEY]["best"], true);

    let rows = sync.experiment_rows(&0, "exp", None).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["metadata"][METADATA_KEY]["split"], "train");
    assert_eq!(rows[1]["metadata"][METADATA_KEY]["split"], "test");
    // The same query has the same dataset record in every iteration.
    assert_eq!(sync.dataset_rows("ds").unwrap().len(), 2);
    let later = sync.experiment_rows(&1, "exp", Some("ds")).unwrap();
    assert_eq!(later.len(), 1);
    assert_ne!(later[0]["id"], rows[0]["id"]);
    assert_eq!(later[0]["scores"][PASSED_SCORE], 1.0);
    // The loop does not name its skill.
    assert!(sync.warnings()[0].contains("--experiment-prefix"));

    // The prefix names the skill, so two skills' identical queries keep
    // their own dataset records and expectations.
    let named = |skill: &str| PlanOptions {
        experiment_prefix: Some(skill.into()),
        ..PlanOptions::default()
    };
    let (first, second) = (named("skill-a"), named("skill-b"));
    let first = TriggerSync::new(&result, &first, &bytes);
    let second = TriggerSync::new(&result, &second, &bytes);
    assert_eq!(
        first.dataset().unwrap().unwrap().name,
        "claude-skill-trigger-eval · skill-a"
    );
    assert_ne!(
        first.dataset_rows("ds").unwrap()[0]["id"],
        second.dataset_rows("ds").unwrap()[0]["id"]
    );
    assert!(first.warnings().is_empty(), "{:?}", first.warnings());
}

#[test]
fn an_unnamed_trigger_loop_needs_a_skill_or_dataset_before_login() {
    use clap::Parser;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: crate::plugin_eval::EvalArgs,
    }
    let temp = tempfile::tempdir().unwrap();
    let results = temp.path().join("loop/2026-12-01_103000");
    write_json(
        &results.join(TRIGGER_RESULTS_FILE),
        &json!({"history": [{"iteration": 1, "train_results": [
            {"query": "say hi like a pirate", "should_trigger": true}]}]}),
    );
    let read = |extra: &[&str]| {
        let mut argv = vec!["bt", "claude", "--from", results.to_str().unwrap()];
        argv.extend(extra);
        Cli::try_parse_from(argv).unwrap().args.read_from()
    };
    let error = read(&[]).err().unwrap().to_string();
    assert!(error.contains("--experiment-prefix"), "{error}");
    for extra in [
        &["--experiment-prefix", "demo-skill"][..],
        &["--dataset", "pirate-queries"],
        &["--no-dataset"],
    ] {
        assert!(matches!(
            read(extra).unwrap(),
            Some(Document::SkillTrigger(_))
        ));
    }
}

#[test]
fn from_detects_each_result_kind() {
    let temp = tempfile::tempdir().unwrap();
    let iteration = workspace(temp.path());
    for path in [iteration.clone(), iteration.join(BENCHMARK_FILE)] {
        assert!(matches!(
            Document::read(&path).unwrap(),
            Document::SkillBenchmark(_)
        ));
    }
    let error = Document::read(iteration.parent().unwrap())
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("skill-creator workspace") && error.contains("iteration-2"),
        "{error}"
    );

    let trigger = temp.path().join("trigger.json");
    write_json(&trigger, &run_eval_output());
    assert!(matches!(
        Document::read(&trigger).unwrap(),
        Document::SkillTrigger(_)
    ));
    let results_dir = temp.path().join("loop/2026-12-01_103000");
    write_json(
        &results_dir.join(TRIGGER_RESULTS_FILE),
        &json!({"history": []}),
    );
    assert!(matches!(
        Document::read(&results_dir).unwrap(),
        Document::SkillTrigger(_)
    ));

    let plugin = temp.path().join("plugin/aggregate-result.json");
    write_json(&plugin, &json!({"schemaVersion": 1, "cases": []}));
    for path in [plugin.clone(), plugin.parent().unwrap().to_path_buf()] {
        assert!(matches!(
            Document::read(&path).unwrap(),
            Document::Plugin(_)
        ));
    }

    for missing in [
        iteration.join("missing").join(BENCHMARK_FILE),
        temp.path().join("missing.json"),
    ] {
        let error = Document::read(&missing).err().unwrap().to_string();
        assert!(error.contains("does not exist"), "{error}");
    }

    let other = temp.path().join("other.json");
    write_json(&other, &json!({"hello": "world"}));
    assert!(Document::read(&other).is_err());
    let empty = temp.path().join("empty");
    std::fs::create_dir_all(&empty).unwrap();
    let error = Document::read(&empty).err().unwrap().to_string();
    assert!(
        error.contains("contains no aggregate-result.json"),
        "{error}"
    );
}

mod backend {
    use super::*;
    use crate::client::HostInfo;
    use crate::plugin_eval::sync;
    use crate::transcript_import::ImportTarget;
    use crate::wire::{BackendAuth, SessionRoute};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    #[tokio::test]
    async fn benchmark_sync_registers_a_baseline_and_writes_rows() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/project/register"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"project": {"id": "project-1", "name": "Skills"}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/dataset/register"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "project": {"id": "project-1"},
                "dataset": {"id": "dataset-1", "name": "claude-skill-eval · demo-skill"}
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/experiment/register"))
            .respond_with(|request: &Request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                let name = body["experiment_name"].as_str().unwrap().to_owned();
                let id = if name.contains("without skill") {
                    "exp-base"
                } else {
                    "exp-with"
                };
                ResponseTemplate::new(200).set_body_json(json!({
                    "project": {"id": "project-1"},
                    "experiment": {"id": id, "name": name}
                }))
            })
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/logs3"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let temp = tempfile::tempdir().unwrap();
        let workspace = Workspace::read(&workspace(temp.path())).unwrap();
        let options = PlanOptions::default();
        let source = BenchmarkSync::new(&workspace, &options, BTreeMap::new());
        let target = sync::SyncTarget {
            auth: BackendAuth {
                token: "token".into(),
                api_url: Some(server.uri()),
                app_url: Some(server.uri()),
                org_name: Some("Acme".into()),
                org_id: None,
            },
            project: sync::ProjectSelection::Name("Skills".into()),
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
        let summary = sync::sync_result(&source, &workspace.dir, target)
            .await
            .unwrap();
        assert_eq!(summary.kind, "skill-creator benchmark");
        assert_eq!(
            summary
                .experiments
                .iter()
                .map(|experiment| experiment.arm.as_str())
                .collect::<Vec<_>>(),
            vec!["without_skill", "with_skill"]
        );
        assert_eq!(summary.rows, 15);
        assert_eq!(summary.traces_imported, 0);
        let rendered = summary.render_human();
        assert!(
            rendered.starts_with("Synced skill-creator benchmark results from "),
            "{rendered}"
        );
        assert!(rendered.contains("Experiment (with skill): demo-skill · with skill"));
        let json = serde_json::to_value(&summary).unwrap();
        assert_eq!(json["experiments"][1]["arm"], "with_skill");
        assert!(json["experiments"][1].get("label").is_none());

        let requests = server.received_requests().await.unwrap();
        let experiments = requests
            .iter()
            .filter(|request| request.url.path() == "/api/experiment/register")
            .map(|request| serde_json::from_slice::<Value>(&request.body).unwrap())
            .collect::<Vec<_>>();
        assert!(experiments[0].get("base_experiment").is_none());
        assert_eq!(
            experiments[1]["base_experiment"],
            experiments[0]["experiment_name"]
        );
        assert_eq!(experiments[1]["dataset_id"], "dataset-1");
    }
}
