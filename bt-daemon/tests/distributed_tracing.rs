#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Integration test assertions and fixtures fail immediately on unexpected values."
)]

//! Deterministic cross-agent linkage through the complete daemon pipeline.
//!
//! These tests intentionally use native agent envelopes rather than invoking
//! installed coding-agent binaries. That keeps the complete 4x4 compatibility
//! matrix in the ordinary test suite while still exercising IPC, journaling,
//! translation, automatic routing, and sink configuration.

#[path = "support/journal_store.rs"]
mod journal_store;
mod support;

use async_trait::async_trait;
use braintrust_sdk_rust::{SpanComponents, SpanObjectType};
use bt_daemon::wire::{AuthSelection, BackendAuth, Envelope, SessionConfig, TraceDestination};
use bt_daemon::{
    flush_session, forward_envelope, run_serve, run_status, shutdown_daemon, AuthLease,
    AuthProvider, AuthResolveReason, HostInfo, Registry, ServeArgs, ServeOptions, Sink,
    SinkFactory, SpanOp, SpanRow, SpanType, StatusArgs,
};
use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use support::distributed::{AgentKind, DistributedFixtures, ProcessTree};

#[derive(Default)]
struct RecordedSession {
    source: String,
    configs: Mutex<Vec<SessionConfig>>,
    ops: Mutex<Vec<SpanOp>>,
}

#[derive(Default)]
struct RecordingSinkFactory {
    sessions: Mutex<HashMap<String, Arc<RecordedSession>>>,
}

impl RecordingSinkFactory {
    #[track_caller]
    fn session(&self, session_id: &str) -> Arc<RecordedSession> {
        self.sessions
            .lock()
            .unwrap()
            .get(session_id)
            .unwrap_or_else(|| panic!("no sink created for session {session_id}"))
            .clone()
    }
}

impl SinkFactory for RecordingSinkFactory {
    fn create(&self, session_id: &str, source: &str) -> anyhow::Result<Box<dyn Sink>> {
        // Reopening a delivery sink must preserve events already accepted before
        // a daemon restart, just as the destination does.
        let record = self
            .sessions
            .lock()
            .unwrap()
            .entry(session_id.into())
            .or_insert_with(|| {
                Arc::new(RecordedSession {
                    source: source.into(),
                    ..RecordedSession::default()
                })
            })
            .clone();
        Ok(Box::new(RecordingSink { record }))
    }
}

struct RecordingSink {
    record: Arc<RecordedSession>,
}

#[async_trait]
impl Sink for RecordingSink {
    fn configure(&mut self, config: &SessionConfig) {
        self.record.configs.lock().unwrap().push(config.clone());
    }

    async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
        self.record.ops.lock().unwrap().extend_from_slice(ops);
        Ok(ops.len() as u64)
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
}

struct TestAuthProvider;

#[async_trait]
impl AuthProvider for TestAuthProvider {
    async fn resolve(
        &self,
        selection: &AuthSelection,
        _reason: AuthResolveReason,
    ) -> anyhow::Result<AuthLease> {
        Ok(AuthLease {
            selection: selection.clone().canonicalized()?,
            auth: BackendAuth {
                token: "test-token".into(),
                api_url: Some("http://127.0.0.1.invalid".into()),
                app_url: Some("http://127.0.0.1.invalid".into()),
                org_name: Some(selection.org_name.clone().unwrap_or_else(|| "test".into())),
                org_id: Some("test-org".into()),
            },
            expires_at_ms: None,
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_instrumented_parent_child_agent_pair_shares_one_trace() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let mut pair_index = 0_u32;

    for parent_kind in AgentKind::ALL {
        for child_kind in AgentKind::ALL {
            pair_index += 1;
            let label = format!("{}-to-{}", parent_kind.label(), child_kind.label());
            let parent_session = format!("parent-{label}");
            let child_session = format!("child-{label}");
            let call_id = format!("call-{label}");
            let delegated_prompt = format!("LINK_PROMPT_{label}");
            let child_output = format!("LINK_OUTPUT_{label}");
            let base_pid = 1_000 + pair_index * 10;
            let parent_tree = ProcessTree::root(base_pid);
            let child_tree = ProcessTree::child(base_pid + 2, base_pid + 1, &parent_tree);
            let base_ts = 1_700_000_000_000 + i64::from(pair_index) * 1_000;

            forward_all(
                &mut fixtures.start_turn(
                    parent_kind,
                    &parent_session,
                    &parent_tree,
                    "Delegate the marked task.",
                    base_ts,
                ),
                &socket,
                &host,
            )
            .await;
            forward(
                fixtures.open_tool(
                    parent_kind,
                    &parent_session,
                    &parent_tree,
                    &call_id,
                    &delegated_prompt,
                    base_ts + 10,
                ),
                &socket,
                &host,
            )
            .await;

            // The child starts immediately after the journal-only start-tool
            // hook. Daemon ingress orders the parent's correlation update
            // before resolving the child; hook execution does not wait for it.
            forward_all(
                &mut fixtures.start_turn(
                    child_kind,
                    &child_session,
                    &child_tree,
                    &delegated_prompt,
                    base_ts + 20,
                ),
                &socket,
                &host,
            )
            .await;
            forward(
                fixtures.close_session(
                    child_kind,
                    &child_session,
                    &child_tree,
                    &child_output,
                    base_ts + 30,
                ),
                &socket,
                &host,
            )
            .await;
            forward(
                fixtures.close_tool(
                    parent_kind,
                    &parent_session,
                    &parent_tree,
                    &call_id,
                    &delegated_prompt,
                    &child_output,
                    base_ts + 40,
                ),
                &socket,
                &host,
            )
            .await;
            forward(
                fixtures.close_session(
                    parent_kind,
                    &parent_session,
                    &parent_tree,
                    "Parent complete",
                    base_ts + 50,
                ),
                &socket,
                &host,
            )
            .await;

            flush(&child_session, &socket).await;
            flush(&parent_session, &socket).await;
            assert_pair_linked(recording.as_ref(), &parent_session, &child_session, &label);
        }
    }

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_agent_pair_links_when_the_daemon_restarts_between_spawn_and_child_start() {
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let mut pair_index = 0_u32;

    for parent_kind in AgentKind::ALL {
        for child_kind in AgentKind::ALL {
            pair_index += 1;
            let tmp = tempfile::tempdir().unwrap();
            let data_dir = tmp.path().join("data");
            let socket = test_endpoint(tmp.path());
            let recording = Arc::new(RecordingSinkFactory::default());
            let label = format!("restart-{}-to-{}", parent_kind.label(), child_kind.label());
            let parent_session = format!("parent-{label}");
            let child_session = format!("child-{label}");
            let call_id = format!("call-{label}");
            let delegated_prompt = format!("DURABLE_LINK_PROMPT_{label}");
            let base_pid = 30_000 + pair_index * 10;
            let parent_tree = ProcessTree::root(base_pid);
            let child_tree = ProcessTree::child(base_pid + 2, base_pid + 1, &parent_tree);
            let base_ts = 1_702_000_000_000 + i64::from(pair_index) * 1_000;

            let first = spawn_daemon(socket.clone(), data_dir.clone(), recording.clone()).await;
            forward_all(
                &mut fixtures.start_turn(
                    parent_kind,
                    &parent_session,
                    &parent_tree,
                    "Delegate across a daemon restart.",
                    base_ts,
                ),
                &socket,
                &host,
            )
            .await;
            forward(
                fixtures.open_tool(
                    parent_kind,
                    &parent_session,
                    &parent_tree,
                    &call_id,
                    &delegated_prompt,
                    base_ts + 10,
                ),
                &socket,
                &host,
            )
            .await;

            // Hook capture guarantees only durable journaling. This explicit
            // daemon barrier makes the derived snapshot observable to the
            // restart assertion below.
            flush(&parent_session, &socket).await;

            let parent_snapshot_dir = data_dir.join("correlation").join("parents");
            let mut snapshots = tokio::fs::read_dir(&parent_snapshot_dir).await.unwrap();
            let snapshot = snapshots
                .next_entry()
                .await
                .unwrap()
                .expect("active snapshot");
            let bytes = tokio::fs::read(snapshot.path()).await.unwrap();
            let serialized = String::from_utf8(bytes).unwrap();
            assert!(!serialized.contains(&delegated_prompt));
            assert!(!serialized.contains("test-token"));

            shutdown_daemon(&socket).await.unwrap();
            first.await.unwrap();

            let second = spawn_daemon(socket.clone(), data_dir, recording.clone()).await;
            forward_all(
                &mut fixtures.start_turn(
                    child_kind,
                    &child_session,
                    &child_tree,
                    &delegated_prompt,
                    base_ts + 20,
                ),
                &socket,
                &host,
            )
            .await;
            forward(
                fixtures.close_session(
                    child_kind,
                    &child_session,
                    &child_tree,
                    "Child completed after daemon restart.",
                    base_ts + 30,
                ),
                &socket,
                &host,
            )
            .await;
            flush(&child_session, &socket).await;
            assert_pair_linked(recording.as_ref(), &parent_session, &child_session, &label);

            shutdown_daemon(&socket).await.unwrap();
            second.await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_recursive_hierarchy_survives_a_restart_at_every_spawn_boundary() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let recording = Arc::new(RecordingSinkFactory::default());
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let kinds = AgentKind::ALL;
    let sessions = [
        "durable-recursive-claude",
        "durable-recursive-codex",
        "durable-recursive-pi",
        "durable-recursive-opencode",
    ];
    let prompts = [
        "durable recursive level one",
        "durable recursive level two",
        "durable recursive level three",
    ];
    let trees = [
        ProcessTree::root(35_000),
        ProcessTree::child(35_002, 35_001, &ProcessTree::root(35_000)),
        ProcessTree::child(
            35_004,
            35_003,
            &ProcessTree::child(35_002, 35_001, &ProcessTree::root(35_000)),
        ),
        ProcessTree::child(
            35_006,
            35_005,
            &ProcessTree::child(
                35_004,
                35_003,
                &ProcessTree::child(35_002, 35_001, &ProcessTree::root(35_000)),
            ),
        ),
    ];
    let mut fixtures = DistributedFixtures::new();

    for level in 0..kinds.len() {
        let daemon = spawn_daemon(socket.clone(), data_dir.clone(), recording.clone()).await;
        let prompt = if level == 0 {
            "begin durable recursive hierarchy"
        } else {
            prompts[level - 1]
        };
        forward_all(
            &mut fixtures.start_turn(
                kinds[level],
                sessions[level],
                &trees[level],
                prompt,
                1_704_000_000_000 + level as i64 * 100,
            ),
            &socket,
            &host,
        )
        .await;
        if level < prompts.len() {
            forward(
                fixtures.open_tool(
                    kinds[level],
                    sessions[level],
                    &trees[level],
                    &format!("durable-recursive-call-{level}"),
                    prompts[level],
                    1_704_000_000_010 + level as i64 * 100,
                ),
                &socket,
                &host,
            )
            .await;
        } else {
            forward(
                fixtures.close_session(
                    kinds[level],
                    sessions[level],
                    &trees[level],
                    "deepest child complete",
                    1_704_000_000_010 + level as i64 * 100,
                ),
                &socket,
                &host,
            )
            .await;
            flush(sessions[level], &socket).await;
        }
        shutdown_daemon(&socket).await.unwrap();
        daemon.await.unwrap();
    }

    let root = recording.session(sessions[0]);
    let root_id = session_root(&inserted_rows(&root), sessions[0], "durable recursive root")
        .root_span_id
        .clone();
    for level in 0..prompts.len() {
        let parent = recording.session(sessions[level]);
        let tool = inserted_rows(&parent)
            .into_iter()
            .find(|row| {
                row.span_type == SpanType::Tool
                    && row
                        .input
                        .as_ref()
                        .is_some_and(|input| input.to_string().contains(prompts[level]))
            })
            .unwrap_or_else(|| panic!("durable recursive level {level}: missing tool"));
        let child = recording.session(sessions[level + 1]);
        let child_root = session_root(
            &inserted_rows(&child),
            sessions[level + 1],
            "durable recursive child",
        )
        .clone();
        assert_eq!(child_root.parent_span_ids, vec![tool.span_id.clone()]);
        let configs = child.configs.lock().unwrap();
        let components = configs
            .iter()
            .find_map(|config| match &config.destination {
                Some(TraceDestination::ParentSpan { components }) => Some(components),
                _ => None,
            })
            .unwrap_or_else(|| panic!("durable recursive level {level}: child not attached"));
        assert_eq!(
            components.span_id.as_ref().map(|id| id.as_str()),
            Some(tool.span_id.as_str())
        );
        assert_eq!(
            components.root_span_id.as_ref().map(|id| id.as_str()),
            Some(root_id.as_str())
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinctive_tool_text_still_attaches_to_the_known_session() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(9_000);
    let child_tree = ProcessTree::child(9_002, 9_001, &parent_tree);
    let parent_session = "concurrent-parent";
    let child_session = "concurrent-child";
    let first_prompt = "inspect the unrelated alpha candidate carefully";
    let selected_prompt = "bash beta-task.sh to inspect the selected beta candidate carefully";

    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            parent_session,
            &parent_tree,
            "Run two delegated tasks.",
            1_700_100_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            parent_session,
            &parent_tree,
            "call-alpha",
            first_prompt,
            1_700_100_000_010,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            parent_session,
            &parent_tree,
            "call-beta",
            selected_prompt,
            1_700_100_000_011,
        ),
        &socket,
        &host,
    )
    .await;

    // Distinctive tool text cannot prove which concurrent tool spawned the child.
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Pi,
            child_session,
            &child_tree,
            selected_prompt,
            1_700_100_000_020,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.close_session(
            AgentKind::Pi,
            child_session,
            &child_tree,
            "selected beta complete",
            1_700_100_000_030,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.close_tool(
            AgentKind::Claude,
            parent_session,
            &parent_tree,
            "call-alpha",
            first_prompt,
            "alpha complete",
            1_700_100_000_040,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.close_tool(
            AgentKind::Claude,
            parent_session,
            &parent_tree,
            "call-beta",
            selected_prompt,
            "beta complete",
            1_700_100_000_041,
        ),
        &socket,
        &host,
    )
    .await;
    flush(child_session, &socket).await;
    flush(parent_session, &socket).await;

    assert_attached_to_session(recording.as_ref(), parent_session, child_session);

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_agents_link_recursively_through_every_generation() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let kinds = [
        AgentKind::Claude,
        AgentKind::Codex,
        AgentKind::Pi,
        AgentKind::OpenCode,
    ];
    let sessions = [
        "recursive-claude",
        "recursive-codex",
        "recursive-pi",
        "recursive-opencode",
    ];
    let prompts = [
        "delegate recursive level one",
        "delegate recursive level two",
        "delegate recursive level three",
    ];
    let trees = [
        ProcessTree::root(11_000),
        ProcessTree::child(11_002, 11_001, &ProcessTree::root(11_000)),
        ProcessTree::child(
            11_004,
            11_003,
            &ProcessTree::child(11_002, 11_001, &ProcessTree::root(11_000)),
        ),
        ProcessTree::child(
            11_006,
            11_005,
            &ProcessTree::child(
                11_004,
                11_003,
                &ProcessTree::child(11_002, 11_001, &ProcessTree::root(11_000)),
            ),
        ),
    ];

    forward_all(
        &mut fixtures.start_turn(
            kinds[0],
            sessions[0],
            &trees[0],
            "start recursive work",
            1_700_200_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    for level in 0..3 {
        forward(
            fixtures.open_tool(
                kinds[level],
                sessions[level],
                &trees[level],
                &format!("recursive-call-{level}"),
                prompts[level],
                1_700_200_000_010 + level as i64 * 20,
            ),
            &socket,
            &host,
        )
        .await;
        forward_all(
            &mut fixtures.start_turn(
                kinds[level + 1],
                sessions[level + 1],
                &trees[level + 1],
                prompts[level],
                1_700_200_000_020 + level as i64 * 20,
            ),
            &socket,
            &host,
        )
        .await;
    }

    forward(
        fixtures.close_session(
            kinds[3],
            sessions[3],
            &trees[3],
            "leaf complete",
            1_700_200_000_100,
        ),
        &socket,
        &host,
    )
    .await;
    for level in (0..3).rev() {
        forward(
            fixtures.close_tool(
                kinds[level],
                sessions[level],
                &trees[level],
                &format!("recursive-call-{level}"),
                prompts[level],
                "child complete",
                1_700_200_000_110 + (2 - level) as i64 * 20,
            ),
            &socket,
            &host,
        )
        .await;
        forward(
            fixtures.close_session(
                kinds[level],
                sessions[level],
                &trees[level],
                "level complete",
                1_700_200_000_120 + (2 - level) as i64 * 20,
            ),
            &socket,
            &host,
        )
        .await;
    }
    for session in sessions {
        flush(session, &socket).await;
    }

    let root_record = recording.session(sessions[0]);
    let root_id = session_root(&inserted_rows(&root_record), sessions[0], "recursive root")
        .root_span_id
        .clone();
    for level in 0..3 {
        let parent = recording.session(sessions[level]);
        let child = recording.session(sessions[level + 1]);
        let tool = inserted_rows(&parent)
            .into_iter()
            .find(|row| row.span_type == SpanType::Tool)
            .unwrap_or_else(|| panic!("recursive level {level}: missing tool"));
        let child_root = session_root(
            &inserted_rows(&child),
            sessions[level + 1],
            "recursive child",
        )
        .clone();
        assert_eq!(child_root.parent_span_ids, vec![tool.span_id.clone()]);
        let configs = child.configs.lock().unwrap();
        let components = configs
            .iter()
            .find_map(|config| match &config.destination {
                Some(TraceDestination::ParentSpan { components }) => Some(components),
                _ => None,
            })
            .unwrap_or_else(|| panic!("recursive level {level}: child not attached"));
        assert_eq!(
            components.span_id.as_ref().map(|id| id.as_str()),
            Some(tool.span_id.as_str())
        );
        assert_eq!(
            components.root_span_id.as_ref().map(|id| id.as_str()),
            Some(root_id.as_str())
        );
    }

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indistinguishable_concurrent_tools_attach_to_the_known_session() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(12_000);
    let child_tree = ProcessTree::child(12_002, 12_001, &parent_tree);
    let prompt = "the exact same delegated task for both candidates";

    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "ambiguous-parent",
            &parent_tree,
            "delegate twice",
            1_700_300_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    for call in ["ambiguous-a", "ambiguous-b"] {
        forward(
            fixtures.open_tool(
                AgentKind::Claude,
                "ambiguous-parent",
                &parent_tree,
                call,
                prompt,
                1_700_300_000_010,
            ),
            &socket,
            &host,
        )
        .await;
    }
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Pi,
            "ambiguous-child",
            &child_tree,
            prompt,
            1_700_300_000_020,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.close_session(
            AgentKind::Pi,
            "ambiguous-child",
            &child_tree,
            "done",
            1_700_300_000_030,
        ),
        &socket,
        &host,
    )
    .await;
    for call in ["ambiguous-a", "ambiguous-b"] {
        forward(
            fixtures.close_tool(
                AgentKind::Claude,
                "ambiguous-parent",
                &parent_tree,
                call,
                prompt,
                "same indistinguishable output",
                1_700_300_000_040,
            ),
            &socket,
            &host,
        )
        .await;
    }
    flush("ambiguous-child", &socket).await;

    flush("ambiguous-parent", &socket).await;
    assert_attached_to_session(recording.as_ref(), "ambiguous-parent", "ambiguous-child");

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resolved_child_link_survives_daemon_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let first_recording = Arc::new(RecordingSinkFactory::default());
    let first_daemon =
        spawn_daemon(socket.clone(), data_dir.clone(), first_recording.clone()).await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(13_000);
    let child_tree = ProcessTree::child(13_002, 13_001, &parent_tree);
    let prompt = "persist this exact distributed child link";

    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "restart-parent",
            &parent_tree,
            "delegate",
            1_700_400_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "restart-parent",
            &parent_tree,
            "restart-call",
            prompt,
            1_700_400_000_010,
        ),
        &socket,
        &host,
    )
    .await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Pi,
            "restart-child",
            &child_tree,
            prompt,
            1_700_400_000_020,
        ),
        &socket,
        &host,
    )
    .await;
    flush("restart-child", &socket).await;
    shutdown_daemon(&socket).await.unwrap();
    first_daemon.await.unwrap();

    let second_recording = Arc::new(RecordingSinkFactory::default());
    let second_daemon = spawn_daemon(socket.clone(), data_dir, second_recording.clone()).await;
    forward(
        fixtures.close_session(
            AgentKind::Pi,
            "restart-child",
            &child_tree,
            "complete after restart",
            1_700_400_000_030,
        ),
        &socket,
        &host,
    )
    .await;
    flush("restart-child", &socket).await;

    let child = second_recording.session("restart-child");
    assert!(child.configs.lock().unwrap().iter().any(|config| matches!(
        config.destination,
        Some(TraceDestination::ParentSpan { .. })
    )));
    shutdown_daemon(&socket).await.unwrap();
    second_daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_fallback_survives_daemon_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let parent_tree = ProcessTree::root(14_000);
    let child_tree = ProcessTree::child(14_002, 14_001, &parent_tree);
    let selected = "select durable beta evidence after restart";
    let mut fixtures = DistributedFixtures::new();

    let first_recording = Arc::new(RecordingSinkFactory::default());
    let first_daemon =
        spawn_daemon(socket.clone(), data_dir.clone(), first_recording.clone()).await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "pending-parent",
            &parent_tree,
            "delegate twice",
            1_700_500_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    for (call, prompt) in [
        ("pending-alpha", "unrelated durable alpha evidence"),
        ("pending-beta", selected),
    ] {
        forward(
            fixtures.open_tool(
                AgentKind::Claude,
                "pending-parent",
                &parent_tree,
                call,
                prompt,
                1_700_500_000_010,
            ),
            &socket,
            &host,
        )
        .await;
    }
    let mut child_start = fixtures.start_turn(
        AgentKind::Pi,
        "pending-child",
        &child_tree,
        selected,
        1_700_500_000_020,
    );
    forward(child_start.remove(0), &socket, &host).await;
    flush("pending-child", &socket).await;
    // Correlation is decided before work arrives, but the empty child's root
    // is still a candidate rather than a sink delivery.
    assert!(!first_recording
        .sessions
        .lock()
        .unwrap()
        .contains_key("pending-child"));
    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: Some("pending-child".into()),
    })
    .await
    .unwrap()
    .unwrap();
    assert!(status
        .sessions
        .iter()
        .any(|session| session.route.as_ref().is_some_and(|route| {
            matches!(route.destination, Some(TraceDestination::ParentSpan { .. }))
        })));
    shutdown_daemon(&socket).await.unwrap();
    first_daemon.await.unwrap();

    let second_recording = Arc::new(RecordingSinkFactory::default());
    let second_daemon = spawn_daemon(socket.clone(), data_dir, second_recording.clone()).await;
    // No parent event is sent after restart. The decided session attachment
    // must be reused even though the old tools are no longer in this process.
    forward(child_start.remove(0), &socket, &host).await;
    forward(
        fixtures.close_session(
            AgentKind::Pi,
            "pending-child",
            &child_tree,
            "resolved",
            1_700_500_000_040,
        ),
        &socket,
        &host,
    )
    .await;
    flush("pending-child", &socket).await;
    let parent_rows = inserted_rows(&first_recording.session("pending-parent"));
    let root = session_root(&parent_rows, "pending-parent", "durable session parent");
    let child = second_recording.session("pending-child");
    assert!(child
        .configs
        .lock()
        .unwrap()
        .iter()
        .any(|config| match &config.destination {
            Some(TraceDestination::ParentSpan { components }) =>
                components.span_id.as_ref().map(|id| id.as_str()) == Some(root.span_id.as_str()),
            _ => false,
        }));

    shutdown_daemon(&socket).await.unwrap();
    second_daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completed_tools_are_not_resurrected_after_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let recording = Arc::new(RecordingSinkFactory::default());
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(34_000);
    let prompt = "completed snapshot must be removed";

    let first = spawn_daemon(socket.clone(), data_dir.clone(), recording.clone()).await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "closed-restart-parent",
            &parent_tree,
            "delegate",
            1_703_000_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "closed-restart-parent",
            &parent_tree,
            "closed-restart-call",
            prompt,
            1_703_000_000_010,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.close_tool(
            AgentKind::Claude,
            "closed-restart-parent",
            &parent_tree,
            "closed-restart-call",
            prompt,
            "done",
            1_703_000_000_020,
        ),
        &socket,
        &host,
    )
    .await;
    shutdown_daemon(&socket).await.unwrap();
    first.await.unwrap();

    let second = spawn_daemon(socket.clone(), data_dir, recording.clone()).await;
    for (index, reused_pid) in [false, true].into_iter().enumerate() {
        let child_session = format!("closed-restart-child-{index}");
        let child_tree = ProcessTree::child(34_010 + index as u32, 34_001, &parent_tree);
        let mut events = fixtures.start_turn(
            AgentKind::Pi,
            &child_session,
            &child_tree,
            prompt,
            1_703_000_000_030 + index as i64,
        );
        if reused_pid {
            for event in &mut events {
                for process in &mut event.capture.as_mut().unwrap().process_chain {
                    if process.pid == parent_tree.agent.pid {
                        process.start_time_secs += 1;
                    }
                }
            }
        }
        forward_all(&mut events, &socket, &host).await;
        forward(
            fixtures.close_session(
                AgentKind::Pi,
                &child_session,
                &child_tree,
                "standalone",
                1_703_000_000_040 + index as i64,
            ),
            &socket,
            &host,
        )
        .await;
        flush(&child_session, &socket).await;
        if reused_pid {
            let child = recording.session(&child_session);
            assert!(child.configs.lock().unwrap().iter().all(|config| !matches!(
                config.destination,
                Some(TraceDestination::ParentSpan { .. })
            )));
        } else {
            assert_attached_to_session(recording.as_ref(), "closed-restart-parent", &child_session);
        }
    }

    shutdown_daemon(&socket).await.unwrap();
    second.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_tool_transition_snapshot_fails_safe_after_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let recording = Arc::new(RecordingSinkFactory::default());
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(34_100);
    let child_tree = ProcessTree::child(34_102, 34_101, &parent_tree);
    let prompt = "dirty transition must never resurrect a parent";

    let first = spawn_daemon(socket.clone(), data_dir.clone(), recording.clone()).await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "dirty-restart-parent",
            &parent_tree,
            "delegate",
            1_703_100_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "dirty-restart-parent",
            &parent_tree,
            "dirty-restart-call",
            prompt,
            1_703_100_000_010,
        ),
        &socket,
        &host,
    )
    .await;
    shutdown_daemon(&socket).await.unwrap();
    first.await.unwrap();

    let parent_dir = data_dir.join("correlation").join("parents");
    let mut entries = tokio::fs::read_dir(parent_dir).await.unwrap();
    let path = entries.next_entry().await.unwrap().unwrap().path();
    let mut snapshot: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
    snapshot["dirty"] = serde_json::Value::Bool(true);
    tokio::fs::write(&path, serde_json::to_vec(&snapshot).unwrap())
        .await
        .unwrap();

    let second = spawn_daemon(socket.clone(), data_dir, recording.clone()).await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Pi,
            "dirty-restart-child",
            &child_tree,
            prompt,
            1_703_100_000_020,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.close_session(
            AgentKind::Pi,
            "dirty-restart-child",
            &child_tree,
            "standalone",
            1_703_100_000_030,
        ),
        &socket,
        &host,
    )
    .await;
    flush("dirty-restart-child", &socket).await;
    let child = recording.session("dirty-restart-child");
    assert!(child.configs.lock().unwrap().iter().all(|config| !matches!(
        config.destination,
        Some(TraceDestination::ParentSpan { .. })
    )));

    shutdown_daemon(&socket).await.unwrap();
    second.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_active_parent_snapshot_is_ignored() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let parent_dir = data_dir.join("correlation").join("parents");
    tokio::fs::create_dir_all(&parent_dir).await.unwrap();
    tokio::fs::write(parent_dir.join("corrupt.json"), b"{not-json")
        .await
        .unwrap();
    let socket = test_endpoint(tmp.path());
    let recording = Arc::new(RecordingSinkFactory::default());
    let daemon = spawn_daemon(socket.clone(), data_dir, recording).await;

    assert!(run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: None,
    })
    .await
    .unwrap()
    .is_some());

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_parent_snapshot_does_not_pin_an_otherwise_idle_daemon() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let recording = Arc::new(RecordingSinkFactory::default());
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(36_000);

    let first = spawn_daemon(socket.clone(), data_dir.clone(), recording).await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "idle-restored-parent",
            &parent_tree,
            "delegate before restart",
            1_705_000_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "idle-restored-parent",
            &parent_tree,
            "idle-restored-call",
            "child may arrive after restart",
            1_705_000_000_010,
        ),
        &socket,
        &host,
    )
    .await;
    shutdown_daemon(&socket).await.unwrap();
    first.await.unwrap();

    let second = spawn_daemon_with_timeouts(
        socket,
        data_dir,
        Arc::new(RecordingSinkFactory::default()),
        1,
        1,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(4), second)
        .await
        .expect("restored snapshot pinned idle daemon")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ipc_initialize_pid_is_captured_without_hook_metadata() {
    let (socket, daemon, _recording, tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let mut event = fixtures
        .start_turn(
            AgentKind::Claude,
            "automatic-process-capture",
            &ProcessTree::root(15_000),
            "capture automatically",
            1_700_600_000_000,
        )
        .remove(0);
    event.capture = None;
    forward(event, &socket, &host).await;
    flush("automatic-process-capture", &socket).await;
    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();

    let row = journal_store::identity(
        &tmp.path().join("data"),
        "claude-code",
        "automatic-process-capture",
    );
    let chain = row
        .pointer("/capture/process_chain")
        .and_then(serde_json::Value::as_array)
        .expect("daemon-added process ancestry in journal");
    assert_eq!(
        chain.first().and_then(|process| process.get("pid")),
        Some(&serde_json::json!(std::process::id()))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completed_tools_are_not_candidates_for_later_children() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();

    for (index, kind) in AgentKind::ALL.into_iter().enumerate() {
        let pid = 16_000 + index as u32 * 10;
        let parent_tree = ProcessTree::root(pid);
        let child_tree = ProcessTree::child(pid + 2, pid + 1, &parent_tree);
        let parent_session = format!("closed-parent-{}", kind.label());
        let child_session = format!("after-close-child-{}", kind.label());
        let prompt = format!("already completed prompt for {}", kind.label());
        let ts = 1_700_700_000_000 + index as i64 * 100;
        forward_all(
            &mut fixtures.start_turn(kind, &parent_session, &parent_tree, "run once", ts),
            &socket,
            &host,
        )
        .await;
        forward(
            fixtures.open_tool(
                kind,
                &parent_session,
                &parent_tree,
                "closed-call",
                &prompt,
                ts + 10,
            ),
            &socket,
            &host,
        )
        .await;
        forward(
            fixtures.close_tool(
                kind,
                &parent_session,
                &parent_tree,
                "closed-call",
                &prompt,
                "done",
                ts + 20,
            ),
            &socket,
            &host,
        )
        .await;
        forward_all(
            &mut fixtures.start_turn(AgentKind::Pi, &child_session, &child_tree, &prompt, ts + 30),
            &socket,
            &host,
        )
        .await;
        forward(
            fixtures.close_session(
                AgentKind::Pi,
                &child_session,
                &child_tree,
                "standalone",
                ts + 40,
            ),
            &socket,
            &host,
        )
        .await;
        flush(&child_session, &socket).await;
        flush(&parent_session, &socket).await;
        assert_attached_to_session(recording.as_ref(), &parent_session, &child_session);
    }

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn child_output_does_not_guess_between_concurrent_tools() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(17_000);
    let child_tree = ProcessTree::child(17_002, 17_001, &parent_tree);
    let selected_output = "OUTPUT_FINGERPRINT_BETA_928374";

    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "output-parent",
            &parent_tree,
            "run opaque file tasks",
            1_700_800_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    for (call, opaque_input) in [
        ("output-alpha", "agent --prompt-file /tmp/opaque-alpha"),
        ("output-beta", "agent --prompt-file /tmp/opaque-beta"),
    ] {
        forward(
            fixtures.open_tool(
                AgentKind::Claude,
                "output-parent",
                &parent_tree,
                call,
                opaque_input,
                1_700_800_000_010,
            ),
            &socket,
            &host,
        )
        .await;
    }
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "output-child",
            &child_tree,
            "perform the task loaded from the file",
            1_700_800_000_020,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.close_session(
            AgentKind::Claude,
            "output-child",
            &child_tree,
            selected_output,
            1_700_800_000_030,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.close_tool(
            AgentKind::Claude,
            "output-parent",
            &parent_tree,
            "output-alpha",
            "agent --prompt-file /tmp/opaque-alpha",
            "OUTPUT_FINGERPRINT_ALPHA_193746",
            1_700_800_000_040,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.close_tool(
            AgentKind::Claude,
            "output-parent",
            &parent_tree,
            "output-beta",
            "agent --prompt-file /tmp/opaque-beta",
            selected_output,
            1_700_800_000_050,
        ),
        &socket,
        &host,
    )
    .await;
    flush("output-child", &socket).await;

    flush("output-parent", &socket).await;
    assert_attached_to_session(recording.as_ref(), "output-parent", "output-child");

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_agent_sessions_in_one_process_remain_standalone() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let shared_parent_tree = ProcessTree::root(18_000);
    let mut cases = Vec::new();

    for (index, parent_kind) in AgentKind::ALL.into_iter().enumerate() {
        let child_kind = AgentKind::ALL[(index + 1) % AgentKind::ALL.len()];
        let parent_session = format!("multiplex-parent-{}", parent_kind.label());
        let child_session = format!("multiplex-child-{}", child_kind.label());
        let call_id = format!("multiplex-call-{index}");
        let script = format!("multiplex-{index}.sh");
        let prompt = format!("bash {script} for {}", parent_kind.label());
        let ts = 1_700_900_000_000 + index as i64 * 100;
        forward_all(
            &mut fixtures.start_turn(
                parent_kind,
                &parent_session,
                &shared_parent_tree,
                "serve one multiplexed child",
                ts,
            ),
            &socket,
            &host,
        )
        .await;
        forward(
            fixtures.open_tool(
                parent_kind,
                &parent_session,
                &shared_parent_tree,
                &call_id,
                &prompt,
                ts + 10,
            ),
            &socket,
            &host,
        )
        .await;
        let child_tree = ProcessTree::child(
            18_100 + index as u32 * 2,
            18_101 + index as u32 * 2,
            &shared_parent_tree,
        );
        let events = fixtures.start_turn(child_kind, &child_session, &child_tree, &prompt, ts + 20);
        cases.push((
            parent_kind,
            child_kind,
            parent_session,
            child_session,
            call_id,
            prompt,
            child_tree,
            ts,
            events,
        ));
    }

    for (_, _, parent_session, _, _, _, _, _, _) in &cases {
        flush(parent_session, &socket).await;
        let parent = recording.session(parent_session);
        assert!(
            parent
                .configs
                .lock()
                .unwrap()
                .iter()
                .all(|config| !matches!(
                    config.destination,
                    Some(TraceDestination::ParentSpan { .. })
                )),
            "top-level session {parent_session} was mistaken for a child"
        );
    }

    let mut starts = tokio::task::JoinSet::new();
    for (_, _, _, _, _, _, _, _, events) in &cases {
        let events = events.clone();
        let socket = socket.clone();
        let host = host.clone();
        starts.spawn(async move {
            for event in events {
                forward(event, &socket, &host).await;
            }
        });
    }
    while let Some(result) = starts.join_next().await {
        result.unwrap();
    }

    for (
        parent_kind,
        child_kind,
        parent_session,
        child_session,
        call_id,
        prompt,
        child_tree,
        ts,
        _,
    ) in &cases
    {
        forward(
            fixtures.close_session(
                *child_kind,
                child_session,
                child_tree,
                "multiplexed child complete",
                *ts + 30,
            ),
            &socket,
            &host,
        )
        .await;
        forward(
            fixtures.close_tool(
                *parent_kind,
                parent_session,
                &shared_parent_tree,
                call_id,
                prompt,
                "multiplexed tool complete",
                *ts + 40,
            ),
            &socket,
            &host,
        )
        .await;
        flush(child_session, &socket).await;
        assert_standalone(recording.as_ref(), child_session);
    }
    // A unique active tool does not identify its owning session when several
    // sessions are hosted by the same process.
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "multiplex-parent-claude",
            &shared_parent_tree,
            "only-open-tool",
            "UNIQUE_SHARED_PROCESS_TASK",
            1_700_900_001_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Pi,
            "multiplex-single-tool-child",
            &ProcessTree::child(18_200, 18_201, &shared_parent_tree),
            "UNIQUE_SHARED_PROCESS_TASK",
            1_700_900_001_010,
        ),
        &socket,
        &host,
    )
    .await;
    flush("multiplex-single-tool-child", &socket).await;
    assert_standalone(recording.as_ref(), "multiplex-single-tool-child");

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pid_reuse_and_unavailable_start_times_fail_safe() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(19_000);
    let prompt = "PID_REUSE_MUST_NOT_LINK_THIS_CHILD";
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "pid-parent",
            &parent_tree,
            "delegate safely",
            1_701_000_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "pid-parent",
            &parent_tree,
            "pid-call",
            prompt,
            1_701_000_000_010,
        ),
        &socket,
        &host,
    )
    .await;

    for (child_session, mode) in [("pid-reused-child", 0), ("unknown-start-child", 1)] {
        let child_tree = ProcessTree::child(19_002 + mode, 19_001, &parent_tree);
        let mut events = fixtures.start_turn(
            AgentKind::Pi,
            child_session,
            &child_tree,
            prompt,
            1_701_000_000_020 + i64::from(mode),
        );
        for event in &mut events {
            let capture = event.capture.as_mut().unwrap();
            if mode == 0 {
                for process in &mut capture.process_chain {
                    if process.pid == parent_tree.agent.pid {
                        process.start_time_secs += 1;
                    }
                }
            } else {
                for process in &mut capture.process_chain {
                    process.start_time_secs = 0;
                }
            }
        }
        forward_all(&mut events, &socket, &host).await;
        forward(
            fixtures.close_session(
                AgentKind::Pi,
                child_session,
                &child_tree,
                "standalone",
                1_701_000_000_030 + i64::from(mode),
            ),
            &socket,
            &host,
        )
        .await;
        flush(child_session, &socket).await;
        let child = recording.session(child_session);
        assert!(child.configs.lock().unwrap().iter().all(|config| !matches!(
            config.destination,
            Some(TraceDestination::ParentSpan { .. })
        )));
    }

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_tool_prevents_idle_retirement_during_a_long_child_spawn() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = test_endpoint(tmp.path());
    let data_dir = tmp.path().join("data");
    let recording = Arc::new(RecordingSinkFactory::default());
    let daemon =
        spawn_daemon_with_timeouts(socket.clone(), data_dir, recording.clone(), 1, 1).await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(20_000);
    let child_tree = ProcessTree::child(20_002, 20_001, &parent_tree);
    let prompt = "LONG_RUNNING_CHILD_AFTER_IDLE_WINDOW";
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "idle-parent",
            &parent_tree,
            "start long child",
            1_701_100_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "idle-parent",
            &parent_tree,
            "idle-call",
            prompt,
            1_701_100_000_010,
        ),
        &socket,
        &host,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert!(run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: None,
    })
    .await
    .unwrap()
    .is_some());
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Pi,
            "idle-child",
            &child_tree,
            prompt,
            1_701_100_001_500,
        ),
        &socket,
        &host,
    )
    .await;
    flush("idle-child", &socket).await;
    flush("idle-parent", &socket).await;
    assert_pair_linked(
        recording.as_ref(),
        "idle-parent",
        "idle-child",
        "active tool idle protection",
    );

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retired_parent_still_parents_a_child_from_its_next_tool() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = test_endpoint(tmp.path());
    let data_dir = tmp.path().join("data");
    let recording = Arc::new(RecordingSinkFactory::default());
    // Retire idle sessions quickly, but never let the daemon itself exit.
    let daemon =
        spawn_daemon_with_timeouts(socket.clone(), data_dir, recording.clone(), 0, 1).await;
    let host = test_host();
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(20_100);
    let child_tree = ProcessTree::child(20_102, 20_101, &parent_tree);
    let prompt = "CHILD_AFTER_A_LONG_THINK";
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "thinking-parent",
            &parent_tree,
            "think for a while, then delegate",
            1_701_150_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    // No tool is open, so the parent's delivery pipeline retires on a later
    // one-second reaper tick.
    tokio::time::sleep(Duration::from_millis(2_600)).await;
    // Only one hook (PreToolUse) arrives before the tool launches a child.
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "thinking-parent",
            &parent_tree,
            "after-think-call",
            prompt,
            1_701_150_002_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "thinking-child",
            &child_tree,
            prompt,
            1_701_150_002_010,
        ),
        &socket,
        &host,
    )
    .await;
    flush("thinking-child", &socket).await;
    // The revived parent pipeline replays its root without redelivering it,
    // so only the new tool row is in its latest recording.
    flush("thinking-parent", &socket).await;
    let parent_rows = inserted_rows(&recording.session("thinking-parent"));
    let tool = parent_rows
        .iter()
        .find(|row| row.span_type == SpanType::Tool)
        .expect("revived parent emitted its tool");
    let child_rows = inserted_rows(&recording.session("thinking-child"));
    let child = session_root(&child_rows, "thinking-child", "retired parent");
    assert_eq!(child.parent_span_ids, vec![tool.span_id.clone()]);
    assert_eq!(child.root_span_id, tool.root_span_id);

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_ambiguous_children_do_not_deadlock_or_cross_link() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(21_000);
    let prompt = "identical concurrent ambiguous child request";
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "deadlock-parent",
            &parent_tree,
            "spawn ambiguous children",
            1_701_200_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    for call in ["deadlock-a", "deadlock-b"] {
        forward(
            fixtures.open_tool(
                AgentKind::Claude,
                "deadlock-parent",
                &parent_tree,
                call,
                prompt,
                1_701_200_000_010,
            ),
            &socket,
            &host,
        )
        .await;
    }

    let child_cases = [
        (
            AgentKind::Pi,
            "deadlock-child-pi",
            ProcessTree::child(21_002, 21_001, &parent_tree),
        ),
        (
            AgentKind::OpenCode,
            "deadlock-child-opencode",
            ProcessTree::child(21_004, 21_003, &parent_tree),
        ),
    ];
    let mut starts = tokio::task::JoinSet::new();
    for (kind, session, tree) in &child_cases {
        let events = fixtures.start_turn(*kind, session, tree, prompt, 1_701_200_000_020);
        let socket = socket.clone();
        let host = host.clone();
        starts.spawn(async move {
            for event in events {
                forward(event, &socket, &host).await;
            }
        });
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(result) = starts.join_next().await {
            result.unwrap();
        }
    })
    .await
    .expect("concurrent ambiguous child starts deadlocked");

    for (kind, session, tree) in &child_cases {
        forward(
            fixtures.close_session(*kind, session, tree, "same child output", 1_701_200_000_030),
            &socket,
            &host,
        )
        .await;
    }
    for call in ["deadlock-a", "deadlock-b"] {
        forward(
            fixtures.close_tool(
                AgentKind::Claude,
                "deadlock-parent",
                &parent_tree,
                call,
                prompt,
                "same parent output",
                1_701_200_000_040,
            ),
            &socket,
            &host,
        )
        .await;
    }
    for (_, session, _) in &child_cases {
        flush(session, &socket).await;
        flush("deadlock-parent", &socket).await;
        assert_attached_to_session(recording.as_ref(), "deadlock-parent", session);
    }

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_tool_can_fan_out_to_concurrent_children_of_every_agent() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent_tree = ProcessTree::root(22_000);
    let parent_session = "fanout-parent";
    let prompt = "fan out one parent operation to every child agent";
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            parent_session,
            &parent_tree,
            "fan out",
            1_701_300_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            parent_session,
            &parent_tree,
            "fanout-call",
            prompt,
            1_701_300_000_010,
        ),
        &socket,
        &host,
    )
    .await;

    let mut children = Vec::new();
    let mut starts = tokio::task::JoinSet::new();
    for (index, kind) in AgentKind::ALL.into_iter().enumerate() {
        let session = format!("fanout-child-{}", kind.label());
        let tree = ProcessTree::child(
            22_100 + index as u32 * 2,
            22_101 + index as u32 * 2,
            &parent_tree,
        );
        let events = fixtures.start_turn(kind, &session, &tree, prompt, 1_701_300_000_020);
        let socket = socket.clone();
        let host = host.clone();
        starts.spawn(async move {
            for event in events {
                forward(event, &socket, &host).await;
            }
        });
        children.push((kind, session, tree));
    }
    while let Some(result) = starts.join_next().await {
        result.unwrap();
    }

    for (kind, session, tree) in &children {
        forward(
            fixtures.close_session(*kind, session, tree, "fanout complete", 1_701_300_000_030),
            &socket,
            &host,
        )
        .await;
        flush(session, &socket).await;
        flush(parent_session, &socket).await;
        assert_pair_linked(
            recording.as_ref(),
            parent_session,
            session,
            &format!("fanout child {}", kind.label()),
        );
    }

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sibling_agents_under_one_shell_remain_separate_with_active_tools() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let shared_shell = ProcessTree::root(23_000);
    let first = ProcessTree {
        agent: bt_daemon::wire::ProcessIdentity {
            pid: 23_001,
            start_time_secs: 1_700_023_001,
        },
        ancestors: vec![shared_shell.agent.clone()],
    };
    let second = ProcessTree {
        agent: bt_daemon::wire::ProcessIdentity {
            pid: 23_002,
            start_time_secs: 1_700_023_002,
        },
        ancestors: first.ancestors.clone(),
    };

    // Each Claude hook has its own Bash launcher between `bt` and Claude.
    let mut first_events = fixtures.start_turn(
        AgentKind::Claude,
        "sibling-first",
        &first,
        "first prompt",
        1_701_400_000_000,
    );
    add_distinct_launchers(&mut first_events, 24_000);
    forward_all(&mut first_events, &socket, &host).await;
    let mut open = fixtures.open_tool(
        AgentKind::Claude,
        "sibling-first",
        &first,
        "sibling-tool",
        "run another agent",
        1_701_400_000_010,
    );
    add_distinct_launchers(std::slice::from_mut(&mut open), 24_010);
    forward(open, &socket, &host).await;

    let mut second_events = fixtures.start_turn(
        AgentKind::Claude,
        "sibling-second",
        &second,
        "independent prompt",
        1_701_400_000_020,
    );
    add_distinct_launchers(&mut second_events, 24_020);
    forward_all(&mut second_events, &socket, &host).await;
    flush("sibling-second", &socket).await;
    let sibling = recording.session("sibling-second");
    let rows = inserted_rows(&sibling);
    assert!(session_root(&rows, "sibling-second", "sibling")
        .parent_span_ids
        .is_empty());
    assert!(sibling
        .configs
        .lock()
        .unwrap()
        .iter()
        .all(|config| !matches!(
            config.destination,
            Some(TraceDestination::ParentSpan { .. })
        )));

    // Two active tools used to leave a second sibling waiting for a parent
    // choice, so it would have no emitted root until both tools closed.
    let mut second_tool = fixtures.open_tool(
        AgentKind::Claude,
        "sibling-first",
        &first,
        "sibling-tool-two",
        "another operation",
        1_701_400_000_030,
    );
    add_distinct_launchers(std::slice::from_mut(&mut second_tool), 24_030);
    forward(second_tool, &socket, &host).await;
    let third = ProcessTree {
        agent: bt_daemon::wire::ProcessIdentity {
            pid: 23_003,
            start_time_secs: 1_700_023_003,
        },
        ancestors: first.ancestors.clone(),
    };
    let mut third_events = fixtures.start_turn(
        AgentKind::Claude,
        "sibling-third",
        &third,
        "another independent prompt",
        1_701_400_000_040,
    );
    add_distinct_launchers(&mut third_events, 24_040);
    forward_all(&mut third_events, &socket, &host).await;
    flush("sibling-third", &socket).await;
    let sibling = recording.session("sibling-third");
    let rows = inserted_rows(&sibling);
    assert!(session_root(&rows, "sibling-third", "third sibling")
        .parent_span_ids
        .is_empty());

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn truncated_first_child_capture_stays_standalone_despite_later_evidence() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent = ProcessTree::root(28_000);
    let child = ProcessTree::child(28_002, 28_001, &parent);

    let mut parent_events = fixtures.start_turn(
        AgentKind::Claude,
        "partial-parent",
        &parent,
        "delegate",
        1_701_700_000_000,
    );
    // Process inspection saw only the short-lived hook process at startup.
    parent_events[0]
        .capture
        .as_mut()
        .unwrap()
        .process_chain
        .truncate(1);
    parent_events[0].capture.as_mut().unwrap().truncated = true;
    forward_all(&mut parent_events, &socket, &host).await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "partial-parent",
            &parent,
            "partial-parent-tool",
            "delegate",
            1_701_700_000_010,
        ),
        &socket,
        &host,
    )
    .await;

    let mut child_events = fixtures.start_turn(
        AgentKind::Claude,
        "partial-child",
        &child,
        "delegate",
        1_701_700_000_020,
    );
    child_events[0]
        .capture
        .as_mut()
        .unwrap()
        .process_chain
        .truncate(1);
    child_events[0].capture.as_mut().unwrap().truncated = true;
    forward(child_events.remove(0), &socket, &host).await;
    // Status is a passive snapshot; capture acknowledgement does not wait
    // for routing. Wait past the resolved-but-not-dispatched snapshot without
    // forcing a flush; other errors still reach the assertion below.
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: Some("partial-child".into()),
            })
            .await
            .unwrap()
            .unwrap();
            if status.sessions.iter().any(|s| {
                s.session_id == "partial-child"
                    && s.last_error.as_deref()
                        != Some("correlation resolved; journaled events awaiting delivery")
            }) {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("captured session must become visible");
    let accepted = status
        .sessions
        .iter()
        .find(|session| session.session_id == "partial-child")
        .expect("incomplete first capture must be accepted immediately");
    assert!(
        accepted.last_error.is_none(),
        "incomplete evidence must not defer delivery: {accepted:?}"
    );
    forward_all(&mut child_events, &socket, &host).await;
    forward(
        fixtures.close_session(
            AgentKind::Claude,
            "partial-child",
            &child,
            "done",
            1_701_700_000_030,
        ),
        &socket,
        &host,
    )
    .await;
    flush("partial-child", &socket).await;
    assert_standalone(recording.as_ref(), "partial-child");

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn child_does_not_skip_an_idle_agent_to_reach_a_grandparent_tool() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let grandparent = ProcessTree::root(25_000);
    let parent = ProcessTree {
        agent: test_process(25_002),
        ancestors: vec![
            test_process(25_001),
            test_process(25_005),
            test_process(25_006),
            grandparent.agent.clone(),
        ],
    };
    let child = ProcessTree::child(25_004, 25_003, &parent);
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "direct-grandparent",
            &grandparent,
            "go",
            1_701_500_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "direct-grandparent",
            &grandparent,
            "grandparent-tool",
            "delegate",
            1_701_500_000_010,
        ),
        &socket,
        &host,
    )
    .await;
    let mut parent_events = fixtures.start_turn(
        AgentKind::Claude,
        "direct-parent",
        &parent,
        "delegate",
        1_701_500_000_020,
    );
    add_distinct_launchers(&mut parent_events, 26_000);
    forward_all(&mut parent_events, &socket, &host).await;
    flush("direct-grandparent", &socket).await;
    flush("direct-parent", &socket).await;
    assert_pair_linked(
        recording.as_ref(),
        "direct-grandparent",
        "direct-parent",
        "direct parent",
    );
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "direct-child",
            &child,
            "separate work",
            1_701_500_000_030,
        ),
        &socket,
        &host,
    )
    .await;
    flush("direct-child", &socket).await;
    // The nearer agent owns the child, even without an open tool. Its session
    // span is the fallback; the grandparent tool must never be selected.
    assert_attached_to_session(recording.as_ref(), "direct-parent", "direct-child");

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opencode_resume_refreshes_the_process_for_later_child_agents() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let previous = ProcessTree::root(34_000);
    let resumed = ProcessTree::root(35_000);
    let child = ProcessTree::child(35_002, 35_001, &resumed);

    forward_all(
        &mut fixtures.start_turn(
            AgentKind::OpenCode,
            "resumed-opencode",
            &previous,
            "before resume",
            1_701_000_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    flush("resumed-opencode", &socket).await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::OpenCode,
            "resumed-opencode",
            &resumed,
            "after resume",
            1_701_000_000_100,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::OpenCode,
            "resumed-opencode",
            &resumed,
            "spawn-child",
            "work in child",
            1_701_000_000_110,
        ),
        &socket,
        &host,
    )
    .await;
    flush("resumed-opencode", &socket).await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Pi,
            "post-resume-child",
            &child,
            "work in child",
            1_701_000_000_120,
        ),
        &socket,
        &host,
    )
    .await;
    flush("post-resume-child", &socket).await;
    assert_pair_linked(
        recording.as_ref(),
        "resumed-opencode",
        "post-resume-child",
        "OpenCode resumed in a new process",
    );

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_parentage_is_not_reconsidered_on_later_session_start() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    };
    let mut fixtures = DistributedFixtures::new();
    let parent = ProcessTree::root(27_000);
    let child = ProcessTree::child(27_002, 27_001, &parent);
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "late-tool-parent",
            &parent,
            "initial work",
            1_701_600_000_000,
        ),
        &socket,
        &host,
    )
    .await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "late-tool-child",
            &child,
            "already started",
            1_701_600_000_010,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "late-tool-parent",
            &parent,
            "late-tool",
            "tool started after child",
            1_701_600_000_020,
        ),
        &socket,
        &host,
    )
    .await;
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "late-tool-child",
            &child,
            "same session resumed",
            1_701_600_000_030,
        ),
        &socket,
        &host,
    )
    .await;
    flush("late-tool-child", &socket).await;
    // A later tool must not move a child already attached to its session.
    flush("late-tool-parent", &socket).await;
    assert_attached_to_session(recording.as_ref(), "late-tool-parent", "late-tool-child");

    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unconfirmed_child_is_visible_and_delivered_without_more_events() {
    for completion in ["expiry", "flush", "shutdown"] {
        let (socket, daemon, recording, _tmp) = start_daemon().await;
        let host = test_host();
        let mut fixtures = DistributedFixtures::new();
        let mut child_events = pending_child(&mut fixtures, &socket, &host).await;
        let accepted_route = child_events[0].route.clone().unwrap();
        // A passive SessionStart intentionally has no span. Submit a prompt
        // with the same capture, which cannot confirm a distinct hook process.
        let mut prompt = child_events[1].clone();
        prompt.capture = child_events[0].capture.clone();
        forward(child_events.remove(0), &socket, &host).await;
        forward(prompt, &socket, &host).await;
        // Status is a passive snapshot; capture acknowledgement does not wait
        // for routing. Observe the eventual session without forcing a flush.
        let status = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status = run_status(StatusArgs {
                    socket: Some(socket.clone()),
                    session_id: Some("bounded-child".into()),
                })
                .await
                .unwrap()
                .unwrap();
                if status
                    .sessions
                    .iter()
                    .any(|s| s.session_id == "bounded-child")
                {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("captured session must become visible");
        let child = status
            .sessions
            .iter()
            .find(|s| s.session_id == "bounded-child")
            .expect("accepted pending child must be visible");
        assert!(child.queued > 0, "{completion}: pending event disappeared");
        assert!(
            child.last_error.is_some(),
            "pending correlation must be explained"
        );
        assert!(child.route.as_ref().unwrap().same_route(&accepted_route));

        if completion == "shutdown" {
            shutdown_daemon(&socket).await.unwrap();
            daemon.await.unwrap();
            assert_standalone(recording.as_ref(), "bounded-child");
            continue;
        }
        if completion == "flush" {
            let result = flush_session("bounded-child", &socket, 5_000)
                .await
                .unwrap();
            assert!(result.flushed, "{result:?}");
            assert_eq!(result.pending, 0);
            assert_eq!(
                result.accepted_sessions, 1,
                "flush must reach the pending child"
            );
        } else {
            wait_for_root(recording.as_ref(), "bounded-child").await;
        }
        assert_standalone(recording.as_ref(), "bounded-child");
        // No parent completion event has been sent: optional correlation must
        // not wait for the spawning tool to finish before delivering the root.
        flush("bounded-parent", &socket).await;
        let parent = recording.session("bounded-parent");
        let parent_rows = inserted_rows(&parent);
        let tool = parent_rows
            .iter()
            .find(|row| row.span_type == SpanType::Tool)
            .unwrap();
        assert!(
            parent.ops.lock().unwrap().iter().all(|op| {
                let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op;
                row.span_id != tool.span_id || row.end_ms.is_none()
            }),
            "standalone delivery must not depend on completing the parent tool"
        );
        forward(child_events.remove(0), &socket, &host).await;
        flush("bounded-child", &socket).await;
        assert_standalone(recording.as_ref(), "bounded-child");
        shutdown_daemon(&socket).await.unwrap();
        daemon.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_child_keeps_the_original_tool_when_active_tools_change() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = test_host();
    let mut fixtures = DistributedFixtures::new();
    let mut child_events = pending_child(&mut fixtures, &socket, &host).await;
    forward(child_events.remove(0), &socket, &host).await;
    let parent = ProcessTree::root(40_000);
    forward(
        fixtures.close_tool(
            AgentKind::Claude,
            "bounded-parent",
            &parent,
            "original-tool",
            "original delegation",
            "done",
            1_702_100_000_030,
        ),
        &socket,
        &host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "bounded-parent",
            &parent,
            "replacement-tool",
            "replacement delegation",
            1_702_100_000_040,
        ),
        &socket,
        &host,
    )
    .await;
    forward(child_events.remove(0), &socket, &host).await;
    flush("bounded-parent", &socket).await;
    flush("bounded-child", &socket).await;
    let parent_rows = inserted_rows(&recording.session("bounded-parent"));
    let original = parent_rows
        .iter()
        .find(|row| {
            row.span_type == SpanType::Tool
                && row
                    .input
                    .as_ref()
                    .is_some_and(|input| input.to_string().contains("original delegation"))
        })
        .unwrap();
    let replacement = parent_rows
        .iter()
        .find(|row| {
            row.span_type == SpanType::Tool
                && row
                    .input
                    .as_ref()
                    .is_some_and(|input| input.to_string().contains("replacement delegation"))
        })
        .unwrap();
    let child_rows = inserted_rows(&recording.session("bounded-child"));
    let child = session_root(&child_rows, "bounded-child", "frozen parent");
    assert_eq!(child.parent_span_ids, vec![original.span_id.clone()]);
    assert_ne!(child.parent_span_ids, vec![replacement.span_id.clone()]);
    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_parent_and_child_route_settings_win_over_ancestry() {
    let (socket, daemon, recording, tmp) = start_daemon().await;
    let host = test_host();
    let mut fixtures = DistributedFixtures::new();
    let _ = pending_child(&mut fixtures, &socket, &host).await;
    let parent = ProcessTree::root(40_000);
    let tree = ProcessTree::child(40_002, 40_001, &parent);
    let plugin = tmp.path().join("child-plugin.mjs");
    std::fs::write(
        &plugin,
        "export default span => ({...span, metadata: {...span.metadata, child_plugin: true}})",
    )
    .unwrap();
    for explicit in [false, true] {
        let session = if explicit {
            "explicit-child"
        } else {
            "decorated-child"
        };
        let mut events = fixtures.start_turn(
            AgentKind::Claude,
            session,
            &tree,
            "decorated delegation",
            1_702_200_000_000,
        );
        for event in &mut events {
            let route = event.route.as_mut().unwrap();
            route.tags = ["child-tag".into()].into_iter().collect();
            route.additional_metadata = Some(serde_json::json!({"child_metadata": "retained"}));
            route.span_plugins = vec![plugin.clone()];
            if explicit {
                route.destination = Some(external_parent());
            }
        }
        forward_all(&mut events, &socket, &host).await;
        flush(session, &socket).await;
        let rows = inserted_rows(&recording.session(session));
        let root = session_root(&rows, session, "child decorations");
        assert_eq!(
            root.metadata.as_ref().unwrap()["child_metadata"],
            "retained"
        );
        assert_eq!(root.metadata.as_ref().unwrap()["child_plugin"], true);
        assert!(root
            .tags
            .as_ref()
            .unwrap()
            .contains(&"child-tag".to_owned()));
        if explicit {
            assert_eq!(root.parent_span_ids, vec!["external-parent".to_owned()]);
            assert_eq!(root.root_span_id, "external-root");
        } else {
            flush("bounded-parent", &socket).await;
            assert_pair_linked(
                recording.as_ref(),
                "bounded-parent",
                session,
                "decorated child",
            );
        }
    }
    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_native_parent_session_selects_the_childs_delivery_route() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = test_host();
    let mut fixtures = DistributedFixtures::new();
    let parent_session = "multi-route-parent";
    let parent_tree = ProcessTree::root(45_000);
    let mut parents = Vec::new();
    for project in ["project-a", "project-b"] {
        let mut events = fixtures.start_turn(
            AgentKind::Claude,
            parent_session,
            &parent_tree,
            "delegate through both routes",
            1_702_250_000_000,
        );
        events.push(fixtures.open_tool(
            AgentKind::Claude,
            parent_session,
            &parent_tree,
            project,
            "child task",
            1_702_250_000_010,
        ));
        for event in &mut events {
            event.route.as_mut().unwrap().destination = Some(TraceDestination::ProjectLogs {
                project_id: None,
                project_name: Some(project.into()),
            });
        }
        let route = events[0].route.clone().unwrap();
        forward_all(&mut events, &socket, &host).await;
        // Status only settles translation; wait for asynchronous route delivery
        // before looking up the sink created for this route.
        flush(parent_session, &socket).await;
        // Keep both sinks: the fixture's session lookup retains only the latest.
        parents.push((route, recording.session(parent_session)));
    }

    // Exercise both immediate adapter linkage and frozen command-hook linkage.
    for (index, (route, parent)) in parents.iter().enumerate() {
        for kind in [AgentKind::Claude, AgentKind::Pi] {
            let session = format!("multi-route-child-{index}-{}", kind.label());
            let mut events = fixtures.start_turn(
                kind,
                &session,
                &ProcessTree::child(45_002 + index as u32 * 10, 45_001, &parent_tree),
                "child task",
                1_702_250_000_020,
            );
            for event in &mut events {
                event.route = Some(route.clone());
            }
            forward_all(&mut events, &socket, &host).await;
            flush(&session, &socket).await;
            let parent_rows = inserted_rows(parent);
            let tool = parent_rows
                .iter()
                .rfind(|row| row.span_type == SpanType::Tool)
                .unwrap();
            let child_rows = inserted_rows(&recording.session(&session));
            let root = session_root(&child_rows, &session, "multi-route child");
            assert_eq!(
                root.parent_span_ids,
                vec![tool.span_id.clone()],
                "{session}"
            );
            assert_eq!(root.root_span_id, tool.root_span_id);
        }
    }

    // Different routes to the same destination must not pick a parent arbitrarily.
    let mut duplicate = fixtures.start_turn(
        AgentKind::Claude,
        parent_session,
        &parent_tree,
        "another delivery pipeline",
        1_702_250_000_030,
    );
    for event in &mut duplicate {
        let mut route = parents[0].0.clone();
        route.tags.insert("duplicate-route".into());
        event.route = Some(route);
    }
    forward_all(&mut duplicate, &socket, &host).await;
    for (session, project) in [
        ("ambiguous-route-child", "project-a"),
        ("unmatched-route-child", "project-c"),
    ] {
        let mut events = fixtures.start_turn(
            AgentKind::Pi,
            session,
            &ProcessTree::child(45_100, 45_101, &parent_tree),
            "no unique compatible route",
            1_702_250_000_040,
        );
        for event in &mut events {
            event.route.as_mut().unwrap().destination = Some(TraceDestination::ProjectLogs {
                project_id: None,
                project_name: Some(project.into()),
            });
        }
        forward_all(&mut events, &socket, &host).await;
        flush(session, &socket).await;
        assert_standalone(recording.as_ref(), session);
    }
    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn differing_project_profile_or_org_never_redirects_a_descendant() {
    let (socket, daemon, recording, _tmp) = start_daemon().await;
    let host = test_host();
    let mut fixtures = DistributedFixtures::new();
    let _ = pending_child(&mut fixtures, &socket, &host).await;
    let tree = ProcessTree::child(40_002, 40_001, &ProcessTree::root(40_000));
    for difference in ["project", "profile", "org"] {
        let session = format!("different-{difference}");
        let mut events = fixtures.start_turn(
            AgentKind::Claude,
            &session,
            &tree,
            "original delegation",
            1_702_300_000_000,
        );
        for event in &mut events {
            let route = event.route.as_mut().unwrap();
            match difference {
                "project" => {
                    route.destination = Some(TraceDestination::ProjectLogs {
                        project_id: None,
                        project_name: Some("child-project".into()),
                    })
                }
                "profile" => route.auth.profile = Some("child-profile".into()),
                "org" => route.auth.org_name = Some("child-org".into()),
                _ => unreachable!(),
            }
        }
        let expected = events[0].route.clone().unwrap();
        forward_all(&mut events, &socket, &host).await;
        flush(&session, &socket).await;
        assert_standalone(recording.as_ref(), &session);
        let status = run_status(StatusArgs {
            socket: Some(socket.clone()),
            session_id: Some(session.clone()),
        })
        .await
        .unwrap()
        .unwrap();
        assert!(status.sessions.iter().any(|s| s
            .route
            .as_ref()
            .is_some_and(|route| route.same_route(&expected))));
        let child = recording.session(&session);
        let configs = child.configs.lock().unwrap();
        assert!(configs
            .iter()
            .all(|config| serde_json::to_value(&config.destination).unwrap()
                == serde_json::to_value(&expected.destination).unwrap()));
    }
    shutdown_daemon(&socket).await.unwrap();
    daemon.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_restart_preserves_current_candidates_and_decided_legacy_links() {
    for format in ["current", "legacy-pending", "legacy-linked", "legacy-cache"] {
        let (socket, daemon, first_recording, tmp) = start_daemon().await;
        let data_dir = tmp.path().join("data");
        let host = test_host();
        let mut fixtures = DistributedFixtures::new();
        let mut events = pending_child(&mut fixtures, &socket, &host).await;
        flush("bounded-parent", &socket).await;
        let original_route = events[0].route.clone().unwrap();
        let mut prompt = events[1].clone();
        prompt.capture = events[0].capture.clone();
        forward(events.remove(0), &socket, &host).await;
        forward(prompt, &socket, &host).await;
        run_status(StatusArgs {
            socket: Some(socket.clone()),
            session_id: Some("bounded-child".into()),
        })
        .await
        .unwrap();
        let (path, saved) = stored_pending_child(&data_dir, "bounded-child").await;
        let journal_path =
            bt_daemon::source_journal_path(&data_dir, "claude-code", "bounded-child");
        let journal = journal_store::pending(&data_dir, "claude-code", "bounded-child")
            .iter()
            .map(|value| format!("{value}\n"))
            .collect::<String>();
        assert!(!journal.is_empty());
        let backup = data_dir.parent().unwrap().join("pending-backup.sqlite");
        bt_daemon::storage_inspect::Inspector::open(&journal_store::path(
            &data_dir,
            "claude-code",
            "bounded-child",
        ))
        .unwrap()
        .backup(&backup)
        .unwrap();
        let saved_database = std::fs::read(&backup).unwrap();
        shutdown_daemon(&socket).await.unwrap();
        daemon.await.unwrap();
        // Restore the crash image into a new directory. Windows cannot unlink
        // SQLite files while an exiting task still owns a connection. Backup
        // the other databases through SQLite, preserving their committed WAL.
        let restored_dir = tmp.path().join("restored-data");
        let mut dirs = vec![(data_dir.clone(), restored_dir.clone())];
        let child_database = journal_store::path(&data_dir, "claude-code", "bounded-child");
        while let Some((from, to)) = dirs.pop() {
            tokio::fs::create_dir_all(&to).await.unwrap();
            let mut entries = tokio::fs::read_dir(&from).await.unwrap();
            while let Some(entry) = entries.next_entry().await.unwrap() {
                let source = entry.path();
                let target = to.join(entry.file_name());
                if entry.file_type().await.unwrap().is_dir() {
                    dirs.push((source, target));
                } else if source.extension().is_some_and(|ext| ext == "sqlite") {
                    if source != child_database {
                        bt_daemon::storage_inspect::Inspector::open(&source)
                            .unwrap()
                            .backup(&target)
                            .unwrap();
                    }
                } else if !source.to_string_lossy().ends_with("-wal")
                    && !source.to_string_lossy().ends_with("-shm")
                {
                    tokio::fs::copy(&source, &target).await.unwrap();
                }
            }
        }
        let path = restored_dir.join(path.strip_prefix(&data_dir).unwrap());
        let journal_path = restored_dir.join(journal_path.strip_prefix(&data_dir).unwrap());
        let data_dir = restored_dir;
        tokio::fs::create_dir_all(journal_path.parent().unwrap())
            .await
            .unwrap();
        if format == "current" {
            tokio::fs::write(
                journal_store::path(&data_dir, "claude-code", "bounded-child"),
                saved_database,
            )
            .await
            .unwrap();
        } else {
            tokio::fs::write(&journal_path, journal).await.unwrap();
        }
        let mut legacy_route = original_route.clone();
        legacy_route.destination = Some(external_parent());
        // A decided legacy link already put earlier rows in that parent's
        // trace; later rows follow it. Undecided legacy buffers go standalone.
        let legacy_linked = matches!(format, "legacy-linked" | "legacy-cache");
        let expected_destination = if legacy_linked {
            legacy_route.destination.clone()
        } else {
            original_route.destination.clone()
        };
        let mut state = if format == "current" {
            saved
        } else {
            serde_json::json!({
                "linked_route": if legacy_linked {
                    serde_json::to_value(&legacy_route).unwrap()
                } else { serde_json::Value::Null },
                "awaiting_agent": format != "legacy-cache",
                "standalone": false,
                "candidate_span_ids": ["external-parent"],
                "events": if format == "legacy-cache" {
                    serde_json::json!([])
                } else { saved["events"].clone() },
            })
        };
        // Model an immediate crash/restart rather than spending the pending
        // ancestry window on this fixture's graceful-shutdown rollback.
        if format == "current" {
            state["first_seen_ms"] = serde_json::json!(std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64);
        }
        tokio::fs::write(path, serde_json::to_vec(&state).unwrap())
            .await
            .unwrap();
        let recording = Arc::new(RecordingSinkFactory::default());
        let restarted = spawn_daemon(socket.clone(), data_dir.clone(), recording.clone()).await;
        if format == "current" {
            forward(events.remove(0), &socket, &host).await;
            flush("bounded-child", &socket).await;
            let parent_rows = inserted_rows(&first_recording.session("bounded-parent"));
            let original = parent_rows
                .iter()
                .find(|row| row.span_type == SpanType::Tool)
                .unwrap();
            let child_rows = inserted_rows(&recording.session("bounded-child"));
            let child = session_root(&child_rows, "bounded-child", "pending restart");
            assert_eq!(child.parent_span_ids, vec![original.span_id.clone()]);
        } else {
            if format != "legacy-cache" {
                // Upgrading cannot leave legacy work hidden until another event.
                wait_for_root(recording.as_ref(), "bounded-child").await;
            }
            forward(events.remove(0), &socket, &host).await;
            flush("bounded-child", &socket).await;
            if format == "legacy-pending" {
                assert_standalone(recording.as_ref(), "bounded-child");
            }
            let child = recording.session("bounded-child");
            assert!(child
                .configs
                .lock()
                .unwrap()
                .iter()
                .all(|config| serde_json::to_value(&config.destination).unwrap()
                    == serde_json::to_value(&expected_destination).unwrap()));
        }
        shutdown_daemon(&socket).await.unwrap();
        restarted.await.unwrap();
        if format != "current" {
            let again_recording = Arc::new(RecordingSinkFactory::default());
            let again = spawn_daemon(socket.clone(), data_dir, again_recording.clone()).await;
            // Exercise new work after restart. A Stop for a turn already
            // completed during recovery may correctly produce no output and
            // therefore never create a delivery sink.
            forward_all(
                &mut fixtures.start_turn(
                    AgentKind::Claude,
                    "bounded-child",
                    &ProcessTree::child(40_002, 40_001, &ProcessTree::root(40_000)),
                    "new work after upgrade",
                    1_702_100_000_050,
                ),
                &socket,
                &host,
            )
            .await;
            forward(
                fixtures.close_session(
                    AgentKind::Claude,
                    "bounded-child",
                    &ProcessTree::child(40_002, 40_001, &ProcessTree::root(40_000)),
                    "after upgrade",
                    1_702_100_000_060,
                ),
                &socket,
                &host,
            )
            .await;
            flush("bounded-child", &socket).await;
            let child = again_recording.session("bounded-child");
            assert!(inserted_rows(&child).iter().any(|row| row
                .input
                .as_ref()
                .is_some_and(|input| input.to_string().contains("new work after upgrade"))));
            assert!(child
                .configs
                .lock()
                .unwrap()
                .iter()
                .all(|config| serde_json::to_value(&config.destination).unwrap()
                    == serde_json::to_value(&expected_destination).unwrap()));
            shutdown_daemon(&socket).await.unwrap();
            again.await.unwrap();
        }
    }
}

async fn stored_pending_child(data_dir: &Path, session: &str) -> (PathBuf, serde_json::Value) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let mut entries = tokio::fs::read_dir(data_dir.join("correlation"))
                .await
                .unwrap();
            while let Some(entry) = entries.next_entry().await.unwrap() {
                if entry
                    .path()
                    .extension()
                    .and_then(|extension| extension.to_str())
                    != Some("json")
                {
                    continue;
                }
                let state: serde_json::Value =
                    serde_json::from_slice(&tokio::fs::read(entry.path()).await.unwrap()).unwrap();
                if state["events"].as_array().is_some_and(|events| {
                    events
                        .iter()
                        .any(|event| event["env"]["session_id"] == session)
                }) {
                    return (entry.path(), state);
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no persisted pending event for {session}"))
}

fn test_host() -> HostInfo {
    HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    }
}

fn external_parent() -> TraceDestination {
    let mut components = SpanComponents::new(SpanObjectType::ProjectLogs);
    components.object_id = Some("external-project".into());
    components.span_id = Some("external-parent".parse().unwrap());
    components.root_span_id = Some("external-root".parse().unwrap());
    TraceDestination::ParentSpan { components }
}

async fn pending_child(
    fixtures: &mut DistributedFixtures,
    socket: &Path,
    host: &HostInfo,
) -> Vec<Envelope> {
    let parent = ProcessTree::root(40_000);
    forward_all(
        &mut fixtures.start_turn(
            AgentKind::Claude,
            "bounded-parent",
            &parent,
            "delegate",
            1_702_100_000_000,
        ),
        socket,
        host,
    )
    .await;
    forward(
        fixtures.open_tool(
            AgentKind::Claude,
            "bounded-parent",
            &parent,
            "original-tool",
            "original delegation",
            1_702_100_000_010,
        ),
        socket,
        host,
    )
    .await;
    fixtures.start_turn(
        AgentKind::Claude,
        "bounded-child",
        &ProcessTree::child(40_002, 40_001, &parent),
        "original delegation",
        1_702_100_000_020,
    )
}

async fn wait_for_root(recording: &RecordingSinkFactory, session: &str) {
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let record = recording.sessions.lock().unwrap().get(session).cloned();
            if record.is_some_and(|record| {
                inserted_rows(&record).iter().any(|row| {
                    row.span_type == SpanType::Task
                        && row
                            .metadata
                            .as_ref()
                            .and_then(|m| m.get("session_id"))
                            .and_then(serde_json::Value::as_str)
                            == Some(session)
                })
            }) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("root for {session} was not delivered within 45 seconds"));
}

fn assert_standalone(recording: &RecordingSinkFactory, session: &str) {
    let record = recording.session(session);
    let rows = inserted_rows(&record);
    let root = session_root(&rows, session, "standalone");
    assert!(
        root.parent_span_ids.is_empty(),
        "{session} unexpectedly attached: {root:?}"
    );
    assert!(record
        .configs
        .lock()
        .unwrap()
        .iter()
        .all(|config| !matches!(
            config.destination,
            Some(TraceDestination::ParentSpan { .. })
        )));
}

fn add_distinct_launchers(events: &mut [Envelope], first_pid: u32) {
    for (index, event) in events.iter_mut().enumerate() {
        for layer in 0..3 {
            let pid = first_pid + index as u32 * 3 + layer;
            event
                .capture
                .as_mut()
                .unwrap()
                .process_chain
                .insert(1, test_process(pid));
        }
    }
}

fn test_process(pid: u32) -> bt_daemon::wire::ProcessIdentity {
    bt_daemon::wire::ProcessIdentity {
        pid,
        start_time_secs: 1_700_000_000 + u64::from(pid),
    }
}

fn assert_pair_linked(
    recording: &RecordingSinkFactory,
    parent_session: &str,
    child_session: &str,
    label: &str,
) {
    let parent = recording.session(parent_session);
    let child = recording.session(child_session);
    assert!(!parent.source.is_empty(), "{label}: parent source absent");
    assert!(!child.source.is_empty(), "{label}: child source absent");

    let parent_rows = inserted_rows(&parent);
    let child_rows = inserted_rows(&child);
    let parent_root = session_root(&parent_rows, parent_session, label);
    let parent_tool = parent_rows
        .iter()
        .find(|row| row.span_type == SpanType::Tool)
        .unwrap_or_else(|| panic!("{label}: parent emitted no tool span"));
    let child_root = session_root(&child_rows, child_session, label);

    assert_eq!(
        child_root.parent_span_ids,
        vec![parent_tool.span_id.clone()],
        "{label}: child root was not parented to the spawning tool"
    );

    let configs = child.configs.lock().unwrap();
    let attached = configs.iter().find_map(|config| match &config.destination {
        Some(TraceDestination::ParentSpan { components }) => Some(components),
        _ => None,
    });
    let attached = attached.unwrap_or_else(|| panic!("{label}: child sink was never attached"));
    assert_eq!(
        attached.span_id.as_ref().map(|id| id.as_str()),
        Some(parent_tool.span_id.as_str()),
        "{label}: sink attachment chose a different parent"
    );
    assert_eq!(
        attached.root_span_id.as_ref().map(|id| id.as_str()),
        Some(parent_root.root_span_id.as_str()),
        "{label}: sink attachment chose a different trace root"
    );
}

fn assert_attached_to_session(
    recording: &RecordingSinkFactory,
    parent_session: &str,
    child_session: &str,
) {
    let parent = recording.session(parent_session);
    let child = recording.session(child_session);
    let parent_rows = inserted_rows(&parent);
    let parent_root = session_root(&parent_rows, parent_session, "parent session");
    let child_rows = inserted_rows(&child);
    let child_root = session_root(&child_rows, child_session, "child session");
    assert_eq!(
        child_root.parent_span_ids,
        vec![parent_root.span_id.clone()]
    );
    assert_eq!(child_root.root_span_id, parent_root.root_span_id);
}

fn inserted_rows(record: &RecordedSession) -> Vec<SpanRow> {
    record
        .ops
        .lock()
        .unwrap()
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) => Some(row.clone()),
            SpanOp::Merge(_) => None,
        })
        .collect()
}

fn session_root<'a>(rows: &'a [SpanRow], session: &str, label: &str) -> &'a SpanRow {
    rows.iter()
        .find(|row| {
            row.span_type == SpanType::Task
                && row
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.get("session_id"))
                    .and_then(serde_json::Value::as_str)
                    == Some(session)
        })
        .unwrap_or_else(|| panic!("{label}: no root span found for {session}"))
}

async fn forward_all(events: &mut [Envelope], socket: &Path, host: &HostInfo) {
    for event in events.iter().cloned() {
        forward(event, socket, host).await;
    }
}

async fn forward(event: Envelope, socket: &Path, host: &HostInfo) {
    forward_envelope(&event, socket, host, false)
        .await
        .unwrap_or_else(|error| {
            panic!(
                "forward {} {} event {}: {error}",
                event.source, event.session_id, event.event
            )
        });
}

async fn flush(session: &str, socket: &Path) {
    let result = flush_session(session, socket, 5_000)
        .await
        .unwrap_or_else(|error| panic!("flush {session}: {error}"));
    if !result.flushed || result.pending != 0 || result.accepted_sessions == 0 {
        let status = run_status(StatusArgs {
            socket: Some(socket.to_owned()),
            session_id: Some(session.to_owned()),
        })
        .await;
        panic!("session {session} did not fully flush: {result:?}; status: {status:?}");
    }
}

async fn start_daemon() -> (
    PathBuf,
    tokio::task::JoinHandle<()>,
    Arc<RecordingSinkFactory>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let recording = Arc::new(RecordingSinkFactory::default());
    let daemon = spawn_daemon(socket.clone(), data_dir, recording.clone()).await;
    (socket, daemon, recording, tmp)
}

async fn spawn_daemon(
    socket: PathBuf,
    data_dir: PathBuf,
    recording: Arc<RecordingSinkFactory>,
) -> tokio::task::JoinHandle<()> {
    spawn_daemon_with_timeouts(socket, data_dir, recording, 0, 0).await
}

async fn spawn_daemon_with_timeouts(
    socket: PathBuf,
    data_dir: PathBuf,
    recording: Arc<RecordingSinkFactory>,
    idle_timeout_secs: u64,
    session_idle_timeout_secs: u64,
) -> tokio::task::JoinHandle<()> {
    let opts = ServeOptions {
        version: "test".into(),
        translators: Arc::new(Registry::default_agents()),
        sink_factory: recording.clone(),
        auth_provider: Some(Arc::new(TestAuthProvider)),
    };
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir),
        idle_timeout_secs,
        session_idle_timeout_secs,
        retention: None,
    };
    let daemon = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    for _ in 0..200 {
        if matches!(
            run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            })
            .await,
            Ok(Some(_))
        ) {
            return daemon;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("distributed tracing test daemon did not start");
}

fn test_endpoint(root: &Path) -> PathBuf {
    #[cfg(unix)]
    {
        root.join("distributed.sock")
    }
    #[cfg(windows)]
    {
        let _ = root;
        PathBuf::from(format!(
            r"\\.\pipe\bt-daemon-distributed-test-{}",
            uuid::Uuid::new_v4()
        ))
    }
}
