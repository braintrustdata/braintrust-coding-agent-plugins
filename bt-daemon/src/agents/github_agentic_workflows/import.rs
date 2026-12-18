//! Read the redacted agent transcript from a completed GitHub Agentic Workflows run.
use crate::agents::github_agentic_workflows::observation::{
    milliseconds, parse_timestamp, Event, Observation, SessionStart,
};
use crate::agents::{Agent, GitHubAgenticWorkflows};
use crate::wire::Envelope;
use anyhow::{ensure, Context};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader};
use std::path::Path;

pub(crate) fn envelopes(path: &Path) -> anyhow::Result<Vec<Envelope>> {
    let display_name = GitHubAgenticWorkflows.identity().display_name;
    let file = crate::regular_file::open(path)
        .with_context(|| format!("open {display_name} artifact {}", path.display()))?;
    let mut digest = Sha256::new();
    let mut sessions = vec![Vec::new()];
    let mut native_session = None;
    for (index, line) in BufReader::new(file).lines().enumerate() {
        let position = index + 1;
        let context = || {
            format!(
                "read {display_name} artifact {} line {position}",
                path.display()
            )
        };
        let line = line.with_context(context)?;
        if line.trim().is_empty() {
            continue;
        }
        digest.update(line.as_bytes());
        digest.update(b"\n");
        let Some(observation) = Observation::parse(&line, position).with_context(context)? else {
            continue;
        };
        // The bootstrap can concatenate observations from separate retry
        // sessions. A new root initialization establishes a new session;
        // child initialization and repeated root initialization do not.
        if matches!(observation.event, Event::Init(_))
            && observation.fields.scope.parent_tool().is_none()
        {
            if let Some(id) = usable_id(observation.fields.scope.session_id.as_deref()) {
                if native_session
                    .as_deref()
                    .is_some_and(|previous| previous != id)
                {
                    sessions.push(Vec::new());
                }
                native_session = Some(id.to_owned());
            }
        }
        if let Some(session) = sessions.last_mut() {
            session.push(observation);
        }
    }
    let digest = format!("{:x}", digest.finalize());
    let mut entries = Vec::new();
    for session in sessions.into_iter().filter(|session| !session.is_empty()) {
        append_session(&mut entries, session, &digest)?;
    }
    ensure!(
        !entries.is_empty(),
        "{} contains no supported {display_name} agent events",
        path.display()
    );
    Ok(entries)
}

fn append_session(
    entries: &mut Vec<Envelope>,
    observations: Vec<Observation>,
    digest: &str,
) -> anyhow::Result<()> {
    let init = observations
        .iter()
        .find_map(|observation| match &observation.event {
            Event::Init(info) if observation.fields.scope.parent_tool().is_none() => {
                Some((observation, info))
            }
            _ => None,
        });
    let native_id = init
        .and_then(|(observation, _)| usable_id(observation.fields.scope.session_id.as_deref()))
        .or_else(|| {
            observations
                .iter()
                .filter(|observation| {
                    observation.fields.scope.parent_tool().is_none()
                        && matches!(observation.event, Event::Result(_))
                })
                .find_map(|observation| usable_id(observation.fields.scope.session_id.as_deref()))
        });
    let id = native_id
        .map(str::to_owned)
        .unwrap_or_else(|| format!("artifact-{digest}"));
    let info = init.map(|(_, info)| info.clone()).unwrap_or_default();
    let start_ms = info
        .start_time
        .as_deref()
        .and_then(parse_timestamp)
        .or_else(|| init.and_then(|(observation, _)| observation.fields.timestamp_ms))
        .or_else(|| {
            observations
                .iter()
                .filter_map(|observation| {
                    let timestamp = observation.fields.timestamp_ms?;
                    match &observation.event {
                        Event::Result(result)
                            if observation.fields.scope.parent_tool().is_none() =>
                        {
                            timestamp.checked_sub(result.duration_ms.and_then(milliseconds)?)
                        }
                        Event::Error(_)
                        | Event::Execution(_)
                        | Event::Inference(_)
                        | Event::Result(_)
                        | Event::ToolComplete(_) => None,
                        _ => Some(timestamp),
                    }
                })
                .min()
        });
    let start = SessionStart {
        native_session_id: native_id.map(str::to_owned),
        start_ms,
        info,
    };
    entries.push(envelope(&id, "SessionStart", start_ms, &start)?);
    for observation in observations {
        entries.push(envelope(
            &id,
            "Observation",
            observation.fields.timestamp_ms,
            &observation,
        )?);
    }
    Ok(())
}

fn usable_id(id: Option<&str>) -> Option<&str> {
    id.filter(|id| !id.trim().is_empty() && !id.chars().any(char::is_control))
}

fn envelope(
    session_id: &str,
    event: &str,
    timestamp_ms: Option<i64>,
    payload: &impl Serialize,
) -> anyhow::Result<Envelope> {
    Ok(crate::transcript_import::envelope(
        GitHubAgenticWorkflows.identity().source,
        None,
        session_id,
        event,
        // The wire requires a clock. Translation uses the optional native
        // timestamp in the payload, so this sentinel never becomes span timing.
        timestamp_ms.unwrap_or_default(),
        serde_json::to_value(payload)?,
    ))
}
