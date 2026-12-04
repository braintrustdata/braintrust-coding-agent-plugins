//! The temporary directory `claude plugin eval` creates for each agent run.
//!
//! A run sandbox holds `out/trace.jsonl` (the stream-json session),
//! `config/` (the run's Claude config directory, including the native session
//! transcript under `config/projects/`), and `sealed/` (the home and temporary
//! directories the plugin under test could write). Claude Code removes it after
//! the suite unless `--keep-temp` is passed, in which case it makes the
//! sandbox read-only and `sealed/` inaccessible.

use super::claude_result::{EvalResult, Run, StreamSummary};
use super::plan::{RunArtifacts, TraceUnavailable};
use crate::args::ImportSource;
use std::path::{Path, PathBuf};

/// Prefix of the sandbox directories Claude Code creates in the temp root.
const SANDBOX_PREFIX: &str = "e-";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunSandbox {
    root: PathBuf,
}

impl RunSandbox {
    /// The sandbox containing a run's `tracePath`, if it has the expected
    /// `<sandbox>/out/trace.jsonl` shape.
    pub fn from_trace_path(trace_path: &Path) -> Option<Self> {
        let out = trace_path.parent()?;
        if out.file_name()? != "out" {
            return None;
        }
        Some(Self {
            root: out.parent()?.to_path_buf(),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The run's native Claude Code transcript.
    pub fn transcript(&self, session_id: &str) -> anyhow::Result<PathBuf> {
        crate::transcript_import::find_in_config(
            ImportSource::Claude,
            &self.root.join("config"),
            session_id,
        )
    }

    /// Delete a sandbox this command asked Claude Code to keep. Only
    /// directories with Claude Code's sandbox name directly inside one of the
    /// canonical `temp_roots` are removed.
    fn remove(&self, temp_roots: &[PathBuf]) -> anyhow::Result<()> {
        if !self.root.exists() {
            return Ok(());
        }
        let name_matches = self
            .root
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(SANDBOX_PREFIX));
        let parent = self
            .root
            .parent()
            .and_then(|parent| parent.canonicalize().ok());
        let in_temp_root = parent.is_some_and(|parent| temp_roots.contains(&parent));
        if !name_matches || !in_temp_root {
            anyhow::bail!(
                "refusing to delete {}: it is not a claude plugin eval sandbox",
                self.root.display()
            );
        }
        make_removable(&self.root)?;
        std::fs::remove_dir_all(&self.root)
            .map_err(|error| anyhow::anyhow!("could not delete {}: {error}", self.root.display()))
    }
}

/// What a run's kept sandbox holds: its session identity, final response,
/// and native transcript.
pub(crate) fn run_artifacts(run: &Run) -> RunArtifacts {
    let Some(trace_path) = run.trace_path.as_deref() else {
        return RunArtifacts::unavailable(TraceUnavailable::Unreadable(
            "the result does not record the run's trace".into(),
        ));
    };
    let Some(sandbox) = RunSandbox::from_trace_path(trace_path) else {
        return RunArtifacts::unavailable(TraceUnavailable::Unreadable(format!(
            "unrecognized trace location {}",
            trace_path.display()
        )));
    };
    if !sandbox.root.is_dir() {
        return RunArtifacts::unavailable(TraceUnavailable::SandboxDeleted);
    }
    let summary = match StreamSummary::read(trace_path) {
        Ok(summary) => summary,
        Err(error) => {
            return RunArtifacts::unavailable(TraceUnavailable::Unreadable(error.to_string()))
        }
    };
    let transcript = match summary.session_id.as_deref() {
        Some(session_id) => sandbox
            .transcript(session_id)
            .map_err(|error| TraceUnavailable::Unreadable(error.to_string())),
        None => Err(TraceUnavailable::Unreadable(
            "the run's trace names no session".into(),
        )),
    };
    RunArtifacts {
        session_id: summary.session_id,
        final_message: summary.final_message,
        transcript,
    }
}

/// Every sandbox the result refers to.
pub(crate) fn sandboxes(result: &EvalResult) -> Vec<RunSandbox> {
    let mut sandboxes = result
        .runs()
        .filter_map(|(_, _, _, run)| run.trace_path.as_deref())
        .filter_map(RunSandbox::from_trace_path)
        .collect::<Vec<_>>();
    sandboxes.sort_by(|left, right| left.root.cmp(&right.root));
    sandboxes.dedup();
    sandboxes
}

/// Delete the sandboxes kept only so their transcripts could be imported,
/// reporting each one that cannot be deleted.
pub(crate) fn remove_all(sandboxes: &[RunSandbox]) -> Vec<anyhow::Error> {
    let roots = temp_roots();
    sandboxes
        .iter()
        .filter_map(|sandbox| sandbox.remove(&roots).err())
        .collect()
}

fn temp_roots() -> Vec<PathBuf> {
    let mut roots = vec![std::env::temp_dir()];
    if cfg!(unix) {
        roots.push(PathBuf::from("/tmp"));
    }
    roots
        .into_iter()
        .filter_map(|root| root.canonicalize().ok())
        .collect()
}

/// Restore owner access to every directory of a sealed, read-only sandbox so
/// it can be deleted. Symbolic links are never followed.
#[cfg(unix)]
fn make_removable(directory: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let metadata = std::fs::symlink_metadata(directory)?;
    if !metadata.is_dir() {
        return Ok(());
    }
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).map_err(
        |error| anyhow::anyhow!("could not make {} removable: {error}", directory.display()),
    )?;
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            make_removable(&entry.path())?;
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn make_removable(_directory: &Path) -> anyhow::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removal_rejects_directories_that_are_not_sandboxes() {
        let directory = tempfile::tempdir().unwrap();
        let other = directory.path().join("not-a-sandbox");
        std::fs::create_dir_all(other.join("out")).unwrap();
        let sandbox = RunSandbox::from_trace_path(&other.join("out/trace.jsonl")).unwrap();
        assert_eq!(remove_all(&[sandbox]).len(), 1);
        assert!(other.exists());
    }

    #[cfg(unix)]
    #[test]
    fn removal_unseals_kept_sandboxes() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::Builder::new()
            .prefix(SANDBOX_PREFIX)
            .tempdir_in(std::env::temp_dir())
            .unwrap()
            .keep();
        let sealed = root.join("sealed/home");
        std::fs::create_dir_all(&sealed).unwrap();
        std::fs::write(sealed.join("file"), "x").unwrap();
        std::fs::create_dir_all(root.join("out")).unwrap();
        for directory in [root.join("sealed"), root.clone()] {
            let mode = if directory == root { 0o500 } else { 0o000 };
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        let sandbox = RunSandbox::from_trace_path(&root.join("out/trace.jsonl")).unwrap();
        assert!(remove_all(&[sandbox]).is_empty());
        assert!(!root.exists());
    }
}
