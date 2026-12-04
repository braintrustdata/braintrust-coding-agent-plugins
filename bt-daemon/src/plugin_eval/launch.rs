//! Launch `claude plugin eval` so its results and agent transcripts survive
//! long enough to sync.

use super::claude_result::RESULT_FILE_NAME;
use crate::managed_run::ManagedRun;
use crate::{env, subprocess};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

/// How an eval invocation was adjusted, and where its results land.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EvalInvocation {
    /// Arguments after `claude plugin eval`.
    pub args: Vec<OsString>,
    /// The result document Claude Code writes, when the invocation runs a suite.
    pub result_file: Option<PathBuf>,
    /// Whether this command, not the user, asked Claude Code to keep the run
    /// sandboxes, and therefore deletes them after syncing.
    pub owns_sandboxes: bool,
}

/// Whether `claude plugin eval` arguments run a suite that produces results.
/// Authoring (`init`) and help invocations do not.
pub(crate) fn runs_suite(args: &[OsString]) -> bool {
    !(args.first().is_some_and(|arg| arg == "init")
        || args.iter().any(|arg| arg == "--help" || arg == "-h"))
}

/// A result file's modification time, if it exists. A result is new only if
/// this changed across the invocation, so a stale result left in a reused
/// `--output-dir` is never synced.
pub(crate) fn result_stamp(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
}

impl EvalInvocation {
    /// Add `--keep-temp` so each run's native transcript survives the suite,
    /// and `--output-dir` when the user did not choose where results go.
    /// Authoring (`init`) and help invocations pass through unchanged. The
    /// plugin trust prompt is never answered on the user's behalf.
    pub fn new(user_args: Vec<OsString>, default_output_dir: impl FnOnce() -> PathBuf) -> Self {
        if !runs_suite(&user_args) {
            return Self {
                args: user_args,
                result_file: None,
                owns_sandboxes: false,
            };
        }
        let keep_temp = user_args.iter().any(|arg| arg == "--keep-temp");
        let output_dir = option_value(&user_args, "--output-dir").map(PathBuf::from);
        let mut args = Vec::new();
        if !keep_temp {
            args.push(OsString::from("--keep-temp"));
        }
        let result_file = match output_dir {
            Some(dir) => dir.join(RESULT_FILE_NAME),
            None => {
                let dir = default_output_dir();
                args.push(OsString::from("--output-dir"));
                args.push(dir.clone().into_os_string());
                dir.join(RESULT_FILE_NAME)
            }
        };
        args.extend(user_args);
        Self {
            args,
            result_file: Some(result_file),
            owns_sandboxes: !keep_temp,
        }
    }
}

/// The value of `--name VALUE` or `--name=VALUE`.
fn option_value(args: &[OsString], name: &str) -> Option<OsString> {
    let prefix = format!("{name}=");
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == name {
            return args.next().cloned();
        }
        if let Some(value) = arg.to_str().and_then(|arg| arg.strip_prefix(&prefix)) {
            return Some(OsString::from(value));
        }
    }
    None
}

/// A results directory for invocations that did not choose one.
pub(crate) fn default_output_dir() -> PathBuf {
    let stamp = chrono::Utc::now().format("%Y-%m-%dT%H-%M-%S%.3fZ");
    std::env::temp_dir()
        .join("bt-claude-plugin-eval")
        .join(format!(
            "{stamp}-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..8]
        ))
}

/// Run `claude plugin eval` in the foreground with inherited stdio. An
/// interrupt reaches Claude Code through the terminal; it writes partial
/// results before exiting, so this waits for it. A second interrupt stops it.
pub(crate) async fn run(invocation: &EvalInvocation) -> anyhow::Result<std::process::ExitStatus> {
    // Honor the same executable override as `bt trace run claude`.
    let (executable_env, default_executable) = ManagedRun::executable(&crate::agents::Claude);
    let executable =
        env::var_os(executable_env).unwrap_or_else(|| OsString::from(default_executable));
    let mut command: tokio::process::Command = subprocess::interactive_command(&executable).into();
    command
        .args([OsStr::new("plugin"), OsStr::new("eval")])
        .args(&invocation.args);
    let mut child = command.spawn().map_err(|error| {
        anyhow::anyhow!("failed to launch {}: {error}", executable.to_string_lossy())
    })?;
    let mut interrupts = 0;
    loop {
        tokio::select! {
            status = child.wait() => return Ok(status?),
            result = tokio::signal::ctrl_c() => {
                result?;
                interrupts += 1;
                if interrupts > 1 {
                    child.start_kill()?;
                    return Ok(child.wait().await?);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn injects_keep_temp_and_an_output_directory() {
        let invocation = EvalInvocation::new(args(&[".", "--runs", "1"]), || PathBuf::from("/out"));
        assert_eq!(
            invocation.args,
            args(&["--keep-temp", "--output-dir", "/out", ".", "--runs", "1"])
        );
        assert_eq!(
            invocation.result_file,
            Some(PathBuf::from("/out").join(RESULT_FILE_NAME))
        );
        assert!(invocation.owns_sandboxes);
    }

    #[test]
    fn honors_user_output_directory_and_kept_sandboxes() {
        for user in [
            args(&[".", "--keep-temp", "--output-dir", "results"]),
            args(&[".", "--keep-temp", "--output-dir=results"]),
        ] {
            let invocation = EvalInvocation::new(user.clone(), || unreachable!());
            assert_eq!(invocation.args, user);
            assert_eq!(
                invocation.result_file,
                Some(PathBuf::from("results").join(RESULT_FILE_NAME))
            );
            assert!(!invocation.owns_sandboxes);
        }
    }

    #[test]
    fn authoring_and_help_pass_through() {
        for user in [args(&["init", "--bare", "case"]), args(&["--help"])] {
            assert!(
                !runs_suite(&user),
                "{user:?} needs no Braintrust destination"
            );
            let invocation = EvalInvocation::new(user.clone(), || unreachable!());
            assert_eq!(invocation.args, user);
            assert_eq!(invocation.result_file, None);
            assert!(!invocation.owns_sandboxes);
        }
    }
}
