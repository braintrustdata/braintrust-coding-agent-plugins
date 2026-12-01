//! System-wide tracing policy, independent of user and project routes.
use anyhow::Context;
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SystemTraceConfig {
    #[serde(default)]
    pub span_plugins: Vec<PathBuf>,
}

pub(crate) fn path() -> anyhow::Result<PathBuf> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStringExt;
        use windows_sys::Win32::System::Com::CoTaskMemFree;
        use windows_sys::Win32::UI::Shell::{FOLDERID_ProgramData, SHGetKnownFolderPath};
        let mut raw = std::ptr::null_mut();
        // Windows allocates the returned UTF-16 string with CoTaskMemAlloc.
        let status = unsafe {
            SHGetKnownFolderPath(&FOLDERID_ProgramData, 0, std::ptr::null_mut(), &mut raw)
        };
        anyhow::ensure!(
            status >= 0 && !raw.is_null(),
            "cannot resolve system tracing configuration directory (Windows error {status:#x})"
        );
        let mut len = 0;
        unsafe {
            while *raw.add(len) != 0 {
                len += 1;
            }
            let path = PathBuf::from(std::ffi::OsString::from_wide(std::slice::from_raw_parts(
                raw, len,
            )));
            CoTaskMemFree(raw.cast());
            Ok(path.join("Braintrust").join("trace.json"))
        }
    }
    #[cfg(not(windows))]
    {
        Ok(PathBuf::from("/etc/braintrust/trace.json"))
    }
}

impl SystemTraceConfig {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let raw = match std::fs::read(path) {
            Ok(raw) => raw,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default())
            }
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("read system tracing configuration {}", path.display())
                })
            }
        };
        let mut config: Self = serde_json::from_slice(&raw)
            .with_context(|| format!("parse system tracing configuration {}", path.display()))?;
        let directory = path
            .parent()
            .context("system tracing configuration has no parent directory")?;
        for plugin in &mut config.span_plugins {
            if plugin.as_os_str().is_empty() {
                anyhow::bail!("empty mandatory plugin path in {}", path.display());
            }
            if plugin.is_relative() {
                *plugin = directory.join(&*plugin);
            }
        }
        Ok(config)
    }
}

/// Live system policy. An invalid policy prevents delivery until it is repaired.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Policy {
    Valid(Vec<PathBuf>),
    Invalid(String),
}

impl Policy {
    fn read(path: &Path) -> Self {
        match SystemTraceConfig::load(path) {
            Ok(config) => Self::Valid(config.span_plugins),
            Err(error) => Self::Invalid(format!("{error:#}")),
        }
    }
}

// Notification backends may report canonical paths even when the configured
// location contains a symlink, and the final path may not exist yet.
fn canonical_location(path: &Path) -> PathBuf {
    path.ancestors()
        .find_map(|ancestor| {
            let root = ancestor.canonicalize().ok()?;
            Some(root.join(path.strip_prefix(ancestor).ok()?))
        })
        .unwrap_or_else(|| path.to_path_buf())
}

pub(crate) fn watch(path: PathBuf) -> tokio::sync::watch::Receiver<Policy> {
    use notify::{RecursiveMode, Watcher};

    let (sender, receiver) = tokio::sync::watch::channel(Policy::Invalid(
        "system tracing configuration watch is starting".into(),
    ));
    let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut watcher = match notify::recommended_watcher(move |event| {
            let _ = events_tx.send(event);
        }) {
            Ok(watcher) => watcher,
            Err(error) => {
                sender.send_replace(Policy::Invalid(format!(
                    "cannot watch system tracing configuration: {error}"
                )));
                return;
            }
        };
        let mut watched = Vec::<PathBuf>::new();
        loop {
            // Watch existing ancestors individually so a newly created or replaced
            // configuration directory can be registered without a recursive watch.
            let mut watch_error = None;
            if let Some(parent) = path.parent() {
                let directories: Vec<PathBuf> = parent
                    .ancestors()
                    .filter(|directory| directory.is_dir())
                    .take(2)
                    .map(Path::to_path_buf)
                    .collect();
                for directory in &directories {
                    if watched.contains(directory) {
                        continue;
                    }
                    match watcher.watch(directory, RecursiveMode::NonRecursive) {
                        Ok(()) => watched.push(directory.clone()),
                        Err(error) => {
                            watch_error =
                                Some(format!("cannot watch {}: {error}", directory.display()));
                            break;
                        }
                    }
                }
                if watch_error.is_none() {
                    let mut index = 0;
                    while index < watched.len() {
                        if directories.contains(&watched[index]) {
                            index += 1;
                            continue;
                        }
                        let removed = watched.remove(index);
                        if let Err(error) = watcher.unwatch(&removed) {
                            tracing::debug!(path = %removed.display(), %error, "configuration watch already removed");
                        }
                    }
                }
            } else {
                watch_error = Some("system tracing configuration has no parent directory".into());
            }
            let next = match watch_error {
                Some(error) => Policy::Invalid(error),
                None => Policy::read(&path),
            };
            sender.send_if_modified(|current| {
                if *current == next {
                    false
                } else {
                    *current = next;
                    true
                }
            });
            let canonical_target = canonical_location(&path);
            loop {
                tokio::select! {
                    _ = sender.closed() => return,
                    event = events_rx.recv() => match event {
                        None => {
                            sender.send_replace(Policy::Invalid("system tracing configuration watch stopped".into()));
                            return;
                        }
                        Some(Err(error)) => {
                            sender.send_replace(Policy::Invalid(format!("system tracing configuration watch failed: {error}")));
                            break;
                        }
                        Some(Ok(event)) => {
                            if event.need_rescan() || event.paths.is_empty() || event.paths.iter().any(|changed| canonical_target.starts_with(changed) || changed == &canonical_target) {
                                for changed in &event.paths {
                                    let mut index = 0;
                                    while index < watched.len() {
                                        let canonical = canonical_location(&watched[index]);
                                        if canonical == *changed {
                                            let removed = watched.remove(index);
                                            if let Err(error) = watcher.unwatch(&removed) {
                                                tracing::debug!(path = %removed.display(), %error, "configuration watch already removed");
                                            }
                                        } else { index += 1; }
                                    }
                                }
                                break;
                            }
                        }
                    }
                }
            }
        }
    });
    receiver
}

#[cfg(test)]
pub(crate) fn fixed(plugins: Vec<PathBuf>) -> tokio::sync::watch::Receiver<Policy> {
    let (sender, receiver) = tokio::sync::watch::channel(Policy::Valid(plugins));
    tokio::spawn(async move {
        sender.closed().await;
    });
    receiver
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn watches_new_directories_and_atomic_file_replacements() {
        let tmp = tempfile::tempdir().unwrap();
        let directory = tmp.path().join("system");
        let path = directory.join("trace.json");
        let mut policy = watch(path.clone());
        async fn wait_for(policy: &mut tokio::sync::watch::Receiver<Policy>, expected: Policy) {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if *policy.borrow_and_update() == expected {
                        break;
                    }
                    policy.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
        }
        wait_for(&mut policy, Policy::Valid(Vec::new())).await;
        std::fs::create_dir(&directory).unwrap();
        let staged = directory.join("new.json");
        std::fs::write(&staged, r#"{"span_plugins":["one.mjs"]}"#).unwrap();
        std::fs::rename(&staged, &path).unwrap();
        wait_for(&mut policy, Policy::Valid(vec![directory.join("one.mjs")])).await;
        std::fs::write(&staged, r#"{"span_plugins":["two.mjs"]}"#).unwrap();
        std::fs::rename(&staged, &path).unwrap();
        wait_for(&mut policy, Policy::Valid(vec![directory.join("two.mjs")])).await;
        std::fs::remove_dir_all(&directory).unwrap();
        wait_for(&mut policy, Policy::Valid(Vec::new())).await;
        std::fs::create_dir(&directory).unwrap();
        std::fs::write(&path, r#"{"span_plugins":["three.mjs"]}"#).unwrap();
        wait_for(
            &mut policy,
            Policy::Valid(vec![directory.join("three.mjs")]),
        )
        .await;
        std::fs::write(&path, r#"{"span_plugins":["four.mjs"]}"#).unwrap();
        wait_for(&mut policy, Policy::Valid(vec![directory.join("four.mjs")])).await;
    }

    #[test]
    fn loads_relative_paths_and_rejects_invalid_policy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trace.json");
        assert!(SystemTraceConfig::load(&path)
            .unwrap()
            .span_plugins
            .is_empty());
        std::fs::write(&path, r#"{"span_plugins":["redact.mjs"]}"#).unwrap();
        assert_eq!(
            SystemTraceConfig::load(&path).unwrap().span_plugins,
            [dir.path().join("redact.mjs")]
        );
        std::fs::write(&path, r#"{"span_plugins":false}"#).unwrap();
        assert!(SystemTraceConfig::load(&path).is_err());
    }
}
