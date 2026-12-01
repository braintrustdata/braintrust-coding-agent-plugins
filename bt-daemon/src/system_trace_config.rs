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
                for entry in path.ancestors() {
                    match std::fs::symlink_metadata(entry) {
                        Ok(metadata)
                            if metadata.file_type().is_symlink()
                                && std::fs::metadata(entry).is_err() =>
                        {
                            return Err(error).with_context(|| {
                                format!(
                                    "broken system tracing configuration path {}",
                                    entry.display()
                                )
                            });
                        }
                        Ok(_) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => {
                            return Err(error).with_context(|| {
                                format!("inspect system tracing configuration {}", entry.display())
                            })
                        }
                    }
                }
                return Ok(Self::default());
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
                anyhow::bail!("empty global plugin path in {}", path.display());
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
    Starting,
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

    let (sender, receiver) = tokio::sync::watch::channel(Policy::Starting);
    tokio::spawn(async move {
        'restart: loop {
            let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
            let mut watcher = match notify::recommended_watcher(move |event| {
                let _ = events_tx.send(event);
            }) {
                Ok(watcher) => watcher,
                Err(error) => {
                    sender.send_replace(Policy::Invalid(format!(
                        "cannot watch system tracing configuration: {error}"
                    )));
                    tokio::select! { _ = sender.closed() => return, _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {} }
                    continue;
                }
            };
            let mut watched = Vec::<PathBuf>::new();
            loop {
                // Watch existing ancestors individually so a newly created or replaced
                // configuration directory can be registered without a recursive watch.
                let mut watch_error = None;
                let canonical_target = match std::fs::read_link(&path) {
                    Ok(target) if target.is_absolute() => canonical_location(&target),
                    Ok(target) => canonical_location(
                        &path.parent().unwrap_or_else(|| Path::new(".")).join(target),
                    ),
                    Err(_) => canonical_location(&path),
                };
                let configured_target = path
                    .parent()
                    .map(|parent| {
                        canonical_location(parent).join(path.file_name().unwrap_or_default())
                    })
                    .unwrap_or_else(|| path.clone());
                if let Some(parent) = path.parent() {
                    let mut directories = Vec::new();
                    for location in [parent, canonical_target.parent().unwrap_or(parent)] {
                        for directory in location
                            .ancestors()
                            .filter(|directory| directory.is_dir())
                            .take(2)
                        {
                            let directory = canonical_location(directory);
                            if !directories.contains(&directory) {
                                directories.push(directory);
                            }
                        }
                    }
                    if directories.is_empty() {
                        watch_error = Some(format!(
                            "cannot watch an existing parent of {}",
                            path.display()
                        ));
                    }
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
                    watch_error =
                        Some("system tracing configuration has no parent directory".into());
                }
                let failed = watch_error.is_some();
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
                if failed {
                    tokio::select! { _ = sender.closed() => return, _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {} }
                    continue 'restart;
                }
                loop {
                    tokio::select! {
                        _ = sender.closed() => return,
                        event = events_rx.recv() => match event {
                            None => {
                                sender.send_replace(Policy::Invalid("system tracing configuration watch stopped".into()));
                                tokio::select! { _ = sender.closed() => return, _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {} }
                                continue 'restart;
                            }
                            Some(Err(error)) => {
                                sender.send_replace(Policy::Invalid(format!("system tracing configuration watch failed: {error}")));
                                tokio::select! { _ = sender.closed() => return, _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {} }
                                continue 'restart;
                            }
                            Some(Ok(event)) => {
                                use notify::event::{AccessKind, AccessMode, EventKind};
                                if !event.need_rescan() && matches!(event.kind, EventKind::Access(kind) if !matches!(kind, AccessKind::Close(AccessMode::Write))) { continue; }
                                if event.need_rescan() || event.paths.is_empty() || event.paths.iter().any(|changed| {
                                    let entry = changed.parent().map(|parent| canonical_location(parent).join(changed.file_name().unwrap_or_default())).unwrap_or_else(|| changed.clone());
                                    let changed = canonical_location(changed);
                                    canonical_target.starts_with(&changed) || configured_target.starts_with(&entry)
                                }) {
                                    for changed in &event.paths {
                                        let mut index = 0;
                                        while index < watched.len() {
                                            let canonical = canonical_location(&watched[index]);
                                            if canonical == canonical_location(changed) {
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

    #[cfg(unix)]
    #[tokio::test]
    async fn watches_symlink_target_and_holds_when_target_is_missing() {
        use std::os::unix::fs::symlink;
        let tmp = tempfile::tempdir().unwrap();
        let config_dir = tmp.path().join("config");
        let target_dir = tmp.path().join("target");
        std::fs::create_dir(&config_dir).unwrap();
        std::fs::create_dir(&target_dir).unwrap();
        let config = config_dir.join("trace.json");
        let target = target_dir.join("policy.json");
        symlink(&target, &config).unwrap();
        assert!(SystemTraceConfig::load(&config).is_err());
        let mut policy = watch(config.clone());
        async fn wait(
            policy: &mut tokio::sync::watch::Receiver<Policy>,
            predicate: impl Fn(&Policy) -> bool,
        ) {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if predicate(&policy.borrow_and_update()) {
                        return;
                    }
                    policy.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
        }
        wait(
            &mut policy,
            |p| matches!(p, Policy::Invalid(message) if message.contains("broken")),
        )
        .await;
        std::fs::write(&target, r#"{"span_plugins":["one.mjs"]}"#).unwrap();
        wait(&mut policy, |p| {
            *p == Policy::Valid(vec![config_dir.join("one.mjs")])
        })
        .await;
        std::fs::write(&target, r#"{"span_plugins":["two.mjs"]}"#).unwrap();
        wait(&mut policy, |p| {
            *p == Policy::Valid(vec![config_dir.join("two.mjs")])
        })
        .await;
        std::fs::remove_file(&target).unwrap();
        wait(
            &mut policy,
            |p| matches!(p, Policy::Invalid(message) if message.contains("broken")),
        )
        .await;
        let other_dir = tmp.path().join("other");
        std::fs::create_dir(&other_dir).unwrap();
        let other = other_dir.join("new.json");
        std::fs::write(&other, r#"{"span_plugins":["new.mjs"]}"#).unwrap();
        let replacement = config_dir.join("replacement");
        symlink(&other, &replacement).unwrap();
        std::fs::rename(&replacement, &config).unwrap();
        wait(&mut policy, |p| {
            *p == Policy::Valid(vec![config_dir.join("new.mjs")])
        })
        .await;
        std::fs::write(&other, r#"{"span_plugins":["newer.mjs"]}"#).unwrap();
        wait(&mut policy, |p| {
            *p == Policy::Valid(vec![config_dir.join("newer.mjs")])
        })
        .await;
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
