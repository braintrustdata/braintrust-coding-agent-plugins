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

pub(crate) fn watch(path: PathBuf) -> tokio::sync::watch::Receiver<Policy> {
    let (sender, receiver) = tokio::sync::watch::channel(Policy::read(&path));
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            if sender.is_closed() {
                break;
            }
            let next = Policy::read(&path);
            sender.send_if_modified(|current| {
                if *current == next {
                    false
                } else {
                    *current = next;
                    true
                }
            });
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
