//! Snapshot the native overflow before Devin can remove it.

use crate::attachments::Attachment;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use std::path::Path;

const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
pub(super) struct Overflow {
    data: String,
}

impl Overflow {
    pub(super) fn attachment(self) -> Option<Attachment> {
        let data = STANDARD.decode(self.data).ok()?;
        (!data.is_empty() && data.len() <= MAX_BYTES)
            .then(|| Attachment::new("devin-shell-output.txt".into(), "text/plain".into(), data))
    }
}

pub(crate) fn capture(payload: &mut serde_json::Value) {
    #[derive(Deserialize)]
    struct PostTool {
        tool_name: String,
        tool_response: Response,
    }
    #[derive(Deserialize)]
    struct Response {
        overflow_path: Option<std::path::PathBuf>,
    }

    if let Some(object) = payload.as_object_mut() {
        object.remove("braintrust_overflow");
    }
    let Ok(event) = PostTool::deserialize(&*payload) else {
        return;
    };
    if event.tool_name != "exec" {
        return;
    }
    if let Some(path) = event.tool_response.overflow_path {
        match snapshot(&path) {
            Ok(Some(overflow)) => payload["braintrust_overflow"] = serde_json::json!(overflow),
            Ok(None) => {}
            Err(error) => tracing::warn!(%error, "could not capture Devin shell overflow"),
        }
    }
}

#[cfg(unix)]
fn snapshot(path: &Path) -> std::io::Result<Option<Overflow>> {
    let uid = unsafe { libc::geteuid() };
    let root = std::env::temp_dir()
        .canonicalize()?
        .join(format!("devin-overflows-{uid}"));
    read_snapshot(path, &root, uid)
}

#[cfg(unix)]
fn read_snapshot(path: &Path, root: &Path, uid: u32) -> std::io::Result<Option<Overflow>> {
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
    };

    fn open_at(
        parent: &std::fs::File,
        name: &std::ffi::CStr,
        flags: i32,
    ) -> std::io::Result<std::fs::File> {
        // Each component is opened relative to the already-open directory so
        // exchanging a path for a symlink cannot redirect the read.
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                flags | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(unsafe { std::fs::File::from_raw_fd(fd) })
    }

    let Some(parent) = path.parent() else {
        return Ok(None);
    };
    let Some(name) = parent
        .file_name()
        .filter(|name| name.as_bytes().starts_with(b"shell-"))
    else {
        return Ok(None);
    };
    if !path.is_absolute()
        || path.file_name().and_then(|name| name.to_str()) != Some("content.txt")
        || parent
            .parent()
            .map(Path::canonicalize)
            .transpose()?
            .as_deref()
            != Some(root)
    {
        return Ok(None);
    }

    let directory = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(root)?;
    let name = std::ffi::CString::new(name.as_bytes())?;
    let subdirectory = open_at(&directory, &name, libc::O_DIRECTORY)?;
    if [directory.metadata()?, subdirectory.metadata()?]
        .iter()
        .any(|m| m.uid() != uid || m.mode() & 0o022 != 0)
    {
        return Ok(None);
    }
    let file = open_at(&subdirectory, c"content.txt", libc::O_NONBLOCK)?;
    let stat = file.metadata()?;
    if !stat.is_file() || stat.uid() != uid || stat.nlink() != 1 || stat.len() > MAX_BYTES as u64 {
        return Ok(None);
    }
    let mut data = Vec::new();
    file.take(MAX_BYTES as u64 + 1).read_to_end(&mut data)?;
    Ok(
        (!data.is_empty() && data.len() <= MAX_BYTES && std::str::from_utf8(&data).is_ok()).then(
            || Overflow {
                data: STANDARD.encode(data),
            },
        ),
    )
}

#[cfg(not(unix))]
fn snapshot(_path: &Path) -> std::io::Result<Option<Overflow>> {
    Ok(None)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[test]
    fn snapshots_native_shell_output_and_ignores_other_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("devin-overflows");
        let shell = root.join("shell-native");
        std::fs::create_dir_all(&shell).unwrap();
        let file = shell.join("content.txt");
        let unrelated = dir.path().join("secret.txt");
        let uid = unsafe { libc::geteuid() };
        std::fs::write(&file, b"full output").unwrap();
        std::fs::write(&unrelated, b"secret").unwrap();
        let snapshot = read_snapshot(&file, &root, uid).unwrap().unwrap();
        assert!(read_snapshot(&unrelated, &root, uid).unwrap().is_none());
        std::fs::remove_file(&file).unwrap();
        std::os::unix::fs::symlink(&unrelated, &file).unwrap();
        assert!(read_snapshot(&file, &root, uid).is_err());
        assert_eq!(snapshot.attachment().unwrap().data, b"full output");
    }
}
