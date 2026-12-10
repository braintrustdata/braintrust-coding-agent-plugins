//! Socket and data-directory resolution. Both `serve` and `hook` must agree on
//! the defaults, so the logic lives here. See `docs/protocol.md`.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

/// Env override for the socket path (also settable via `--socket`).
pub const SOCKET_ENV: &str = "BRAINTRUST_DAEMON_SOCKET";
/// Env override for the data/journal directory.
pub const DATA_DIR_ENV: &str = "BRAINTRUST_DAEMON_DATA_DIR";
/// Env override for the current agent's non-credential tracing settings file.
pub const SETTINGS_ENV: &str = "BRAINTRUST_DAEMON_CONFIG";
/// Env override for Antigravity's native configuration directory. Primarily
/// useful for isolated validation and managed environments.
pub const ANTIGRAVITY_CONFIG_DIR_ENV: &str = "BRAINTRUST_ANTIGRAVITY_CONFIG_DIR";
/// Env override for Cursor's per-user local plugin directory.
pub const CURSOR_PLUGIN_DIR_ENV: &str = "BRAINTRUST_CURSOR_PLUGIN_DIR";
/// Env override for Cursor's per-user configuration directory.
pub const CURSOR_CONFIG_DIR_ENV: &str = "BRAINTRUST_CURSOR_CONFIG_DIR";

fn home() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Locate a repository root from the invocation directory.
pub(crate) fn repository_root(start: &Path) -> anyhow::Result<PathBuf> {
    start
        .ancestors()
        .find(|dir| dir.join(".git").exists())
        .map(Path::to_path_buf)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "project scope requires a Git repository (starting at {})",
                start.display()
            )
        })
}

/// Whether a source can load shared repository tracing settings.
pub(crate) fn supports_project_settings(source: &str) -> bool {
    matches!(
        source,
        "claude"
            | "claude-code"
            | "cursor"
            | "opencode"
            | "pi"
            | "codex"
            | "muse"
            | "muse-code"
            | "devin"
            | "grok"
            | "antigravity"
    )
}

pub(crate) fn project_settings_path(source: &str, start: &Path) -> anyhow::Result<PathBuf> {
    if !supports_project_settings(source) {
        anyhow::bail!("project scope is not supported for {source}");
    }
    Ok(repository_root(start)?.join(".braintrust.json"))
}

/// Resolve the socket path: explicit `override` → `$BRAINTRUST_DAEMON_SOCKET` →
/// `$XDG_RUNTIME_DIR/braintrust/daemon.sock` → `~/.braintrust/run/daemon.sock`.
pub fn socket_path(explicit: Option<&Path>) -> PathBuf {
    if let Some(p) = explicit {
        return p.to_path_buf();
    }
    if let Some(p) = crate::env::var_os(SOCKET_ENV) {
        return PathBuf::from(p);
    }
    #[cfg(windows)]
    {
        PathBuf::from(windows_pipe_name(
            &std::env::var("USERDOMAIN").unwrap_or_default(),
            &std::env::var("USERNAME").unwrap_or_default(),
        ))
    }
    #[cfg(unix)]
    if let Some(rt) = std::env::var_os("XDG_RUNTIME_DIR") {
        if !rt.is_empty() {
            return PathBuf::from(rt).join("braintrust").join("daemon.sock");
        }
    }
    #[cfg(unix)]
    {
        home().join(".braintrust").join("run").join("daemon.sock")
    }
}

/// Per-user Windows pipe. The JS daemon client derives the same name.
#[cfg(any(windows, test))]
fn windows_pipe_name(domain: &str, user: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{domain}\\{user}").as_bytes());
    let suffix: String = digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!(r"\\.\pipe\braintrust-bt-daemon-{suffix}")
}

/// Resolve the data dir: explicit `override` → `$BRAINTRUST_DAEMON_DATA_DIR` →
/// `$XDG_STATE_HOME/braintrust/bt-daemon` → `~/.braintrust/state/bt-daemon`.
pub fn data_dir(explicit: Option<&Path>) -> PathBuf {
    if let Some(p) = explicit {
        return p.to_path_buf();
    }
    if let Some(p) = crate::env::var_os(DATA_DIR_ENV) {
        return PathBuf::from(p);
    }
    #[cfg(windows)]
    if let Some(local) = std::env::var_os("LOCALAPPDATA") {
        if !local.is_empty() {
            return PathBuf::from(local).join("Braintrust").join("bt-daemon");
        }
    }
    #[cfg(unix)]
    if let Some(s) = std::env::var_os("XDG_STATE_HOME") {
        if !s.is_empty() {
            return PathBuf::from(s).join("braintrust").join("bt-daemon");
        }
    }
    home().join(".braintrust").join("state").join("bt-daemon")
}

/// Resolve one coding agent's persistent tracing settings file.
///
/// An explicit override and `$BRAINTRUST_DAEMON_CONFIG` remain useful for
/// isolated tests and managed environments. Normal setup keeps every agent independent
/// by writing into that agent's native configuration directory.
pub fn agent_settings_path(source: &str, explicit: Option<&Path>) -> PathBuf {
    if let Some(path) = explicit {
        return path.to_path_buf();
    }
    if let Some(path) = crate::env::var_os(SETTINGS_ENV) {
        return PathBuf::from(path);
    }
    match source {
        "codex" => home().join(".codex").join("braintrust.json"),
        "muse" => muse_config_dir().join("braintrust.json"),
        "claude" | "claude-code" => claude_config_dir().join("braintrust.json"),
        "opencode" => std::env::var_os("XDG_CONFIG_HOME")
            .filter(|path| !path.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home().join(".config"))
            .join("opencode")
            .join("braintrust.json"),
        "pi" => home().join(".pi").join("agent").join("braintrust.json"),
        "grok" => home().join(".grok").join("braintrust.json"),
        "antigravity" => home()
            .join(".gemini")
            .join("config")
            .join("braintrust.json"),
        "cursor" => home().join(".cursor").join("braintrust.json"),
        other => data_dir(None).join("agents").join(format!("{other}.json")),
    }
}

/// Codex's home directory: `CODEX_HOME` when set, else `~/.codex`.
pub(crate) fn codex_home() -> PathBuf {
    codex_home_in(&home())
}

/// [`codex_home`] relative to an explicit user home directory.
pub(crate) fn codex_home_in(home: &Path) -> PathBuf {
    crate::env::var_os("CODEX_HOME")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".codex"))
}

/// Muse Code's user configuration directory.
pub(crate) fn muse_config_dir() -> PathBuf {
    std::env::var_os("XDG_CONFIG_HOME")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".config"))
        .join("muse")
}

/// Claude Code's shared settings file. Braintrust never mutates this file;
/// setup only inspects it for obsolete tracing-specific environment entries.
pub(crate) fn claude_settings_path() -> PathBuf {
    claude_config_dir().join("settings.json")
}

fn claude_config_dir() -> PathBuf {
    let home = home();
    claude_config_dir_from(std::env::var_os("CLAUDE_CONFIG_DIR").as_deref(), &home)
}

fn claude_config_dir_from(config_dir: Option<&OsStr>, home: &Path) -> PathBuf {
    config_dir
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".claude"))
}

/// Resolve Antigravity's native configuration directory.
pub(crate) fn antigravity_config_dir() -> PathBuf {
    if let Some(path) = crate::env::var_os(ANTIGRAVITY_CONFIG_DIR_ENV) {
        if !path.is_empty() {
            return PathBuf::from(path);
        }
    }
    home().join(".gemini").join("config")
}

/// Resolve Cursor's per-user local plugin directory for the tracing plugin.
pub(crate) fn cursor_plugin_dir() -> PathBuf {
    crate::env::var_os(CURSOR_PLUGIN_DIR_ENV)
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".cursor").join("plugins").join("local"))
        .join("trace-cursor")
}

/// Resolve Cursor's per-user configuration directory.
pub(crate) fn cursor_config_dir() -> PathBuf {
    crate::env::var_os(CURSOR_CONFIG_DIR_ENV)
        .or_else(|| std::env::var_os("CURSOR_CONFIG_DIR"))
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".cursor"))
}

/// Create `dir` (and parents) accessible only to the current user: mode 0700
/// on unix, an inheritable owner-only DACL on Windows.
pub fn ensure_private_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let perms = std::fs::Permissions::from_mode(0o700);
        std::fs::set_permissions(dir, perms)?;
    }
    // Replacing a directory's DACL re-applies inheritance to everything
    // beneath it, so only do so when it is not already private.
    #[cfg(windows)]
    if !crate::win_acl::is_owner_only(dir, true)? {
        crate::win_acl::restrict_to_owner(dir, true)?;
    }
    Ok(())
}

/// Make an existing file readable and writable only by the current user:
/// mode 0600 on unix, an owner-only DACL on Windows.
pub(crate) fn restrict_file_to_owner(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
    }
    #[cfg(windows)]
    {
        crate::win_acl::restrict_to_owner(path, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_paths_take_precedence() {
        let socket = Path::new("custom-endpoint");
        let data = Path::new("custom-data");
        assert_eq!(socket_path(Some(socket)), socket);
        assert_eq!(data_dir(Some(data)), data);
        assert_eq!(
            agent_settings_path("codex", Some(Path::new("config.json"))),
            Path::new("config.json")
        );
    }

    // Shared vectors with src/runtime/js-daemon-client/tests/client.test.ts.
    #[test]
    fn windows_pipe_name_matches_the_js_client_contract() {
        assert_eq!(
            windows_pipe_name("ACME", "alice"),
            r"\\.\pipe\braintrust-bt-daemon-d2c39c8776cb1638"
        );
        assert_eq!(
            windows_pipe_name("", ""),
            r"\\.\pipe\braintrust-bt-daemon-a9253dc8529dd214"
        );
    }

    #[test]
    fn private_directory_is_created() {
        let temp = tempfile::tempdir().unwrap();
        let nested = temp.path().join("one/two");
        ensure_private_dir(&nested).unwrap();
        assert!(nested.is_dir());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&nested).unwrap().permissions().mode() & 0o777,
                0o700
            );
        }
        #[cfg(windows)]
        {
            use crate::win_acl::test_support::{
                assert_only_owner_access, assert_owner_only, path_dacl_sddl,
            };
            assert_owner_only(&path_dacl_sddl(&nested), true);
            // Later starts recognize the DACL and skip re-propagating it.
            assert!(crate::win_acl::is_owner_only(&nested, true).unwrap());
            let child = nested.join("journal.jsonl");
            std::fs::write(&child, "{}").unwrap();
            assert_only_owner_access(&path_dacl_sddl(&child));
        }
    }

    /// A directory ACL does not stop Windows users from opening the files
    /// beneath it, so existing children must lose access inherited from a
    /// shared parent.
    #[cfg(windows)]
    #[test]
    fn private_directory_revokes_access_children_inherited_from_a_shared_parent() {
        use crate::win_acl::test_support::{
            assert_only_owner_access, assert_owner_only, path_dacl_sddl, set_sddl,
        };
        let temp = tempfile::tempdir().unwrap();
        let shared = temp.path().join("shared");
        std::fs::create_dir(&shared).unwrap();
        set_sddl(&shared, "D:P(A;OICI;FA;;;{user})(A;OICI;FA;;;WD)");
        let data = shared.join("bt-daemon");
        std::fs::create_dir(&data).unwrap();
        let child = data.join("journal.jsonl");
        std::fs::write(&child, "{}").unwrap();
        assert!(path_dacl_sddl(&child).contains(";WD)"));

        ensure_private_dir(&data).unwrap();

        assert_owner_only(&path_dacl_sddl(&data), true);
        assert_only_owner_access(&path_dacl_sddl(&child));
    }

    #[test]
    fn claude_config_dir_override_selects_the_active_settings_directory() {
        assert_eq!(
            claude_config_dir_from(
                Some(OsStr::new("/tmp/custom-claude")),
                Path::new("/home/test")
            ),
            Path::new("/tmp/custom-claude")
        );
        assert_eq!(
            claude_config_dir_from(Some(OsStr::new("")), Path::new("/home/test")),
            Path::new("/home/test/.claude")
        );
    }
}
