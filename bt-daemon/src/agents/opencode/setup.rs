//! OpenCode: the npm plugin listed in `opencode.json`. OpenCode installs it
//! from that entry, so no OpenCode CLI is involved.

use crate::agents::schema::{OpenCodeConfig, OpenCodePlugin};
use crate::agents::OpenCode;
use crate::paths;
use crate::setup::common::{edit_json, npm_major_spec, plugin_source, CommandRunner, FileAccess};
use crate::setup::Setup;
use anyhow::bail;
#[cfg(test)]
use serde_json::Value;
use std::path::{Path, PathBuf};

const PACKAGE: &str = "@braintrust/trace-opencode";
const PACKAGE_MANIFEST: &str = plugin_source!("opencode/content/package.json");
const NOT_INSTALLED: &str =
    "OpenCode tracing plugin is not installed; run `bt trace install opencode`";

/// The plugin entry for the bundled major version, e.g. `…@^1`.
fn plugin_spec() -> anyhow::Result<String> {
    npm_major_spec(PACKAGE, PACKAGE_MANIFEST)
}

/// `opencode.json` sits beside the agent's Braintrust settings file.
fn config_path() -> PathBuf {
    paths::agent_settings_path("opencode", None)
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("opencode.json")
}

fn is_ours(plugin: &OpenCodePlugin) -> bool {
    plugin.matches_package(PACKAGE)
}

fn enable_at(path: &Path) -> anyhow::Result<()> {
    edit_json(
        path,
        FileAccess::Inherited,
        |config: &mut OpenCodeConfig, _| {
            config.replace_plugin(is_ours, OpenCodePlugin::Package(plugin_spec()?));
            Ok(())
        },
    )
}

fn update_at(path: &Path) -> anyhow::Result<()> {
    edit_json(
        path,
        FileAccess::Inherited,
        |config: &mut OpenCodeConfig, existed| {
            if !existed {
                bail!(NOT_INSTALLED);
            }
            if config.find_plugin(is_ours).is_none() {
                bail!(NOT_INSTALLED);
            }
            config.replace_plugin(is_ours, OpenCodePlugin::Package(plugin_spec()?));
            Ok(())
        },
    )
}

fn disable_at(path: &Path) -> anyhow::Result<()> {
    edit_json(
        path,
        FileAccess::Inherited,
        |config: &mut OpenCodeConfig, _| {
            config.retain_plugins(|plugin| !is_ours(plugin));
            Ok(())
        },
    )
}

fn diagnose_at(path: &Path) -> anyhow::Result<()> {
    let raw = std::fs::read(path).map_err(|error| {
        anyhow::anyhow!(
            "cannot read {}: {error}; run `bt trace install opencode`",
            path.display()
        )
    })?;
    let config: OpenCodeConfig = serde_json::from_slice(&raw)?;
    anyhow::ensure!(
        config
            .find_plugin(|plugin| plugin.references_package(PACKAGE))
            .is_some(),
        "Braintrust tracing plugin is not installed; run `bt trace install opencode`"
    );
    Ok(())
}

impl Setup for OpenCode {
    fn enable(&self, _runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        enable_at(&config_path())
    }

    fn disable(&self, _runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        disable_at(&config_path())
    }

    fn update(&self, _runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        update_at(&config_path())
    }

    fn diagnose(&self, _runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        diagnose_at(&config_path())
    }

    /// Whether `opencode.json` pins a version other than the bundled one.
    fn stale(&self) -> bool {
        let Ok(raw) = std::fs::read(config_path()) else {
            return false;
        };
        let Ok(config) = serde_json::from_slice::<OpenCodeConfig>(&raw) else {
            return false;
        };
        let expected = plugin_spec().ok();
        config
            .find_plugin(is_ours)
            .and_then(OpenCodePlugin::package)
            .is_some_and(|plugin| Some(plugin) != expected.as_deref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doctor_reports_missing_invalid_and_installed_config() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode.json");
        assert!(diagnose_at(&path).is_err());
        std::fs::write(&path, "invalid").unwrap();
        assert!(diagnose_at(&path).is_err());
        std::fs::write(&path, r#"{"plugin":["other"]}"#).unwrap();
        assert!(diagnose_at(&path).is_err());
        std::fs::write(
            &path,
            r#"{"plugin":[["@braintrust/trace-opencode@^1",{"custom":true}]]}"#,
        )
        .unwrap();
        assert!(diagnose_at(&path).is_ok());
        std::fs::write(
            &path,
            r#"{"plugin":[["@braintrust/trace-opencode-extra",{}]]}"#,
        )
        .unwrap();
        assert!(diagnose_at(&path).is_err());
        enable_at(&path).unwrap();
        assert!(diagnose_at(&path).is_ok());
    }

    #[test]
    fn reconciles_the_published_plugin_and_preserves_config() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode.json");
        std::fs::write(
            &path,
            r#"{"plugin":["other","@braintrust/trace-opencode@0.9.0"],"model":"test/model"}"#,
        )
        .unwrap();

        enable_at(&path).unwrap();

        let config: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(config["model"], "test/model");
        assert_eq!(
            config["plugin"],
            serde_json::json!(["other", plugin_spec().unwrap()])
        );
    }

    #[test]
    fn enable_creates_a_missing_config() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode/opencode.json");

        enable_at(&path).unwrap();

        let config: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(
            config["plugin"],
            serde_json::json!([plugin_spec().unwrap()])
        );
    }

    #[test]
    fn update_requires_an_existing_plugin_and_preserves_other_config() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode.json");
        std::fs::write(
            &path,
            r#"{"plugin":["other","@braintrust/trace-opencode@^1"],"model":"test/model"}"#,
        )
        .unwrap();

        update_at(&path).unwrap();

        let config: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(config["model"], "test/model");
        assert_eq!(
            config["plugin"],
            serde_json::json!(["other", plugin_spec().unwrap()])
        );

        let missing = temp.path().join("missing.json");
        assert!(update_at(&missing).is_err());
        assert!(!missing.exists());

        let unrelated = temp.path().join("unrelated.json");
        std::fs::write(&unrelated, r#"{"plugin":["other"]}"#).unwrap();
        assert_eq!(
            update_at(&unrelated).unwrap_err().to_string(),
            NOT_INSTALLED
        );
    }

    #[test]
    fn disable_removes_only_the_managed_plugin() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode.json");
        std::fs::write(
            &path,
            serde_json::to_vec(&serde_json::json!({
                "plugin": ["other", "@braintrust/trace-opencode-extra", plugin_spec().unwrap()],
                "model": "test/model",
            }))
            .unwrap(),
        )
        .unwrap();

        disable_at(&path).unwrap();

        let config: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(
            config["plugin"],
            serde_json::json!(["other", "@braintrust/trace-opencode-extra"])
        );
        assert_eq!(config["model"], "test/model");
    }

    #[test]
    fn disable_does_not_create_a_missing_config_directory() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("opencode");

        disable_at(&dir.join("opencode.json")).unwrap();

        assert!(!dir.exists());
    }
}
