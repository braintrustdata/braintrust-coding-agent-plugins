//! Claude Code: the trace-claude-code plugin from the published marketplace.

use crate::agents::Claude;
use crate::paths;
use crate::setup::common::{
    github_repo_matches, installed_json_version_is_older, plugin_source, CommandRunner, Marketplace,
};
use crate::setup::Setup;
use anyhow::{bail, Context};
use serde::Deserialize;
use std::path::Path;

const MARKETPLACE_NAME: &str = "braintrust-claude-plugin";
const MARKETPLACE_SOURCE: &str = "braintrustdata/braintrust-claude-plugin";
const PLUGIN: &str = "trace-claude-code@braintrust-claude-plugin";
const PLUGIN_MANIFEST: &str =
    plugin_source!("claude/content/plugins/trace-claude-code/.claude-plugin/plugin.json");
const LEGACY_TRACING_ENV_KEYS: [&str; 2] = ["BRAINTRUST_CC_PROJECT", "BRAINTRUST_CC_DEBUG"];

#[derive(Deserialize)]
struct MarketplaceEntry {
    name: String,
    source: Option<String>,
    repo: Option<String>,
}

#[derive(Deserialize)]
struct InstalledPlugin {
    id: String,
    version: Option<String>,
    enabled: Option<bool>,
}

type InstalledPlugins = Vec<InstalledPlugin>;

const MARKETPLACE: Marketplace<Vec<MarketplaceEntry>, MarketplaceEntry> = Marketplace {
    program: "claude",
    name: MARKETPLACE_NAME,
    source: MARKETPLACE_SOURCE,
    refresh: "update",
    find: |entries| entries.iter().find(|entry| entry.name == MARKETPLACE_NAME),
    is_published: |entry| {
        entry.source.as_deref() == Some("github")
            && entry
                .repo
                .as_deref()
                .is_some_and(|repo| github_repo_matches(repo, MARKETPLACE_SOURCE))
    },
};

fn installed_plugin(plugins: &InstalledPlugins) -> Option<&InstalledPlugin> {
    plugins.iter().find(|plugin| plugin.id == PLUGIN)
}

fn list_plugins(runner: &mut dyn CommandRunner) -> anyhow::Result<InstalledPlugins> {
    Ok(serde_json::from_value(
        runner.json("claude", &["plugin", "list", "--json"])?,
    )?)
}

impl Setup for Claude {
    fn enable(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        install(runner)?;
        warn_legacy_tracing_env();
        Ok(())
    }

    fn disable(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        if installed_plugin(&list_plugins(runner)?).is_some() {
            runner.run("claude", &["plugin", "uninstall", PLUGIN])?;
        }
        Ok(())
    }

    fn update(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        if installed_plugin(&list_plugins(runner)?).is_none() {
            bail!("Claude Code tracing plugin is not installed; run `bt trace install claude`");
        }
        MARKETPLACE.refresh_published(runner, "Claude Code", "claude")?;
        runner.run("claude", &["plugin", "update", PLUGIN])
    }

    fn diagnose(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        let plugins = list_plugins(runner)?;
        let plugin = installed_plugin(&plugins).ok_or_else(|| {
            anyhow::anyhow!(
                "Braintrust tracing plugin is not installed; run `bt trace install claude`"
            )
        })?;
        match plugin.enabled {
            Some(true) => {}
            Some(false) => anyhow::bail!("Braintrust tracing plugin is not activated; run `claude plugin enable trace-claude-code@braintrust-claude-plugin`"),
            None => anyhow::bail!("Braintrust tracing plugin activation could not be verified; check `claude plugin list --json`"),
        }
        Ok(())
    }

    fn stale(&self) -> bool {
        installed_json_version_is_older(
            "claude",
            &["plugin", "list", "--json"],
            |value| installed_plugin(value).and_then(|plugin| plugin.version.as_deref()),
            PLUGIN_MANIFEST,
        )
    }
}

fn install(runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
    // Claude removes a marketplace's installed plugins when that marketplace
    // is removed, so replacing a stale source requires a fresh installation.
    if MARKETPLACE.reconcile(runner)? {
        runner.run("claude", &["plugin", "install", PLUGIN])?;
    } else {
        match installed_plugin(&list_plugins(runner)?) {
            None => runner.run("claude", &["plugin", "install", PLUGIN])?,
            Some(plugin) => {
                runner.run("claude", &["plugin", "update", PLUGIN])?;
                if plugin.enabled == Some(false) {
                    runner.run("claude", &["plugin", "enable", PLUGIN])?;
                }
            }
        }
    }
    Ok(())
}

fn legacy_tracing_env_keys(path: &Path) -> anyhow::Result<Vec<&'static str>> {
    let raw = match std::fs::read(path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to inspect Claude settings: {}", path.display()));
        }
    };
    #[derive(Deserialize)]
    struct Settings {
        env: Option<std::collections::BTreeMap<String, String>>,
    }
    let settings: Settings = serde_json::from_slice(&raw)
        .with_context(|| format!("Claude settings are not valid JSON: {}", path.display()))?;
    let env = settings.env.as_ref();
    Ok(LEGACY_TRACING_ENV_KEYS
        .into_iter()
        .filter(|key| env.is_some_and(|env| env.contains_key(*key)))
        .collect())
}

fn warn_legacy_tracing_env() {
    let path = paths::claude_settings_path();
    let keys = match legacy_tracing_env_keys(&path) {
        Ok(keys) => keys,
        Err(error) => {
            eprintln!("warning: could not inspect legacy Claude tracing settings: {error}");
            return;
        }
    };
    if !keys.is_empty() {
        eprintln!(
            "warning: obsolete Braintrust tracing settings in {}: {}; remove these keys from env. BRAINTRUST_API_KEY is left unchanged because the Braintrust MCP plugin may use it.",
            path.display(),
            keys.join(", ")
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::common::test_support::FakeRunner;

    #[test]
    fn doctor_distinguishes_missing_disabled_and_active_plugin() {
        for (plugins, healthy) in [
            (serde_json::json!([]), false),
            (serde_json::json!([{"id": PLUGIN, "enabled": false}]), false),
            (serde_json::json!([{"id": PLUGIN, "enabled": true}]), true),
        ] {
            assert_eq!(
                Claude.diagnose(&mut FakeRunner::new([plugins])).is_ok(),
                healthy
            );
        }
    }

    #[test]
    fn installs_from_the_published_marketplace_when_missing() {
        let mut runner = FakeRunner::new([serde_json::json!([]), serde_json::json!([])]);

        install(&mut runner).unwrap();

        assert!(
            runner.called("claude plugin marketplace add braintrustdata/braintrust-claude-plugin")
        );
        assert!(runner.called("claude plugin install trace-claude-code@braintrust-claude-plugin"));
    }

    #[test]
    fn refreshes_the_published_marketplace_and_plugin() {
        let mut runner = FakeRunner::new([
            serde_json::json!([{
                "name": MARKETPLACE_NAME,
                "source": "github",
                "repo": MARKETPLACE_SOURCE
            }]),
            serde_json::json!([{
                "id": PLUGIN,
                "version": "1.4.4",
                "enabled": true
            }]),
        ]);

        install(&mut runner).unwrap();

        assert!(runner.called("claude plugin marketplace update braintrust-claude-plugin"));
        assert!(runner.called("claude plugin update trace-claude-code@braintrust-claude-plugin"));
        assert!(!runner.called("claude plugin marketplace remove braintrust-claude-plugin"));
    }

    #[test]
    fn replaces_a_same_name_local_marketplace() {
        let mut runner = FakeRunner::new([serde_json::json!([{
            "name": MARKETPLACE_NAME,
            "source": "directory",
            "path": "/tmp/stale"
        }])]);

        install(&mut runner).unwrap();

        assert!(runner.called("claude plugin marketplace remove braintrust-claude-plugin"));
        assert!(
            runner.called("claude plugin marketplace add braintrustdata/braintrust-claude-plugin")
        );
        assert!(runner.called("claude plugin install trace-claude-code@braintrust-claude-plugin"));
    }

    #[test]
    fn updates_then_enables_a_disabled_plugin() {
        let mut runner = FakeRunner::new([
            serde_json::json!([{
                "name": MARKETPLACE_NAME,
                "source": "github",
                "repo": MARKETPLACE_SOURCE
            }]),
            serde_json::json!([{"id": PLUGIN, "enabled": false}]),
        ]);

        install(&mut runner).unwrap();

        let update = runner
            .calls
            .iter()
            .position(|call| {
                call == "claude plugin update trace-claude-code@braintrust-claude-plugin"
            })
            .unwrap();
        let enable = runner
            .calls
            .iter()
            .position(|call| {
                call == "claude plugin enable trace-claude-code@braintrust-claude-plugin"
            })
            .unwrap();
        assert!(update < enable);
    }

    #[test]
    fn update_refreshes_the_published_marketplace_then_the_plugin() {
        let mut runner = FakeRunner::new([
            serde_json::json!([{"id": PLUGIN}]),
            serde_json::json!([{
                "name": MARKETPLACE_NAME,
                "source": "github",
                "repo": MARKETPLACE_SOURCE
            }]),
        ]);

        Claude.update(&mut runner).unwrap();

        assert_eq!(
            runner.calls,
            [
                "claude plugin list --json",
                "claude plugin marketplace list --json",
                "claude plugin marketplace update braintrust-claude-plugin",
                "claude plugin update trace-claude-code@braintrust-claude-plugin",
            ]
        );
    }

    #[test]
    fn update_refuses_an_unpublished_marketplace() {
        let mut runner = FakeRunner::new([
            serde_json::json!([{"id": PLUGIN}]),
            serde_json::json!([{"name": MARKETPLACE_NAME, "source": "directory"}]),
        ]);

        let error = Claude.update(&mut runner).unwrap_err().to_string();

        assert_eq!(
            error,
            "Claude Code tracing marketplace is not the published Braintrust marketplace; run `bt trace install claude`"
        );
        assert!(!runner.called("claude plugin marketplace update braintrust-claude-plugin"));
    }

    #[test]
    fn disable_uses_the_uninstall_command() {
        let mut runner = FakeRunner::new([serde_json::json!([{"id": PLUGIN}])]);
        Claude.disable(&mut runner).unwrap();
        assert!(runner.called("claude plugin uninstall trace-claude-code@braintrust-claude-plugin"));
    }

    #[test]
    fn legacy_env_diagnostic_is_read_only_and_preserves_api_key() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("settings.json");
        let contents = r#"{
            "env": {
                "BRAINTRUST_CC_PROJECT": "old-project",
                "BRAINTRUST_CC_DEBUG": "1",
                "BRAINTRUST_API_KEY": "still-used-by-mcp",
                "OTHER": "value"
            }
        }"#;
        std::fs::write(&path, contents).unwrap();

        assert_eq!(
            legacy_tracing_env_keys(&path).unwrap(),
            ["BRAINTRUST_CC_PROJECT", "BRAINTRUST_CC_DEBUG"]
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), contents);
    }
}
