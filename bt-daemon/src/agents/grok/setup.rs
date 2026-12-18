//! Grok: the trace-grok plugin installed from its GitHub repository.

use crate::agents::Grok;
use crate::setup::common::{github_repo_matches, CommandRunner};
use crate::setup::Setup;
use anyhow::bail;
use serde::Deserialize;

const PLUGIN: &str = "trace-grok";
const PLUGIN_SOURCE: &str = "braintrustdata/braintrust-grok-plugin";

#[derive(Deserialize)]
struct InstalledPlugin {
    name: String,
    source: Option<String>,
    enabled: Option<bool>,
}

fn installed_plugin(plugins: &[InstalledPlugin]) -> Option<&InstalledPlugin> {
    plugins.iter().find(|plugin| plugin.name == PLUGIN)
}

fn is_published(plugin: &InstalledPlugin) -> bool {
    plugin
        .source
        .as_deref()
        .is_some_and(|source| github_repo_matches(source, PLUGIN_SOURCE))
}

fn list_plugins(runner: &mut dyn CommandRunner) -> anyhow::Result<Vec<InstalledPlugin>> {
    Ok(serde_json::from_value(
        runner.json("grok", &["plugin", "list", "--json"])?,
    )?)
}

impl Setup for Grok {
    fn enable(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        let plugins = list_plugins(runner)?;
        // `bt trace install grok` is the user's trust boundary. Grok's `--trust`
        // applies to this plugin installation and does not change folder trust.
        match installed_plugin(&plugins) {
            Some(plugin) if is_published(plugin) => {
                runner.run("grok", &["plugin", "update", PLUGIN])?;
            }
            Some(_) => {
                runner.run("grok", &["plugin", "uninstall", PLUGIN, "--confirm"])?;
                runner.run("grok", &["plugin", "install", PLUGIN_SOURCE, "--trust"])?;
            }
            None => runner.run("grok", &["plugin", "install", PLUGIN_SOURCE, "--trust"])?,
        }
        runner.run("grok", &["plugin", "enable", PLUGIN])
    }

    fn disable(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        if installed_plugin(&list_plugins(runner)?).is_some_and(is_published) {
            runner.run("grok", &["plugin", "uninstall", PLUGIN, "--confirm"])?;
        }
        Ok(())
    }

    fn update(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        let plugins = list_plugins(runner)?;
        let plugin = installed_plugin(&plugins).ok_or_else(|| {
            anyhow::anyhow!("Grok tracing plugin is not installed; run `bt trace install grok`")
        })?;
        if !is_published(plugin) {
            bail!(
                "Grok tracing plugin is not the published Braintrust plugin; run `bt trace install grok`"
            );
        }
        runner.run("grok", &["plugin", "update", PLUGIN])
    }

    fn diagnose(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        let plugins = list_plugins(runner)?;
        let plugin = installed_plugin(&plugins).ok_or_else(|| {
            anyhow::anyhow!(
                "Braintrust tracing plugin is not installed; run `bt trace install grok`"
            )
        })?;
        anyhow::ensure!(
            is_published(plugin),
            "Braintrust tracing plugin has an unexpected source; run `bt trace install grok`"
        );
        match plugin.enabled {
            Some(true) => {}
            Some(false) => anyhow::bail!("Braintrust tracing plugin is not activated; run `grok plugin enable trace-grok`"),
            None => anyhow::bail!("Braintrust tracing plugin activation could not be verified; check `grok plugin list --json`"),
        }
        Ok(())
    }

    fn activation_warning(&self) -> Option<&'static str> {
        Some(
            "Grok 1.0.13 requires `/reload-plugins` in each active session after plugin installation or update before its hooks become active",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::common::test_support::FakeRunner;

    #[test]
    fn doctor_checks_plugin_source_and_enabled_state() {
        for (plugins, healthy) in [
            (serde_json::json!([]), false),
            (
                serde_json::json!([{"name": PLUGIN, "source": PLUGIN_SOURCE, "enabled": false}]),
                false,
            ),
            (
                serde_json::json!([{"name": PLUGIN, "source": "other", "enabled": true}]),
                false,
            ),
            (
                serde_json::json!([{"name": PLUGIN, "source": PLUGIN_SOURCE, "enabled": true}]),
                true,
            ),
        ] {
            assert_eq!(
                Grok.diagnose(&mut FakeRunner::new([plugins])).is_ok(),
                healthy
            );
        }
    }

    #[test]
    fn installs_published_plugin_then_enables_it_when_missing() {
        let mut runner = FakeRunner::new([serde_json::json!([
            {"name": "other-plugin", "source": "somebody/other-plugin"}
        ])]);

        Grok.enable(&mut runner).unwrap();

        assert_eq!(
            runner.calls,
            [
                "grok plugin list --json",
                "grok plugin install braintrustdata/braintrust-grok-plugin --trust",
                "grok plugin enable trace-grok",
            ]
        );
    }

    #[test]
    fn repeated_enable_updates_and_enables_the_published_plugin() {
        let mut runner = FakeRunner::new([serde_json::json!([
            {
                "name": PLUGIN,
                "source": "https://github.com/braintrustdata/braintrust-grok-plugin.git",
                "status": "installed"
            },
            {"name": "other-plugin", "source": "somebody/other-plugin"}
        ])]);

        Grok.enable(&mut runner).unwrap();

        assert_eq!(
            runner.calls,
            [
                "grok plugin list --json",
                "grok plugin update trace-grok",
                "grok plugin enable trace-grok",
            ]
        );
    }

    #[test]
    fn update_requires_the_published_plugin_without_enabling_it() {
        let mut runner = FakeRunner::new([serde_json::json!([{
            "name": PLUGIN,
            "source": PLUGIN_SOURCE,
            "status": "installed"
        }])]);

        Grok.update(&mut runner).unwrap();

        assert_eq!(
            runner.calls,
            ["grok plugin list --json", "grok plugin update trace-grok"]
        );
    }

    #[test]
    fn enable_reconciles_only_a_conflicting_same_name_plugin() {
        let mut runner = FakeRunner::new([serde_json::json!([
            {
                "name": PLUGIN,
                "source": "/tmp/local-trace-grok",
                "status": "installed"
            },
            {"name": "other-plugin", "source": "somebody/other-plugin"}
        ])]);

        Grok.enable(&mut runner).unwrap();

        assert_eq!(
            runner.calls,
            [
                "grok plugin list --json",
                "grok plugin uninstall trace-grok --confirm",
                "grok plugin install braintrustdata/braintrust-grok-plugin --trust",
                "grok plugin enable trace-grok",
            ]
        );
    }

    #[test]
    fn disable_removes_only_the_published_braintrust_plugin() {
        let mut runner = FakeRunner::new([serde_json::json!([
            {
                "name": PLUGIN,
                "source": PLUGIN_SOURCE,
                "status": "installed"
            },
            {"name": "other-plugin", "source": "somebody/other-plugin"}
        ])]);

        Grok.disable(&mut runner).unwrap();

        assert_eq!(
            runner.calls,
            [
                "grok plugin list --json",
                "grok plugin uninstall trace-grok --confirm",
            ]
        );

        let mut local = FakeRunner::new([serde_json::json!([{
            "name": PLUGIN,
            "source": "/tmp/local-trace-grok",
            "status": "installed"
        }])]);
        Grok.disable(&mut local).unwrap();
        assert_eq!(local.calls, ["grok plugin list --json"]);
    }
}
