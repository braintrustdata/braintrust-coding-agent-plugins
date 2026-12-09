//! Pi: the Braintrust extension installed from npm by Pi's package manager.

use super::common::{CommandRunner, SystemCommandRunner};
use crate::agents::Pi;
use crate::setup::Setup;

const PACKAGE: &str = "@braintrust/pi-extension";

/// The `pi install` spec for the published extension.
pub(crate) fn plugin_spec() -> String {
    format!("npm:{PACKAGE}")
}

fn pi_list_has_extension(output: &str) -> bool {
    let expected = plugin_spec();
    output.lines().map(str::trim).any(|line| {
        line == expected
            || line
                .strip_prefix(&expected)
                .is_some_and(|suffix| suffix.starts_with('@'))
    })
}

impl Setup for Pi {
    fn enable(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        runner.run("pi", &["install", &plugin_spec()])
    }

    fn disable(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        runner.run("pi", &["uninstall", &plugin_spec()])
    }

    fn update(&self, runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        runner.run("pi", &["update", &plugin_spec()])
    }

    fn diagnose(&self, _runner: &mut dyn CommandRunner) -> anyhow::Result<()> {
        let output = SystemCommandRunner::capture("pi", &["list"], None)?;
        let output = std::str::from_utf8(&output)?;
        anyhow::ensure!(
            pi_list_has_extension(output),
            "Braintrust tracing extension is not installed; run `bt trace install pi`"
        );
        Ok(())
    }

    /// Whether `pi list` reports a pinned version of the extension.
    fn stale(&self) -> bool {
        let output = crate::subprocess::background_command("pi")
            .arg("list")
            .output();
        let Ok(output) = output else { return false };
        if !output.status.success() {
            return false;
        }
        let installed = String::from_utf8_lossy(&output.stdout);
        let expected = plugin_spec();
        installed.lines().any(|line| {
            let plugin = line.trim();
            plugin.starts_with(&expected) && plugin != expected
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::setup::common::test_support::FakeRunner;

    #[test]
    fn doctor_matches_only_the_braintrust_extension() {
        assert!(pi_list_has_extension(
            "  npm:@braintrust/pi-extension@1.2.3\n"
        ));
        assert!(pi_list_has_extension("npm:@braintrust/pi-extension\n"));
        assert!(!pi_list_has_extension(
            "npm:@braintrust/pi-extension-other\n"
        ));
    }

    #[test]
    fn installs_the_latest_published_extension() {
        let mut runner = FakeRunner::new([]);

        Pi.enable(&mut runner).unwrap();

        assert!(runner.called("pi install npm:@braintrust/pi-extension"));
    }

    #[test]
    fn updates_the_npm_extension_without_installing_it() {
        let mut runner = FakeRunner::new([]);

        Pi.update(&mut runner).unwrap();

        assert!(runner.called("pi update npm:@braintrust/pi-extension"));
        assert!(!runner
            .calls
            .iter()
            .any(|call| call.starts_with("pi install ")));
    }

    #[test]
    fn disable_uses_the_uninstall_command() {
        let mut runner = FakeRunner::new([]);
        Pi.disable(&mut runner).unwrap();
        assert!(runner.called("pi uninstall npm:@braintrust/pi-extension"));
    }
}
