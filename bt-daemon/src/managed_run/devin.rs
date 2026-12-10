//! Managed Devin launches combine command hooks, OTLP logs and the ATIF export.

use super::{devin_otlp::Receiver, managed_hook_shell_command, Injection, ManagedRun, Terminal};
use crate::{
    agents::Devin,
    args::RunHookCommand,
    translate::devin::{atif, telemetry},
    wire::{Envelope, SessionRoute},
};
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use std::{collections::BTreeMap, ffi::OsString};

const HOOKS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../src/plugins/devin/content/plugins/braintrust-trace-devin/hooks.json"
));

impl ManagedRun for Devin {
    fn executable(&self) -> (&'static str, &'static str) {
        ("BRAINTRUST_DEVIN_BIN", "devin")
    }

    fn check(&self, args: &[OsString], _: Terminal) -> anyhow::Result<()> {
        anyhow::ensure!(cfg!(unix), "managed Devin capture requires macOS or Linux");
        for arg in args.iter().take_while(|arg| *arg != "--") {
            let arg = arg.to_string_lossy();
            let flag = arg.split('=').next().unwrap_or_default();
            anyhow::ensure!(
                !matches!(flag, "--config" | "--export" | "--process-model" | "--cloud"),
                "bt trace run devin manages its own local configuration, process and export; {flag} is unsupported"
            );
        }
        Ok(())
    }

    fn inject(&self, _: &RunHookCommand, _: &str) -> anyhow::Result<Injection> {
        anyhow::bail!("managed Devin capture requires an invocation-local telemetry receiver")
    }
}

pub(super) struct LocalCapture {
    directory: tempfile::TempDir,
    receiver: Receiver,
    started_ms: i64,
}

#[derive(Default, Deserialize, Serialize)]
struct Config {
    #[serde(default)]
    hooks: BTreeMap<String, Vec<Box<RawValue>>>,
    #[serde(default)]
    otel: Otel,
    // Preserve agent-owned configuration fields this integration does not edit.
    #[serde(flatten)]
    other: BTreeMap<String, Value>,
}

#[derive(Default, Deserialize, Serialize)]
struct Otel {
    #[serde(skip_serializing_if = "Option::is_none")]
    disable_user_prompt_logging: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    disable_tool_logging: Option<bool>,
    #[serde(skip_deserializing)]
    logs_endpoint: String,
}

impl LocalCapture {
    pub async fn start() -> anyhow::Result<Self> {
        let directory = tempfile::Builder::new().prefix("bt-devin-").tempdir()?;
        let receiver = Receiver::start().await?;
        Ok(Self {
            directory,
            receiver,
            started_ms: crate::pipeline::recovery::now_ms(),
        })
    }

    pub fn inject(&self, hook: &RunHookCommand) -> anyhow::Result<Injection> {
        let config_dir = crate::env::var_os("XDG_CONFIG_HOME")
            .filter(|path| !path.is_empty())
            .map(std::path::PathBuf::from)
            .or_else(|| {
                crate::env::var_os("HOME")
                    .map(|home| std::path::PathBuf::from(home).join(".config"))
            })
            .ok_or_else(|| anyhow::anyhow!("could not locate Devin's user configuration"))?;
        let mut config: Config =
            match crate::regular_file::read(&config_dir.join("devin/config.json")) {
                Ok(bytes) => serde_json::from_slice(&bytes)?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Config::default(),
                Err(error) => return Err(error.into()),
            };
        config.otel.logs_endpoint.clone_from(&self.receiver.url);
        let command = managed_hook_shell_command(hook, "devin", false)?;
        let group = serde_json::json!({"hooks":[{
            "type":"command",
            "command":format!("{command} --capture-timeout-ms 8000 >/dev/null 2>&1 || true")
        }]});
        let hooks: BTreeMap<String, Vec<Box<RawValue>>> = serde_json::from_str(HOOKS)?;
        for event in hooks.into_keys() {
            config
                .hooks
                .entry(event)
                .or_default()
                .push(serde_json::value::to_raw_value(&group)?);
        }
        let path = self.directory.path().join("config.json");
        std::fs::write(&path, serde_json::to_vec(&config)?)?;
        Ok(Injection {
            args: vec![
                "--config".into(),
                path.into_os_string(),
                "--process-model".into(),
                "in-process".into(),
                "--export".into(),
                self.export_path().into_os_string(),
            ],
            env: vec![
                (
                    "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
                    self.receiver.url.clone(),
                ),
                ("OTEL_EXPORTER_OTLP_LOGS_PROTOCOL", "http/protobuf".into()),
                ("OTEL_EXPORTER_OTLP_LOGS_HEADERS", String::new()),
            ],
            ..Injection::default()
        })
    }

    fn export_path(&self) -> std::path::PathBuf {
        self.directory.path().join("trajectory.json")
    }

    pub async fn envelopes(&self, id: &str, route: &SessionRoute) -> anyhow::Result<Vec<Envelope>> {
        let mut sessions = BTreeMap::<String, telemetry::Capture>::new();
        let new_capture = || telemetry::Capture {
            invocation: id.to_owned(),
            started_ms: Some(self.started_ms),
            records: Vec::new(),
            atif: None,
        };
        // The private receiver only receives this invocation's telemetry.
        for record in self.receiver.take().await {
            sessions
                .entry(record.local_session_id().to_owned())
                .or_insert_with(new_capture)
                .records
                .push(record);
        }
        match atif::read(&self.export_path()).await {
            Ok(Some(export)) => {
                if let Some(session_id) = export.session_id() {
                    let capture = sessions
                        .entry(session_id.to_owned())
                        .or_insert_with(new_capture);
                    capture.atif = Some(export);
                }
            }
            Ok(None) => {}
            Err(error) => tracing::warn!(%error, "could not recover Devin's ATIF export"),
        }
        sessions
            .into_iter()
            .map(|(session_id, mut capture)| {
                capture.records.sort_by_key(|record| record.sequence);
                capture.records.dedup_by_key(|record| record.sequence);
                Ok(Envelope {
                    source: "devin".into(),
                    session_id,
                    event: telemetry::EVENT.into(),
                    ts_ms: crate::pipeline::recovery::now_ms(),
                    source_version: None,
                    plugin_version: None,
                    managed_run_id: Some(id.into()),
                    capture: None,
                    payload: serde_json::to_value(capture)?,
                    route: Some(route.clone()),
                    config: None,
                })
            })
            .collect()
    }
}
