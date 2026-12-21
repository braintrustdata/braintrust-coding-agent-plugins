//! Import consolidated ATIF v2 artifacts into project logs.

mod document;
mod plan;

use crate::wire::SessionConfig;
use crate::OutputFormat;
use anyhow::{ensure, Context, Result};
use braintrust_sdk_rust::api::backend::BackendClient;
use braintrust_sdk_rust::{Logs3BatchUploader, DEFAULT_API_URL, DEFAULT_APP_URL};
use clap::{ArgMatches, Args, Command, FromArgMatches};
use document::Document;
use plan::{Plan, Row};
use serde::Serialize;
use std::io::BufReader;
use std::path::PathBuf;
use uuid::Uuid;

const BATCH_ROWS: usize = 500;

#[derive(Debug, Clone)]
// Parsed once by the host alongside the other trace commands.
#[allow(clippy::large_enum_variant)]
pub enum TraceImportArgs {
    Session(crate::ImportArgs),
    File(FileImportArgs),
}

impl Args for TraceImportArgs {
    fn augment_args(command: Command) -> Command {
        crate::ImportArgs::augment_args(command)
            .subcommand_negates_reqs(true)
            .subcommand(FileImportArgs::augment_args(
                Command::new("file").about("Import a consolidated ATIF v2 file"),
            ))
    }

    fn augment_args_for_update(command: Command) -> Command {
        Self::augment_args(command)
    }
}

impl FromArgMatches for TraceImportArgs {
    fn from_arg_matches(matches: &ArgMatches) -> Result<Self, clap::Error> {
        let Some(file) = matches.subcommand_matches("file") else {
            return crate::ImportArgs::from_arg_matches(matches).map(Self::Session);
        };
        // Reject explicit session-only flags while allowing host globals and
        // ignoring environment defaults that apply only to session imports.
        // Dispatch reports the conflict because the host expects typed
        // conversion from already parsed Clap matches to succeed.
        let session = crate::ImportArgs::augment_args(Command::new("import"));
        let mut file = FileImportArgs::from_arg_matches(file)?;
        file.session_argument = session
            .get_arguments()
            .find(|arg| {
                matches.value_source(arg.get_id().as_str())
                    == Some(clap::parser::ValueSource::CommandLine)
            })
            .map(|arg| {
                arg.get_long()
                    .map_or_else(|| arg.get_id().to_string(), |long| format!("--{long}"))
            });
        Ok(Self::File(file))
    }

    fn update_from_arg_matches(&mut self, matches: &ArgMatches) -> Result<(), clap::Error> {
        *self = Self::from_arg_matches(matches)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Args)]
pub struct FileImportArgs {
    /// Consolidated ATIF v2 JSONL file.
    pub path: PathBuf,
    /// Validate and summarize the file offline.
    #[arg(long)]
    pub dry_run: bool,
    #[arg(skip)]
    session_argument: Option<String>,
}

pub(crate) struct FileImport {
    plan: Plan,
    dry_run: bool,
}

#[derive(Serialize)]
struct Summary {
    schema_version: String,
    dry_run: bool,
    project: Option<Project>,
    trajectory_count: usize,
    step_count: usize,
    action_count: usize,
    span_count: usize,
    uploaded_span_count: usize,
    root_span_ids: Vec<Uuid>,
}

#[derive(Serialize)]
struct Project {
    id: Uuid,
    name: String,
}

#[derive(Serialize)]
struct ProjectRow<'a> {
    project_id: Uuid,
    log_id: &'static str,
    #[serde(flatten)]
    row: &'a Row,
}

impl FileImport {
    pub(crate) fn read(args: FileImportArgs) -> Result<Self> {
        if let Some(arg) = args.session_argument {
            anyhow::bail!("{arg} is only supported for coding-agent session imports");
        }
        let plan = (|| {
            let file = crate::regular_file::open(&args.path)?;
            Document::read(BufReader::new(file))?.plan()
        })()
        .with_context(|| format!("import {}", args.path.display()))?;
        Ok(Self {
            plan,
            dry_run: args.dry_run,
        })
    }

    pub(crate) fn dry_run(&self) -> bool {
        self.dry_run
    }

    pub(crate) async fn run(
        self,
        target: Option<(SessionConfig, String)>,
        format: OutputFormat,
    ) -> Result<String> {
        let project = if self.dry_run {
            None
        } else {
            let (config, name) = target.context("select a project for the ATIF import")?;
            Some(self.upload(config, name).await?)
        };
        let span_count = self.plan.rows.len();
        if format == OutputFormat::Json {
            return Ok(serde_json::to_string(&Summary {
                schema_version: self.plan.schema_version,
                dry_run: self.dry_run,
                project,
                trajectory_count: self.plan.trajectory_count,
                step_count: self.plan.step_count,
                action_count: self.plan.action_count,
                span_count,
                uploaded_span_count: if self.dry_run { 0 } else { span_count },
                root_span_ids: self.plan.root_span_ids,
            })?);
        }
        let verb = if self.dry_run {
            "Dry run would import"
        } else {
            "Imported"
        };
        Ok(format!(
            "{verb} {span_count} spans from {} trajectories",
            self.plan.trajectory_count
        ))
    }

    async fn upload(&self, config: SessionConfig, name: String) -> Result<Project> {
        let auth = config.auth;
        let api_url = auth.api_url.as_deref().unwrap_or(DEFAULT_API_URL);
        let app_url = auth.app_url.as_deref().unwrap_or(DEFAULT_APP_URL);
        let org_name = auth
            .org_name
            .as_deref()
            .context("select a Braintrust organization")?;
        let client = BackendClient::new(
            api_url,
            app_url,
            &auth.token,
            auth.org_id.as_deref().unwrap_or_default(),
            org_name,
            concat!("bt-daemon/", env!("CARGO_PKG_VERSION")),
        )?;
        let response = client
            .run(|| {
                client
                    .generated()
                    .get_project_builder()
                    .org_name(org_name)
                    .project_name(&name)
                    .send()
            })
            .await
            .context("look up the ATIF import project")?;
        let project = response
            .objects
            .into_iter()
            .find(|project| project.name == name)
            .with_context(|| format!("project '{name}' not found in organization '{org_name}'"))?;
        let mut uploader = Logs3BatchUploader::new(api_url, auth.token, auth.org_name)?;
        if let Some(id) = auth.org_id {
            uploader = uploader.with_organization_id(id);
        }
        for chunk in self.plan.rows.chunks(BATCH_ROWS) {
            let rows = chunk
                .iter()
                .map(|row| {
                    serde_json::to_value(&ProjectRow {
                        project_id: project.id,
                        log_id: "g",
                        row,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let rows = rows
                .into_iter()
                .map(|value| match value {
                    serde_json::Value::Object(row) => Ok(row),
                    _ => anyhow::bail!("expected an ATIF project row"),
                })
                .collect::<Result<Vec<_>>>()?;
            let result = uploader.upload_rows(&rows, BATCH_ROWS).await.context(
                "upload ATIF spans. Rerun the same import to retry with stable span IDs",
            )?;
            ensure!(
                result.rows_uploaded == rows.len(),
                "logs3 acknowledged {} of {} ATIF spans in the batch",
                result.rows_uploaded,
                rows.len()
            );
        }
        Ok(Project {
            id: project.id,
            name: project.name,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_trajectory_documents() {
        let header = r#"{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}"#;
        let trajectory = r#"{"type":"trajectory","trajectory_id":"main","trajectory":{}}"#;
        let step =
            r#"{"type":"step","trajectory_id":"main","step":{"step_id":1,"source":"agent"}}"#;
        let cases = [
            (
                header.replace("trajectories", "events"),
                "consolidate to trajectories",
            ),
            (
                header.replace("ATIF-v2.0", "ATIF-v1.0"),
                "unsupported ATIF schema",
            ),
            (format!("{header}\n{{"), "ATIF line 2"),
            (
                format!("{header}\n{trajectory}\n{step}\n{step}"),
                "duplicate step_id",
            ),
            (
                format!("{header}\n{trajectory}\n{}", step.replace("main", "absent")),
                "unknown trajectory",
            ),
            (
                format!(
                    "{header}\n{}",
                    trajectory.replace(
                        "\"trajectory\":{}",
                        "\"trajectory\":{\"parent_trajectory_id\":\"main\"}"
                    )
                ),
                "lineage contains a cycle",
            ),
        ];
        for (input, expected) in cases {
            let result = Document::read(input.as_bytes()).and_then(Document::plan);
            let Err(error) = result else {
                panic!("expected {expected}")
            };
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
    }
}
