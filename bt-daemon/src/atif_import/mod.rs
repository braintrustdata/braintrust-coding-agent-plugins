//! Import consolidated ATIF v2 artifacts into project logs.

mod document;
mod plan;

use crate::system_trace_config::{self, Policy};
use crate::wire::{BackendAuth, SessionConfig};
use crate::{span_processor, OutputFormat, SpanOp, SpanType};
use anyhow::{ensure, Context, Result};
use braintrust_sdk_rust::api::backend::BackendClient;
use braintrust_sdk_rust::{Logs3BatchUploader, DEFAULT_API_URL, DEFAULT_APP_URL};
use chrono::{DateTime, FixedOffset};
use clap::{ArgMatches, Args, Command, FromArgMatches};
use document::Document;
use plan::{Plan, Row};
use serde::Serialize;
use serde_json::{Map, Value};
use std::io::BufReader;
use std::path::Path;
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
    row: &'a PreparedRow,
}

#[derive(Serialize)]
struct PreparedRow {
    id: String,
    span_id: String,
    root_span_id: String,
    span_parents: Vec<String>,
    span_attributes: SpanAttributes,
    #[serde(skip_serializing_if = "Option::is_none")]
    created: Option<DateTime<FixedOffset>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    input: Option<Value>, // Native content or tool-defined arguments.
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<Value>, // Native content or projected model messages.
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metrics: Option<Value>, // Includes arbitrary plugin-defined metrics.
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<Value>, // Native extensions and plugin-defined metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    tags: Option<Vec<String>>,
}

#[derive(Serialize)]
struct SpanAttributes {
    name: String,
    #[serde(rename = "type")]
    kind: SpanType,
}

impl PreparedRow {
    fn transform(row: Row, plugins: &[PathBuf]) -> Result<Self> {
        let (span, mut created) = row.into_span()?;
        let original_times = [span.start_ms, span.end_ms];
        // The stable root ID scopes plugin context to one trace, including
        // imported branches, even when the file contains several sessions.
        let session_id = span.root_span_id.clone();
        let result =
            span_processor::process_isolated(plugins, &SpanOp::Insert(span), "atif", &session_id)
                .context("apply global span plugins to ATIF import")?;
        if let Some(failure) = result.failure {
            anyhow::bail!(
                "global span plugin {} failed: {}",
                failure.path.display(),
                failure.message
            );
        }
        let Some(SpanOp::Insert(mut span)) = result.op else {
            anyhow::bail!("global span plugins withheld an ATIF span");
        };
        if span.start_ms != original_times[0] {
            created = span
                .start_ms
                .and_then(DateTime::from_timestamp_millis)
                .map(|time| time.fixed_offset());
        }
        // Retain the native precision unless a plugin edits a millisecond
        // field on the standard span interface.
        for (field, before, after) in [
            ("start", original_times[0], span.start_ms),
            ("end", original_times[1], span.end_ms),
        ] {
            if before != after {
                if let Some(ms) = after {
                    let metrics = span
                        .metrics
                        .get_or_insert_with(|| Value::Object(Map::new()));
                    metrics
                        .as_object_mut()
                        .context("ATIF span metrics must be an object")?
                        .insert(field.to_owned(), Value::from(ms as f64 / 1000.0));
                } else if let Some(metrics) = span.metrics.as_mut().and_then(Value::as_object_mut) {
                    metrics.remove(field);
                }
            }
        }
        Ok(Self {
            id: span.span_id.clone(),
            span_id: span.span_id,
            root_span_id: span.root_span_id,
            span_parents: span.parent_span_ids,
            span_attributes: SpanAttributes {
                name: span.name,
                kind: span.span_type,
            },
            created,
            input: span.input,
            output: span.output,
            error: span.error,
            metrics: span.metrics,
            metadata: span.metadata,
            tags: span.tags,
        })
    }
}

fn prepare_rows(
    rows: Vec<Row>,
    policy_path: &Path,
) -> Result<(Vec<PreparedRow>, system_trace_config::PolicyRevision)> {
    let policy = Policy::read(policy_path).revision();
    let plugins = match policy.policy() {
        Policy::Valid(plugins) => plugins,
        Policy::Invalid(error) => anyhow::bail!("invalid global trace configuration: {error}"),
        Policy::Starting => anyhow::bail!("global trace configuration is still loading"),
    };
    // Process the whole file before any upload. A guard that blocks a later
    // span must also prevent the earlier spans from reaching Braintrust.
    let prepared = rows
        .into_iter()
        .map(|row| PreparedRow::transform(row, plugins))
        .collect::<Result<Vec<_>>>()?;
    Ok((prepared, policy))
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
        let span_count = self.plan.rows.len();
        let project = if self.dry_run {
            None
        } else {
            let (config, name) = target.context("select a project for the ATIF import")?;
            Some(
                Self::upload(
                    self.plan.rows,
                    config.auth,
                    name,
                    &system_trace_config::path()?,
                )
                .await?,
            )
        };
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

    async fn upload(
        rows: Vec<Row>,
        auth: BackendAuth,
        name: String,
        policy_path: &Path,
    ) -> Result<Project> {
        let (rows, policy) = prepare_rows(rows, policy_path)?;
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
        for chunk in rows.chunks(BATCH_ROWS) {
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
            ensure!(
                Policy::read(policy_path).revision() == policy,
                "global trace configuration changed during ATIF import. Rerun the import"
            );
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

    #[tokio::test]
    async fn global_plugins_redact_uploads_and_hold_the_whole_file_on_failure() -> Result<()> {
        use serde_json::json;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        crate::sink::configure_test_sdk_runtime()?;
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/project"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "objects": [{"id":"6df85ccf-6011-40e7-882a-571ad890b0e3", "name":"test",
                             "org_id":"69915678-0219-46e4-ab87-873c3dad304f"}]
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/logs3"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(1)
            .mount(&server)
            .await;
        let auth = BackendAuth {
            token: "test-key".into(),
            org_name: Some("test-org".into()),
            api_url: Some(server.uri()),
            ..Default::default()
        };
        let tmp = tempfile::tempdir()?;
        let policy_path = tmp.path().join("trace.json");
        let redactor = tmp.path().join("redact.mjs");
        let guard = tmp.path().join("guard.mjs");
        let fixture = include_bytes!("../../tests/fixtures/trajectory.atif.jsonl");
        let upload = || {
            let auth = auth.clone();
            let policy_path = &policy_path;
            async move {
                let plan = Document::read(fixture.as_slice())?.plan()?;
                FileImport::upload(plan.rows, auth, "test".into(), policy_path).await
            }
        };

        std::fs::write(&policy_path, "{")?;
        let error = upload()
            .await
            .err()
            .context("invalid policy allowed upload")?;
        assert!(format!("{error:#}").contains("invalid global trace configuration"));

        std::fs::write(
            &policy_path,
            r#"{"span_plugins":["redact.mjs","guard.mjs"]}"#,
        )?;
        std::fs::write(
            &redactor,
            r#"export default span => {
            delete span.input;
            delete span.output;
            return span;
        }"#,
        )?;
        // Reject a child after its root has already been processed.
        for (throw, expected) in [
            ("throw new Error('guard failed')", "guard failed"),
            (
                "throw new StopTracingError()",
                "route tracing stopped by plugin",
            ),
        ] {
            std::fs::write(&guard, format!(
                "export default span => {{ if (span.name === 'inspect_file') {{ {throw}; }} return span; }}"
            ))?;
            let error = upload()
                .await
                .err()
                .context("failing plugin allowed upload")?;
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
        assert!(server
            .received_requests()
            .await
            .context("missing request history")?
            .is_empty());

        std::fs::write(
            &guard,
            r#"export default span => {
            if (span.input || span.output) throw new Error('redactor did not run first');
            span.metadata = { redacted: true };
            return span;
        }"#,
        )?;
        upload().await?;
        let requests = server
            .received_requests()
            .await
            .context("missing request history")?;
        let upload = requests
            .iter()
            .find(|request| request.url.path() == "/logs3")
            .context("missing upload")?;
        let body: Value = serde_json::from_slice(&upload.body)?;
        let rows = body["rows"].as_array().context("missing rows")?;
        assert_eq!(rows.len(), 11);
        assert!(rows.iter().all(|row| {
            row.get("input").is_none()
                && row.get("output").is_none()
                && row["metadata"] == json!({"redacted": true})
        }));
        Ok(())
    }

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
