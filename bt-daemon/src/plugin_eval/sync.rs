//! Deliver one eval result to Braintrust.

use super::output::{EvalSyncSummary, SyncedDataset, SyncedExperiment};
use crate::args::ImportSource;
use crate::transcript_import::{import_transcripts, ImportTarget};
use crate::wire::{BackendAuth, TraceDestination};
use braintrust_sdk_rust::api::{Client, ProjectRegisterRequest, RegisteredProject};
use braintrust_sdk_rust::{SpanComponents, SpanObjectType, DEFAULT_API_URL, DEFAULT_APP_URL};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::path::{Path, PathBuf};

/// Rows per `/logs3` request.
const ROW_BATCH: usize = 100;
/// Matches `braintrust_sdk_rust`'s logs API version.
const LOGS_API_VERSION: u8 = 2;
/// Agent transcripts imported at once. Each import waits for the daemon to
/// deliver its spans, so they overlap instead of queueing.
const CONCURRENT_IMPORTS: usize = 8;

/// Where the synced objects go and how to authenticate.
pub(crate) struct SyncTarget {
    pub auth: BackendAuth,
    pub project: ProjectSelection,
    /// The daemon that imports each run's agent transcript.
    pub import: ImportTarget,
    /// The translator for the runs' native transcripts.
    pub transcript_source: ImportSource,
}

#[derive(Debug, Clone)]
pub(crate) enum ProjectSelection {
    Id(String),
    Name(String),
}

impl ProjectSelection {
    pub fn from_destination(destination: Option<&TraceDestination>) -> anyhow::Result<Self> {
        match destination {
            Some(TraceDestination::ProjectLogs {
                project_id: Some(id),
                ..
            }) => Ok(Self::Id(id.clone())),
            Some(TraceDestination::ProjectLogs {
                project_name: Some(name),
                ..
            }) => Ok(Self::Name(name.clone())),
            _ => anyhow::bail!(
                "syncing eval results requires a Braintrust project; pass --project <NAME>"
            ),
        }
    }
}

/// The dataset a sync writes its cases to.
pub(crate) struct DatasetSpec {
    pub name: String,
    pub metadata: Map<String, Value>,
}

/// One experiment a sync registers, in registration order.
pub(crate) struct ExperimentSpec<A> {
    /// The source's handle for the experiment's rows.
    pub arm: A,
    /// The experiment's role, reported in JSON output, such as `with`,
    /// `without_skill`, or `iteration-2`.
    pub role: String,
    /// The role for human-readable output.
    pub label: String,
    pub name: String,
    pub base_experiment: Option<String>,
    pub metadata: Map<String, Value>,
}

/// A parsed eval result: the Braintrust objects it becomes, and the agent
/// transcripts to import below its rows. Dataset and experiment ids are known
/// only after registration, so rows are built once they are.
pub(crate) trait SyncSource {
    type Arm;

    /// What the result is, for messages, such as `claude plugin eval`.
    fn kind(&self) -> &'static str;
    fn is_empty(&self) -> bool;
    /// Whether the eval runner reported an unfinished run.
    fn partial(&self) -> bool {
        false
    }
    fn dataset(&self) -> anyhow::Result<Option<DatasetSpec>>;
    fn dataset_rows(&self, dataset_id: &str) -> anyhow::Result<Vec<Value>>;
    fn experiments(&self) -> anyhow::Result<Vec<ExperimentSpec<Self::Arm>>>;
    fn experiment_rows(
        &self,
        arm: &Self::Arm,
        experiment_id: &str,
        dataset_id: Option<&str>,
    ) -> anyhow::Result<Vec<Value>>;
    /// Each run of an experiment with an agent transcript to import below its
    /// root row: the root span id and the transcript.
    fn traces(&self, arm: &Self::Arm) -> Vec<(String, PathBuf)>;
    /// Problems found while reading the result, such as runs without traces.
    fn warnings(&self) -> Vec<String>;
}

pub(crate) async fn sync_result<S: SyncSource>(
    source: &S,
    result_path: &Path,
    target: SyncTarget,
) -> anyhow::Result<EvalSyncSummary> {
    if source.is_empty() {
        anyhow::bail!(
            "{} contains no {} runs",
            result_path.display(),
            source.kind()
        );
    }
    let backend = Backend::new(&target.auth)?;
    let (project_id, project_name) = match &target.project {
        ProjectSelection::Id(id) => (id.clone(), None),
        ProjectSelection::Name(name) => {
            let project = backend.register_project(name).await?;
            (
                project.id,
                Some(project.name.unwrap_or_else(|| name.clone())),
            )
        }
    };

    let dataset = match source.dataset()? {
        Some(spec) => {
            let dataset = backend
                .register(
                    "dataset",
                    &RegisterDataset {
                        project_id: &project_id,
                        dataset_name: &spec.name,
                        metadata: spec.metadata,
                    },
                )
                .await?;
            backend.insert(&source.dataset_rows(&dataset.id)?).await?;
            Some(dataset)
        }
        None => None,
    };
    let dataset_id = dataset.as_ref().map(|dataset| dataset.id.as_str());

    let mut experiments = Vec::new();
    let mut rows = 0;
    let mut traces = Vec::new();
    for spec in source.experiments()? {
        let experiment = backend
            .register(
                "experiment",
                &RegisterExperiment {
                    project_id: &project_id,
                    experiment_name: &spec.name,
                    update: true,
                    base_experiment: spec.base_experiment.as_deref(),
                    dataset_id,
                    metadata: spec.metadata,
                },
            )
            .await?;
        let arm_rows = source.experiment_rows(&spec.arm, &experiment.id, dataset_id)?;
        rows += arm_rows.len();
        backend.insert(&arm_rows).await?;
        for (root, transcript) in source.traces(&spec.arm) {
            traces.push((experiment.id.clone(), root, transcript));
        }
        experiments.push(SyncedExperiment {
            arm: spec.role,
            label: spec.label,
            url: backend.experiment_url(project_name.as_deref(), &experiment.name),
            id: experiment.id,
            name: experiment.name,
        });
    }

    let mut warnings = source.warnings();
    let imports = futures::stream::iter(&traces)
        .map(|(experiment_id, root, transcript)| {
            import_run_trace(&target, experiment_id, root, transcript)
        })
        .buffered(CONCURRENT_IMPORTS)
        .collect::<Vec<_>>()
        .await;
    let mut imported = 0;
    let mut failed_transcripts = Vec::new();
    for ((_, _, transcript), result) in traces.iter().zip(imports) {
        match result {
            Ok(()) => imported += 1,
            Err(error) => {
                warnings.push(format!("{error:#}"));
                failed_transcripts.push(transcript.clone());
            }
        }
    }

    Ok(EvalSyncSummary {
        kind: source.kind(),
        results_path: result_path.to_path_buf(),
        partial: source.partial(),
        project_id,
        project_name,
        dataset: dataset.map(|dataset| SyncedDataset {
            id: dataset.id,
            name: dataset.name,
        }),
        experiments,
        rows,
        traces_imported: imported,
        warnings,
        failed_transcripts,
    })
}

/// Import a run's native transcript below its experiment row, through the
/// same daemon translator that traces live sessions.
async fn import_run_trace(
    target: &SyncTarget,
    experiment_id: &str,
    root_span_id: &str,
    transcript: &PathBuf,
) -> anyhow::Result<()> {
    let mut import = target.import.clone();
    import.route.destination = Some(TraceDestination::ParentSpan {
        components: SpanComponents {
            object_type: SpanObjectType::Experiment,
            object_id: Some(experiment_id.to_owned()),
            compute_object_metadata_args: None,
            row_id: Some(root_span_id.to_owned()),
            span_id: Some(root_span_id.to_owned()),
            root_span_id: Some(root_span_id.to_owned()),
            span_parents: None,
            propagated_event: None,
        },
    });
    import_transcripts(
        std::slice::from_ref(transcript),
        target.transcript_source,
        import,
    )
    .await
    .map_err(|error| {
        anyhow::anyhow!(
            "could not import agent trace {}: {error:#}",
            transcript.display()
        )
    })?;
    Ok(())
}

/// A registered dataset or experiment.
#[derive(Debug, Clone, Deserialize)]
struct Registered {
    id: String,
    name: String,
}

/// Registration responses carry the object under its kind, next to its project.
#[derive(Deserialize)]
struct RegisterResponse {
    #[serde(alias = "dataset", alias = "experiment")]
    object: Registered,
}

#[derive(Serialize)]
struct RegisterDataset<'a> {
    project_id: &'a str,
    dataset_name: &'a str,
    metadata: Map<String, Value>,
}

#[derive(Serialize)]
struct RegisterExperiment<'a> {
    project_id: &'a str,
    experiment_name: &'a str,
    /// Reuse the experiment with this name, so re-syncs update it in place.
    update: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_experiment: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dataset_id: Option<&'a str>,
    metadata: Map<String, Value>,
}

#[derive(Serialize)]
struct Logs3Payload<'a> {
    rows: &'a [Value],
    api_version: u8,
}

struct Backend {
    client: Client,
    app_url: String,
    org_name: Option<String>,
}

impl Backend {
    fn new(auth: &BackendAuth) -> anyhow::Result<Self> {
        let api_url = auth.api_url.as_deref().unwrap_or(DEFAULT_API_URL);
        let app_url = auth.app_url.as_deref().unwrap_or(DEFAULT_APP_URL);
        let mut builder = Client::builder()
            .api_key(auth.token.clone())
            .api_url(api_url)
            .app_url(app_url);
        if let Some(org_name) = &auth.org_name {
            builder = builder.org_name(org_name.clone());
        }
        Ok(Self {
            client: builder.build()?,
            app_url: app_url.trim_end_matches('/').to_owned(),
            org_name: auth.org_name.clone(),
        })
    }

    async fn register_project(&self, name: &str) -> anyhow::Result<RegisteredProject> {
        let mut request = ProjectRegisterRequest::new(name.to_owned());
        request.org_name = self.org_name.clone();
        Ok(self
            .client
            .register_project(&request)
            .await
            .map_err(|error| anyhow::anyhow!("could not register project {name:?}: {error}"))?
            .into_inner()
            .project)
    }

    async fn register(&self, kind: &str, request: &impl Serialize) -> anyhow::Result<Registered> {
        let response = self
            .client
            .control_plane_json::<_, RegisterResponse>(kind, "register", request)
            .await
            .map_err(|error| anyhow::anyhow!("could not register {kind}: {error}"))?;
        Ok(response.into_inner().object)
    }

    async fn insert(&self, rows: &[Value]) -> anyhow::Result<()> {
        for batch in rows.chunks(ROW_BATCH) {
            self.client
                .logs3(&Logs3Payload {
                    rows: batch,
                    api_version: LOGS_API_VERSION,
                })
                .await
                .map_err(|error| anyhow::anyhow!("could not write eval rows: {error}"))?;
        }
        Ok(())
    }

    fn experiment_url(&self, project: Option<&str>, experiment: &str) -> Option<String> {
        let org = self.org_name.as_deref()?;
        let mut url = url::Url::parse(&self.app_url).ok()?;
        url.path_segments_mut().ok()?.extend([
            "app",
            org,
            "p",
            project?,
            "experiments",
            experiment,
        ]);
        Some(url.to_string())
    }
}
