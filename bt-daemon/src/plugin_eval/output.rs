use serde::Serialize;
use std::path::PathBuf;

/// What one eval result sync delivered.
#[derive(Debug, Clone, Serialize)]
pub struct EvalSyncSummary {
    /// What was synced, such as `claude plugin eval`.
    #[serde(skip)]
    pub kind: &'static str,
    /// The result document that was synced.
    pub results_path: PathBuf,
    /// Whether the eval runner reported an unfinished run.
    pub partial: bool,
    pub project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dataset: Option<SyncedDataset>,
    pub experiments: Vec<SyncedExperiment>,
    /// Experiment rows written: one root and its score spans per run.
    pub rows: usize,
    /// Runs whose agent transcript was imported below their row.
    pub traces_imported: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Transcripts whose import failed. Plugin eval sandboxes holding them are
    /// kept for a retry.
    #[serde(skip)]
    pub(crate) failed_transcripts: Vec<PathBuf>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncedDataset {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncedExperiment {
    /// The experiment's role in the result: `with` or `without` for a plugin
    /// eval's ablation arms, the configuration (such as `with_skill`) for a
    /// skill benchmark, or `iteration-<n>` for a description trigger eval.
    pub arm: String,
    /// The role for human-readable output.
    #[serde(skip)]
    pub label: String,
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

impl EvalSyncSummary {
    pub(crate) fn render_human(&self) -> String {
        let project = self.project_name.as_deref().unwrap_or(&self.project_id);
        let partial = if self.partial { " (partial run)" } else { "" };
        let mut lines = vec![format!(
            "Synced {} results{partial} from {} to project {project}.",
            self.kind,
            self.results_path.display()
        )];
        if let Some(dataset) = &self.dataset {
            lines.push(format!("  Dataset: {}", dataset.name));
        }
        for experiment in &self.experiments {
            let arm = &experiment.label;
            let location = experiment
                .url
                .as_deref()
                .map(|url| format!(": {url}"))
                .unwrap_or_default();
            lines.push(format!(
                "  Experiment ({arm}): {}{location}",
                experiment.name
            ));
        }
        lines.push(format!(
            "  {} rows, {} agent trace(s) imported.",
            self.rows, self.traces_imported
        ));
        lines.extend(
            self.warnings
                .iter()
                .map(|warning| format!("warning: {warning}")),
        );
        lines.join("\n")
    }
}
