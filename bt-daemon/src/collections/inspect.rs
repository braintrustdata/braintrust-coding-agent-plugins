//! Test support: inspect session storage and inject storage faults through a
//! typed interface, so tests outside this module never contain SQL.
#![allow(dead_code, reason = "Different test suites use different inspectors.")]
use super::store::{Json, One};
use rusqlite::Connection;
use serde_json::Value;
use std::path::{Path, PathBuf};

/// A storage write that can be made to fail.
#[derive(Clone, Copy, Debug)]
pub enum Fault {
    /// The handoff of an input's translation and continuation.
    Handoff,
    InsertOps,
    AdvanceHead,
    RemoveEvents,
}

impl Fault {
    fn trigger(self) -> (&'static str, &'static str) {
        match self {
            Self::Handoff => ("fault_handoff", "BEFORE UPDATE OF through ON session"),
            Self::InsertOps => ("fault_insert_ops", "BEFORE INSERT ON ops"),
            Self::AdvanceHead => ("fault_head", "BEFORE UPDATE OF position ON heads"),
            Self::RemoveEvents => ("fault_remove_events", "BEFORE DELETE ON events"),
        }
    }
}

/// Stored record kinds that can be counted.
#[derive(Clone, Copy, Debug)]
pub enum Table {
    Events,
    Ops,
    Heads,
    Origins,
}

impl Table {
    fn name(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Ops => "ops",
            Self::Heads => "heads",
            Self::Origins => "origins",
        }
    }
}

/// One route's durable delivery head.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct Head {
    pub position: u64,
    pub failure: Option<String>,
    /// Corrected settings recorded for a held head.
    #[serde(deserialize_with = "super::store::json_or_null")]
    pub settings: Option<Value>,
}

/// The database file holding one source session.
pub fn session_path(data_dir: &Path, source: &str, session_id: &str) -> PathBuf {
    super::session::session_path(data_dir, source, session_id)
}

/// Persist a capture without notifying the ingress worker.
pub async fn record_undispatched_event(
    data_dir: &Path,
    event: &crate::wire::Envelope,
) -> anyhow::Result<()> {
    let storage = super::SessionStorage::open(data_dir, &event.source, &event.session_id).await?;
    anyhow::ensure!(
        storage.append(event, None).await?.is_some(),
        "event already captured"
    );
    Ok(())
}

/// A separate connection to a session database, independent of the daemon's.
pub struct Inspector(Connection);

impl Inspector {
    /// Open (creating at the current schema if needed) a session database.
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        Ok(Self(super::store::open_connection(path)?))
    }

    pub fn session(data_dir: &Path, source: &str, session_id: &str) -> anyhow::Result<Self> {
        Self::open(&session_path(data_dir, source, session_id))
    }

    /// Open without creating or upgrading anything; `None` if it is absent.
    pub fn existing(path: &Path) -> Option<Self> {
        let db =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).ok()?;
        db.busy_timeout(std::time::Duration::from_secs(1)).ok()?;
        Some(Self(db))
    }

    pub fn count(&self, table: Table) -> u64 {
        self.0
            .one(&format!("SELECT count(*) FROM {}", table.name()), [])
            .unwrap_or(0)
    }

    /// Event records awaiting translation, decoded as JSON.
    pub fn events(&self) -> Vec<Value> {
        let Ok(mut query) = self
            .0
            .prepare("SELECT id,value,base FROM events ORDER BY id")
        else {
            return Vec::new();
        };
        let Ok(rows) = query.query_map([], |r| {
            Ok((
                r.get::<_, u64>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, Option<u64>>(2)?,
            ))
        }) else {
            return Vec::new();
        };
        rows.filter_map(|row| {
            let (id, value, base) = row.ok()?;
            match base {
                Some(base) => {
                    let (event, _) =
                        super::event_history::decode(&self.0, id, base, &value).ok()?;
                    serde_json::to_value(event).ok()
                }
                None => serde_json::from_slice(&value).ok(),
            }
        })
        .collect()
    }

    /// Encoded SpanOp records in publication order.
    pub fn op_records(&self) -> Vec<Vec<u8>> {
        let Ok(mut query) = self.0.prepare("SELECT value FROM ops ORDER BY position") else {
            return Vec::new();
        };
        let Ok(rows) = query.query_map([], |r| r.get::<_, Vec<u8>>(0)) else {
            return Vec::new();
        };
        rows.filter_map(Result::ok).collect()
    }

    pub fn identity(&self) -> Option<Value> {
        let Json(identity) = self
            .0
            .one("SELECT identity FROM session WHERE id=1", [])
            .ok()?;
        Some(identity)
    }

    /// The translator continuation saved with the last handed-over input.
    pub fn continuation(&self) -> Option<Value> {
        let Json(continuation) = self
            .0
            .one("SELECT continuation FROM checkpoint WHERE id=1", [])
            .ok()?;
        Some(continuation)
    }

    /// The reference count of each stored attachment.
    pub fn attachment_refs(&self) -> Vec<u64> {
        super::store::select::<(u64,)>(
            &self.0,
            "SELECT refs FROM attachment_blobs ORDER BY digest",
            [],
        )
        .map(|rows| rows.into_iter().map(|(refs,)| refs).collect())
        .unwrap_or_default()
    }

    pub fn heads(&self) -> Vec<Head> {
        super::store::select(&self.0, "SELECT position, failure, settings FROM heads", [])
            .unwrap_or_default()
    }

    /// The position of the last published SpanOp.
    pub fn published_tail(&self) -> u64 {
        self.0
            .one("SELECT op_tail FROM session WHERE id=1", [])
            .unwrap_or(0)
    }

    /// Heads that are failed or behind the published tail.
    pub fn held_heads(&self) -> u64 {
        self.0
            .one(
                "SELECT count(*) FROM heads WHERE failure IS NOT NULL
                 OR position<(SELECT op_tail FROM session WHERE id=1)",
                [],
            )
            .unwrap_or(0)
    }

    /// All captured input is translated and every head has delivered.
    pub fn delivered(&self) -> bool {
        self.0
            .one(
                "SELECT continuation IS NOT NULL AND through>=event_tail
                 FROM session JOIN checkpoint USING(id) WHERE id=1",
                [],
            )
            .unwrap_or(false)
            && self.held_heads() == 0
    }

    pub fn inject(&self, fault: Fault) -> anyhow::Result<()> {
        let (name, when) = fault.trigger();
        self.0.execute_batch(&format!(
            "CREATE TRIGGER IF NOT EXISTS {name} {when} BEGIN SELECT RAISE(FAIL,'injected {name}'); END;"
        ))?;
        Ok(())
    }

    pub fn clear(&self, fault: Fault) -> anyhow::Result<()> {
        self.0
            .execute_batch(&format!("DROP TRIGGER IF EXISTS {}", fault.trigger().0))?;
        Ok(())
    }

    /// Make event records in `(after, through]` undecodable.
    pub fn corrupt_events(&self, after: u64, through: u64) -> anyhow::Result<()> {
        self.0.execute(
            "UPDATE events SET value=x'78' WHERE id>? AND id<=?",
            [after, through],
        )?;
        Ok(())
    }

    pub fn corrupt_checkpoint(&self) -> anyhow::Result<()> {
        self.0
            .execute_batch("UPDATE checkpoint SET continuation=x'78' WHERE id=1")?;
        Ok(())
    }

    /// Make every activity the session recorded `by` older.
    pub fn age(&self, by: std::time::Duration) -> anyhow::Result<()> {
        let by = i64::try_from(by.as_millis())?;
        for statement in [
            "UPDATE session SET active_ms=active_ms-?",
            "UPDATE captured SET at_ms=at_ms-?",
            "UPDATE origins SET ended_ms=ended_ms-?",
            "UPDATE span_state SET touched_ms=touched_ms-?",
            "UPDATE heads SET progress_ms=progress_ms-?",
        ] {
            self.0.execute(statement, [by])?;
        }
        Ok(())
    }

    /// Register a delivery head at the start, as a route subscribed before
    /// any output existed.
    pub fn add_head(&self, route: &impl serde::Serialize) -> anyhow::Result<()> {
        self.0.execute(
            &format!(
                "INSERT OR IGNORE INTO heads(route,position,progress_ms) VALUES (?,0,{})",
                super::store::NOW_MS
            ),
            [serde_json::to_string(route)?],
        )?;
        Ok(())
    }

    /// Record input through `through` as translated, as an earlier daemon
    /// left it, without a continuation.
    pub fn set_translated(&self, through: u64) -> anyhow::Result<()> {
        self.0
            .execute("UPDATE session SET through=? WHERE id=1", [through])?;
        Ok(())
    }

    /// Return every head to the start and clear failures.
    pub fn rewind_heads(&self) -> anyhow::Result<()> {
        self.0
            .execute("UPDATE heads SET position=0,failure=NULL", [])?;
        Ok(())
    }

    /// Mark the database as written by a different storage schema.
    pub fn set_schema_version(&self, version: u32) -> anyhow::Result<()> {
        self.0
            .execute_batch(&format!("PRAGMA user_version={version}"))?;
        Ok(())
    }

    /// Undo [`Self::set_schema_version`].
    pub fn restore_schema_version(&self) -> anyhow::Result<()> {
        self.set_schema_version(super::store::SCHEMA)
    }

    pub fn checkpoint_wal(&self) -> anyhow::Result<()> {
        self.0.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
        Ok(())
    }

    /// Copy the database, as a crash-consistent snapshot, to `to`.
    pub fn backup(&self, to: &Path) -> anyhow::Result<()> {
        self.0.execute(
            "VACUUM INTO ?",
            [to.to_str()
                .ok_or_else(|| anyhow::anyhow!("backup path is not UTF-8"))?],
        )?;
        Ok(())
    }
}
