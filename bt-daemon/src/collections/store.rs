//! The only owner of SQLite connections.
use parking_lot::Mutex;
use rusqlite::{
    types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef},
    Connection, Params,
};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Weak},
};
use weak_table::WeakValueHashMap;

/// Schema 1-7 belong to the original SpanOp channel; 7 added attachment
/// blobs. Schema 8 adds the event collection, replacing NDJSON capture, and
/// one session row that makes each event-to-SpanOp handoff a single
/// transaction. Schema 9 moves the translator checkpoint out of that row and
/// lets an input with large output be handed over in parts. Schema 10 stores
/// pending model inputs as snapshots or append deltas.
pub(super) const SCHEMA: u32 = 10;

/// The current time in milliseconds, as SQL.
pub(super) const NOW_MS: &str = "CAST(unixepoch('subsec') * 1000 AS INTEGER)";

/// Databases with a live handle in this process.
static OPEN: LazyLock<Mutex<WeakValueHashMap<PathBuf, Weak<Inner>>>> =
    LazyLock::new(Default::default);
/// Files whose last handle is still compacting and closing its connection.
static CLOSING: LazyLock<Mutex<HashMap<PathBuf, usize>>> = LazyLock::new(Default::default);

struct Inner {
    path: PathBuf,
    connection: Mutex<Option<Connection>>,
    channel: super::span_ops::Channel,
}

impl Drop for Inner {
    fn drop(&mut self) {
        *CLOSING.lock().entry(self.path.clone()).or_default() += 1;
        self.close();
        let mut closing = CLOSING.lock();
        if let Some(count) = closing.get_mut(&self.path) {
            *count -= 1;
            if *count == 0 {
                closing.remove(&self.path);
            }
        }
    }
}

impl Inner {
    fn close(&mut self) {
        if let Some(connection) = self.connection.get_mut().take() {
            // Reclaim a bounded number of free pages and leave no WAL behind.
            if let Err(error) = incremental_vacuum(&connection, "PRAGMA incremental_vacuum(256)")
                .and_then(|()| connection.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)"))
            {
                tracing::warn!(%error, path = %self.path.display(), "session storage could not be compacted on close");
            }
            if let Err((_, error)) = connection.close() {
                tracing::warn!(%error, path = %self.path.display(), "session storage did not close cleanly");
            }
        }
    }
}

/// One source session's database. Every handle on the same file shares one
/// connection, so a transfer between its collections is a single local
/// transaction and closing the last handle releases the file.
#[derive(Clone)]
pub(crate) struct SessionStorage(Arc<Inner>);

impl SessionStorage {
    /// Open (or share) the database at `path`, creating and upgrading its
    /// schema, without claiming it for a source session.
    pub async fn at(path: &Path) -> anyhow::Result<Self> {
        let path = normalize(path).await?;
        if let Some(storage) = Self::shared(&path) {
            return Ok(storage);
        }
        let opened = path.clone();
        let (connection, tail) = tokio::task::spawn_blocking(move || {
            let db = open_connection(&opened)?;
            let tail = db.one("SELECT op_tail FROM session WHERE id=1", [])?;
            anyhow::Ok((db, tail))
        })
        .await??;
        let mut open = OPEN.lock();
        // A concurrent opener may have published the same file meanwhile.
        if let Some(inner) = open.get(&path) {
            drop(connection);
            return Ok(Self(inner));
        }
        let inner = Arc::new(Inner {
            path: path.clone(),
            connection: Mutex::new(Some(connection)),
            channel: super::span_ops::Channel::new(tail),
        });
        open.insert(path, inner.clone());
        Ok(Self(inner))
    }

    /// Live delivery state shared by every handle on this database.
    pub(super) fn channel(&self) -> &super::span_ops::Channel {
        &self.0.channel
    }

    fn shared(path: &Path) -> Option<Self> {
        OPEN.lock().get(path).map(Self)
    }

    pub(super) async fn run<R: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> anyhow::Result<R> + Send + 'static,
    ) -> anyhow::Result<R> {
        let inner = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut connection = inner.connection.lock();
            operation(
                connection
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("session storage is closed"))?,
            )
        })
        .await?
    }

    /// Return the space of deleted rows to the file system. Deleting rows
    /// only frees pages inside the file. Databases created before incremental
    /// auto-vacuum was enabled are rebuilt once to turn it on; afterwards
    /// free pages are released incrementally.
    pub async fn compact(&self) -> anyhow::Result<()> {
        self.run(|db| {
            if db.one::<i64>("PRAGMA freelist_count", [])? == 0 {
                return Ok(());
            }
            if db.one::<i64>("PRAGMA auto_vacuum", [])? == 0 {
                db.execute_batch("PRAGMA auto_vacuum=INCREMENTAL; VACUUM")?;
            } else {
                incremental_vacuum(db, "PRAGMA incremental_vacuum")?;
            }
            db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
            Ok(())
        })
        .await
    }

    /// Hold the storage lock, blocking every operation until released.
    #[cfg(test)]
    pub fn lock_storage(&self) -> impl Drop + '_ {
        self.0.connection.lock()
    }

    /// One immediate transaction: writers acquire the lock before reading.
    pub(super) async fn write<R: Send + 'static>(
        &self,
        operation: impl FnOnce(&rusqlite::Transaction<'_>) -> anyhow::Result<R> + Send + 'static,
    ) -> anyhow::Result<R> {
        self.run(move |db| {
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let result = operation(&tx)?;
            tx.commit()?;
            Ok(result)
        })
        .await
    }

    /// Delete a session database and its sidecars only if no handle is open
    /// in this process. Holding the registry lock keeps a concurrent open
    /// from racing it.
    pub async fn remove(path: &Path) -> anyhow::Result<bool> {
        let path = normalize(path).await?;
        let open = OPEN.lock();
        if open.contains_key(&path) || CLOSING.lock().contains_key(&path) {
            return Ok(false);
        }
        for suffix in ["", "-wal", "-shm"] {
            let mut file = path.clone().into_os_string();
            file.push(suffix);
            match std::fs::remove_file(&file) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(true)
    }
}

async fn normalize(path: &Path) -> anyhow::Result<PathBuf> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("storage path has no parent"))?;
    let name = path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("storage path has no file name"))?;
    tokio::fs::create_dir_all(parent).await?;
    Ok(tokio::fs::canonicalize(parent).await?.join(name))
}

pub(super) fn open_connection(path: &Path) -> anyhow::Result<Connection> {
    let db = Connection::open(path)?;
    db.busy_timeout(std::time::Duration::from_secs(5))?;
    // Concurrent WAL transitions can return BUSY without invoking SQLite's
    // busy handler. Retry initialization before any schema transaction starts.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match db.execute_batch(
            "PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
             PRAGMA journal_size_limit=1048576; BEGIN IMMEDIATE;",
        ) {
            Ok(()) => break,
            Err(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Err(error) => return Err(error.into()),
        }
    }
    match super::upgrade::migrate(&db) {
        Ok(()) => db.execute_batch("COMMIT")?,
        Err(error) => {
            let _ = db.execute_batch("ROLLBACK");
            return Err(error);
        }
    }
    Ok(db)
}

/// A column holding a JSON-encoded value, stored as text.
pub(super) struct Json<T>(pub T);

impl<T: serde::de::DeserializeOwned> FromSql for Json<T> {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        serde_json::from_slice(value.as_bytes()?)
            .map(Json)
            .map_err(|error| FromSqlError::Other(Box::new(error)))
    }
}

impl<T: serde::Serialize> ToSql for Json<T> {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        serde_json::to_string(&self.0)
            .map(ToSqlOutput::from)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
    }
}

/// Field deserializer for a JSON-encoded text column.
pub(super) fn json<'de, D: serde::Deserializer<'de>, T: serde::de::DeserializeOwned>(
    deserializer: D,
) -> Result<T, D::Error> {
    let text = <String as serde::Deserialize>::deserialize(deserializer)?;
    serde_json::from_str(&text).map_err(serde::de::Error::custom)
}

/// Field deserializer for a nullable JSON-encoded text column.
pub(super) fn json_or_null<'de, D: serde::Deserializer<'de>, T: serde::de::DeserializeOwned>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    let text = <Option<String> as serde::Deserialize>::deserialize(deserializer)?;
    text.map(|text| serde_json::from_str(&text).map_err(serde::de::Error::custom))
        .transpose()
}

/// Every row `sql` selects, deserialized by column name.
pub(super) fn select<T: serde::de::DeserializeOwned>(
    db: &Connection,
    sql: &str,
    params: impl Params,
) -> anyhow::Result<Vec<T>> {
    let mut statement = db.prepare_cached(sql)?;
    let rows = serde_rusqlite::from_rows::<T>(statement.query(params)?);
    Ok(rows.collect::<Result<_, _>>()?)
}

/// Incremental vacuum frees one page per step, so it must be stepped to the
/// end; `execute_batch` steps each statement only once.
fn incremental_vacuum(db: &Connection, pragma: &str) -> rusqlite::Result<()> {
    let mut statement = db.prepare(pragma)?;
    let mut rows = statement.query([])?;
    while rows.next()?.is_some() {}
    Ok(())
}

/// Read the first column of the one row a query selects.
pub(super) trait One {
    fn one<T: FromSql>(&self, sql: &str, params: impl Params) -> rusqlite::Result<T>;
}

impl One for Connection {
    fn one<T: FromSql>(&self, sql: &str, params: impl Params) -> rusqlite::Result<T> {
        self.query_row(sql, params, |row| row.get(0))
    }
}

/// Storage errors that will not succeed on retry without changing the data.
pub(crate) fn is_corruption(error: &anyhow::Error) -> bool {
    error.downcast_ref::<rusqlite::Error>().is_some_and(|error| {
        matches!(error, rusqlite::Error::SqliteFailure(code, _)
            if matches!(code.code, rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase))
    })
}

/// Record pipeline progress. Opening or inspecting storage never counts as
/// activity, so retention measures how long the session has been cold.
pub(super) fn touch(tx: &Connection) -> rusqlite::Result<()> {
    tx.execute(
        &format!("UPDATE session SET active_ms={NOW_MS} WHERE id=1"),
        [],
    )
    .map(|_| ())
}

/// Read records in order until they reach `budget` bytes or `window` elapses,
/// always returning at least one. `decode` builds each record from its row
/// and reports its size in bytes.
pub(super) fn read_batch<R>(
    db: &Connection,
    sql: &str,
    params: impl Params,
    budget: usize,
    window: std::time::Duration,
    mut decode: impl FnMut(&rusqlite::Row<'_>) -> anyhow::Result<(usize, R)>,
) -> anyhow::Result<Vec<R>> {
    let mut statement = db.prepare_cached(sql)?;
    let mut rows = statement.query(params)?;
    let started = std::time::Instant::now();
    let mut records = Vec::new();
    let mut bytes: usize = 0;
    while let Some(row) = rows.next()? {
        let (size, record) = decode(row)?;
        if !records.is_empty() && bytes.saturating_add(size) > budget {
            break;
        }
        bytes = bytes.saturating_add(size);
        records.push(record);
        if bytes >= budget || started.elapsed() >= window {
            break;
        }
    }
    Ok(records)
}
