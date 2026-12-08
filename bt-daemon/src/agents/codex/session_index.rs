//! Reader for Codex's thread-name index, `$CODEX_HOME/session_index.jsonl`.
//!
//! Codex appends one line per thread-name change, including its automatic
//! title and explicit `thread/name/set` renames, and never rewrites earlier
//! lines. The latest line for a thread id is its current name. The index is
//! shared across every thread and grows forever, so lookups scan backwards
//! from the end and stop at the first entry for the requested thread.

use serde::Deserialize;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

/// The index file name inside Codex's home directory.
const FILE_NAME: &str = "session_index.jsonl";
/// Bytes read per backwards step.
const CHUNK_BYTES: u64 = 64 * 1024;
/// Upper bound on the bytes one lookup reads. A Codex index line is about
/// 150 bytes, so this covers tens of thousands of later name changes while
/// keeping a hook's worst case bounded when the thread has no entry.
const MAX_SCAN_BYTES: u64 = 4 * 1024 * 1024;

/// One index line. Codex owns this format; model only the fields we read.
#[derive(Deserialize)]
struct IndexEntry {
    id: Option<String>,
    thread_name: Option<String>,
    updated_at: Option<String>,
}

/// A thread's current name and when Codex recorded it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct IndexedName {
    pub name: String,
    /// Codex's timestamp for the entry. It distinguishes a rename back to an
    /// earlier name from that earlier entry.
    pub updated_at: Option<String>,
}

/// The index for a Codex home directory.
pub(crate) fn path_in(codex_home: &Path) -> PathBuf {
    codex_home.join(FILE_NAME)
}

/// The current name of `thread_id`: its latest index entry's non-empty
/// `thread_name`. Returns `None` when the index is missing or unreadable, the
/// thread has no entry within the scan bound, or the latest name is empty.
/// Garbled lines, including a partially written final line, are skipped.
pub(crate) fn latest_thread_name(index: &Path, thread_id: &str) -> Option<IndexedName> {
    if thread_id.is_empty() {
        return None;
    }
    let mut file = std::fs::File::open(index).ok()?;
    let len = file.metadata().ok()?.len();
    let floor = len.saturating_sub(MAX_SCAN_BYTES);
    let mut pos = len;
    // Bytes after the earliest newline seen so far: the end of a line whose
    // start lies in a chunk not yet read.
    let mut carry = Vec::new();
    while pos > floor {
        let start = pos.saturating_sub(CHUNK_BYTES).max(floor);
        let mut chunk = vec![0; usize::try_from(pos - start).ok()?];
        file.seek(SeekFrom::Start(start)).ok()?;
        file.read_exact(&mut chunk).ok()?;
        chunk.append(&mut carry);
        pos = start;
        let mut lines = chunk.split(|byte| *byte == b'\n');
        // The first segment is a complete line only at the start of the file.
        let first = lines.next().unwrap_or_default();
        for line in lines.rev() {
            if let Some(name) = entry_name(line, thread_id) {
                return name;
            }
        }
        if pos == 0 {
            return entry_name(first, thread_id).flatten();
        }
        carry = first.to_vec();
    }
    None
}

/// `Some(name)` when `line` is a valid entry for `thread_id`; the inner value
/// is `None` when that entry's name is empty.
fn entry_name(line: &[u8], thread_id: &str) -> Option<Option<IndexedName>> {
    let line = std::str::from_utf8(line).ok()?;
    // Most lines belong to other threads; skip them without decoding.
    if !line.contains(thread_id) {
        return None;
    }
    let entry: IndexEntry = serde_json::from_str(line).ok()?;
    if entry.id.as_deref() != Some(thread_id) {
        return None;
    }
    let updated_at = entry.updated_at;
    Some(
        entry
            .thread_name
            .map(|name| name.trim().to_owned())
            .filter(|name| !name.is_empty())
            .map(|name| IndexedName { name, updated_at }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The latest name alone, without its timestamp.
    fn name(index: &Path, thread_id: &str) -> Option<String> {
        latest_thread_name(index, thread_id).map(|entry| entry.name)
    }

    fn line(id: &str, name: &str) -> String {
        format!(
            "{}\n",
            serde_json::json!({"id": id, "thread_name": name, "updated_at": "2026-12-09T00:00:00Z"})
        )
    }

    fn write(contents: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = path_in(dir.path());
        std::fs::write(&path, contents).unwrap();
        (dir, path)
    }

    #[test]
    fn latest_entry_for_the_thread_wins() {
        let (_dir, index) = write(
            &[
                line("thread-a", "Can you review /Users/x"),
                line("thread-b", "Other thread"),
                line("thread-a", "Review Codex update failure"),
                line("thread-b", "Other thread renamed"),
            ]
            .concat(),
        );
        assert_eq!(
            name(&index, "thread-a").as_deref(),
            Some("Review Codex update failure")
        );
        assert_eq!(
            name(&index, "thread-b").as_deref(),
            Some("Other thread renamed")
        );
        assert_eq!(latest_thread_name(&index, "thread-c"), None);
        assert_eq!(latest_thread_name(&index, ""), None);
    }

    #[test]
    fn the_first_line_and_a_file_without_trailing_newline_are_read() {
        let (_dir, index) = write(line("only", "First").trim_end());
        assert_eq!(name(&index, "only").as_deref(), Some("First"));
    }

    #[test]
    fn missing_or_garbled_index_fails_open() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(latest_thread_name(&path_in(dir.path()), "thread-a"), None);

        let (_dir, index) = write(&format!(
            "{}not json thread-a\n{{\"id\":\"thread-a\",\"thread_name\":\n\u{fffd}\n{{\"id\":\"thread-a\",\"thread_name\":\"Par",
            line("thread-a", "Valid")
        ));
        // Garbled lines and a partially written tail are skipped in favor of
        // the latest valid entry.
        assert_eq!(name(&index, "thread-a").as_deref(), Some("Valid"));

        let (_dir, index) = write("\u{0}\u{1}binary thread-a\n");
        assert_eq!(latest_thread_name(&index, "thread-a"), None);

        let (_dir, index) = write("");
        std::fs::write(&index, b"\xff\xfe thread-a\n").unwrap();
        assert_eq!(latest_thread_name(&index, "thread-a"), None);
    }

    #[test]
    fn substring_ids_and_empty_names_do_not_match_other_threads() {
        let (_dir, index) = write(
            &[
                line("thread-a", "Named"),
                line("thread-ab", "Prefix collision"),
                format!("{}\n", serde_json::json!({"thread_name": "thread-a"})),
            ]
            .concat(),
        );
        assert_eq!(name(&index, "thread-a").as_deref(), Some("Named"));

        let (_dir, index) = write(&[line("thread-a", "Named"), line("thread-a", "  ")].concat());
        assert_eq!(latest_thread_name(&index, "thread-a"), None);
    }

    #[test]
    fn lines_spanning_chunk_boundaries_are_reassembled() {
        let target = line("thread-a", "Across chunks");
        let filler = line("thread-filler", &"x".repeat(200));
        let mut contents = target.clone();
        // Push the target well past one chunk from the end, at an offset that
        // does not align line and chunk boundaries.
        while contents.len() < (CHUNK_BYTES as usize) * 3 + 17 {
            contents.push_str(&filler);
        }
        let (_dir, index) = write(&contents);
        assert_eq!(name(&index, "thread-a").as_deref(), Some("Across chunks"));
        let long_name = "y".repeat(CHUNK_BYTES as usize + 5);
        let (_dir, index) = write(&[line("thread-a", &long_name), filler].concat());
        assert_eq!(
            name(&index, "thread-a").as_deref(),
            Some(long_name.as_str())
        );
    }

    #[test]
    fn entries_beyond_the_scan_bound_are_not_read() {
        let mut contents = line("thread-a", "Too old");
        let filler = line("thread-filler", &"x".repeat(1000));
        while (contents.len() as u64) < MAX_SCAN_BYTES + CHUNK_BYTES {
            contents.push_str(&filler);
        }
        let (_dir, index) = write(&contents);
        assert_eq!(latest_thread_name(&index, "thread-a"), None);
    }
}
