//! OpenCode session titles shared by the 1.x and 2.x translators.
//!
//! OpenCode titles a session automatically and lets the user rename it at any
//! time. Both sources reach the translators as the same event, so the name
//! applied last wins: every new title renames that session's span, and only a
//! title that leaves the span's name unchanged is skipped.

use crate::translate::recent::RecentMap;
use crate::translate::{SpanOp, SpanRow, SpanType};
use serde::{Deserialize, Serialize};

/// The span OpenCode created for a native session.
pub(in crate::agents::opencode) struct SessionSpan {
    pub span_id: String,
    pub root_span_id: String,
    pub parent_span_ids: Vec<String>,
    /// Child (subagent) sessions keep the `agent: description` name format.
    pub child: bool,
}

/// The applied title of each recent native session, keyed by session ID.
#[derive(Default, Serialize, Deserialize)]
pub(in crate::agents::opencode) struct SessionNames {
    sessions: RecentMap<String, SessionName>,
}

#[derive(Serialize, Deserialize)]
enum SessionName {
    /// A title applied before its session's span opened.
    Pending { title: String },
    /// A span and the name last emitted for it.
    Open {
        span_id: String,
        root_span_id: String,
        parent_span_ids: Vec<String>,
        child: bool,
        name: String,
    },
}

impl SessionNames {
    /// Records a newly opened span and returns its name.
    ///
    /// A name this session already has wins over `title`: either a rename
    /// that arrived before the span opened, or the name of an earlier span
    /// for the same session. Otherwise an applied `title` names the span, and
    /// a missing or placeholder title falls back to `default_name`.
    pub(in crate::agents::opencode) fn open(
        &mut self,
        session_id: &str,
        span: SessionSpan,
        title: Option<&str>,
        default_name: &str,
    ) -> String {
        let name = match self.sessions.get(session_id) {
            Some(SessionName::Open { name, .. }) => name.clone(),
            Some(SessionName::Pending { title }) => span_name(title, span.child),
            None => title
                .filter(|title| is_applied_title(title))
                .map(|title| span_name(title, span.child))
                .unwrap_or_else(|| default_name.to_owned()),
        };
        self.sessions.insert(
            session_id.to_owned(),
            SessionName::Open {
                span_id: span.span_id,
                root_span_id: span.root_span_id,
                parent_span_ids: span.parent_span_ids,
                child: span.child,
                name: name.clone(),
            },
        );
        name
    }

    /// Applies a native session title. Returns the rename for an open span,
    /// or `None` for a placeholder, an unchanged name, or a session whose
    /// span has not opened yet (its title then names the span when it opens).
    ///
    /// `existing` is the translator's span for the session, if it has one.
    /// It covers spans this tracker does not know: state saved before titles
    /// were tracked, or an entry the bounded map evicted.
    pub(in crate::agents::opencode) fn rename(
        &mut self,
        session_id: &str,
        title: &str,
        existing: Option<SessionSpan>,
    ) -> Option<SpanOp> {
        if !is_applied_title(title) {
            return None;
        }
        if !matches!(
            self.sessions.get(session_id),
            Some(SessionName::Open { .. })
        ) {
            if let Some(span) = existing {
                // The span's current name is unknown, so the title applies.
                self.sessions.insert(
                    session_id.to_owned(),
                    SessionName::Open {
                        span_id: span.span_id,
                        root_span_id: span.root_span_id,
                        parent_span_ids: span.parent_span_ids,
                        child: span.child,
                        name: String::new(),
                    },
                );
            }
        }
        if let Some(SessionName::Open {
            span_id,
            root_span_id,
            parent_span_ids,
            child,
            name,
        }) = self.sessions.get_mut(session_id)
        {
            let next = span_name(title, *child);
            if *name == next {
                return None;
            }
            name.clone_from(&next);
            return Some(SpanOp::Merge(SpanRow {
                span_id: span_id.clone(),
                root_span_id: root_span_id.clone(),
                parent_span_ids: parent_span_ids.clone(),
                name: next,
                span_type: SpanType::Task,
                ..Default::default()
            }));
        }
        self.sessions.insert(
            session_id.to_owned(),
            SessionName::Pending {
                title: title.to_owned(),
            },
        );
        None
    }
}

/// The span name for a session title. OpenCode 1.x titles subagent sessions
/// `description (@agent subagent)`; only that whole shape becomes
/// `agent: description`, so other titles a user gives a child stay intact.
pub(in crate::agents::opencode) fn span_name(title: &str, child: bool) -> String {
    if !child {
        return title.to_owned();
    }
    title
        .strip_suffix(" subagent)")
        .and_then(|rest| rest.rsplit_once(" (@"))
        .filter(|(description, agent)| !description.is_empty() && !agent.is_empty())
        .map_or_else(
            || title.to_owned(),
            |(description, agent)| format!("{agent}: {description}"),
        )
}

/// Whether OpenCode applied `title`, as opposed to the placeholder it assigns
/// to every new session: `New session - <ISO time>` or
/// `Child session - <ISO time>` (OpenCode's `isDefaultTitle`).
fn is_applied_title(title: &str) -> bool {
    !title.is_empty() && !is_placeholder_title(title)
}

fn is_placeholder_title(title: &str) -> bool {
    let Some(time) = title
        .strip_prefix("New session - ")
        .or_else(|| title.strip_prefix("Child session - "))
    else {
        return false;
    };
    // Exactly `Date.prototype.toISOString()`: YYYY-MM-DDTHH:MM:SS.mmmZ.
    const SHAPE: &[u8; 24] = b"dddd-dd-ddTdd:dd:dd.dddZ";
    time.len() == SHAPE.len()
        && time.bytes().zip(SHAPE).all(|(byte, &expected)| {
            if expected == b'd' {
                byte.is_ascii_digit()
            } else {
                byte == expected
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholder_titles_match_only_the_timestamped_default() {
        assert!(is_placeholder_title(
            "New session - 2026-07-30T18:45:03.662Z"
        ));
        assert!(is_placeholder_title(
            "Child session - 2026-07-30T18:45:03.662Z"
        ));
        assert!(!is_placeholder_title("New session - custom"));
        assert!(!is_placeholder_title("New session - 2026-07-30T18:45:03Z"));
        assert!(!is_placeholder_title("Fix login bug"));
        assert!(!is_applied_title(""));
    }

    #[test]
    fn child_titles_keep_the_subagent_format() {
        assert_eq!(
            span_name("Find tests (@explore subagent)", true),
            "explore: Find tests"
        );
        assert_eq!(span_name("Find tests", true), "Find tests");
        // Only the whole subagent shape is reformatted.
        assert_eq!(
            span_name("Check login (@alice)", true),
            "Check login (@alice)"
        );
        assert_eq!(
            span_name(" (@explore subagent)", true),
            " (@explore subagent)"
        );
        assert_eq!(
            span_name("Find tests (@explore subagent)", false),
            "Find tests (@explore subagent)"
        );
    }
}
