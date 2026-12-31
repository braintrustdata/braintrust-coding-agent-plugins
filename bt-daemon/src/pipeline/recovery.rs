//! Failure outcomes wait for explicit evidence before re-entering processing.
use super::Stage;
use crate::wire::{RecoveryInfo, SessionConfig};
use backoff::{backoff::Backoff, ExponentialBackoffBuilder};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, time::Duration};

// A saved login can change without a settings update or another hook.
const CREDENTIAL_RECHECK_MS: i64 = 30_000;

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Boundary {
    Plugin,
    Sink,
    Credentials,
    Translation,
    Journal,
    Ledger,
    Completion,
}
impl std::fmt::Display for Boundary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Plugin => "plugin",
            Self::Sink => "sink",
            Self::Credentials => "credentials",
            Self::Translation => "translation",
            Self::Journal => "journal",
            Self::Ledger => "delivery_flush",
            Self::Completion => "completion",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "when", rename_all = "snake_case")]
pub(crate) enum Condition {
    Plugin {
        path: PathBuf,
        digest: Option<[u8; 32]>,
        chain: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        processors: Option<Vec<Option<[u8; 32]>>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout: Option<Box<TimeoutRetry>>,
    },
    Configuration {
        signature: String,
        recheck_ms: Option<i64>,
    },
    Credentials {
        recheck_ms: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rejected: Option<RejectedCredential>,
    },
    Delay {
        recheck_ms: i64,
    },
    Revision {
        version: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct TimeoutRetry {
    recheck_ms: Option<i64>,
    version: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct RejectedCredential {
    retry_ms: i64,
    // A restart gets one try with the newly resolved lease. Keep even the
    // fingerprint out of the journal, but retain the attempt count.
    #[serde(skip)]
    fingerprint: Option<[u8; 32]>,
}

impl RejectedCredential {
    fn new(token: &str, attempt: u32, now: i64) -> Self {
        // Jitter applies after the interval cap. A third on either side
        // gives 1–2 seconds initially and 150–300 seconds at the cap.
        let mut backoff = ExponentialBackoffBuilder::new()
            .with_initial_interval(Duration::from_millis(1_500))
            .with_multiplier(2.0)
            .with_max_interval(Duration::from_secs(225))
            .with_randomization_factor(1.0 / 3.0)
            .with_max_elapsed_time(None)
            .build();
        // Resume from the journaled attempt count, stopping at the cap.
        for _ in 0..attempt {
            if backoff.current_interval == backoff.max_interval {
                break;
            }
            backoff.next_backoff();
        }
        let delay = backoff.next_backoff().unwrap_or(backoff.max_interval);
        Self {
            retry_ms: now.saturating_add(delay.as_millis() as i64),
            fingerprint: Some(Sha256::digest(token).into()),
        }
    }

    fn next_check_ms(&self, now: i64) -> i64 {
        let next = now.saturating_add(CREDENTIAL_RECHECK_MS);
        if self.retry_ms > now {
            next.min(self.retry_ms)
        } else {
            // A lookup failed when the upload was already due.
            next
        }
    }
}

/// Stage adapters classify failures before handing them to the shared recovery
/// state. The retry runner consumes this value without knowing SDK/plugin types.
#[derive(Debug, Clone)]
pub(crate) enum RetryCondition {
    Plugin {
        timed_out: bool,
        path: PathBuf,
        digest: Option<[u8; 32]>,
        processors: Vec<Option<[u8; 32]>>,
    },
    Credentials,
    Configuration {
        recheck: bool,
    },
    Transient,
}

pub(crate) struct RouteFailure {
    pub cause: anyhow::Error,
    pub retry: RetryCondition,
    pub emitted: u64,
    pub report: bool,
}

impl std::fmt::Display for RouteFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.cause.fmt(f)
    }
}
impl std::fmt::Debug for RouteFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteFailure")
            .field("cause", &self.cause.to_string())
            .field("retry", &self.retry)
            .field("emitted", &self.emitted)
            .field("report", &self.report)
            .finish()
    }
}
impl std::error::Error for RouteFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Failure {
    pub boundary: Boundary,
    pub position: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through: Option<u64>,
    pub reason: String,
    pub attempt: u32,
    pub condition: Condition,
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}
fn digest(value: &impl std::fmt::Debug) -> String {
    format!("{:x}", Sha256::digest(format!("{value:?}")))
}
fn chain(config: &SessionConfig) -> String {
    digest(&config.span_plugins)
}
fn configuration(config: &SessionConfig) -> String {
    let processors: Vec<_> = config
        .span_plugins
        .iter()
        .map(|path| {
            (
                format!("{path:?}"),
                crate::span_processor::file_digest(path),
            )
        })
        .collect();
    digest(
        &serde_json::json!({"destination":config.destination,"metadata":config.additional_metadata,
        "tags":config.tags,"processors":processors,"api_url":config.auth.api_url,"app_url":config.auth.app_url,
        "org_name":config.auth.org_name,"org_id":config.auth.org_id}),
    )
}

impl Failure {
    /// Source adapters attach their own diagnostic location to stage failures.
    pub fn at(mut self, position: u64) -> Self {
        self.position = position;
        self
    }

    pub fn delay(boundary: Boundary, position: u64, reason: String, attempt: u32) -> Self {
        let delay = 250i64.saturating_mul(1i64 << attempt.min(8)).min(30_000);
        Self {
            boundary,
            position,
            through: None,
            reason,
            attempt,
            condition: Condition::Delay {
                recheck_ms: now_ms().saturating_add(delay),
            },
        }
    }
    pub fn revision(boundary: Boundary, position: u64, reason: String, version: &str) -> Self {
        Self {
            boundary,
            position,
            through: None,
            reason,
            attempt: 0,
            condition: Condition::Revision {
                version: version.into(),
            },
        }
    }
    pub fn routing(
        error: &anyhow::Error,
        config: &SessionConfig,
        attempt: u32,
        version: &str,
    ) -> Self {
        let classified = error.downcast_ref::<RouteFailure>();
        let cause = classified.map_or(error, |failure| &failure.cause);
        let mut failure = Self::delay(Boundary::Sink, 0, format!("{cause:#}"), attempt);
        match classified.map(|failure| &failure.retry) {
            Some(RetryCondition::Plugin {
                timed_out,
                path,
                digest,
                processors,
            }) => {
                failure.boundary = Boundary::Plugin;
                failure.condition = Condition::Plugin {
                    path: path.clone(),
                    digest: *digest,
                    chain: chain(config),
                    processors: Some(processors.clone()),
                    timeout: timed_out.then(|| {
                        Box::new(TimeoutRetry {
                            recheck_ms: (attempt < 2)
                                .then(|| now_ms().saturating_add(500 * (1i64 << attempt.min(8)))),
                            version: version.to_owned(),
                        })
                    }),
                };
            }
            Some(RetryCondition::Credentials) => {
                let now = now_ms();
                let rejected = RejectedCredential::new(&config.auth.token, attempt, now);
                failure.boundary = Boundary::Credentials;
                failure.condition = Condition::Credentials {
                    recheck_ms: rejected.next_check_ms(now),
                    rejected: Some(rejected),
                };
            }
            Some(RetryCondition::Configuration { recheck }) => {
                failure.condition = Condition::Configuration {
                    signature: configuration(config),
                    recheck_ms: recheck.then(|| now_ms().saturating_add(60_000)),
                };
            }
            Some(RetryCondition::Transient) | None => {}
        }
        if !config.auth.token.is_empty() {
            failure.reason = failure.reason.replace(&config.auth.token, "<redacted>");
        }
        failure
    }
    pub fn credentials(reason: String, attempt: u32) -> Self {
        let mut failure = Self::delay(Boundary::Credentials, 0, reason, attempt);
        if let Condition::Delay { recheck_ms } = failure.condition {
            failure.condition = Condition::Credentials {
                recheck_ms,
                rejected: None,
            };
        }
        failure
    }
    pub fn credential_lookup_failed(&mut self, reason: String) {
        if let Condition::Credentials {
            recheck_ms,
            rejected: Some(rejected),
        } = &mut self.condition
        {
            // A failed lookup isn't another upload attempt.
            self.reason = reason;
            *recheck_ms = rejected.next_check_ms(now_ms());
        } else {
            *self = Self::credentials(reason, self.attempt.saturating_add(1)).at(self.position);
        }
    }
    /// Check for a restored login even when no hooks update this session.
    /// Resolving the same key does not count as a delivery attempt.
    pub fn defer_unchanged_credentials(&mut self, config: &SessionConfig) -> bool {
        let Condition::Credentials {
            recheck_ms,
            rejected: Some(rejected),
        } = &mut self.condition
        else {
            return false;
        };
        let now = now_ms();
        if now >= rejected.retry_ms
            || rejected.fingerprint != Some(Sha256::digest(&config.auth.token).into())
        {
            return false;
        }
        *recheck_ms = rejected.next_check_ms(now);
        true
    }
    pub fn is_obsolete_configuration_hold(&self) -> bool {
        self.boundary == Boundary::Sink
            && matches!(
                self.condition,
                Condition::Configuration {
                    recheck_ms: None,
                    ..
                }
            )
            && (self.reason == crate::collections::BindingChanged.to_string()
                || crate::sink::legacy_attachment_conflict(&self.reason))
    }

    pub fn legacy(reason: String, position: u64, config: &SessionConfig) -> Self {
        Self {
            boundary: Boundary::Sink,
            position,
            through: None,
            reason,
            attempt: 0,
            condition: Condition::Configuration {
                signature: configuration(config),
                recheck_ms: None,
            },
        }
    }
    pub fn storage(error: &anyhow::Error, version: &str, attempt: u32) -> Self {
        if error.downcast_ref::<serde_json::Error>().is_some()
            || crate::collections::is_corruption(error)
        {
            Self::revision(Boundary::Journal, 0, error.to_string(), version)
        } else {
            Self::delay(Boundary::Journal, 0, error.to_string(), attempt)
        }
    }
    pub fn info(&self, eligible: bool) -> RecoveryInfo {
        let retry = match &self.condition {
            Condition::Plugin { path, timeout, .. } => {
                let mut retry = format!(
                    "bytes/existence of {} or configured plugin chain changes",
                    path.display()
                );
                if let Some(timeout) = timeout {
                    if let Some(when) = timeout.recheck_ms {
                        retry.push_str(&format!(" or timeout retry at {when}"));
                    }
                    retry.push_str(&format!(
                        " or runtime revision changes from {}",
                        timeout.version
                    ));
                }
                retry
            }
            Condition::Configuration { recheck_ms, .. } => match recheck_ms {
                Some(when) => format!("relevant settings/processors change or recheck at {when}"),
                None => "relevant settings or processors change".into(),
            },
            Condition::Credentials {
                recheck_ms,
                rejected,
            } => match rejected {
                Some(rejected) if *recheck_ms < rejected.retry_ms => format!(
                    "credential change (next check at {recheck_ms}) or delivery retry at {}",
                    rejected.retry_ms
                ),
                Some(_) => format!("credential change or delivery retry at {recheck_ms}"),
                None => format!("fresh credential resolution at {recheck_ms}"),
            },
            Condition::Delay { recheck_ms } => format!("bounded retry at {recheck_ms}"),
            Condition::Revision { version } => format!("processor revision changes from {version}"),
        };
        RecoveryInfo {
            stage: self.boundary.to_string(),
            position: self.position,
            reason: self.reason.clone(),
            retry,
            eligible,
            attempt: self.attempt,
        }
    }
    pub fn message(&self) -> String {
        let info = self.info(false);
        format!(
            "recovering {} at {}: {}; waiting for {}",
            info.stage, info.position, info.reason, info.retry
        )
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message())
    }
}
impl std::error::Error for Failure {}

pub(crate) enum RecoveryOutcome {
    Waiting,
    RefreshCredentials,
    Retry,
}
pub(crate) struct Recovery<'a> {
    pub config: Option<&'a SessionConfig>,
    pub version: &'a str,
}
#[async_trait::async_trait]
impl Stage for Recovery<'_> {
    type Input = Failure;
    type Outcome = RecoveryOutcome;
    async fn process(&mut self, failure: &Failure) -> RecoveryOutcome {
        let ready = match &failure.condition {
            Condition::Plugin {
                path,
                digest,
                chain: previous,
                processors,
                timeout,
            } => {
                timeout.as_ref().is_some_and(|timeout| {
                    timeout.recheck_ms.is_some_and(|when| now_ms() >= when)
                        || timeout.version != self.version
                }) || self.config.is_some_and(|config| chain(config) != *previous)
                    || crate::span_processor::file_digest(path) != *digest
                    || processors.as_ref().is_some_and(|previous| {
                        self.config.is_some_and(|config| {
                            config
                                .span_plugins
                                .iter()
                                .map(|path| crate::span_processor::file_digest(path))
                                .collect::<Vec<_>>()
                                != *previous
                        })
                    })
            }
            Condition::Configuration {
                signature,
                recheck_ms,
            } => {
                self.config
                    .is_some_and(|config| configuration(config) != *signature)
                    || recheck_ms.is_some_and(|when| now_ms() >= when)
            }
            Condition::Credentials {
                recheck_ms,
                rejected,
            } => {
                if let (Some(rejected), Some(config)) = (rejected, self.config) {
                    if rejected.fingerprint != Some(Sha256::digest(&config.auth.token).into()) {
                        return RecoveryOutcome::Retry;
                    }
                }
                if now_ms() >= *recheck_ms {
                    return RecoveryOutcome::RefreshCredentials;
                }
                false
            }
            Condition::Delay { recheck_ms } => now_ms() >= *recheck_ms,
            Condition::Revision { version } => self.version != version,
        };
        if ready {
            RecoveryOutcome::Retry
        } else {
            RecoveryOutcome::Waiting
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejected_key_backs_off_between_credential_checks() {
        let mut config = crate::wire::SessionRoute::default().with_auth(crate::wire::BackendAuth {
            token: "rejected-key".into(),
            ..Default::default()
        });
        let error = anyhow::Error::new(RouteFailure {
            cause: anyhow::anyhow!("401 for rejected-key"),
            retry: RetryCondition::Credentials,
            emitted: 0,
            report: false,
        });
        for (attempt, window) in [
            (0, 2_000),
            (1, 4_000),
            (2, 8_000),
            (7, 256_000),
            (8, 300_000),
            (u32::MAX, 300_000),
        ] {
            let before = now_ms();
            let failure = Failure::routing(&error, &config, attempt, "test");
            let Condition::Credentials {
                recheck_ms,
                rejected: Some(rejected),
            } = failure.condition
            else {
                panic!("expected a rejected credential");
            };
            assert!(rejected.retry_ms >= before + window / 2);
            assert!(rejected.retry_ms <= now_ms() + window);
            assert!(recheck_ms >= rejected.retry_ms.min(before + 30_000));
            assert!(recheck_ms <= rejected.retry_ms.min(now_ms() + 30_000));
        }

        let mut failure = Failure::routing(&error, &config, 8, "test");
        let saved = serde_json::to_string(&failure).unwrap();
        assert!(!saved.contains("rejected-key"));
        assert!(!saved.contains("fingerprint"));
        let Condition::Credentials {
            recheck_ms,
            rejected: Some(rejected),
        } = &mut failure.condition
        else {
            unreachable!()
        };
        let original = rejected.clone();
        *recheck_ms = 0;
        let mut recovery = Recovery {
            config: Some(&config),
            version: "test",
        };
        assert!(matches!(
            recovery.process(&failure).await,
            RecoveryOutcome::RefreshCredentials
        ));
        failure.credential_lookup_failed("login unavailable".into());
        assert!(matches!(
            recovery.process(&failure).await,
            RecoveryOutcome::Waiting
        ));
        let Condition::Credentials { rejected, .. } = &failure.condition else {
            unreachable!()
        };
        assert_eq!(rejected.as_ref(), Some(&original));
        // The next successful lookup returns the same rejected key.
        assert!(failure.defer_unchanged_credentials(&config));
        assert!(matches!(
            recovery.process(&failure).await,
            RecoveryOutcome::Waiting
        ));
        assert_eq!(failure.attempt, 8);
        config.auth.token = "restored-key".into();
        assert!(!failure.defer_unchanged_credentials(&config));
    }

    #[test]
    fn failed_lookup_does_not_schedule_a_check_in_the_past() {
        let rejected = RejectedCredential {
            retry_ms: 10_000,
            fingerprint: None,
        };
        assert_eq!(rejected.next_check_ms(9_000), 10_000);
        assert_eq!(rejected.next_check_ms(10_000), 40_000);
        assert_eq!(rejected.next_check_ms(11_000), 41_000);
    }

    #[tokio::test]
    async fn timeout_retries_are_bounded_and_runtime_upgrades_unblock_them() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("plugin.mjs");
        std::fs::write(&path, "export default span => span").unwrap();
        let digest = crate::span_processor::file_digest(&path);
        let config = crate::wire::SessionRoute {
            span_plugins: vec![path.clone()],
            ..Default::default()
        }
        .with_auth(crate::wire::BackendAuth {
            token: String::new(),
            api_url: None,
            app_url: None,
            org_id: None,
            org_name: None,
        });
        let error = anyhow::Error::new(RouteFailure {
            cause: anyhow::anyhow!("deadline"),
            retry: RetryCondition::Plugin {
                path,
                digest,
                processors: vec![digest],
                timed_out: true,
            },
            emitted: 0,
            report: true,
        });
        for attempt in 0..=2 {
            let mut failure = Failure::routing(&error, &config, attempt, "old");
            let Condition::Plugin { timeout, .. } = &mut failure.condition else {
                panic!("plugin condition")
            };
            let timeout = timeout.as_mut().unwrap();
            assert_eq!(timeout.recheck_ms.is_some(), attempt < 2);
            if timeout.recheck_ms.is_some() {
                timeout.recheck_ms = Some(0);
            }
            let json = serde_json::to_string(&failure).unwrap();
            let failure: Failure = serde_json::from_str(&json).unwrap();
            assert_eq!(failure.info(false).attempt, attempt);
            let result = (Recovery {
                config: Some(&config),
                version: "old",
            })
            .process(&failure)
            .await;
            assert_eq!(matches!(result, RecoveryOutcome::Retry), attempt < 2);
            assert!(matches!(
                (Recovery {
                    config: Some(&config),
                    version: "new"
                })
                .process(&failure)
                .await,
                RecoveryOutcome::Retry
            ));
        }
    }
}
