//! The JSON-RPC listener, request handling and status reporting.

use super::*;

pub(super) async fn accept_loop(daemon: Arc<Daemon>, mut listener: Listener) -> anyhow::Result<()> {
    loop {
        // `Notify::notify_waiters` does not retain a permit. If accepting a
        // connection wins the select at the same time shutdown is requested,
        // check the sticky flag before waiting again so the notification
        // cannot be lost.
        if daemon.shutting_down.load(Ordering::SeqCst) {
            tracing::info!("shutdown requested");
            return Ok(());
        }
        tokio::select! {
            _ = daemon.shutdown.notified() => {
                tracing::info!("shutdown requested");
                return Ok(());
            }
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("interrupt received");
                return Ok(());
            }
            accepted = listener.accept() => {
                match accepted {
                    Ok(stream) => {
                        let d = daemon.clone();
                        tokio::spawn(async move {
                            if let Err(e) = serve_connection(d, stream).await {
                                tracing::debug!("connection ended: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!("accept error: {e}");
                    }
                }
            }
        }
    }
}

pub(super) async fn serve_connection(
    daemon: Arc<Daemon>,
    stream: ServerStream,
) -> anyhow::Result<()> {
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut lines = BufReader::new(read_half).lines();
    let mut client = None;

    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let mut shutdown_after_response = false;
        let mut stop_after_response = false;
        let message = Message::from_line(&line);
        let capture_guard = if matches!(&message, Ok(Message::Request(req)) if req.method == method::EVENT_LOG)
        {
            Some(daemon.capture_gate.read().await)
        } else {
            None
        };
        let response = match message {
            Ok(Message::Request(req)) => {
                let request_id = req.id.clone();
                let method = req.method.clone();
                tracing::info!(
                    request_id = ?request_id,
                    method,
                    "request received"
                );
                let response = handle_request(&daemon, req, &mut client).await;
                stop_after_response = method == method::EVENT_LOG
                    && (response.error.is_some()
                        || response
                            .result
                            .as_ref()
                            .and_then(|v| v.get("accepted"))
                            .and_then(Value::as_bool)
                            == Some(false));
                shutdown_after_response = method == method::DAEMON_SHUTDOWN
                    && response.error.is_none()
                    && response
                        .result
                        .as_ref()
                        .and_then(|result| result.get("ok"))
                        .and_then(Value::as_bool)
                        == Some(true);
                if let Some(error) = &response.error {
                    tracing::warn!(
                        request_id = ?request_id,
                        method,
                        error_code = error.code,
                        error = %error.message,
                        "request failed"
                    );
                } else {
                    tracing::info!(
                        request_id = ?request_id,
                        method,
                        "request completed"
                    );
                }
                Some(response)
            }
            Ok(Message::Notification(note)) => {
                tracing::info!(method = %note.method, "notification received");
                // Legacy best-effort notifications cannot participate in the
                // acknowledged handover retry used by current clients.
                if note.method == method::EVENT_LOG {
                    if let Some(params) = note.params {
                        match serde_json::from_value::<Envelope>(params) {
                            Ok(mut env) => {
                                let _capture_guard = daemon.capture_gate.read().await;
                                attach_process_capture(&daemon, &mut env, client.as_ref());
                                match daemon.capture_event(env).await {
                                    Ok(true) => {}
                                    Ok(false) => tracing::warn!(
                                        "event notification arrived while daemon was shutting down"
                                    ),
                                    Err(error) => {
                                        tracing::warn!(%error, "event notification was not captured")
                                    }
                                }
                            }
                            Err(error) => tracing::warn!(
                                method = %note.method,
                                error = %error,
                                "notification parameters rejected"
                            ),
                        }
                    }
                }
                None
            }
            Ok(Message::Response(_)) => None, // clients don't send us responses
            Err(e) => {
                tracing::warn!(error = %e, "request parse failed");
                Some(Response::err(
                    crate::wire::RequestId::Int(0),
                    RpcError::new(error_code::PARSE, format!("parse error: {e}")),
                ))
            }
        };

        if let Some(resp) = response {
            let mut buf = Message::Response(resp).to_line()?;
            buf.push('\n');
            let write_result =
                write_response(&mut write_half, buf.as_bytes(), capture_guard.is_some()).await;
            if shutdown_after_response && daemon.begin_quiesce() {
                // Keep accepting durable captures while the pipeline drains.
                // The shutdown acknowledgement itself must not wait for it.
                let draining = daemon.clone();
                tokio::spawn(async move {
                    drain_all(&draining).await;
                });
            }
            write_result?;
            if stop_after_response {
                break;
            }
        }
    }
    Ok(())
}

async fn write_response(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    response: &[u8],
    holds_capture_gate: bool,
) -> std::io::Result<()> {
    let write = async {
        writer.write_all(response).await?;
        writer.flush().await
    };
    if holds_capture_gate {
        // A client that stopped reading cannot prevent captures or handover.
        tokio::time::timeout(Duration::from_secs(1), write).await?
    } else {
        write.await
    }
}

pub(super) fn attach_process_capture(
    daemon: &Daemon,
    env: &mut Envelope,
    client: Option<&crate::wire::ClientInfo>,
) {
    if env.capture.is_some() {
        return;
    }
    if !is_session_start(&env.source, &env.event)
        && !daemon
            .correlation
            .needs_process_capture(&env.source, &env.session_id)
    {
        return;
    }
    let Some(pid) = client.and_then(|client| client.pid) else {
        return;
    };

    let capture = crate::process::capture_process_context(pid);
    if !capture.process_chain.is_empty() || capture.truncated {
        env.capture = Some(capture);
    }
}

pub(super) async fn handle_request(
    daemon: &Arc<Daemon>,
    req: Request,
    client: &mut Option<crate::wire::ClientInfo>,
) -> Response {
    let id = req.id.clone();
    let params = req.params.unwrap_or(serde_json::Value::Null);
    let is_flush = matches!(
        req.method.as_str(),
        method::SESSION_FLUSH | method::MANAGED_RUN_FLUSH
    );
    if is_flush && daemon.quiescing.load(Ordering::SeqCst) {
        return draining_flush_response(id);
    }

    macro_rules! parse {
        ($t:ty) => {
            match serde_json::from_value::<$t>(params) {
                Ok(v) => v,
                Err(e) => {
                    return Response::err(
                        id,
                        RpcError::new(error_code::INVALID_PARAMS, format!("invalid params: {e}")),
                    )
                }
            }
        };
    }

    let response = match req.method.as_str() {
        method::INITIALIZE => {
            let p = parse!(InitializeParams);
            if p.protocol_version != PROTOCOL_VERSION {
                return Response::err(
                    id,
                    RpcError::new(
                        error_code::APP,
                        format!(
                            "protocol version mismatch: client {} daemon {}",
                            p.protocol_version, PROTOCOL_VERSION
                        ),
                    ),
                );
            }
            *client = Some(p.client);
            let result = InitializeResult {
                protocol_version: PROTOCOL_VERSION,
                daemon_version: daemon.version.clone(),
                capabilities: Capabilities {
                    sources: daemon.translators.sources(),
                    ordered_event_pipeline: true,
                },
            };
            Response::serialized(id, result)
        }
        method::EVENT_LOG => {
            let mut env = parse!(Envelope);
            attach_process_capture(daemon, &mut env, client.as_ref());
            let warning = daemon.hook_warning(&env);
            match daemon.capture_event(env).await {
                Ok(accepted) => Response::serialized(
                    id,
                    EventLogResult {
                        accepted,
                        warning: if accepted { warning } else { None },
                    },
                ),
                Err(error) => Response::err(id, RpcError::new(error_code::INTERNAL, error)),
            }
        }
        method::SESSION_FLUSH => {
            let p = parse!(FlushParams);
            // Explicit flushes wait for the daemon-owned ingress queue. Hook
            // capture never waits on this barrier.
            daemon.settle_ingress().await;
            if let Err(error) =
                resolve_pending_sessions(daemon, |env| env.session_id == p.session_id).await
            {
                return Response::err(id, RpcError::new(error_code::INTERNAL, error));
            }
            let delivery_keys: Vec<_> = daemon
                .sessions
                .lock()
                .keys()
                .filter(|key| key.session_id == p.session_id)
                .cloned()
                .collect();
            let accepted_sessions = delivery_keys.len() as u64;
            let mut flushed = true;
            let mut pending = 0u64;
            for key in delivery_keys {
                if let Err(error) = daemon.refresh_session_before_flush(&key).await {
                    return Response::err(
                        id,
                        RpcError::new(
                            error_code::INTERNAL,
                            format!("session auth refresh failed: {error}"),
                        ),
                    );
                }
                let session = { daemon.sessions.lock().get(&key).cloned() };
                if let Some(session) = session {
                    let (route_flushed, route_pending) =
                        session.flush(Duration::from_millis(p.timeout_ms)).await;
                    flushed &= route_flushed;
                    pending = pending.saturating_add(route_pending);
                }
            }
            Response::serialized(
                id,
                FlushResult {
                    flushed,
                    pending,
                    accepted_sessions,
                },
            )
        }
        method::IMPORT_FINISH => {
            let p = parse!(crate::wire::ImportFinishParams);
            match daemon.finish_import(&p).await {
                Ok(result) => Response::serialized(id, result),
                Err(error) => {
                    Response::err(id, RpcError::new(error_code::INTERNAL, error.to_string()))
                }
            }
        }
        method::IMPORT_RESET => {
            let p = parse!(crate::wire::ImportResetParams);
            match daemon.reset_import(&p).await {
                Ok(()) => Response::serialized(id, serde_json::json!({})),
                Err(error) => {
                    Response::err(id, RpcError::new(error_code::INTERNAL, error.to_string()))
                }
            }
        }
        method::MANAGED_RUN_FLUSH => {
            let params = parse!(ManagedRunFlushParams);
            daemon.settle_ingress().await;
            if let Err(error) = resolve_pending_sessions(daemon, |env| {
                env.managed_run_id.as_deref() == Some(params.managed_run_id.as_str())
            })
            .await
            {
                return Response::err(id, RpcError::new(error_code::INTERNAL, error));
            }
            let result = daemon.flush_managed_run(params).await;
            Response::serialized(id, result)
        }
        method::STATUS_GET => {
            let p = parse!(StatusParams);
            Response::serialized(id, daemon.status(p))
        }
        method::AUTH_DIAGNOSE => {
            let p = parse!(AuthDiagnoseParams);
            Response::serialized(id, daemon.diagnose_auth(p.auth).await)
        }
        method::DAEMON_SHUTDOWN => {
            if !client_may_shutdown(client.as_ref(), &daemon.version) {
                return Response::serialized(id, ShutdownResult { ok: false });
            }
            Response::serialized(id, ShutdownResult { ok: true })
        }
        other => Response::err(
            id,
            RpcError::new(
                error_code::METHOD_NOT_FOUND,
                format!("unknown method: {other}"),
            ),
        ),
    };
    // A flush that raced shutdown may have observed actors being removed.
    if is_flush && daemon.quiescing.load(Ordering::SeqCst) {
        draining_flush_response(response.id)
    } else {
        response
    }
}

fn draining_flush_response(id: crate::wire::RequestId) -> Response {
    Response::err(
        id,
        RpcError::new(
            error_code::APP,
            "daemon is draining; flush could not be completed",
        ),
    )
}

#[cfg(test)]
#[tokio::test]
async fn unread_capture_response_times_out() {
    let (mut writer, _reader) = tokio::io::duplex(1);
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        write_response(&mut writer, b"capture response", true),
    )
    .await;
    assert!(matches!(result, Ok(Err(error)) if error.kind() == std::io::ErrorKind::TimedOut));
}

pub(super) fn client_may_shutdown(client: Option<&ClientInfo>, daemon_version: &str) -> bool {
    let Some(client) = client else {
        return true; // Explicit stop commands do not initialize first.
    };
    let Some(client_version) = client.daemon_version.as_deref() else {
        return false; // Legacy initialized hooks must not downgrade the daemon.
    };
    crate::client::compare_daemon_versions(client_version, daemon_version)
        .is_none_or(|ordering| !ordering.is_lt())
}

impl Daemon {
    fn hook_warning(&self, env: &Envelope) -> Option<crate::wire::HookWarning> {
        use crate::wire::HookWarning;

        let source = self.translators.canonical_source(&env.source)?;
        // Report known failures after the turn, without waiting for delivery.
        if !matches!(source, "claude-code" | "codex") || env.event != "Stop" {
            return None;
        }
        let key = DeliveryKey::new(source, &env.session_id, env.route.as_ref()?).ok()?;
        let correlation_key = key.correlation_key();
        let (linked, pending_failure) = self
            .pending_sessions
            .lock()
            .get(&correlation_key)
            .map(|state| {
                (
                    state.linked_route.clone(),
                    state.recovery.as_ref().map(|failure| failure.boundary),
                )
            })
            .unwrap_or_default();
        if let Some(boundary) = pending_failure {
            use crate::pipeline::recovery::Boundary;

            return Some(if boundary == Boundary::Credentials {
                HookWarning::Credentials
            } else {
                HookWarning::Delivery
            });
        }
        let linked = linked.or_else(|| self.automatic_links.lock().get(&correlation_key).cloned());
        let key = match linked {
            Some(route) => DeliveryKey::new(source, &env.session_id, &route).ok()?,
            None => key,
        };
        let key = self.route_aliases.lock().get(&key).cloned().unwrap_or(key);
        if self.auth_errors.lock().contains_key(&key) {
            return Some(HookWarning::Credentials);
        }
        let sessions = self.sessions.lock();
        let session = sessions.get(&key)?;
        let recovery = session.recovery.lock();
        if let Some(recovery) = recovery.as_ref() {
            return Some(if recovery.stage == "credentials" {
                HookWarning::Credentials
            } else {
                HookWarning::Delivery
            });
        }
        let source_failed = session.source_recovery.lock().is_some();
        source_failed.then_some(HookWarning::Delivery)
    }

    pub(super) fn status(&self, p: StatusParams) -> StatusResult {
        let map = self.sessions.lock();
        let mut sessions: Vec<_> = map
            .iter()
            .filter(|(key, _)| {
                p.session_id
                    .as_ref()
                    .is_none_or(|want| want == &key.session_id)
            })
            .map(|(key, s)| SessionStatus {
                session_id: key.session_id.clone(),
                source: s.source.clone(),
                route: serde_json::from_str(&key.route).ok(),
                queued: s.pending(),
                queued_span_ops: Some(s.pending_span_ops()),
                recovery: s
                    .recovery
                    .lock()
                    .clone()
                    .or_else(|| s.source_recovery.lock().clone()),
                spans_emitted: s.counters.spans_emitted.load(Ordering::Relaxed),
                permalink: s.permalink.lock().clone(),
                last_error: s
                    .last_error
                    .lock()
                    .clone()
                    .or_else(|| s.source_error.lock().clone()),
            })
            .collect();
        for (key, (source, error)) in self.auth_errors.lock().iter() {
            if p.session_id
                .as_ref()
                .is_some_and(|want| want != &key.session_id)
            {
                continue;
            }
            if map.contains_key(key) {
                continue;
            }
            sessions.push(SessionStatus {
                session_id: key.session_id.clone(),
                source: source.clone(),
                route: serde_json::from_str(&key.route).ok(),
                queued: 0,
                queued_span_ops: None,
                recovery: None,
                spans_emitted: 0,
                permalink: None,
                last_error: Some(error.clone()),
            });
        }
        for state in self.pending_sessions.lock().values() {
            let Some(first) = state.events.first() else {
                continue;
            };
            if p.session_id
                .as_ref()
                .is_some_and(|want| want != &first.env.session_id)
            {
                continue;
            }
            let route = state.linked_route.as_ref().or(first.env.route.as_ref());
            let existing = sessions.iter_mut().find(|session| {
                session.session_id == first.env.session_id
                    && session.source == first.env.source
                    && match (session.route.as_ref(), route) {
                        (Some(left), Some(right)) => left.same_route(right),
                        (None, None) => true,
                        _ => false,
                    }
            });
            let message = if state.decided() {
                "correlation resolved; journaled events awaiting delivery"
            } else {
                "awaiting parent process confirmation; standalone fallback within 5 seconds"
            };
            if let Some(session) = existing {
                session.recovery = state
                    .recovery
                    .as_ref()
                    .map(|failure| failure.info(false))
                    .or(session.recovery.take());
                if let Some(failure) = &state.recovery {
                    session.last_error = Some(failure.message());
                }
                session.queued = session.queued.saturating_add(state.events.len() as u64);
                if session.last_error.is_none() {
                    session.last_error = Some(message.to_string());
                }
            } else {
                sessions.push(SessionStatus {
                    session_id: first.env.session_id.clone(),
                    source: first.env.source.clone(),
                    route: route.cloned(),
                    queued: state.events.len() as u64,
                    queued_span_ops: None,
                    recovery: state.recovery.as_ref().map(|failure| failure.info(false)),
                    spans_emitted: 0,
                    permalink: None,
                    last_error: Some(
                        state
                            .recovery
                            .as_ref()
                            .map_or_else(|| message.to_string(), |failure| failure.message()),
                    ),
                });
            }
        }
        StatusResult {
            daemon_version: self.version.clone(),
            uptime_ms: self.started.elapsed().as_millis() as u64,
            sessions,
        }
    }

    /// Imports are captured like hooks. Finishing one waits for its captured
    /// events to reach every matching delivery route and reports what they sent.
    async fn finish_import(
        self: &Arc<Self>,
        params: &crate::wire::ImportFinishParams,
    ) -> anyhow::Result<crate::wire::ImportFinishResult> {
        let source = self
            .translators
            .canonical_source(&params.source)
            .ok_or_else(|| anyhow::anyhow!("unsupported coding-agent source {:?}", params.source))?
            .to_owned();
        self.settle_ingress().await;
        resolve_pending_sessions(self, |env| {
            env.source == source && env.session_id == params.session_id
        })
        .await
        .map_err(|error| anyhow::anyhow!(error))?;
        let keys: Vec<_> = self
            .sessions
            .lock()
            .keys()
            .filter(|key| {
                key.source == source
                    && key.session_id == params.session_id
                    && serde_json::from_str::<SessionRoute>(&key.route)
                        .is_ok_and(|route| route.same_route(&params.route))
            })
            .cloned()
            .collect();
        if keys.is_empty() {
            let reason = self
                .auth_errors
                .lock()
                .iter()
                .find(|(key, _)| key.source == source && key.session_id == params.session_id)
                .map(|(_, (_, message))| message.clone());
            anyhow::bail!(
                "imported session {} was not accepted for delivery{}",
                params.session_id,
                reason
                    .map(|reason| format!(": {reason}"))
                    .unwrap_or_default()
            );
        }
        let timeout = Duration::from_millis(params.timeout_ms);
        // An attached import delivers under its parent's trace root.
        let attached_root = params
            .route
            .with_auth(BackendAuth::default())
            .attached_span_ids()
            .1;
        let mut result = crate::wire::ImportFinishResult {
            flushed: true,
            pending: 0,
            retry: None,
            root_span_id: attached_root,
            span_count: 0,
        };
        for key in keys {
            self.refresh_session_before_flush(&key).await?;
            let Some(session) = self.sessions.lock().get(&key).cloned() else {
                continue;
            };
            let (flushed, pending) = if params.finalize {
                session.finalize(timeout).await
            } else {
                session.flush(timeout).await
            };
            if !flushed && result.retry.is_none() {
                result.retry = session
                    .recovery
                    .lock()
                    .clone()
                    .or_else(|| session.source_recovery.lock().clone())
                    .map(|info| info.retry);
            }
            result.flushed &= flushed;
            result.pending = result.pending.saturating_add(pending);
            let (root, spans) = session.counters.delivered();
            result.root_span_id = result.root_span_id.or(root);
            result.span_count += spans;
        }
        Ok(result)
    }

    /// A rewritten transcript replays from its start through fresh translator
    /// state, ordered after every event already captured for it.
    async fn reset_import(
        self: &Arc<Self>,
        params: &crate::wire::ImportResetParams,
    ) -> anyhow::Result<()> {
        let source = self
            .translators
            .canonical_source(&params.source)
            .ok_or_else(|| anyhow::anyhow!("unsupported coding-agent source {:?}", params.source))?
            .to_owned();
        self.settle_ingress().await;
        let translation = self
            .translations
            .lock()
            .get(&crate::ids::session_namespace(&source, &params.session_id))
            .cloned();
        if let Some(translation) = translation {
            translation
                .control(crate::pipeline::input::ControlKind::Reset)
                .await
                .map_err(|error| anyhow::anyhow!(error))?;
        }
        Ok(())
    }
}
