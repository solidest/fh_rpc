//! TCP connection drive and incoming stream dispatch (DESIGN 7.1, 9.3–9.4).

use std::future::Future;
use std::pin::Pin;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;

use crate::cancel::CancelToken;
use crate::config::EventLevel;
use crate::error::{Origin, RpcError, StatusCode};
use crate::message::Message;
use crate::mux::{MuxConnection, MuxStream, StreamKind};
use crate::proto::{
    reset_code, CallMode, Frame, FrameLimits, FrameType, Preamble, Status, PROTOCOL_VERSION,
};
use crate::trace;
use crate::transport::tcp::handshake::server_handshake;
use crate::transport::TransportKind;

use super::call::{RouteString, ServerCall};
use super::exec::{run_dispatch, DispatchOutcome};
use super::{CallGuard, ServerShared};

pub(crate) async fn handle_connection(stream: TcpStream, shared: Arc<ServerShared>) {
    if let Err(_e) = stream.set_nodelay(shared.config.tcp.no_delay) {
        // non-fatal; continue with defaults
    }
    let mut stream = stream;
    let peer_preface = match server_handshake(&mut stream, &shared.config).await {
        Ok(p) => p,
        Err(_) => return,
    };
    let conn_sem = Arc::new(Semaphore::new(
        shared.config.max_concurrent_streams_per_conn,
    ));
    let handler_shared = Arc::clone(&shared);
    let handler_sem = Arc::clone(&conn_sem);
    let handler = Arc::new(move |stream: Arc<MuxStream>| {
        let shared2 = Arc::clone(&handler_shared);
        let sem2 = Arc::clone(&handler_sem);
        tokio::spawn(async move {
            handle_incoming_stream(stream, shared2, sem2).await;
        });
    });
    let conn = MuxConnection::start_with_handler(
        stream,
        &shared.config.mux,
        &peer_preface,
        false,
        handler,
        shared.config.mux.keepalive_interval.is_some(),
    );
    let conn_id = shared.register_connection(conn.clone());
    if shared.is_shutdown() {
        conn.send_goaway_current().await;
        conn.close(RpcError::unavailable());
        shared.remove_connection(conn_id);
        return;
    }
    let _ = conn.closed().await;
    shared.remove_connection(conn_id);
}

fn deadline_from_remaining(remaining_ms: u64) -> Option<tokio::time::Instant> {
    if remaining_ms == u64::MAX {
        return None;
    }
    tokio::time::Instant::now().checked_add(Duration::from_millis(remaining_ms))
}

fn remaining_ms_ceil(deadline: tokio::time::Instant) -> u64 {
    let now = tokio::time::Instant::now();
    if deadline <= now {
        return 0;
    }
    let d = deadline - now;
    let ms = d.as_millis();
    let ceil = if !d.subsec_nanos().is_multiple_of(1_000_000) {
        ms.saturating_add(1)
    } else {
        ms
    };
    ceil.min((u64::MAX - 1) as u128) as u64
}

async fn send_status_and_fin(
    stream: &Arc<MuxStream>,
    code: StatusCode,
    message: &str,
    limits: &FrameLimits,
) -> Result<(), RpcError> {
    let status = Status::new(code).with_message(message);
    let payload = match status.encode(limits.max_status_detail_size) {
        Ok(p) => p,
        Err(_) => {
            // Never leave the peer without a terminal frame when STATUS
            // encoding is rejected by a tiny status limit: emit a minimal
            // fixed-size STATUS payload with no message/detail.
            let raw = status.raw_code;
            let mut p = Vec::with_capacity(10);
            p.extend_from_slice(&raw.to_le_bytes());
            p.extend_from_slice(&0u16.to_le_bytes());
            p.extend_from_slice(&0u32.to_le_bytes());
            p
        }
    };
    let frame = match Frame::status(Bytes::from(payload)).encode() {
        Ok(f) => f,
        Err(e) => {
            let err = RpcError::local_message(
                StatusCode::Internal,
                format!("status frame encode failed: {e}"),
            );
            reset_status_stream(stream, &err).await;
            return Err(err);
        }
    };
    let fut = async {
        stream.send_bytes(Bytes::from(frame)).await?;
        stream.finish().await?;
        Ok::<(), RpcError>(())
    };
    match tokio::time::timeout(std::time::Duration::from_millis(500), fut).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => {
            reset_status_stream(stream, &e).await;
            Err(e)
        }
        Err(_) => {
            let e = RpcError::deadline_exceeded();
            reset_status_stream(stream, &e).await;
            Err(e)
        }
    }
}

async fn reset_status_stream(stream: &Arc<MuxStream>, err: &RpcError) {
    if stream.was_reset() || stream.peer_reset_code().is_some() {
        return;
    }
    stream.reset(crate::proto::reset_code_for_error(err)).await;
}

fn response_preamble_frame(
    mode: CallMode,
    call_id: u64,
    deadline: Option<tokio::time::Instant>,
) -> Result<Bytes, RpcError> {
    let remaining = deadline.map(remaining_ms_ceil).unwrap_or(u64::MAX);
    let pre = Preamble::response(mode, call_id, remaining, None);
    let payload = pre
        .encode()
        .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
    let frame = Frame::preamble(0, Bytes::from(payload))
        .encode()
        .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
    Ok(Bytes::from(frame))
}

async fn handle_unimplemented(
    stream: Arc<MuxStream>,
    mode: u8,
    call_id: u64,
    deadline_remaining_ms: u64,
    limits: &FrameLimits,
) {
    let msg = "unsupported protocol version or call mode";
    if stream.kind() == StreamKind::Bidi {
        let _ = send_status_and_fin(&stream, StatusCode::Unimplemented, msg, limits).await;
        stream.release().await;
        return;
    }
    match stream.connection().open_stream(StreamKind::Uni).await {
        Ok(response) => {
            let pre = Preamble {
                proto_version: PROTOCOL_VERSION,
                mode,
                flags: 0,
                call_id,
                deadline_remaining_ms,
                method_name: None,
                trace_context: None,
            };
            if let Ok(encoded) = pre.encode() {
                if let Ok(frame) = Frame::preamble(0, Bytes::from(encoded)).encode() {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(500),
                        response.send_bytes(Bytes::from(frame)),
                    )
                    .await;
                }
            }
            let _ = send_status_and_fin(&response, StatusCode::Unimplemented, msg, limits).await;
            let _ = tokio::time::timeout(std::time::Duration::from_millis(500), response.finish())
                .await;
            response.release().await;
        }
        Err(_) => {
            stream.reset(reset_code::UNIMPLEMENTED).await;
        }
    }
    stream.release().await;
}

async fn handle_incoming_stream(
    stream: Arc<MuxStream>,
    shared: Arc<ServerShared>,
    conn_sem: Arc<Semaphore>,
) {
    let cfg = &shared.config;
    let limits = FrameLimits::new(cfg.max_message_size, cfg.max_status_detail_size);
    let first = match stream.read_frame(&limits).await {
        Ok(Some(f)) => f,
        Ok(None) => {
            stream.release().await;
            return;
        }
        Err(e) => {
            if e.code() == StatusCode::ResourceExhausted {
                stream.reset(reset_code::MESSAGE_TOO_LARGE).await;
            } else if e.code() == StatusCode::Internal {
                stream.reset(reset_code::PROTOCOL_ERROR).await;
            }
            stream.release().await;
            return;
        }
    };
    if first.ty != FrameType::Preamble.as_u8() {
        stream.reset(reset_code::PROTOCOL_ERROR).await;
        stream.release().await;
        return;
    }
    let preamble = match Preamble::decode_ref(&first.payload) {
        Ok(p) => p,
        Err(_) => {
            stream.reset(reset_code::PROTOCOL_ERROR).await;
            stream.release().await;
            return;
        }
    };
    let mode_opt = preamble.call_mode();
    let layout_ok = match mode_opt {
        Some(CallMode::Unary) => stream.kind() == StreamKind::Bidi,
        Some(_) => stream.kind() == StreamKind::Uni,
        None => false,
    };
    if preamble.proto_version != PROTOCOL_VERSION || mode_opt.is_none() {
        handle_unimplemented(
            stream,
            preamble.mode,
            preamble.call_id,
            preamble.deadline_remaining_ms,
            &limits,
        )
        .await;
        return;
    }
    if !layout_ok {
        // Known mode on the wrong stream kind/layout is a protocol error, not
        // an unknown-version/mode Unimplemented condition.
        stream.reset(reset_code::PROTOCOL_ERROR).await;
        stream.release().await;
        return;
    }
    let mode = match mode_opt {
        Some(m) => m,
        None => return,
    };
    let call_id = preamble.call_id;
    let deadline = deadline_from_remaining(preamble.deadline_remaining_ms);
    let trace_context = preamble.trace_context;
    let route = RouteString::from_str(preamble.method_name.unwrap_or(""));
    let health_route = crate::server::health_route_service(route.as_str());
    let is_health_route = health_route.is_some();

    // For streaming modes, open the response unidirectional logical stream and
    // write its PREAMBLE before authorization/handler execution.
    let response_stream: Option<Arc<MuxStream>> = if mode == CallMode::Unary {
        None
    } else {
        let pre = match response_preamble_frame(mode, call_id, deadline) {
            Ok(f) => f,
            Err(e) => {
                let code = crate::proto::reset_code_for_error(&e);
                stream.reset(code).await;
                stream.release().await;
                return;
            }
        };
        // Preserve the actual peer reset / deadline code when the response
        // stream is dropped while its open/preamble batch is still pending.
        // 0 is the unset sentinel; fall back to drop_deadline / CANCELLED when
        // no explicit code was recorded.
        let response_drop_code = Arc::new(AtomicU32::new(0));
        let open_drop_code = Arc::clone(&response_drop_code);
        let open_stream = Arc::clone(&stream);
        let open_fut = async move {
            let conn = open_stream.connection();
            let mut frame = pre;
            loop {
                let opened = conn
                    .open_stream_batch_split_with_policy_and_drop_code(
                        StreamKind::Uni,
                        [frame.clone()],
                        false,
                        Some(Arc::clone(&open_drop_code)),
                        deadline,
                    )
                    .await?;
                match opened {
                    crate::mux::conn::OpenBatch::Ready(resp) => return Ok(resp),
                    crate::mux::conn::OpenBatch::Pending(resp, rx) => match rx.await {
                        Ok(Ok(())) => return Ok(resp),
                        Ok(Err(e)) => {
                            resp.release().await;
                            return Err(e);
                        }
                        Err(_) => {
                            resp.release().await;
                            return Err(RpcError::local_message(
                                StatusCode::Unavailable,
                                "mux writer dropped frame",
                            ));
                        }
                    },
                    crate::mux::conn::OpenBatch::Fallback(frames) => {
                        frame = frames.into_iter().next().unwrap_or_default();
                        if frame.is_empty() {
                            return Err(RpcError::local_message(
                                StatusCode::Internal,
                                "response preamble frame missing",
                            ));
                        }
                        // Wait for send-window capacity before opening the
                        // stream so STREAM_OPEN and PREAMBLE are enqueued as
                        // one atomic batch (never an opened empty preamble).
                        conn.wait_open_batch_capacity(frame.len()).await?;
                    }
                }
            }
        };
        let reset_stream = Arc::clone(&stream);
        let reset_code_slot = Arc::clone(&response_drop_code);
        let reset_wait = async move {
            let r = reset_stream.wait_reset().await;
            let code = match &r {
                Ok(code) => *code,
                Err(e) => crate::proto::reset_code_for_error(e),
            };
            reset_code_slot.store(code, Ordering::Release);
            r
        };
        tokio::pin!(reset_wait);
        let deadline_code = Arc::clone(&response_drop_code);
        let deadline_fut = async move {
            match deadline {
                Some(d) => tokio::time::sleep_until(d).await,
                None => std::future::pending::<()>().await,
            }
            deadline_code.store(reset_code::DEADLINE_EXCEEDED, Ordering::Release);
        };
        let opened = tokio::select! {
            biased;
            _ = deadline_fut => Err(RpcError::deadline_exceeded()),
            r = &mut reset_wait => Err(match r {
                Ok(code) => RpcError::from_reset_code(code),
                Err(e) => e,
            }),
            r = open_fut => r,
        };
        match opened {
            Ok(resp) => Some(resp),
            Err(e) => {
                let code = crate::proto::reset_code_for_error(&e);
                stream.reset(code).await;
                stream.release().await;
                return;
            }
        }
    };
    let response_for_frames = response_stream.as_ref().unwrap_or(&stream);

    let (trace_id, span_id, parent_span_id, sampled) = match trace_context {
        Some(tc) => (
            tc.trace_id,
            trace::generate_span_id(),
            Some(tc.span_id),
            tc.sampled(),
        ),
        None => (
            trace::generate_trace_id(),
            trace::generate_span_id(),
            None,
            true,
        ),
    };
    let event_level = if is_health_route {
        EventLevel::Off
    } else {
        cfg.event_level
    };
    let span = if is_health_route {
        tracing::Span::none()
    } else {
        trace::make_span(
            true,
            route.as_str(),
            mode,
            call_id,
            TransportKind::Tcp,
            trace_id,
            span_id,
            parent_span_id,
            sampled,
        )
    };
    let started = std::time::Instant::now();
    trace::emit_call_start(&span, event_level, call_id, route.as_str());

    let active_call = match shared.try_enter_call(is_health_route) {
        Some(g) => g,
        None => {
            let _ = send_status_and_fin(
                response_for_frames,
                StatusCode::Unavailable,
                "server shutting down",
                &limits,
            )
            .await;
            response_for_frames.release().await;
            stream.release().await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::Unavailable,
                    raw_code: StatusCode::Unavailable.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("server shutting down".into()),
                    cancelled: false,
                },
            );
            return;
        }
    };

    // Concurrency limits and rate limiting (DESIGN 9.3).
    let endpoint_permit = match shared.call_semaphore.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            let _ = send_status_and_fin(
                response_for_frames,
                StatusCode::ResourceExhausted,
                "endpoint concurrency limit exceeded",
                &limits,
            )
            .await;
            response_for_frames.release().await;
            stream.release().await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::ResourceExhausted,
                    raw_code: StatusCode::ResourceExhausted.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("endpoint concurrency limit exceeded".into()),
                    cancelled: false,
                },
            );
            return;
        }
    };
    if let Some(rl) = &shared.rate_limiter {
        if !rl.try_acquire() {
            drop(endpoint_permit);
            let _ = send_status_and_fin(
                response_for_frames,
                StatusCode::ResourceExhausted,
                "rate limit exceeded",
                &limits,
            )
            .await;
            response_for_frames.release().await;
            stream.release().await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::ResourceExhausted,
                    raw_code: StatusCode::ResourceExhausted.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("rate limit exceeded".into()),
                    cancelled: false,
                },
            );
            return;
        }
    }
    let conn_permit = match conn_sem.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            drop(endpoint_permit);
            let _ = send_status_and_fin(
                response_for_frames,
                StatusCode::ResourceExhausted,
                "connection concurrency limit exceeded",
                &limits,
            )
            .await;
            response_for_frames.release().await;
            stream.release().await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::ResourceExhausted,
                    raw_code: StatusCode::ResourceExhausted.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("connection concurrency limit exceeded".into()),
                    cancelled: false,
                },
            );
            return;
        }
    };

    let is_health = is_health_route;
    let entry = if is_health {
        None
    } else {
        shared.lookup_method(route.as_str())
    };
    if !is_health && entry.is_none() {
        drop(conn_permit);
        drop(endpoint_permit);
        let _ = send_status_and_fin(
            response_for_frames,
            StatusCode::Unimplemented,
            "method not found",
            &limits,
        )
        .await;
        response_for_frames.release().await;
        stream.release().await;
        trace::finish_span(
            &span,
            event_level,
            trace::FinishInfo {
                code: StatusCode::Unimplemented,
                raw_code: StatusCode::Unimplemented.as_u32(),
                success: false,
                duration_ms: trace::elapsed_ms(started),
                messages_sent: 0,
                messages_received: 0,
                reason: Some("method not found".into()),
                cancelled: false,
            },
        );
        return;
    }
    if let Some(e) = entry.as_ref() {
        if e.mode != mode {
            drop(conn_permit);
            drop(endpoint_permit);
            let _ = send_status_and_fin(
                response_for_frames,
                StatusCode::InvalidArgument,
                "call mode mismatch",
                &limits,
            )
            .await;
            response_for_frames.release().await;
            stream.release().await;
            trace::finish_span(
                &span,
                event_level,
                trace::FinishInfo {
                    code: StatusCode::InvalidArgument,
                    raw_code: StatusCode::InvalidArgument.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(started),
                    messages_sent: 0,
                    messages_received: 0,
                    reason: Some("call mode mismatch".into()),
                    cancelled: false,
                },
            );
            return;
        }
    }

    let (handle, cancel_token) = CancelToken::new();
    stream.attach_cancel(handle.clone());
    response_for_frames.attach_cancel(handle.clone());

    let response_arc = response_for_frames.clone();
    let same_stream = mode == CallMode::Unary;
    let call = ServerCall::new_tcp(
        mode,
        route,
        call_id,
        TransportKind::Tcp,
        deadline,
        cancel_token.clone(),
        limits,
        stream.clone(),
        response_arc.clone(),
        same_stream,
        stream.connection().clone(),
        span.clone(),
        event_level,
    );
    let _call_guard = CallGuard::new(active_call, endpoint_permit, conn_permit);

    let created: Result<Pin<Box<dyn Future<Output = ()> + Send + 'static>>, ()> = if is_health {
        Ok(Box::pin(run_health(call.clone(), Arc::clone(&shared))))
    } else {
        let entry = match entry {
            Some(e) => e,
            None => return,
        };
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (entry.dispatch)(Arc::clone(&entry.service), call.clone())
        }))
        .map_err(|_| ())
    };
    let outcome = if call.is_cancelled() {
        // A cancellation that arrived before dispatch must not poll the
        // handler's synchronous prefix or first poll.
        DispatchOutcome::Cancelled
    } else {
        match created {
            Ok(fut) => run_dispatch(fut, call.cancelled(), deadline).await,
            Err(()) => DispatchOutcome::Panicked,
        }
    };

    match outcome {
        DispatchOutcome::Done => {
            if !call.status_done_flag() {
                let _ = call.finish_ok().await;
            }
            let (code, raw, reason) = call.terminal_status_info();
            let success = code == StatusCode::Ok && call.terminal_sent_flag();
            trace::finish_span(
                call.span(),
                call.event_level(),
                trace::FinishInfo {
                    code,
                    raw_code: raw,
                    success,
                    duration_ms: trace::elapsed_ms(call.started()),
                    messages_sent: call.messages_sent(),
                    messages_received: call.messages_received(),
                    reason,
                    cancelled: code == StatusCode::Cancelled,
                },
            );
        }
        DispatchOutcome::Panicked => {
            let err = RpcError::new(StatusCode::Internal, Origin::Remote)
                .with_message("service handler panicked");
            if !call.status_done_flag() {
                let _ = call.finish_error(&err).await;
            }
            if event_level >= EventLevel::Error {
                tracing::error!(target: "fh_rpc", call_id = call_id, "service handler panicked");
            }
            trace::finish_span(
                call.span(),
                event_level,
                trace::FinishInfo {
                    code: StatusCode::Internal,
                    raw_code: StatusCode::Internal.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(call.started()),
                    messages_sent: call.messages_sent(),
                    messages_received: call.messages_received(),
                    reason: Some("service handler panicked".into()),
                    cancelled: false,
                },
            );
        }
        DispatchOutcome::Cancelled => {
            let err = call
                .peer_reset_code()
                .map(RpcError::from_reset_code)
                .unwrap_or_else(RpcError::cancelled);
            if !call.status_done_flag() && err.code() == StatusCode::Unimplemented {
                let _ = call.finish_error(&err).await;
            }
            trace::finish_span(
                call.span(),
                call.event_level(),
                trace::FinishInfo {
                    code: err.code(),
                    raw_code: err.raw_code(),
                    success: false,
                    duration_ms: trace::elapsed_ms(call.started()),
                    messages_sent: call.messages_sent(),
                    messages_received: call.messages_received(),
                    reason: Some("cancelled by peer".into()),
                    cancelled: err.code() == StatusCode::Cancelled,
                },
            );
        }
        DispatchOutcome::Deadline => {
            let err = RpcError::deadline_exceeded();
            if !call.terminal_sent_flag() {
                if !call.status_done_flag() {
                    let status =
                        Status::new(StatusCode::DeadlineExceeded).with_message("deadline exceeded");
                    // finish_status internally aborts with the mapped reset
                    // code on failure; do not emit a duplicate STREAM_RESET.
                    let _ = call.finish_status(status).await;
                } else {
                    call.abort_response(reset_code::DEADLINE_EXCEEDED).await;
                }
            }
            trace::finish_span(
                call.span(),
                call.event_level(),
                trace::FinishInfo {
                    code: StatusCode::DeadlineExceeded,
                    raw_code: StatusCode::DeadlineExceeded.as_u32(),
                    success: false,
                    duration_ms: trace::elapsed_ms(call.started()),
                    messages_sent: call.messages_sent(),
                    messages_received: call.messages_received(),
                    reason: Some(err.message().unwrap_or("deadline exceeded").into()),
                    cancelled: false,
                },
            );
        }
    }

    call.cleanup().await;
    drop(_call_guard);
}

fn empty_doc_fhbin() -> Result<Vec<u8>, RpcError> {
    let mut b = fh_data::DocBuilder::new();
    b.begin_object()
        .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
    b.end_object()
        .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
    let doc = b
        .finish()
        .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
    let mut out = Vec::new();
    doc.encode_fhbin_into(&mut out)
        .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
    Ok(out)
}

async fn run_health(call: ServerCall, shared: Arc<ServerShared>) {
    let result: Result<(), RpcError> = async {
        let _req = call.recv_unary_message().await?;
        let bytes = match crate::server::health_route_service(call.route()) {
            Some(Some(service)) => {
                let status = shared.serving_status(service);
                let mut out = Vec::new();
                crate::message::Encode::encode(&status, &mut out)
                    .map_err(|e| RpcError::local_message(StatusCode::Internal, format!("{e}")))?;
                out
            }
            _ => empty_doc_fhbin()?,
        };
        call.send_encoded(Bytes::from(bytes)).await?;
        call.finish_ok().await?;
        Ok(())
    }
    .await;
    if let Err(e) = result {
        let _ = call.finish_error(&e).await;
    }
}

#[allow(dead_code)]
fn _msg_ref(_m: Message) {}
