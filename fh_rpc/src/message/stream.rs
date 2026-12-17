//! Streaming call handles for server handlers and client callers.

use std::marker::PhantomData;

use bytes::Bytes;

use crate::error::RpcError;
use crate::server::ServerCall;

use super::{encode_message, DecodeOwned, Encode, Message, ServerMessage, StreamMessage};

// ---- Server-side streaming handles ----

/// Server-side request receiver for client-streaming and bidi calls.
pub struct RequestStream<Req> {
    call: ServerCall,
    _marker: PhantomData<fn() -> Req>,
}

impl<Req> RequestStream<Req> {
    #[doc(hidden)]
    pub fn new(call: ServerCall) -> Self {
        RequestStream {
            call,
            _marker: PhantomData,
        }
    }
}

impl<Req: StreamMessage> RequestStream<Req> {
    /// Receive the next request message; returns `None` when the request
    /// direction is finished.
    pub async fn next(&mut self) -> Option<Result<Req, RpcError>> {
        match self.call.recv_message().await {
            Ok(None) => None,
            Ok(Some(msg)) => {
                let payload = msg.into_payload();
                Some(Req::decode_stream_message(payload).map_err(|e| {
                    RpcError::local_message(
                        crate::error::StatusCode::InvalidArgument,
                        format!("request decoding failed: {e}"),
                    )
                }))
            }
            Err(e) => Some(Err(e)),
        }
    }
}

/// Server-side response sender for server-streaming and bidi calls.
pub struct ResponseSink<Resp> {
    call: ServerCall,
    _marker: PhantomData<fn() -> Resp>,
}

impl<Resp> ResponseSink<Resp> {
    #[doc(hidden)]
    pub fn new(call: ServerCall) -> Self {
        ResponseSink {
            call,
            _marker: PhantomData,
        }
    }
}

impl<Resp: ServerMessage> ResponseSink<Resp> {
    /// Encode and send a response message. Waits for flow-control credit and
    /// socket write completion; never silently drops a message.
    pub async fn send<M: Encode>(&self, msg: M) -> Result<(), RpcError> {
        let max = self.call.max_message_size();
        let bytes = encode_message(&msg, max)?;
        drop(msg);
        self.call.send_encoded(Bytes::from(bytes)).await
    }

    /// Encode and send multiple response messages in one batch. The framework
    /// waits for flow-control credit and write completion for the whole batch
    /// before returning; each message remains an independent stream frame.
    pub async fn send_batch<M: Encode>(
        &self,
        msgs: impl IntoIterator<Item = M>,
    ) -> Result<(), RpcError> {
        self.call.send_messages_batch(msgs).await
    }

    /// Encode one response message into a complete MESSAGE stream frame for
    /// reuse with [`ResponseSink::send_encoded_batch`].
    pub fn encode_frame<M: Encode>(&self, msg: M) -> Result<Bytes, RpcError> {
        super::encode_message_frame(&msg, self.call.max_message_size())
    }

    /// Send a batch of pre-encoded MESSAGE stream frames. Each frame must be
    /// produced by [`ResponseSink::encode_frame`] (or equivalent).
    pub async fn send_encoded_batch<I, F>(&self, frames: I) -> Result<(), RpcError>
    where
        I: IntoIterator<Item = F>,
        F: AsRef<[u8]>,
    {
        self.call.send_encoded_stream_frames(frames).await
    }
}

// ---- Client-side streaming handles ----

use crate::client::call::{RawBidiCall, RawClientStreamCall, RawResponseStream};

/// Client-side stream of response messages (server-streaming and bidi).
pub struct ResponseStream<T> {
    raw: RawResponseStream,
    _marker: PhantomData<fn() -> T>,
}

impl<T> ResponseStream<T> {
    pub(crate) fn new(raw: RawResponseStream) -> Self {
        ResponseStream {
            raw,
            _marker: PhantomData,
        }
    }
}

impl<T: DecodeOwned> ResponseStream<T> {
    /// Receive the next response message.
    ///
    /// Returns `None` on normal stream completion (`Ok` STATUS). A non-OK
    /// terminal status is returned once as `Some(Err(...))`.
    pub async fn message(&mut self) -> Option<Result<T, RpcError>> {
        match self.raw.next_message().await {
            Ok(Some(msg)) => match super::decode_owned_message::<T>(msg.into_payload()) {
                Ok(v) => Some(Ok(v)),
                Err(e) => {
                    self.raw.fail_decode(&e);
                    Some(Err(e))
                }
            },
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }

    /// Cancel the underlying call.
    pub fn cancel(&self) {
        self.raw.cancel();
    }
}

/// Client-side handle for client-streaming calls.
pub struct ClientStreamCall<R> {
    raw: RawClientStreamCall,
    _marker: PhantomData<fn() -> R>,
}

impl<R> ClientStreamCall<R> {
    pub(crate) fn new(raw: RawClientStreamCall) -> Self {
        ClientStreamCall {
            raw,
            _marker: PhantomData,
        }
    }
}

impl<R: DecodeOwned> ClientStreamCall<R> {
    /// Send one request message.
    pub async fn send<M: Encode>(&mut self, msg: M) -> Result<(), RpcError> {
        let max = self.raw.max_message_size();
        let bytes = encode_message(&msg, max)?;
        drop(msg);
        self.raw.send_message(Bytes::from(bytes)).await
    }

    /// Encode and send multiple request messages in one batch; waits for
    /// credit and write completion for the whole batch.
    pub async fn send_batch<M: Encode>(
        &mut self,
        msgs: impl IntoIterator<Item = M>,
    ) -> Result<(), RpcError> {
        self.raw.send_messages_batch(msgs).await
    }

    /// Encode one request message into a complete MESSAGE stream frame for
    /// reuse with [`ClientStreamCall::send_encoded_batch`].
    pub fn encode_frame<M: Encode>(&self, msg: M) -> Result<Bytes, RpcError> {
        super::encode_message_frame(&msg, self.raw.max_message_size())
    }

    /// Send a batch of pre-encoded MESSAGE stream frames.
    pub async fn send_encoded_batch<I, F>(&mut self, frames: I) -> Result<(), RpcError>
    where
        I: IntoIterator<Item = F>,
        F: AsRef<[u8]>,
    {
        self.raw.send_encoded_frames(frames).await
    }

    /// Half-close the request direction and wait for the single response.
    pub async fn finish(self) -> Result<R, RpcError> {
        let state = self.raw.state();
        let msg = self.raw.finish().await?;
        let dec = super::decode_owned_message::<R>(msg.into_payload());
        match dec {
            Ok(value) => {
                state.finish_ok();
                Ok(value)
            }
            Err(e) => {
                state.finish_err(&e);
                Err(e)
            }
        }
    }

    /// Cancel the underlying call.
    pub fn cancel(&self) {
        self.raw.cancel();
    }
}

/// Client-side handle for bidirectional streaming calls.
pub struct BidiCall<Req, Resp> {
    raw: RawBidiCall,
    _marker: PhantomData<fn() -> (Req, Resp)>,
}

impl<Req, Resp> BidiCall<Req, Resp> {
    pub(crate) fn new(raw: RawBidiCall) -> Self {
        BidiCall {
            raw,
            _marker: PhantomData,
        }
    }
}

impl<Req, Resp: DecodeOwned> BidiCall<Req, Resp> {
    /// Send one request message.
    pub async fn send<M: Encode>(&mut self, msg: M) -> Result<(), RpcError> {
        let max = self.raw.max_message_size();
        let bytes = encode_message(&msg, max)?;
        drop(msg);
        self.raw.send_message(Bytes::from(bytes)).await
    }

    /// Encode and send multiple request messages in one batch.
    pub async fn send_batch<M: Encode>(
        &mut self,
        msgs: impl IntoIterator<Item = M>,
    ) -> Result<(), RpcError> {
        self.raw.send_messages_batch(msgs).await
    }

    /// Encode one request message into a complete MESSAGE stream frame.
    pub fn encode_frame<M: Encode>(&self, msg: M) -> Result<Bytes, RpcError> {
        super::encode_message_frame(&msg, self.raw.max_message_size())
    }

    /// Send a batch of pre-encoded MESSAGE stream frames.
    pub async fn send_encoded_batch<I, F>(&mut self, frames: I) -> Result<(), RpcError>
    where
        I: IntoIterator<Item = F>,
        F: AsRef<[u8]>,
    {
        self.raw.send_encoded_frames(frames).await
    }

    /// Half-close the request direction.
    pub async fn finish_send(&mut self) -> Result<(), RpcError> {
        self.raw.finish_send().await
    }

    /// Receive the next response message.
    pub async fn message(&mut self) -> Option<Result<Resp, RpcError>> {
        match self.raw.next_message().await {
            Ok(Some(msg)) => match super::decode_owned_message::<Resp>(msg.into_payload()) {
                Ok(v) => Some(Ok(v)),
                Err(e) => {
                    self.raw.fail_decode(&e);
                    Some(Err(e))
                }
            },
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }

    /// Cancel the underlying call.
    pub fn cancel(&self) {
        self.raw.cancel();
    }
}

/// Client-side request sender handle (low-level extension type).
pub struct RequestSink<Req> {
    raw: RawBidiCall,
    _marker: PhantomData<fn() -> Req>,
}

impl<Req, Resp> BidiCall<Req, Resp> {
    /// Convert this bidirectional call into its request-side sender handle.
    /// Response messages are no longer delivered after conversion.
    pub fn into_request_sink(self) -> RequestSink<Req> {
        RequestSink {
            raw: self.raw,
            _marker: PhantomData,
        }
    }
}

impl<Req> RequestSink<Req> {
    /// Cancel the underlying call.
    pub fn cancel(&self) {
        self.raw.cancel();
    }
}

impl<Req> RequestSink<Req> {
    pub async fn send<M: Encode>(&mut self, msg: M) -> Result<(), RpcError> {
        let max = self.raw.max_message_size();
        let bytes = encode_message(&msg, max)?;
        drop(msg);
        self.raw.send_message(Bytes::from(bytes)).await
    }

    pub async fn send_batch<M: Encode>(
        &mut self,
        msgs: impl IntoIterator<Item = M>,
    ) -> Result<(), RpcError> {
        self.raw.send_messages_batch(msgs).await
    }

    pub fn encode_frame<M: Encode>(&self, msg: M) -> Result<Bytes, RpcError> {
        super::encode_message_frame(&msg, self.raw.max_message_size())
    }

    pub async fn send_encoded_batch<I, F>(&mut self, frames: I) -> Result<(), RpcError>
    where
        I: IntoIterator<Item = F>,
        F: AsRef<[u8]>,
    {
        self.raw.send_encoded_frames(frames).await
    }

    pub async fn finish(&mut self) -> Result<(), RpcError> {
        self.raw.finish_request_only().await
    }
}

// Silence unused Message import warning for trait-only builds.
#[allow(dead_code)]
fn _message_type(_: Message) {}
