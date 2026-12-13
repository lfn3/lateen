//! Encoding and decoding of call payloads, shared by `#[rpc]` and hand-written
//! code.
//!
//! The code `#[rpc]` generates is a thin layer over these functions, so a
//! client or dispatcher written by hand behaves the same as a generated one,
//! and neither needs to depend on postcard directly.
//!
//! - On the client, [`call`] (or [`call_infallible`] for a method that cannot
//!   fail) encodes the request, sends it over a [`Transport`] and decodes the
//!   reply. [`encode_request`] and [`decode_response`] are the two halves, for
//!   a client that sends the payload itself. [`fire_and_forget`] sends a
//!   request that gets no reply.
//! - On the server, a [`ServiceDispatcher`](crate::ServiceDispatcher) decodes
//!   the request with [`decode_request`] and turns the handler's result into a
//!   [`WireResponse`] with [`respond`] or [`respond_ok`]. [`reply_now`] wraps
//!   a response it already has, such as a decoding error, as a [`Reply`].
//!
//! A method without an argument sends `()`, which encodes to an empty payload.
//!
//! # Example
//!
//! A service with one method, `greet`, written without `#[rpc]`:
//!
//! ```rust
//! use rpc::{BoxFuture, InMemoryTransport, Reply, ServiceDispatcher, WireResponse, codec};
//!
//! struct Greeter;
//!
//! impl ServiceDispatcher for Greeter {
//!     fn service_name(&self) -> &'static str {
//!         "Greeter"
//!     }
//!
//!     fn dispatch<'a>(&'a self, method: &'a str, payload: &'a [u8]) -> BoxFuture<'a, Reply> {
//!         let reply: Reply = match method {
//!             "greet" => match codec::decode_request::<String>(payload) {
//!                 Ok(name) => Box::pin(async move {
//!                     Some(codec::respond_ok(&format!("hello, {name}")))
//!                 }),
//!                 Err(response) => codec::reply_now(response),
//!             },
//!             other => codec::reply_now(WireResponse::ProtocolError(format!(
//!                 "unknown method: {other}"
//!             ))),
//!         };
//!         Box::pin(std::future::ready(reply))
//!     }
//! }
//!
//! # #[tokio::main]
//! # async fn main() {
//! let transport = InMemoryTransport::builder().register(Greeter).build();
//! let reply: String = codec::call_infallible(&transport, "Greeter", "greet", "ferris".to_string())
//!     .await
//!     .unwrap();
//! assert_eq!(reply, "hello, ferris");
//! # }
//! ```

use crate::{CallError, Reply, Transport, TransportError, WireResponse};
use serde::{Serialize, de::DeserializeOwned};

/// Calls `service.method` with `req` and decodes the reply as `Resp`, or the
/// handler's error as `E`.
pub async fn call<T, Req, Resp, E>(
    transport: &T,
    service: &'static str,
    method: &'static str,
    req: Req,
) -> Result<Resp, CallError<E>>
where
    T: Transport,
    Req: Serialize,
    Resp: DeserializeOwned,
    E: DeserializeOwned,
{
    let payload = encode_request(&req)?;
    let wire = transport
        .call(service, method, payload)
        .await
        .map_err(CallError::Transport)?;
    decode_response(wire)
}

/// Like [`call`], for a method whose handler cannot fail.
///
/// If the server replies with a service error anyway, which means it was built
/// from a different version of the service, this returns
/// [`CallError::Protocol`].
pub async fn call_infallible<T, Req, Resp>(
    transport: &T,
    service: &'static str,
    method: &'static str,
    req: Req,
) -> Result<Resp, CallError<!>>
where
    T: Transport,
    Req: Serialize,
    Resp: DeserializeOwned,
{
    let payload = encode_request(&req)?;
    let wire = transport
        .call(service, method, payload)
        .await
        .map_err(CallError::Transport)?;
    decode_infallible_response(wire)
}

/// Sends `service.method` with `req`, fire-and-forget: it gets no reply.
///
/// Every error is local: the request could not be encoded, or the transport
/// could not send it.
pub async fn fire_and_forget<T, Req>(
    transport: &T,
    service: &'static str,
    method: &'static str,
    req: Req,
) -> Result<(), TransportError>
where
    T: Transport,
    Req: Serialize,
{
    let payload = postcard::to_allocvec(&req)?;
    transport.fire_and_forget(service, method, payload).await
}

/// Encodes a request as the payload to pass to [`Transport::call`].
pub fn encode_request<Req, E>(req: &Req) -> Result<Vec<u8>, CallError<E>>
where
    Req: Serialize + ?Sized,
{
    postcard::to_allocvec(req).map_err(CallError::Serialization)
}

/// Decodes the server's reply to a method that can fail with `E`.
pub fn decode_response<Resp, E>(wire: WireResponse) -> Result<Resp, CallError<E>>
where
    Resp: DeserializeOwned,
    E: DeserializeOwned,
{
    match wire {
        WireResponse::Ok(bytes) => postcard::from_bytes(&bytes).map_err(CallError::Serialization),
        WireResponse::ServiceError(bytes) => {
            let err: E = postcard::from_bytes(&bytes).map_err(CallError::Serialization)?;
            Err(CallError::Service(err))
        }
        WireResponse::ProtocolError(msg) => Err(CallError::Protocol(msg)),
        WireResponse::ShuttingDown => Err(CallError::Transport(TransportError::ShuttingDown)),
    }
}

/// Decodes the server's reply to a method that cannot fail.
pub fn decode_infallible_response<Resp>(wire: WireResponse) -> Result<Resp, CallError<!>>
where
    Resp: DeserializeOwned,
{
    match wire {
        WireResponse::Ok(bytes) => postcard::from_bytes(&bytes).map_err(CallError::Serialization),
        WireResponse::ServiceError(_) => Err(CallError::Protocol(String::from(
            "server returned a service error for a method that cannot fail",
        ))),
        WireResponse::ProtocolError(msg) => Err(CallError::Protocol(msg)),
        WireResponse::ShuttingDown => Err(CallError::Transport(TransportError::ShuttingDown)),
    }
}

/// Decodes the payload a dispatcher received.
///
/// On failure the error is the [`WireResponse::ProtocolError`] to send back,
/// so a dispatcher can return it as it is.
pub fn decode_request<Req>(payload: &[u8]) -> Result<Req, WireResponse>
where
    Req: DeserializeOwned,
{
    postcard::from_bytes(payload).map_err(|e| WireResponse::ProtocolError(e.to_string()))
}

/// A [`Reply`] that is already done, with `response`.
pub fn reply_now(response: WireResponse) -> Reply {
    Box::pin(std::future::ready(Some(response)))
}

/// Turns a handler's result into the reply to send: `Ok` becomes
/// [`WireResponse::Ok`] and `Err` becomes [`WireResponse::ServiceError`].
///
/// If the value cannot be encoded, the reply is a
/// [`WireResponse::ProtocolError`] saying so.
pub fn respond<T, E>(result: &Result<T, E>) -> WireResponse
where
    T: Serialize,
    E: Serialize,
{
    match result {
        Ok(value) => respond_ok(value),
        Err(err) => match postcard::to_allocvec(err) {
            Ok(bytes) => WireResponse::ServiceError(bytes),
            Err(e) => WireResponse::ProtocolError(format!("could not encode the error: {e}")),
        },
    }
}

/// Turns the value returned by a handler that cannot fail into a
/// [`WireResponse::Ok`].
///
/// If the value cannot be encoded, the reply is a
/// [`WireResponse::ProtocolError`] saying so.
pub fn respond_ok<T>(value: &T) -> WireResponse
where
    T: Serialize + ?Sized,
{
    match postcard::to_allocvec(value) {
        Ok(bytes) => WireResponse::Ok(bytes),
        Err(e) => WireResponse::ProtocolError(format!("could not encode the reply: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serializer;

    /// A value postcard refuses to encode: it reports an error from
    /// `Serialize` itself.
    struct Unencodable;

    impl Serialize for Unencodable {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("refused"))
        }
    }

    #[test]
    fn unit_request_is_an_empty_payload() {
        // Methods without an argument send `()`; older clients sent an empty
        // payload, so the two must stay the same on the wire.
        assert!(encode_request::<_, String>(&()).unwrap().is_empty());
    }

    #[test]
    fn request_round_trips() {
        let payload = encode_request::<_, String>(&(7u32, "x")).unwrap();
        let decoded: (u32, String) = decode_request(&payload).unwrap();
        assert_eq!(decoded, (7, "x".to_string()));
    }

    #[test]
    fn undecodable_request_is_a_protocol_error() {
        let response = decode_request::<String>(&[0xff]).unwrap_err();
        assert!(matches!(response, WireResponse::ProtocolError(_)));
    }

    #[test]
    fn ok_and_err_round_trip_to_the_client() {
        let ok = respond::<u32, String>(&Ok(5));
        assert_eq!(decode_response::<u32, String>(ok).unwrap(), 5);

        let err = respond::<u32, String>(&Err("nope".into()));
        match decode_response::<u32, String>(err) {
            Err(CallError::Service(e)) => assert_eq!(e, "nope"),
            other => panic!("expected a service error, got {other:?}"),
        }
    }

    #[test]
    fn protocol_error_reaches_the_client() {
        let wire = WireResponse::ProtocolError("boom".into());
        assert!(matches!(
            decode_response::<u32, String>(wire),
            Err(CallError::Protocol(msg)) if msg == "boom"
        ));
    }

    #[test]
    fn shutting_down_is_a_transport_error() {
        assert!(matches!(
            decode_response::<u32, String>(WireResponse::ShuttingDown),
            Err(CallError::Transport(TransportError::ShuttingDown))
        ));
        assert!(matches!(
            decode_infallible_response::<u32>(WireResponse::ShuttingDown),
            Err(CallError::Transport(TransportError::ShuttingDown))
        ));
    }

    #[test]
    fn infallible_method_rejects_a_service_error() {
        let wire = WireResponse::ServiceError(Vec::new());
        assert!(matches!(
            decode_infallible_response::<u32>(wire),
            Err(CallError::Protocol(_))
        ));
    }

    #[test]
    fn unencodable_reply_is_a_protocol_error() {
        assert!(matches!(
            respond_ok(&Unencodable),
            WireResponse::ProtocolError(_)
        ));
        assert!(matches!(
            respond::<u32, _>(&Err(Unencodable)),
            WireResponse::ProtocolError(_)
        ));
    }
}
