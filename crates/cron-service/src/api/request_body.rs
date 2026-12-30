use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::body::{Body, BodyDataStream};
use axum::extract::Request;
use axum::http::HeaderValue;
use axum::http::header::CONNECTION;
use axum::middleware::Next;
use axum::response::Response;
use futures_util::{Stream, StreamExt, stream};

use super::MAX_BODY_BYTES;

/// How long an answer waits for the rest of the request.
const MAX_WAIT: Duration = Duration::from_secs(1);

/// Reads what the handler has left of a request, before it is answered.
///
/// A request can be refused before all of it has arrived. The rest is then in
/// the way of the next request on the connection, and hyper closes it without
/// saying so. The client, or the load balancer in front of this server, would
/// see the next request fail. If the rest is too long or too slow, the answer
/// says that the connection closes.
pub async fn finish(request: Request, next: Next) -> Response {
    let (head, body) = request.into_parts();
    let body = Arc::new(Mutex::new(body.into_data_stream()));
    let read = |body: Arc<Mutex<BodyDataStream>>| {
        stream::poll_fn(move |cx| {
            let mut body = body.lock().unwrap_or_else(PoisonError::into_inner);
            body.poll_next_unpin(cx)
        })
    };
    let request = Request::from_parts(head, Body::from_stream(read(body.clone())));
    let mut response = next.run(request).await;
    let is_complete = tokio::time::timeout(MAX_WAIT, discard(read(body))).await;
    if is_complete != Ok(true) {
        let close = HeaderValue::from_static("close");
        response.headers_mut().insert(CONNECTION, close);
    }
    response
}

/// Returns whether the end was reached.
async fn discard<B: AsRef<[u8]>, E>(mut body: impl Stream<Item = Result<B, E>> + Unpin) -> bool {
    let mut left = MAX_BODY_BYTES;
    while let Some(chunk) = body.next().await {
        match chunk.map(|chunk| left.checked_sub(chunk.as_ref().len())) {
            Ok(Some(rest)) => left = rest,
            _ => return false,
        }
    }
    true
}
