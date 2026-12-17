//! Per-request TCP fault injection for [`super::NetworkSimulationProxy`].
//!
//! Rules match a substring of an HTTP/1.1 request line (e.g. `"GET /v1/fetch_term"`). The proxy frames HTTP/1.1
//! messages in both directions with [`super::http_framing`] while copying the two directions concurrently. It supports
//! keep-alive and pipelined requests, request lines split across reads, chunked and `Content-Length` bodies, interim
//! `1xx` responses, responses to `HEAD`, and responses sent before their request is fully sent. It resets the client
//! connection on `CONNECT` and `Upgrade` requests, `101` responses, malformed messages, and response bytes that arrive
//! with no request awaiting a response.

use std::io::{self, ErrorKind};
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;

use super::http_framing::{RequestEvent, RequestFramer, ResponseFramer};

/// What the proxy does to a request matched by a [`FaultRule`]. Byte counts include HTTP headers. Request bytes are
/// counted from the first byte of the request, and response bytes from the first byte of the response to it, including
/// any interim `1xx` responses. A byte-limit fault takes effect once that many bytes have been forwarded, including
/// when the request or response is exactly that long; it never takes effect on a shorter one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultAction {
    /// Reset the connection (RST) when the request arrives, before forwarding any of it.
    ResetOnRequest,
    /// Forward up to this many response bytes, then reset the connection.
    ResetAfterResponseBytes(u64),
    /// Forward this many response bytes, then close the connection cleanly (FIN), truncating the response.
    CloseAfterResponseBytes(u64),
    /// Forward this many response bytes, then forward nothing more while keeping the connection open. The connection
    /// is held until the client resets it or the runtime shuts down; a client that closes cleanly, or only shuts down
    /// its sending side, does not end the stall.
    StallAfterResponseBytes(u64),
    /// Forward this many request bytes upstream, then reset the connection.
    ResetAfterRequestBytes(u64),
}

impl FaultAction {
    /// The fault a response action applies and the number of response bytes forwarded before it.
    fn response_fault(self) -> Option<(Fault, u64)> {
        match self {
            FaultAction::ResetAfterResponseBytes(n) => Some((Fault::Reset, n)),
            FaultAction::CloseAfterResponseBytes(n) => Some((Fault::Close, n)),
            FaultAction::StallAfterResponseBytes(n) => Some((Fault::Stall, n)),
            FaultAction::ResetOnRequest | FaultAction::ResetAfterRequestBytes(_) => None,
        }
    }
}

/// A fault applied to requests whose request line contains `request_line_contains`, for at most `times` requests.
#[derive(Clone, Debug)]
pub struct FaultRule {
    request_line_contains: String,
    action: FaultAction,
    times: usize,
    reused_connection_only: bool,
}

impl FaultRule {
    /// A rule that fires once.
    pub fn new(request_line_contains: impl Into<String>, action: FaultAction) -> Self {
        Self {
            request_line_contains: request_line_contains.into(),
            action,
            times: 1,
            reused_connection_only: false,
        }
    }

    /// Fire on up to `times` matching requests.
    pub fn with_times(mut self, times: usize) -> Self {
        self.times = times;
        self
    }

    /// Match only requests that are not the first on their TCP connection.
    pub fn with_reused_connection_only(mut self) -> Self {
        self.reused_connection_only = true;
        self
    }
}

/// Identifies a rule added to a [`FaultInjector`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FaultRuleId(usize);

#[derive(Debug)]
struct RuleState {
    rule: FaultRule,
    claimed: usize,
    applied: usize,
}

/// Shared fault rules for a proxy. Cloning shares the rules. Rules are checked in insertion order; the first rule that
/// matches and has not claimed `times` requests applies.
#[derive(Clone, Debug, Default)]
pub struct FaultInjector {
    rules: Arc<Mutex<Vec<RuleState>>>,
}

impl FaultInjector {
    /// An injector with no rules.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a rule, checked after all previously added rules.
    pub fn add_rule(&self, rule: FaultRule) -> FaultRuleId {
        let mut rules = self.rules.lock().expect("fault rules lock poisoned");
        rules.push(RuleState {
            rule,
            claimed: 0,
            applied: 0,
        });
        FaultRuleId(rules.len() - 1)
    }

    /// Number of times the rule's fault took effect. Byte-limit actions take effect only if the request or response
    /// reaches the limit, so this can be lower than the number of requests the rule matched.
    pub fn fired_count(&self, id: FaultRuleId) -> usize {
        self.rules.lock().expect("fault rules lock poisoned")[id.0].applied
    }

    /// Claims one of the matched rule's `times` for a new request and returns the rule with its action. `reused` is
    /// true when the request is not the first on its connection.
    pub(super) fn match_request(&self, request_line: &str, reused: bool) -> Option<(FaultRuleId, FaultAction)> {
        let mut rules = self.rules.lock().expect("fault rules lock poisoned");
        let (index, state) = rules.iter_mut().enumerate().find(|(_, s)| {
            s.claimed < s.rule.times
                && (reused || !s.rule.reused_connection_only)
                && request_line.contains(&s.rule.request_line_contains)
        })?;
        state.claimed += 1;
        tracing::debug!(request_line, action = ?state.rule.action, "matched network fault");
        Some((FaultRuleId(index), state.rule.action))
    }

    /// Records that the fault claimed for `id` took effect.
    pub(super) fn record_applied(&self, id: FaultRuleId) {
        self.rules.lock().expect("fault rules lock poisoned")[id.0].applied += 1;
    }
}

const BUF_SIZE: usize = 65536;

/// How the proxy ends a connection once a fault takes effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    /// Reset the client connection (RST).
    Reset,
    /// Close the client connection cleanly (FIN).
    Close,
    /// Stop forwarding in both directions, keeping both connections open.
    Stall,
}

/// A request whose response has not started, as the request direction hands it to the response direction.
#[derive(Debug)]
struct PendingResponse {
    is_head_request: bool,
    /// The response fault the request's rule applies, with the rule and the number of response bytes forwarded first.
    fault: Option<(FaultRuleId, Fault, u64)>,
}

/// Proxies one client connection to `upstream`, applying `injector`'s rules to each request.
///
/// The two directions are copied concurrently, so a response that starts before its request is fully sent cannot
/// block the request. A request's rule is matched once its head has arrived, before any of the request is forwarded.
/// Resets the client connection and returns an [`io::ErrorKind::InvalidData`] error for messages that
/// [`super::http_framing`] rejects and for response bytes that arrive with no request awaiting a response. A failed
/// upstream write only stops the request direction (see [`forward_request_bytes`]); other I/O errors reset the client
/// connection.
pub(super) async fn proxy_with_faults(
    client: TcpStream,
    upstream: TcpStream,
    injector: FaultInjector,
) -> io::Result<()> {
    let (mut client_read, mut client_write) = client.into_split();
    let (mut upstream_read, mut upstream_write) = upstream.into_split();
    let outcome = {
        let (pending_tx, pending_rx) = mpsc::unbounded_channel();
        let mut requests = pin!(forward_requests(&mut client_read, &mut upstream_write, &injector, pending_tx));
        let mut responses = pin!(forward_responses(&mut upstream_read, &mut client_write, &injector, pending_rx));
        let (mut requests_done, mut responses_done) = (false, false);
        loop {
            let outcome = tokio::select! {
                result = &mut requests, if !requests_done => {
                    requests_done = true;
                    result
                },
                result = &mut responses, if !responses_done => {
                    responses_done = true;
                    result
                },
                else => break Ok(None),
            };
            if !matches!(outcome, Ok(None)) {
                break outcome;
            }
        }
    };
    match outcome {
        Ok(None) => Ok(()),
        Ok(Some(Fault::Reset)) => reset(client_read, client_write),
        Ok(Some(Fault::Close)) => {
            client_write.shutdown().await?;
            drop((upstream_read, upstream_write));
            // Closing with unread client bytes would send an RST, and could discard response bytes not yet sent.
            discard_until_eof(&mut client_read).await
        },
        Ok(Some(Fault::Stall)) => stall(&mut client_read).await,
        Err(err) => {
            let _ = reset(client_read, client_write);
            Err(err)
        },
    }
}

/// Copies requests from the client upstream, queues a [`PendingResponse`] for each, and applies request faults.
///
/// Each request's head is held back until it is complete, so its rule can reset the connection before any of the
/// request is forwarded.
async fn forward_requests(
    client: &mut OwnedReadHalf,
    upstream: &mut OwnedWriteHalf,
    injector: &FaultInjector,
    pending: mpsc::UnboundedSender<PendingResponse>,
) -> io::Result<Option<Fault>> {
    let mut buf = vec![0u8; BUF_SIZE];
    let mut framer = RequestFramer::new();
    let mut held_head = Vec::new();
    // Whether the current request's head has been forwarded, so its remaining bytes are forwarded as they arrive.
    let mut in_body = false;
    let mut requests_seen = 0usize;
    // A `ResetAfterRequestBytes` rule on the current request, with the request bytes it still lets through.
    let mut limit: Option<(FaultRuleId, u64)> = None;
    loop {
        let n = client.read(&mut buf).await?;
        if n == 0 {
            let _ = upstream.shutdown().await;
            return Ok(None);
        }
        let mut data = &buf[..n];
        loop {
            let (used, event) = framer.advance(data)?;
            let (consumed, rest) = data.split_at(used);
            data = rest;
            if !in_body {
                held_head.extend_from_slice(consumed);
            } else if let ControlFlow::Break(outcome) =
                forward_request_bytes(upstream, consumed, &mut limit, injector).await
            {
                return Ok(outcome);
            }
            match event {
                None => break,
                Some(RequestEvent::End) => {
                    in_body = false;
                    limit = None;
                },
                Some(RequestEvent::Head(head)) => {
                    in_body = true;
                    let matched = injector.match_request(&head.request_line, requests_seen > 0);
                    requests_seen += 1;
                    let _ = pending.send(PendingResponse {
                        is_head_request: head.is_head,
                        fault: matched
                            .and_then(|(id, action)| action.response_fault().map(|(fault, limit)| (id, fault, limit))),
                    });
                    limit = match matched {
                        Some((id, FaultAction::ResetOnRequest)) => {
                            injector.record_applied(id);
                            return Ok(Some(Fault::Reset));
                        },
                        Some((id, FaultAction::ResetAfterRequestBytes(n))) => Some((id, n)),
                        _ => None,
                    };
                    let head_bytes = std::mem::take(&mut held_head);
                    if let ControlFlow::Break(outcome) =
                        forward_request_bytes(upstream, &head_bytes, &mut limit, injector).await
                    {
                        return Ok(outcome);
                    }
                },
            }
        }
    }
}

/// Forwards `data` upstream, but no more than `limit` still lets through. Breaks with [`Fault::Reset`], after recording
/// the rule as applied, once the limit is reached.
///
/// Breaks with no fault if the upstream write fails: a server that answers before reading the whole request and then
/// closes makes later writes fail, and the response direction must still deliver that answer, so the request direction
/// stops without resetting the client.
async fn forward_request_bytes(
    upstream: &mut OwnedWriteHalf,
    data: &[u8],
    limit: &mut Option<(FaultRuleId, u64)>,
    injector: &FaultInjector,
) -> ControlFlow<Option<Fault>> {
    let allowed = limit.map_or(data.len() as u64, |(_, remaining)| remaining.min(data.len() as u64));
    if upstream.write_all(&data[..allowed as usize]).await.is_err() {
        return ControlFlow::Break(None);
    }
    let Some((id, remaining)) = limit else {
        return ControlFlow::Continue(());
    };
    *remaining -= allowed;
    if *remaining > 0 {
        return ControlFlow::Continue(());
    }
    injector.record_applied(*id);
    ControlFlow::Break(Some(Fault::Reset))
}

/// Copies responses from upstream to the client, starting the next [`PendingResponse`] at the first byte of each
/// response, and applies response faults.
async fn forward_responses(
    upstream: &mut OwnedReadHalf,
    client: &mut OwnedWriteHalf,
    injector: &FaultInjector,
    mut pending: mpsc::UnboundedReceiver<PendingResponse>,
) -> io::Result<Option<Fault>> {
    let mut buf = vec![0u8; BUF_SIZE];
    let mut current: Option<ResponseInFlight> = None;
    loop {
        let n = upstream.read(&mut buf).await?;
        if n == 0 {
            let _ = client.shutdown().await;
            return Ok(None);
        }
        let mut data = &buf[..n];
        while !data.is_empty() {
            let mut response = match current.take() {
                Some(response) => response,
                None => ResponseInFlight::new(pending.try_recv().map_err(|_| {
                    io::Error::new(ErrorKind::InvalidData, "response bytes arrived with no request awaiting a response")
                })?),
            };
            let (used, ended) = response.framer.advance(data)?;
            let (consumed, rest) = data.split_at(used);
            data = rest;
            if let Some(fault) = response.forward(client, consumed, injector).await? {
                return Ok(Some(fault));
            }
            if !ended {
                current = Some(response);
            }
        }
    }
}

/// The response to one request, from the first byte of any interim response to the end of the final response.
struct ResponseInFlight {
    framer: ResponseFramer,
    /// A response fault the request's rule applies, with its rule and the number of response bytes forwarded first.
    fault: Option<(FaultRuleId, Fault, u64)>,
    forwarded: u64,
}

impl ResponseInFlight {
    fn new(pending: PendingResponse) -> Self {
        Self {
            framer: ResponseFramer::new(pending.is_head_request),
            fault: pending.fault,
            forwarded: 0,
        }
    }

    /// Forwards `data` to the client, but no more than the fault's byte limit. Returns the fault, after recording the
    /// rule as applied, once the limit is reached.
    async fn forward(
        &mut self,
        client: &mut OwnedWriteHalf,
        data: &[u8],
        injector: &FaultInjector,
    ) -> io::Result<Option<Fault>> {
        let Some((id, fault, limit)) = self.fault else {
            client.write_all(data).await?;
            return Ok(None);
        };
        let allowed = (limit - self.forwarded).min(data.len() as u64);
        client.write_all(&data[..allowed as usize]).await?;
        self.forwarded += allowed;
        if self.forwarded < limit {
            return Ok(None);
        }
        injector.record_applied(id);
        Ok(Some(fault))
    }
}

/// Rejoins the client connection's halves and closes it with a TCP RST instead of a FIN. Dropping the write half on
/// its own would send a FIN first.
fn reset(client_read: OwnedReadHalf, client_write: OwnedWriteHalf) -> io::Result<()> {
    let client = client_read.reunite(client_write).map_err(io::Error::other)?;
    client.set_zero_linger()?;
    drop(client);
    Ok(())
}

/// Reads and discards from the client until it stops sending (EOF) or the read fails.
async fn discard_until_eof(client: &mut OwnedReadHalf) -> io::Result<()> {
    let mut buf = [0u8; 1024];
    while client.read(&mut buf).await? != 0 {}
    Ok(())
}

/// Holds the connection open while nothing is forwarded, discarding what the client sends. A read error (the client
/// reset the connection) ends the stall. EOF does not: it cannot tell a client that only shut down its sending side
/// from one that closed, and a half-closed client must not see a FIN, so the connection is then held until the runtime
/// drops this task.
async fn stall(client: &mut OwnedReadHalf) -> io::Result<()> {
    discard_until_eof(client).await?;
    std::future::pending().await
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::time::Duration;

    use tokio::net::TcpListener;

    use super::super::NetworkSimulationProxy;
    use super::*;

    #[test]
    fn test_match_request_respects_order_and_times() {
        let injector = FaultInjector::new();
        let first = injector.add_rule(FaultRule::new("GET /a", FaultAction::ResetOnRequest).with_times(2));
        let second = injector.add_rule(FaultRule::new("GET /", FaultAction::CloseAfterResponseBytes(5)));

        let reset = Some((first, FaultAction::ResetOnRequest));
        assert_eq!(injector.match_request("GET /a HTTP/1.1", false), reset);
        assert_eq!(injector.match_request("GET /a HTTP/1.1", false), reset);
        assert_eq!(
            injector.match_request("GET /a HTTP/1.1", false),
            Some((second, FaultAction::CloseAfterResponseBytes(5)))
        );
        assert_eq!(injector.match_request("GET /a HTTP/1.1", false), None);
        assert_eq!(injector.match_request("POST /a HTTP/1.1", false), None);
    }

    #[test]
    fn test_fired_count_counts_applied_not_claimed() {
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::ResetAfterResponseBytes(5)).with_times(2));

        assert!(injector.match_request("GET /a HTTP/1.1", false).is_some());
        assert_eq!(injector.fired_count(id), 0);
        injector.record_applied(id);
        assert_eq!(injector.fired_count(id), 1);

        assert!(injector.match_request("GET /a HTTP/1.1", false).is_some());
        assert!(injector.match_request("GET /a HTTP/1.1", false).is_none());
        assert_eq!(injector.fired_count(id), 1);
    }

    #[test]
    fn test_reused_connection_only_rule_skips_first_request() {
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::ResetOnRequest).with_reused_connection_only());

        assert_eq!(injector.match_request("GET /a HTTP/1.1", false), None);
        assert_eq!(injector.match_request("GET /a HTTP/1.1", true), Some((id, FaultAction::ResetOnRequest)));
    }

    #[test]
    fn test_clones_share_rules() {
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::ResetOnRequest));
        let clone = injector.clone();

        assert_eq!(clone.match_request("GET /a HTTP/1.1", false), Some((id, FaultAction::ResetOnRequest)));
        clone.record_applied(id);
        assert_eq!(injector.fired_count(id), 1);
    }

    const BODY_LEN: usize = 1000;

    fn response() -> Vec<u8> {
        let mut r = format!("HTTP/1.1 200 OK\r\nContent-Length: {BODY_LEN}\r\n\r\n").into_bytes();
        r.extend(std::iter::repeat_n(b'x', BODY_LEN));
        r
    }

    /// Upstream that runs `handle` on each accepted connection.
    async fn start_upstream_with<F, Fut>(handle: F) -> String
    where
        F: Fn(TcpStream) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(handle(stream));
            }
        });
        addr
    }

    /// Upstream that, when `respond` is set, answers each request (ended by a blank line) with [`response`]. Sends the
    /// number of bytes received on each connection when that connection closes.
    async fn start_upstream(respond: bool) -> (String, mpsc::UnboundedReceiver<usize>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let addr = start_upstream_with(move |mut stream| {
            let tx = tx.clone();
            async move {
                let mut buf = vec![0u8; 65536];
                let mut pending = Vec::new();
                let mut total = 0;
                'conn: loop {
                    let n = match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    total += n;
                    if !respond {
                        continue;
                    }
                    pending.extend_from_slice(&buf[..n]);
                    while let Some(end) = find_head_end(&pending) {
                        pending.drain(..end);
                        if stream.write_all(&response()).await.is_err() {
                            break 'conn;
                        }
                    }
                }
                let _ = tx.send(total);
            }
        })
        .await;
        (addr, rx)
    }

    /// Offset just past the first blank line in `data`.
    fn find_head_end(data: &[u8]) -> Option<usize> {
        data.windows(4).position(|w| w == b"\r\n\r\n").map(|pos| pos + 4)
    }

    /// Reads until a blank line ends the head and returns the bytes read after it.
    async fn read_head(stream: &mut TcpStream) -> Vec<u8> {
        let mut data = Vec::new();
        let mut buf = vec![0u8; 65536];
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            assert_ne!(n, 0, "connection closed before the head ended");
            data.extend_from_slice(&buf[..n]);
            if let Some(end) = find_head_end(&data) {
                return data.split_off(end);
            }
        }
    }

    async fn start_proxy(upstream: String, injector: FaultInjector) -> String {
        let (proxy, addr) = NetworkSimulationProxy::with_faults(upstream, injector).await.unwrap();
        tokio::spawn(async move {
            let _ = proxy.run_accept_loop().await;
        });
        addr
    }

    async fn send_get(stream: &mut TcpStream, path: &str) {
        stream
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: test\r\n\r\n").as_bytes())
            .await
            .unwrap();
    }

    /// Reads until a full [`response`] arrives, EOF, or an error. Returns the bytes read and the error, if any.
    async fn read_response(stream: &mut TcpStream) -> (Vec<u8>, Option<std::io::Error>) {
        let expected = response().len();
        let mut out = Vec::new();
        let mut buf = vec![0u8; 4096];
        while out.len() < expected {
            match stream.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => out.extend_from_slice(&buf[..n]),
                Err(e) => return (out, Some(e)),
            }
        }
        (out, None)
    }

    #[tokio::test]
    async fn test_unmatched_requests_forward_on_keep_alive_connection() {
        let (upstream, _rx) = start_upstream(true).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /other", FaultAction::ResetOnRequest));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        for _ in 0..2 {
            send_get(&mut client, "/a").await;
            let (data, err) = read_response(&mut client).await;
            assert!(err.is_none());
            assert_eq!(data, response());
        }
        assert_eq!(injector.fired_count(id), 0);
    }

    #[tokio::test]
    async fn test_reset_on_second_request_of_keep_alive_connection() {
        let (upstream, _rx) = start_upstream(true).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /b", FaultAction::ResetOnRequest));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        send_get(&mut client, "/a").await;
        assert_eq!(read_response(&mut client).await.0, response());

        send_get(&mut client, "/b").await;
        let (data, err) = read_response(&mut client).await;
        assert!(data.is_empty());
        assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::ConnectionReset));
        assert_eq!(injector.fired_count(id), 1);
    }

    #[tokio::test]
    async fn test_reused_connection_only_fires_on_second_request() {
        let (upstream, _rx) = start_upstream(true).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::ResetOnRequest).with_reused_connection_only());
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        send_get(&mut client, "/a").await;
        assert_eq!(read_response(&mut client).await.0, response());
        assert_eq!(injector.fired_count(id), 0);

        send_get(&mut client, "/a").await;
        let (data, err) = read_response(&mut client).await;
        assert!(data.is_empty());
        assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::ConnectionReset));
        assert_eq!(injector.fired_count(id), 1);
    }

    #[tokio::test]
    async fn test_reset_after_response_bytes() {
        let (upstream, _rx) = start_upstream(true).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::ResetAfterResponseBytes(100)));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        send_get(&mut client, "/a").await;
        let (data, err) = read_response(&mut client).await;
        // Windows discards received-but-unread data when an RST arrives, so the forwarded bytes are only observable
        // elsewhere.
        if cfg!(not(windows)) {
            assert!(!data.is_empty());
        }
        assert!(data.len() <= 100);
        assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::ConnectionReset));
        assert_eq!(injector.fired_count(id), 1);
    }

    #[tokio::test]
    async fn test_close_after_response_bytes_truncates() {
        let (upstream, _rx) = start_upstream(true).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::CloseAfterResponseBytes(100)));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        send_get(&mut client, "/a").await;
        let (data, err) = read_response(&mut client).await;
        assert!(err.is_none());
        assert_eq!(data, response()[..100]);
        assert_eq!(injector.fired_count(id), 1);
    }

    #[tokio::test]
    async fn test_stall_after_response_bytes() {
        let (upstream, _rx) = start_upstream(true).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::StallAfterResponseBytes(100)));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        send_get(&mut client, "/a").await;
        let mut data = vec![0u8; 100];
        client.read_exact(&mut data).await.unwrap();
        assert_eq!(data, response()[..100]);

        let mut buf = [0u8; 16];
        let stalled = tokio::time::timeout(Duration::from_millis(300), client.read(&mut buf)).await;
        assert!(stalled.is_err(), "expected no bytes after the stall point");
        assert_eq!(injector.fired_count(id), 1);
    }

    /// A stall holds the connection open even when the client already half-closed it: no EOF reaches the client.
    #[tokio::test]
    async fn test_stall_after_response_bytes_holds_half_closed_connection() {
        let (upstream, _rx) = start_upstream(true).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::StallAfterResponseBytes(100)));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        send_get(&mut client, "/a").await;
        client.shutdown().await.unwrap();
        let mut data = vec![0u8; 100];
        client.read_exact(&mut data).await.unwrap();
        assert_eq!(data, response()[..100]);

        let mut buf = [0u8; 16];
        let stalled = tokio::time::timeout(Duration::from_millis(300), client.read(&mut buf)).await;
        assert!(stalled.is_err(), "expected neither bytes nor EOF after the stall point, got {stalled:?}");
        assert_eq!(injector.fired_count(id), 1);
    }

    /// A clean close while the client is still uploading reaches the client as exactly the forwarded bytes and then
    /// EOF, not as a reset caused by unread client bytes.
    #[tokio::test]
    async fn test_close_after_response_bytes_during_upload_ends_with_fin() {
        const BODY_LEN: usize = 8 * 1024 * 1024;
        let upstream = start_upstream_with(|mut stream| async move {
            read_head(&mut stream).await;
            let _ = stream.write_all(&response()).await;
            let mut buf = vec![0u8; 65536];
            while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
        })
        .await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("POST /up", FaultAction::CloseAfterResponseBytes(100)));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();
        let (mut client_read, mut client_write) = client.split();

        let mut request = format!("POST /up HTTP/1.1\r\nHost: test\r\nContent-Length: {BODY_LEN}\r\n\r\n").into_bytes();
        request.extend(std::iter::repeat_n(b'y', BODY_LEN));
        let write = async {
            client_write.write_all(&request).await?;
            client_write.shutdown().await
        };
        let read = async {
            let mut data = Vec::new();
            client_read.read_to_end(&mut data).await.map(|_| data)
        };
        let (written, data) = tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(write, read) })
            .await
            .unwrap();
        assert_eq!(data.unwrap(), response()[..100]);
        written.unwrap();
        assert_eq!(injector.fired_count(id), 1);
    }

    #[tokio::test]
    async fn test_rejected_request_resets_connection() {
        let (upstream, _rx) = start_upstream(true).await;
        let mut client = TcpStream::connect(start_proxy(upstream, FaultInjector::new()).await)
            .await
            .unwrap();

        client
            .write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n")
            .await
            .unwrap();

        let (data, err) = tokio::time::timeout(Duration::from_secs(5), read_response(&mut client))
            .await
            .unwrap();
        assert!(data.is_empty());
        assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::ConnectionReset));
    }

    #[tokio::test]
    async fn test_unsolicited_response_resets_connection() {
        let upstream = start_upstream_with(|mut stream| async move {
            let _ = stream.write_all(&response()).await;
            let mut buf = vec![0u8; 1024];
            while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
        })
        .await;
        let mut client = TcpStream::connect(start_proxy(upstream, FaultInjector::new()).await)
            .await
            .unwrap();

        let (data, err) = tokio::time::timeout(Duration::from_secs(5), read_response(&mut client))
            .await
            .unwrap();
        assert!(data.is_empty());
        assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::ConnectionReset));
    }

    #[tokio::test]
    async fn test_reset_after_request_bytes() {
        let (upstream, mut received) = start_upstream(false).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("POST /up", FaultAction::ResetAfterRequestBytes(1000)));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        let mut request = b"POST /up HTTP/1.1\r\nHost: test\r\nContent-Length: 100000\r\n\r\n".to_vec();
        request.extend(std::iter::repeat_n(b'y', 100_000));
        let _ = client.write_all(&request).await;

        assert_eq!(received.recv().await, Some(1000));
        assert_eq!(injector.fired_count(id), 1);
    }

    /// Regression test: the upstream answers with a large response before reading a large request body, so the proxy
    /// must copy both directions at the same time. The sizes exceed what kernel socket buffers can absorb.
    #[tokio::test]
    async fn test_large_early_response_during_large_upload_does_not_deadlock() {
        const LEN: usize = 32 * 1024 * 1024;
        let mut response = format!("HTTP/1.1 200 OK\r\nContent-Length: {LEN}\r\n\r\n").into_bytes();
        response.extend(std::iter::repeat_n(b'r', LEN));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = listener.local_addr().unwrap().to_string();
        let upstream_response = response.clone();
        let upstream_task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut body_read = read_head(&mut stream).await.len();
            stream.write_all(&upstream_response).await.unwrap();
            let mut buf = vec![0u8; 65536];
            while body_read < LEN {
                let n = stream.read(&mut buf).await.unwrap();
                assert_ne!(n, 0, "upstream: connection closed before the body ended");
                body_read += n;
            }
        });
        let mut client = TcpStream::connect(start_proxy(upstream, FaultInjector::new()).await)
            .await
            .unwrap();
        let (mut client_read, mut client_write) = client.split();

        let mut request = format!("POST /up HTTP/1.1\r\nHost: test\r\nContent-Length: {LEN}\r\n\r\n").into_bytes();
        request.extend(std::iter::repeat_n(b'q', LEN));
        let write = async { client_write.write_all(&request).await.unwrap() };
        let read = async {
            let mut received = vec![0u8; response.len()];
            client_read.read_exact(&mut received).await.unwrap();
            received
        };
        let client = async { Ok(tokio::join!(write, read)) };
        let joined = tokio::time::timeout(Duration::from_secs(30), async { tokio::try_join!(client, upstream_task) })
            .await
            .expect("proxy deadlocked");
        let (((), received), ()) = joined.unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
        assert!(received == response);
    }

    /// Body bytes sent after a `100 Continue` belong to the same request, so rules are not matched against them.
    #[tokio::test]
    async fn test_body_after_interim_response_is_not_matched_as_request() {
        const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";
        const BODY: &[u8] = b"GET /in-body HTTP/1.1\r\nHost: test\r\n\r\n";
        let (body_tx, mut body_rx) = mpsc::unbounded_channel();
        let upstream = start_upstream_with(move |mut stream| {
            let body_tx = body_tx.clone();
            async move {
                let mut body = read_head(&mut stream).await;
                stream.write_all(CONTINUE).await.unwrap();
                let mut buf = vec![0u8; 1024];
                while body.len() < BODY.len() {
                    let n = stream.read(&mut buf).await.unwrap();
                    assert_ne!(n, 0);
                    body.extend_from_slice(&buf[..n]);
                }
                stream.write_all(&response()).await.unwrap();
                let _ = body_tx.send(body);
            }
        })
        .await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /in-body", FaultAction::ResetOnRequest));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        let head = format!(
            "POST /up HTTP/1.1\r\nHost: test\r\nExpect: 100-continue\r\nContent-Length: {}\r\n\r\n",
            BODY.len()
        );
        client.write_all(head.as_bytes()).await.unwrap();
        let mut interim = vec![0u8; CONTINUE.len()];
        client.read_exact(&mut interim).await.unwrap();
        assert_eq!(interim, CONTINUE);
        client.write_all(BODY).await.unwrap();

        let (data, err) = tokio::time::timeout(Duration::from_secs(5), read_response(&mut client))
            .await
            .unwrap();
        assert!(err.is_none());
        assert_eq!(data, response());
        assert_eq!(body_rx.recv().await.unwrap(), BODY);
        assert_eq!(injector.fired_count(id), 0);
    }

    /// An early response does not restart request byte counting: the limit counts from the request's first byte.
    #[tokio::test]
    async fn test_reset_after_request_bytes_counts_across_early_response() {
        const EARLY: &[u8] = b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\n\r\n";
        let (total_tx, mut total_rx) = mpsc::unbounded_channel();
        let upstream = start_upstream_with(move |mut stream| {
            let total_tx = total_tx.clone();
            async move {
                let mut body_read = read_head(&mut stream).await.len();
                stream.write_all(EARLY).await.unwrap();
                let mut buf = vec![0u8; 65536];
                loop {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => body_read += n,
                    }
                }
                let _ = total_tx.send(body_read);
            }
        })
        .await;
        let head = "POST /up HTTP/1.1\r\nHost: test\r\nContent-Length: 100000\r\n\r\n";
        let injector = FaultInjector::new();
        let id = injector
            .add_rule(FaultRule::new("POST /up", FaultAction::ResetAfterRequestBytes(head.len() as u64 + 1000)));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        client.write_all(head.as_bytes()).await.unwrap();
        let mut early = vec![0u8; EARLY.len()];
        client.read_exact(&mut early).await.unwrap();
        assert_eq!(early, EARLY);
        let _ = client.write_all(&[b'y'; 100_000]).await;

        let body_read = tokio::time::timeout(Duration::from_secs(5), total_rx.recv()).await.unwrap();
        assert_eq!(body_read, Some(1000));
        assert_eq!(injector.fired_count(id), 1);
    }

    #[tokio::test]
    async fn test_request_line_split_across_writes_matches() {
        let (upstream, mut received) = start_upstream(false).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /a", FaultAction::ResetOnRequest));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        client.write_all(b"GE").await.unwrap();
        client.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        client.write_all(b"T /a HTTP/1.1\r\nHost: test\r\n\r\n").await.unwrap();

        let (data, err) = tokio::time::timeout(Duration::from_secs(5), read_response(&mut client))
            .await
            .unwrap();
        assert!(data.is_empty());
        assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::ConnectionReset));
        assert_eq!(received.recv().await, Some(0));
        assert_eq!(injector.fired_count(id), 1);
    }

    /// A reset on the second of two pipelined requests still forwards the first one.
    #[tokio::test]
    async fn test_reset_on_pipelined_request_forwards_earlier_request() {
        let (upstream, mut received) = start_upstream(false).await;
        let injector = FaultInjector::new();
        let id = injector.add_rule(FaultRule::new("GET /b", FaultAction::ResetOnRequest));
        let mut client = TcpStream::connect(start_proxy(upstream, injector.clone()).await).await.unwrap();

        let first = "GET /a HTTP/1.1\r\nHost: test\r\n\r\n";
        client
            .write_all(format!("{first}GET /b HTTP/1.1\r\nHost: test\r\n\r\n").as_bytes())
            .await
            .unwrap();

        let (data, err) = tokio::time::timeout(Duration::from_secs(5), read_response(&mut client))
            .await
            .unwrap();
        assert!(data.is_empty());
        assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::ConnectionReset));
        assert_eq!(received.recv().await, Some(first.len()));
        assert_eq!(injector.fired_count(id), 1);
    }

    /// Regression test: an upstream that answers before reading the whole request body and then closes makes the
    /// proxy's upstream writes fail, which must not keep that answer from the client.
    #[tokio::test]
    async fn test_early_response_then_upstream_close_reaches_client() {
        const EARLY: &[u8] = b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        const LEN: usize = 16 * 1024 * 1024;
        let upstream = start_upstream_with(|mut stream| async move {
            read_head(&mut stream).await;
            stream.write_all(EARLY).await.unwrap();
        })
        .await;
        let mut client = TcpStream::connect(start_proxy(upstream, FaultInjector::new()).await)
            .await
            .unwrap();
        let (mut client_read, mut client_write) = client.split();

        let mut request = format!("POST /up HTTP/1.1\r\nHost: test\r\nContent-Length: {LEN}\r\n\r\n").into_bytes();
        request.extend(std::iter::repeat_n(b'q', LEN));
        let write = async {
            let _ = client_write.write_all(&request).await;
        };
        let read = async {
            let mut received = Vec::new();
            let mut buf = vec![0u8; 4096];
            loop {
                match client_read.read(&mut buf).await {
                    Ok(0) | Err(_) => return received,
                    Ok(n) => received.extend_from_slice(&buf[..n]),
                }
            }
        };
        let ((), received) = tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(write, read) })
            .await
            .unwrap();
        // Windows discards received-but-unread data when an RST arrives, as it would without the proxy.
        if cfg!(not(windows)) {
            assert_eq!(received, EARLY);
        }
    }
}
