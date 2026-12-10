//! Per-request TCP fault injection for [`super::NetworkSimulationProxy`].
//!
//! Rules match a substring of an HTTP/1.1 request line (e.g. `"GET /v1/fetch_term"`). The proxy detects request
//! boundaries without parsing HTTP: the client is HTTP/1.1 without pipelining, so client bytes that follow server bytes
//! on a connection start a new request. The request line is read from the first read of that request.

use std::borrow::Cow;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// What the proxy does to a request matched by a [`FaultRule`]. Byte counts include HTTP headers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultAction {
    /// Reset the connection (RST) when the request arrives, before forwarding any of it.
    ResetOnRequest,
    /// Forward up to this many response bytes, then reset the connection.
    ResetAfterResponseBytes(u64),
    /// Forward this many response bytes, then close the connection cleanly (FIN), truncating the response.
    CloseAfterResponseBytes(u64),
    /// Forward this many response bytes, then forward nothing more while keeping the connection open. The connection
    /// is held until the client closes it, so a client without a read timeout keeps it open until the runtime shuts
    /// down.
    StallAfterResponseBytes(u64),
    /// Forward this many request bytes upstream, then reset the connection.
    ResetAfterRequestBytes(u64),
}

impl FaultAction {
    fn response_byte_limit(self) -> Option<u64> {
        match self {
            FaultAction::ResetAfterResponseBytes(n)
            | FaultAction::CloseAfterResponseBytes(n)
            | FaultAction::StallAfterResponseBytes(n) => Some(n),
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

/// Proxies one client connection to `upstream`, applying `injector`'s rules to each request.
///
/// Assumes the request line arrives in the first read of each request and that the server does not respond before
/// the request is fully sent; both hold for reqwest/hyper over loopback.
pub(super) async fn proxy_with_faults(
    mut client: TcpStream,
    mut upstream: TcpStream,
    injector: FaultInjector,
) -> std::io::Result<()> {
    let mut client_buf = vec![0u8; BUF_SIZE];
    let mut upstream_buf = vec![0u8; BUF_SIZE];
    let mut in_request = false;
    let mut action: Option<FaultAction> = None;
    let mut rule_id: Option<FaultRuleId> = None;
    let mut requests_seen: u64 = 0;
    let mut request_bytes: u64 = 0;
    let mut response_bytes: u64 = 0;
    let mut client_eof = false;
    let mut upstream_eof = false;

    while !(client_eof && upstream_eof) {
        tokio::select! {
            read = client.read(&mut client_buf), if !client_eof => {
                let n = read?;
                if n == 0 {
                    client_eof = true;
                    let _ = upstream.shutdown().await;
                    continue;
                }
                if !in_request {
                    in_request = true;
                    request_bytes = 0;
                    response_bytes = 0;
                    let matched = injector.match_request(&request_line(&client_buf[..n]), requests_seen > 0);
                    requests_seen += 1;
                    action = matched.map(|(_, a)| a);
                    rule_id = matched.map(|(id, _)| id);
                    if action == Some(FaultAction::ResetOnRequest) {
                        record_applied(&injector, rule_id);
                        return reset(client);
                    }
                }
                let allowed = match action {
                    Some(FaultAction::ResetAfterRequestBytes(limit)) => {
                        limit.saturating_sub(request_bytes).min(n as u64) as usize
                    },
                    _ => n,
                };
                upstream.write_all(&client_buf[..allowed]).await?;
                request_bytes += allowed as u64;
                if let Some(FaultAction::ResetAfterRequestBytes(limit)) = action
                    && request_bytes >= limit
                {
                    record_applied(&injector, rule_id);
                    return reset(client);
                }
            },
            read = upstream.read(&mut upstream_buf), if !upstream_eof => {
                let n = read?;
                if n == 0 {
                    upstream_eof = true;
                    let _ = client.shutdown().await;
                    continue;
                }
                in_request = false;
                let Some(limit) = action.and_then(FaultAction::response_byte_limit) else {
                    client.write_all(&upstream_buf[..n]).await?;
                    continue;
                };
                let allowed = limit.saturating_sub(response_bytes).min(n as u64) as usize;
                client.write_all(&upstream_buf[..allowed]).await?;
                response_bytes += allowed as u64;
                if response_bytes < limit {
                    continue;
                }
                record_applied(&injector, rule_id);
                return match action {
                    Some(FaultAction::ResetAfterResponseBytes(_)) => reset(client),
                    Some(FaultAction::CloseAfterResponseBytes(_)) => client.shutdown().await,
                    Some(FaultAction::StallAfterResponseBytes(_)) => stall(client).await,
                    _ => unreachable!("response_byte_limit is only set for response actions"),
                };
            },
        }
    }
    Ok(())
}

fn record_applied(injector: &FaultInjector, rule_id: Option<FaultRuleId>) {
    if let Some(id) = rule_id {
        injector.record_applied(id);
    }
}

/// First line of a request (without CRLF), or the whole buffer if it holds no CRLF.
fn request_line(data: &[u8]) -> Cow<'_, str> {
    let end = data.windows(2).position(|w| w == b"\r\n").unwrap_or(data.len());
    String::from_utf8_lossy(&data[..end])
}

/// Closes the connection with a TCP RST instead of a FIN.
fn reset(client: TcpStream) -> std::io::Result<()> {
    client.set_zero_linger()?;
    drop(client);
    Ok(())
}

/// Keeps the connection open, forwarding nothing, until the client closes it. A client without a read timeout keeps
/// it open until the runtime shuts down.
async fn stall(mut client: TcpStream) -> std::io::Result<()> {
    let mut buf = [0u8; 1024];
    while client.read(&mut buf).await? != 0 {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;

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

    /// Upstream that, when `respond` is set, answers each request (ended by a blank line) with [`response`]. Sends the
    /// number of bytes received on each connection when that connection closes.
    async fn start_upstream(respond: bool) -> (String, mpsc::UnboundedReceiver<usize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let tx = tx.clone();
                tokio::spawn(async move {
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
                        while let Some(pos) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                            pending.drain(..pos + 4);
                            if stream.write_all(&response()).await.is_err() {
                                break 'conn;
                            }
                        }
                    }
                    let _ = tx.send(total);
                });
            }
        });
        (addr, rx)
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
        assert!(!data.is_empty());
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
}
