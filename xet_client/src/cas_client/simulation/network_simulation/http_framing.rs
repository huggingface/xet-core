//! Incremental HTTP/1.1 message framing for [`super::fault_injection`].
//!
//! The framers consume bytes as they arrive on a connection, split at any offset, and report where each message head
//! and each message ends, so a proxy can act on message boundaries while forwarding bytes unchanged. Bodies are
//! delimited by `Transfer-Encoding: chunked`, `Content-Length`, or, for responses only, the connection closing.
//!
//! Rejected with [`ErrorKind::InvalidData`]: malformed heads, heads over 64 KiB, `CONNECT` and `Upgrade`
//! requests, `101 Switching Protocols` responses, transfer codings other than a final `chunked`, invalid or conflicting
//! `Content-Length` values, and malformed chunked bodies.

use std::io::{self, ErrorKind};

/// Largest accepted message head, including the request or status line and the blank line that ends it.
const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_HEADERS: usize = 128;

/// What the proxy needs from a request head.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RequestHead {
    /// The request line without its CRLF, e.g. `GET /a HTTP/1.1`.
    pub(super) request_line: String,
    /// Whether this is a `HEAD` request, whose response has no body regardless of its headers.
    pub(super) is_head: bool,
}

/// A request boundary reported by [`RequestFramer::advance`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum RequestEvent {
    /// The request's head ended.
    Head(RequestHead),
    /// The request ended; the next byte starts the next request.
    End,
}

/// Frames the requests a client sends on one connection, including pipelined requests.
#[derive(Debug)]
pub(super) struct RequestFramer {
    state: RequestState,
}

#[derive(Debug)]
enum RequestState {
    /// Bytes of the head received so far.
    Head(Vec<u8>),
    Body(Body),
}

impl RequestFramer {
    pub(super) fn new() -> Self {
        Self {
            state: RequestState::Head(Vec::new()),
        }
    }

    /// Consumes bytes from the start of `data` up to and including the next boundary, and returns how many it consumed
    /// with the boundary. Returns `None` only after consuming all of `data`. A boundary can consume no bytes, e.g. the
    /// end of a request without a body, so call again after each boundary even when `data` is exhausted.
    pub(super) fn advance(&mut self, data: &[u8]) -> io::Result<(usize, Option<RequestEvent>)> {
        match &mut self.state {
            RequestState::Head(buf) => {
                let prior = buf.len();
                append_head_bytes(buf, data);
                let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
                let mut request = httparse::Request::new(&mut headers);
                let Some(head_len) = head_len(request.parse(buf), buf.len(), "request")? else {
                    return Ok((data.len(), None));
                };
                let (Some(method), Some(target), Some(minor_version)) = (request.method, request.path, request.version)
                else {
                    return Err(invalid_data("malformed request head"));
                };
                if method == "CONNECT" {
                    return Err(invalid_data("CONNECT requests are not supported"));
                }
                if find_header(request.headers, "upgrade").next().is_some() {
                    return Err(invalid_data("Upgrade requests are not supported"));
                }
                let head = RequestHead {
                    request_line: format!("{method} {target} HTTP/1.{minor_version}"),
                    is_head: method == "HEAD",
                };
                let body = if is_chunked(request.headers)? {
                    Body::Chunked(Chunked::START)
                } else {
                    Body::Length(content_length(request.headers)?.unwrap_or(0))
                };
                self.state = RequestState::Body(body);
                Ok((head_len - prior, Some(RequestEvent::Head(head))))
            },
            RequestState::Body(body) => {
                let (used, ended) = body.advance(data)?;
                if !ended {
                    return Ok((used, None));
                }
                self.state = RequestState::Head(Vec::new());
                Ok((used, Some(RequestEvent::End)))
            },
        }
    }
}

/// Frames the response to one request: any interim `1xx` responses, then the final response.
#[derive(Debug)]
pub(super) struct ResponseFramer {
    is_head_request: bool,
    state: ResponseState,
}

#[derive(Debug)]
enum ResponseState {
    /// Bytes of the current head received so far.
    Head(Vec<u8>),
    Body(Body),
    Done,
}

impl ResponseFramer {
    /// `is_head_request` is whether the request was a `HEAD` request, whose response has no body.
    pub(super) fn new(is_head_request: bool) -> Self {
        Self {
            is_head_request,
            state: ResponseState::Head(Vec::new()),
        }
    }

    /// Consumes bytes from the start of `data` up to the end of the final response, and returns how many it consumed
    /// and whether the final response ended. Returns `false` only after consuming all of `data`. A response delimited
    /// by the connection closing never ends here.
    pub(super) fn advance(&mut self, data: &[u8]) -> io::Result<(usize, bool)> {
        let mut pos = 0;
        loop {
            match &mut self.state {
                ResponseState::Head(buf) => {
                    let prior = buf.len();
                    append_head_bytes(buf, &data[pos..]);
                    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
                    let mut response = httparse::Response::new(&mut headers);
                    let Some(head_len) = head_len(response.parse(buf), buf.len(), "response")? else {
                        return Ok((data.len(), false));
                    };
                    pos += head_len - prior;
                    let Some(code) = response.code else {
                        return Err(invalid_data("malformed response head"));
                    };
                    self.state = match code {
                        101 => return Err(invalid_data("101 Switching Protocols responses are not supported")),
                        100..=199 => ResponseState::Head(Vec::new()),
                        _ if self.is_head_request || code == 204 || code == 304 => ResponseState::Done,
                        _ if is_chunked(response.headers)? => ResponseState::Body(Body::Chunked(Chunked::START)),
                        _ => ResponseState::Body(
                            content_length(response.headers)?.map_or(Body::UntilClose, Body::Length),
                        ),
                    };
                },
                ResponseState::Body(body) => {
                    let (used, ended) = body.advance(&data[pos..])?;
                    pos += used;
                    if !ended {
                        return Ok((pos, false));
                    }
                    self.state = ResponseState::Done;
                },
                ResponseState::Done => return Ok((pos, true)),
            }
        }
    }
}

/// How a message body is delimited, and how much of it remains.
#[derive(Debug)]
enum Body {
    /// Bytes remaining of a `Content-Length` body.
    Length(u64),
    Chunked(Chunked),
    /// Ends when the connection closes.
    UntilClose,
}

impl Body {
    /// Consumes body bytes from the start of `data`. Returns how many it consumed and whether the body ended.
    fn advance(&mut self, data: &[u8]) -> io::Result<(usize, bool)> {
        match self {
            Body::Length(remaining) => {
                let used = (*remaining).min(data.len() as u64);
                *remaining -= used;
                Ok((used as usize, *remaining == 0))
            },
            Body::Chunked(chunked) => chunked.advance(data),
            Body::UntilClose => Ok((data.len(), false)),
        }
    }
}

/// Position within a chunked body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Chunked {
    /// Reading the hex chunk size; `None` until the first digit.
    Size(Option<u64>),
    /// Skipping whitespace after the chunk size (BWS, RFC 9112 §7.1.1).
    SizeWhitespace(u64),
    /// Skipping a chunk extension after `;`.
    Extension(u64),
    /// Expecting the LF that ends a chunk size line.
    SizeLf(u64),
    /// Bytes remaining of chunk data.
    Data(u64),
    /// Expecting the CR after chunk data.
    DataCr,
    /// Expecting the LF after chunk data.
    DataLf,
    /// At the start of a trailer line or of the empty line that ends the body.
    TrailerStart,
    /// Inside a trailer line.
    Trailer,
    /// Expecting the LF that ends a trailer line, or that ends the body when `true`.
    TrailerLf(bool),
    Done,
}

impl Chunked {
    const START: Self = Chunked::Size(None);

    fn advance(&mut self, data: &[u8]) -> io::Result<(usize, bool)> {
        let mut pos = 0;
        while pos < data.len() && *self != Chunked::Done {
            if let Chunked::Data(remaining) = self {
                let used = (*remaining).min((data.len() - pos) as u64);
                *remaining -= used;
                pos += used as usize;
                if *remaining == 0 {
                    *self = Chunked::DataCr;
                }
                continue;
            }
            *self = self.step(data[pos])?;
            pos += 1;
        }
        Ok((pos, *self == Chunked::Done))
    }

    /// The state after consuming `byte` outside chunk data.
    fn step(self, byte: u8) -> io::Result<Self> {
        Ok(match (self, byte) {
            (Chunked::Size(size), _) if byte.is_ascii_hexdigit() => {
                let digit = (byte as char).to_digit(16).unwrap_or_default();
                let size = size
                    .unwrap_or(0)
                    .checked_mul(16)
                    .and_then(|s| s.checked_add(digit.into()))
                    .ok_or_else(|| invalid_data("chunk size overflows u64"))?;
                Chunked::Size(Some(size))
            },
            (Chunked::Size(Some(size)) | Chunked::SizeWhitespace(size), b' ' | b'\t') => Chunked::SizeWhitespace(size),
            (Chunked::Size(Some(size)) | Chunked::SizeWhitespace(size), b';') => Chunked::Extension(size),
            (Chunked::Size(Some(size)) | Chunked::SizeWhitespace(size), b'\r') => Chunked::SizeLf(size),
            (Chunked::Size(_) | Chunked::SizeWhitespace(_), _) => return Err(invalid_data("invalid chunk size")),
            (Chunked::Extension(size), b'\r') => Chunked::SizeLf(size),
            (Chunked::Extension(size), _) => Chunked::Extension(size),
            (Chunked::SizeLf(0), b'\n') => Chunked::TrailerStart,
            (Chunked::SizeLf(size), b'\n') => Chunked::Data(size),
            (Chunked::SizeLf(_), _) => return Err(invalid_data("chunk size line not terminated by CRLF")),
            (Chunked::DataCr, b'\r') => Chunked::DataLf,
            (Chunked::DataLf, b'\n') => Chunked::START,
            (Chunked::DataCr | Chunked::DataLf, _) => return Err(invalid_data("chunk data not terminated by CRLF")),
            (Chunked::TrailerStart, b'\r') => Chunked::TrailerLf(true),
            (Chunked::Trailer, b'\r') => Chunked::TrailerLf(false),
            (Chunked::TrailerStart | Chunked::Trailer, _) => Chunked::Trailer,
            (Chunked::TrailerLf(true), b'\n') => Chunked::Done,
            (Chunked::TrailerLf(false), b'\n') => Chunked::TrailerStart,
            (Chunked::TrailerLf(_), _) => return Err(invalid_data("chunked trailer line not terminated by CRLF")),
            (Chunked::Data(_) | Chunked::Done, _) => unreachable!("advance consumes chunk data and stops at the end"),
        })
    }
}

/// Appends `data` to the head buffer `buf`, stopping one byte past the head size limit so an overlong head is detected
/// without buffering all of it.
fn append_head_bytes(buf: &mut Vec<u8>, data: &[u8]) {
    let take = data.len().min(MAX_HEAD_BYTES + 1 - buf.len());
    buf.extend_from_slice(&data[..take]);
}

/// The head's length once `status` is complete, or `None` while it is incomplete. `buffered` is the number of head
/// bytes buffered so far.
fn head_len(status: httparse::Result<usize>, buffered: usize, kind: &str) -> io::Result<Option<usize>> {
    match status.map_err(|e| invalid_data(format!("malformed {kind} head: {e}")))? {
        httparse::Status::Complete(len) if len <= MAX_HEAD_BYTES => Ok(Some(len)),
        httparse::Status::Partial if buffered <= MAX_HEAD_BYTES => Ok(None),
        _ => Err(invalid_data(format!("{kind} head exceeds {MAX_HEAD_BYTES} bytes"))),
    }
}

fn find_header<'a>(headers: &'a [httparse::Header<'a>], name: &'a str) -> impl Iterator<Item = &'a [u8]> {
    headers
        .iter()
        .filter(move |h| h.name.eq_ignore_ascii_case(name))
        .map(|h| h.value)
}

/// Whether the body is chunked: the final transfer coding is `chunked`. Empty list elements are ignored (RFC 9110
/// §5.6.1). Any other final transfer coding is rejected.
fn is_chunked(headers: &[httparse::Header<'_>]) -> io::Result<bool> {
    let mut values = find_header(headers, "transfer-encoding").peekable();
    if values.peek().is_none() {
        return Ok(false);
    }
    let final_coding = values
        .flat_map(|value| value.split(|&b| b == b','))
        .map(<[u8]>::trim_ascii)
        .filter(|coding| !coding.is_empty())
        .last();
    if !final_coding.is_some_and(|coding| coding.eq_ignore_ascii_case(b"chunked")) {
        return Err(invalid_data("unsupported Transfer-Encoding"));
    }
    Ok(true)
}

/// The `Content-Length`, if present. Repeated headers must agree.
fn content_length(headers: &[httparse::Header<'_>]) -> io::Result<Option<u64>> {
    let mut length = None;
    for value in find_header(headers, "content-length") {
        let value = value.trim_ascii();
        let parsed = std::str::from_utf8(value)
            .ok()
            .filter(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| invalid_data(format!("invalid Content-Length {:?}", String::from_utf8_lossy(value))))?;
        if length.is_some_and(|l| l != parsed) {
            return Err(invalid_data("conflicting Content-Length values"));
        }
        length = Some(parsed);
    }
    Ok(length)
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The whole of `data`, one byte at a time, and every split into two reads.
    fn splittings(data: &[u8]) -> Vec<Vec<&[u8]>> {
        let mut out = vec![vec![data], data.chunks(1).collect()];
        out.extend((1..data.len()).map(|i| vec![&data[..i], &data[i..]]));
        out
    }

    /// Feeds `reads` to one request framer and returns each boundary with its offset in the concatenated reads.
    fn request_events(reads: &[&[u8]]) -> io::Result<Vec<(usize, RequestEvent)>> {
        let mut framer = RequestFramer::new();
        let mut events = Vec::new();
        let mut offset = 0;
        for read in reads {
            let mut data = *read;
            loop {
                let (used, event) = framer.advance(data)?;
                offset += used;
                data = &data[used..];
                match event {
                    Some(event) => events.push((offset, event)),
                    None => {
                        assert!(data.is_empty());
                        break;
                    },
                }
            }
        }
        Ok(events)
    }

    /// Asserts that every way of splitting `data` into reads yields `expected`.
    fn assert_request_events(data: &[u8], expected: &[(usize, RequestEvent)]) {
        for reads in splittings(data) {
            assert_eq!(request_events(&reads).unwrap(), expected, "reads: {reads:?}");
        }
    }

    fn head(request_line: &str, is_head: bool) -> RequestEvent {
        RequestEvent::Head(RequestHead {
            request_line: request_line.to_owned(),
            is_head,
        })
    }

    /// Offset just past the first blank line in `data`.
    fn head_end(data: &[u8]) -> usize {
        data.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4
    }

    /// Feeds `reads` to one response framer and returns the offset where the final response ended, if it did.
    fn response_end(is_head_request: bool, reads: &[&[u8]]) -> io::Result<Option<usize>> {
        let mut framer = ResponseFramer::new(is_head_request);
        let mut offset = 0;
        for read in reads {
            let (used, ended) = framer.advance(read)?;
            offset += used;
            if ended {
                return Ok(Some(offset));
            }
            assert_eq!(used, read.len());
        }
        Ok(None)
    }

    fn assert_response_end(is_head_request: bool, data: &[u8], expected: Option<usize>) {
        for reads in splittings(data) {
            assert_eq!(response_end(is_head_request, &reads).unwrap(), expected, "reads: {reads:?}");
        }
    }

    fn assert_invalid_data(result: io::Result<impl std::fmt::Debug>, message: &str) {
        let err = result.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(err.to_string().contains(message), "unexpected error: {err}");
    }

    /// Includes whitespace before a chunk extension and before the CRLF of a size line, which RFC 9112 allows.
    const CHUNKED_BODY: &[u8] =
        b"5 ;name=value\r\nhello\r\nA \t\r\n0123456789\r\n0\r\nX-Trailer: t\r\nX-Other: u\r\n\r\n";

    #[test]
    fn test_request_with_content_length() {
        let data = b"POST /a HTTP/1.1\r\nContent-Length: 5\r\ncontent-length: 5\r\n\r\nhello";
        assert_request_events(
            data,
            &[
                (head_end(data), head("POST /a HTTP/1.1", false)),
                (data.len(), RequestEvent::End),
            ],
        );
    }

    #[test]
    fn test_request_with_zero_length_body() {
        let data = b"POST /a HTTP/1.1\r\nContent-Length: 0\r\n\r\n";
        assert_request_events(
            data,
            &[
                (data.len(), head("POST /a HTTP/1.1", false)),
                (data.len(), RequestEvent::End),
            ],
        );
        let data = b"GET /a HTTP/1.1\r\nHost: x\r\n\r\n";
        assert_request_events(
            data,
            &[
                (data.len(), head("GET /a HTTP/1.1", false)),
                (data.len(), RequestEvent::End),
            ],
        );
    }

    #[test]
    fn test_chunked_request_with_trailers() {
        let mut data = b"PUT /a HTTP/1.1\r\nTransfer-Encoding: gzip, chunked, \r\n\r\n".to_vec();
        let head_len = data.len();
        data.extend_from_slice(CHUNKED_BODY);
        assert_request_events(
            &data,
            &[
                (head_len, head("PUT /a HTTP/1.1", false)),
                (data.len(), RequestEvent::End),
            ],
        );
    }

    #[test]
    fn test_pipelined_requests() {
        let first = b"GET /a?b=c HTTP/1.1\r\nHost: x\r\n\r\n";
        let second = b"POST /b HTTP/1.0\r\nContent-Length: 3\r\n\r\nabc";
        let third = b"HEAD /c HTTP/1.1\r\n\r\n";
        let data = [&first[..], second, third].concat();
        let second_end = first.len() + second.len();
        assert_request_events(
            &data,
            &[
                (first.len(), head("GET /a?b=c HTTP/1.1", false)),
                (first.len(), RequestEvent::End),
                (first.len() + head_end(second), head("POST /b HTTP/1.0", false)),
                (second_end, RequestEvent::End),
                (data.len(), head("HEAD /c HTTP/1.1", true)),
                (data.len(), RequestEvent::End),
            ],
        );
    }

    #[test]
    fn test_rejected_requests() {
        let cases: &[(&[u8], &str)] = &[
            (b"CONNECT example.com:443 HTTP/1.1\r\n\r\n", "CONNECT"),
            (b"GET /a HTTP/1.1\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n", "Upgrade"),
            (b"GET /a HTTP/1.1\r\nBad Header\r\n\r\n", "malformed request head"),
            (b"GET /a HTTP/2\r\n\r\n", "malformed request head"),
            (b"POST /a HTTP/1.1\r\nContent-Length: abc\r\n\r\n", "invalid Content-Length"),
            (b"POST /a HTTP/1.1\r\nContent-Length: +5\r\n\r\n", "invalid Content-Length"),
            (b"POST /a HTTP/1.1\r\nContent-Length: 5, 5\r\n\r\n", "invalid Content-Length"),
            (b"POST /a HTTP/1.1\r\nContent-Length: 99999999999999999999\r\n\r\n", "invalid Content-Length"),
            (b"POST /a HTTP/1.1\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n", "conflicting Content-Length"),
            (b"POST /a HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n", "unsupported Transfer-Encoding"),
            (b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n", "invalid chunk size"),
            (b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n\r\n", "invalid chunk size"),
            (
                b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n10000000000000000\r\n",
                "chunk size overflows",
            ),
            (b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nab\r\n", "chunk data not terminated"),
        ];
        for (data, message) in cases {
            assert_invalid_data(request_events(&[data]), message);
        }
    }

    #[test]
    fn test_rejected_oversized_request_heads() {
        let incomplete = format!("GET /a HTTP/1.1\r\nX-Filler: {}\r\n", "f".repeat(MAX_HEAD_BYTES));
        let reads: Vec<&[u8]> = incomplete.as_bytes().chunks(1024).collect();
        assert_invalid_data(request_events(&reads), "exceeds");
        let complete = format!("{incomplete}\r\n");
        assert_invalid_data(request_events(&[complete.as_bytes()]), "exceeds");
    }

    #[test]
    fn test_response_with_content_length() {
        let data = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhelloHTTP/1.1";
        assert_response_end(false, data, Some(data.len() - "HTTP/1.1".len()));
    }

    #[test]
    fn test_response_with_zero_length_body() {
        let data = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nHTTP/1.1";
        assert_response_end(false, data, Some(head_end(data)));
    }

    #[test]
    fn test_chunked_response_with_trailers() {
        let mut data = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 1\r\n\r\n".to_vec();
        data.extend_from_slice(CHUNKED_BODY);
        let end = data.len();
        data.extend_from_slice(b"HTTP/1.1");
        assert_response_end(false, &data, Some(end));
    }

    #[test]
    fn test_response_to_head_request_has_no_body() {
        let data = b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n";
        assert_response_end(true, data, Some(data.len()));
        assert_response_end(false, data, None);
    }

    #[test]
    fn test_204_and_304_responses_have_no_body() {
        for status in ["204 No Content", "304 Not Modified"] {
            let data = format!("HTTP/1.1 {status}\r\nContent-Length: 1000\r\n\r\nHTTP/1.1");
            assert_response_end(false, data.as_bytes(), Some(head_end(data.as_bytes())));
        }
    }

    #[test]
    fn test_interim_response_then_final_response() {
        let interim = b"HTTP/1.1 100 Continue\r\n\r\n";
        let data = [&interim[..], b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc"].concat();
        assert_response_end(false, interim, None);
        assert_response_end(false, &data, Some(data.len()));
    }

    #[test]
    fn test_response_read_until_close() {
        assert_response_end(false, b"HTTP/1.1 200 OK\r\n\r\nabc", None);
        assert_response_end(false, b"HTTP/1.0 200 OK\r\nX: y\r\n\r\nabcdef", None);
    }

    #[test]
    fn test_rejected_responses() {
        let cases: &[(&[u8], &str)] = &[
            (b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n", "101 Switching Protocols"),
            (b"HTTP/1.1 abc OK\r\n\r\n", "malformed response head"),
            (b"HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n", "invalid Content-Length"),
            (b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n", "conflicting Content-Length"),
            (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5 5\r\n", "invalid chunk size"),
            (b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX: y\rz", "trailer line not terminated"),
        ];
        for (data, message) in cases {
            assert_invalid_data(response_end(false, &[data]), message);
        }
        let oversized = format!("HTTP/1.1 200 OK\r\nX-Filler: {}\r\n\r\n", "f".repeat(MAX_HEAD_BYTES));
        assert_invalid_data(response_end(false, &[oversized.as_bytes()]), "exceeds");
    }
}
