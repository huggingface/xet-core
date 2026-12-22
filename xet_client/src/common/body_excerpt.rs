//! Short, redacted excerpts of HTTP error bodies, safe to put in logs and error messages.
//!
//! A storage provider's or CDN's error body says why a request was refused, but it can also echo parts of the
//! presigned request: S3's `SignatureDoesNotMatch` reply includes the access key id, the string to sign and the
//! signature that was sent. Only the excerpt built here may be logged or returned, never the body itself.
//!
//! Not built for wasm: there a body can only be read by consuming the response, which the retry code still needs.

use std::time::Duration;

use reqwest::Response;

/// The most body bytes read to build an excerpt. An S3-style error has its code and message well within this.
const MAX_BODY_READ_BYTES: usize = 4096;

/// The longest the body read may take. Without it a reply whose body stalls would hold up the caller, and the retry
/// it is about to make, for the client's `read_timeout`.
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// The most characters of body text kept in an excerpt.
const MAX_EXCERPT_CHARS: usize = 256;

const REDACTED: &str = "[REDACTED]";

/// A `key=value` whose key contains one of these (ignoring case) has its value redacted.
const SENSITIVE_KEY_PARTS: [&str; 7] = ["sig", "policy", "key", "token", "credential", "secret", "auth"];

/// A run of token characters at least this long is redacted if it has a digit or a base64 / URL-encoding symbol, or
/// has no lowercase letter (an access key id can be capitals only).
const MIN_OPAQUE_RUN_CHARS: usize = 20;

/// A run of token characters at least this long is redacted whatever it contains.
const MIN_LONG_RUN_CHARS: usize = 40;

/// Reads at most [`MAX_BODY_READ_BYTES`] of the body of `response`, for at most [`BODY_READ_TIMEOUT`], and returns
/// its redacted excerpt, or `None` if nothing usable was read. The response keeps its status and headers.
pub(crate) async fn read_redacted_body_excerpt(response: &mut Response) -> Option<String> {
    let (body, is_complete) = read_body_prefix(response, BODY_READ_TIMEOUT).await;
    redacted_body_excerpt(&body, is_complete)
}

/// Reads the body of `response` until it ends, [`MAX_BODY_READ_BYTES`] are read, a read fails or `timeout` passes.
/// Returns the bytes read and whether they are known to be the whole body.
async fn read_body_prefix(response: &mut Response, timeout: Duration) -> (Vec<u8>, bool) {
    let mut body = Vec::new();
    let read = async {
        while body.len() < MAX_BODY_READ_BYTES {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    let n_bytes = chunk.len().min(MAX_BODY_READ_BYTES - body.len());
                    body.extend_from_slice(&chunk[..n_bytes]);
                },
                Ok(None) => return true,
                Err(_) => return false,
            }
        }
        false
    };
    let is_complete = tokio::time::timeout(timeout, read).await.unwrap_or(false);
    (body, is_complete)
}

/// Builds the excerpt of an error body: at most [`MAX_EXCERPT_CHARS`] characters on one line, with presigned-URL
/// queries, credential-like `key=value` pairs and long opaque strings replaced by `[REDACTED]`.
///
/// From an S3-style XML error only `<Code>` and `<Message>` are used; its other elements are the ones that echo the
/// request. From any other body the markup is dropped and the text is kept.
///
/// `is_complete` says that `body` is the whole body. If it may have been cut short, what the cut left unfinished
/// at its end is dropped: see [`without_cut_off_end`].
fn redacted_body_excerpt(body: &[u8], is_complete: bool) -> Option<String> {
    let body = if is_complete { body } else { without_cut_off_end(body) };
    let text = String::from_utf8_lossy(body);

    let text = match (xml_element_text(&text, "Code"), xml_element_text(&text, "Message")) {
        (Some(code), Some(message)) => format!("{code}: {message}"),
        (Some(text), None) | (None, Some(text)) => text.to_owned(),
        (None, None) => strip_markup(&text),
    };

    let text =
        text.replace(|c: char| c.is_control() || c == char::REPLACEMENT_CHARACTER || is_text_direction_mark(c), " ");
    let redacted = text.split_whitespace().map(redact_word).collect::<Vec<_>>().join(" ");
    if redacted.is_empty() {
        return None;
    }

    match redacted.char_indices().nth(MAX_EXCERPT_CHARS) {
        Some((cut, _)) => Some(format!("{}...", &redacted[..cut])),
        None => Some(redacted),
    }
}

/// Drops from the end of a `body` that was cut short what the cut may have left unfinished: the run of token
/// characters there, which could be the start of a secret, too short by now to be recognized as one, and then
/// everything from a `<` with no `>` after it. That is most often a tag the cut left open, whose attributes would
/// otherwise read as text; a `<` that opens no tag is not told apart, so the text after it goes too.
fn without_cut_off_end(body: &[u8]) -> &[u8] {
    let end = body.iter().rposition(|&b| !is_token_char(b as char)).map_or(0, |i| i + 1);
    let body = &body[..end];
    match body.iter().rposition(|&b| b == b'<' || b == b'>') {
        Some(open) if body[open] == b'<' => &body[..open],
        _ => body,
    }
}

/// The text of the first `<name>...</name>` element in `text`, if there is one.
fn xml_element_text<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let start = text.find(&open)? + open.len();
    let len = text[start..].find(&format!("</{name}>"))?;
    Some(&text[start..start + len])
}

/// Replaces every `<...>` tag in `text` with a space. A `<` with no `>` after it is text.
fn strip_markup(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find('<') {
        let Some(len) = rest[open..].find('>') else {
            break;
        };
        out.push_str(&rest[..open]);
        out.push(' ');
        rest = &rest[open + len + 1..];
    }
    out.push_str(rest);
    out
}

/// Characters that change the direction text is shown in, and so can make a log line read as something else.
fn is_text_direction_mark(c: char) -> bool {
    matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
}

/// Redacts one whitespace-delimited word.
fn redact_word(word: &str) -> String {
    // A URL query, which is where a presigned URL carries its signature.
    let (word, has_query) = match word.split_once('?') {
        Some((before, after)) if after.contains('=') => (before, true),
        _ => (word, false),
    };

    let mut out = String::with_capacity(word.len());
    for part in word.split_inclusive(['&', ';', ',']) {
        let separator = &part[part.trim_end_matches(['&', ';', ',']).len()..];
        let part = &part[..part.len() - separator.len()];
        match part.split_once('=') {
            // A value of nothing but `=` is the padding of base64, which is left to the opaque-run check below.
            Some((key, value)) if !value.trim_matches('=').is_empty() && is_sensitive_key(key) => {
                // A long opaque run before the `=` is not a name.
                redact_opaque_runs(key, &mut out);
                out.push('=');
                out.push_str(REDACTED);
            },
            _ => redact_opaque_runs(part, &mut out),
        }
        out.push_str(separator);
    }
    if has_query {
        out.push('?');
        out.push_str(REDACTED);
    }
    out
}

fn is_sensitive_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    SENSITIVE_KEY_PARTS.iter().any(|part| key.contains(part))
}

fn is_token_symbol(c: char) -> bool {
    matches!(c, '+' | '/' | '=' | '_' | '-' | '%' | '~')
}

/// Whether `c` belongs to the base64, hex and URL-encoded alphabets.
fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || is_token_symbol(c)
}

/// Appends `text` to `out`, replacing each long run of token characters that looks like a key, signature, policy or
/// hash.
fn redact_opaque_runs(text: &str, out: &mut String) {
    let mut rest = text;
    while !rest.is_empty() {
        let in_run = rest.starts_with(is_token_char);
        let end = rest.find(|c: char| is_token_char(c) != in_run).unwrap_or(rest.len());
        let (piece, tail) = rest.split_at(end);

        let n_chars = piece.len();
        let is_opaque = in_run
            && (n_chars >= MIN_LONG_RUN_CHARS
                || (n_chars >= MIN_OPAQUE_RUN_CHARS
                    && (piece.contains(|c: char| c.is_ascii_digit() || is_token_symbol(c))
                        || !piece.contains(|c: char| c.is_ascii_lowercase()))));
        out.push_str(if is_opaque { REDACTED } else { piece });
        rest = tail;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn excerpt(body: &str) -> Option<String> {
        redacted_body_excerpt(body.as_bytes(), true)
    }

    #[test]
    fn test_plain_text_body_is_kept() {
        assert_eq!(
            excerpt("Auth failed: ParsingError: expected range header").as_deref(),
            Some("Auth failed: ParsingError: expected range header")
        );
        assert_eq!(
            excerpt("Auth failed: SignatureError: invalid key pair id\n").as_deref(),
            Some("Auth failed: SignatureError: invalid key pair id")
        );
        assert_eq!(excerpt("Range: bytes=0-1023 not allowed").as_deref(), Some("Range: bytes=0-1023 not allowed"));
        // A `<` that opens no tag does not hide the text after it.
        assert_eq!(excerpt("denied: 5 < 10 requests allowed").as_deref(), Some("denied: 5 < 10 requests allowed"));
        assert_eq!(excerpt("<b>denied</b>: 5 < 10").as_deref(), Some("denied : 5 < 10"));
    }

    #[test]
    fn test_empty_body_has_no_excerpt() {
        assert_eq!(excerpt(""), None);
        assert_eq!(excerpt(" \r\n\t"), None);
        assert_eq!(excerpt("<html><body></body></html>"), None);
    }

    #[test]
    fn test_s3_xml_error_keeps_only_code_and_message() {
        let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>SignatureDoesNotMatch</Code>\
            <Message>The request signature we calculated does not match the signature you provided.</Message>\
            <AWSAccessKeyId>AKIAIOSFODNN7EXAMPLE</AWSAccessKeyId>\
            <StringToSign>AWS4-HMAC-SHA256\n20261218T000000Z\n20261218/us-east-1/s3/aws4_request\n\
            7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972</StringToSign>\
            <SignatureProvided>fe5f80f77d5fa3beca038a248ff027d0445342fe2855ddc963176630326f1024</SignatureProvided>\
            <RequestId>4442587FB7D0A2F9</RequestId></Error>";
        assert_eq!(
            excerpt(body).as_deref(),
            Some(
                "SignatureDoesNotMatch: The request signature we calculated does not match the signature you provided."
            )
        );

        // Cut short anywhere, it still gives nothing but the code and the message, or the part of them it has.
        let message = "The request signature we calculated does not match the signature you provided.";
        for cut in 0..body.len() {
            let Some(redacted) = redacted_body_excerpt(&body.as_bytes()[..cut], false) else {
                continue;
            };
            let is_expected = redacted == "SignatureDoesNotMatch"
                || redacted
                    .strip_prefix("SignatureDoesNotMatch: ")
                    .is_some_and(|rest| message.starts_with(rest));
            assert!(is_expected, "cut at {cut}: {redacted}");
        }
    }

    #[test]
    fn test_markup_is_dropped_and_text_kept() {
        assert_eq!(
            excerpt("<html><head><title>403 Forbidden</title></head><body><h1>Blocked by policy</h1></body></html>")
                .as_deref(),
            Some("403 Forbidden Blocked by policy")
        );
    }

    #[test]
    fn test_signature_material_is_redacted_outside_s3_xml() {
        // An unknown XML error that echoes the request.
        let redacted = excerpt(
            "<Failure><Reason>bad signature</Reason><AccessKey>AKIAIOSFODNN7EXAMPLE</AccessKey>\
             <Sent>fe5f80f77d5fa3beca038a248ff027d0445342fe2855ddc963176630326f1024</Sent></Failure>",
        )
        .unwrap();
        assert_eq!(redacted, "bad signature [REDACTED] [REDACTED]");

        // A presigned URL: the query goes, and so does the hash in the path.
        let redacted = excerpt(
            "denied: https://cdn.example.com/xorbs/default/7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972\
             ?Policy=eyJTdGF0ZW1lbnQiOlt7fV19&Signature=abc~def&Key-Pair-Id=K2JCJMDEHXQW5F",
        )
        .unwrap();
        assert_eq!(redacted, "denied: https://cdn.example.[REDACTED]?[REDACTED]");

        // Bare query parameters, short enough to pass as words.
        let redacted = excerpt("rejected Signature=abc~def&Key-Pair-Id=K2JCJMDEHXQW5F&Expires=1797638400").unwrap();
        assert_eq!(redacted, "rejected Signature=[REDACTED]&Key-Pair-Id=[REDACTED]&Expires=1797638400");

        // Base64 with no '=' to mark a key, and a long run of letters only.
        assert_eq!(excerpt("got dGhpcyBpcyBhIHNpZ25hdHVyZQ+/ back").as_deref(), Some("got [REDACTED] back"));
        assert_eq!(excerpt(&"a".repeat(MIN_LONG_RUN_CHARS)).as_deref(), Some(REDACTED));
        assert_eq!(excerpt("SignatureDoesNotMatch").as_deref(), Some("SignatureDoesNotMatch"));

        // An access key id of capitals only, where the one above has a digit.
        assert_eq!(excerpt("key AKIAIOSFODNNSEXAMPLE denied").as_deref(), Some("key [REDACTED] denied"));

        // Base64 padded with `==` that happens to spell a sensitive key name ("KeY") is not a `key=value` pair,
        // whether or not it has a digit and whatever its length from 20 characters up.
        assert_eq!(
            excerpt("got dGhpcyBpcyBhKeYzaWduYXR1cmUgdGhhdCBpcyBsb25nZXIgdGhhbiBmb3J0eQ== back").as_deref(),
            Some("got [REDACTED] back")
        );
        assert_eq!(excerpt("got abcdefKeYghijklmnopqrstu== back").as_deref(), Some("got [REDACTED] back"));

        // Nor is a long opaque run before a real value a name.
        assert_eq!(
            excerpt("dGhpcyBpcyBhKeYzaWduYXR1cmU=abc X-Amz-Signature=abc").as_deref(),
            Some("[REDACTED]=[REDACTED] X-Amz-Signature=[REDACTED]")
        );
    }

    #[test]
    fn test_cut_off_body_drops_its_last_token_run() {
        // The first 12 characters of a signature, which whole would be redacted and cut short would pass as a word.
        let body = b"<Error><Sent>fe5f80f77d5f";
        assert_eq!(redacted_body_excerpt(body, true).as_deref(), Some("fe5f80f77d5f"));
        assert_eq!(redacted_body_excerpt(body, false), None);

        assert_eq!(
            redacted_body_excerpt(b"denied by policy: fe5f80f77d5f", false).as_deref(),
            Some("denied by policy:")
        );
        assert_eq!(redacted_body_excerpt(b"denied by policy. ", false).as_deref(), Some("denied by policy."));
        assert_eq!(redacted_body_excerpt(b"fe5f80f77d5f", false), None);

        // A tag the cut left open goes too, with its attributes; a whole body keeps a `<` that opens no tag.
        let body = b"<p>Forbidden</p><input name=\"csrf\" value=\"Zx9Qw3Lm7Tk2\" data-x=\"";
        assert_eq!(redacted_body_excerpt(body, false).as_deref(), Some("Forbidden"));
        assert_eq!(redacted_body_excerpt(b"<Error><Reason>denied</Reason><Sent", false).as_deref(), Some("denied"));
        assert_eq!(redacted_body_excerpt(b"denied: 5 < 10 ", true).as_deref(), Some("denied: 5 < 10"));
    }

    /// The response to a request served by [`serve_then_stall`], made without any proxy the environment sets.
    async fn get_then_stall(reply: Vec<u8>) -> Response {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        client.get(serve_then_stall(reply)).send().await.unwrap()
    }

    /// Serves one reply, written as given, on a local port and then keeps the connection open without sending more.
    /// Returns the URL to request.
    fn serve_then_stall(reply: Vec<u8>) -> String {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0; 1024]);
            stream.write_all(&reply).unwrap();
            std::thread::sleep(Duration::from_secs(10));
        });
        url
    }

    #[tokio::test]
    async fn test_stalled_body_is_given_up_on() {
        // 9 of the 100 bytes promised arrive. The timeout leaves a loaded machine time to deliver them.
        let reply = b"HTTP/1.1 403 Forbidden\r\nContent-Length: 100\r\n\r\ndenied fe".to_vec();
        let mut response = get_then_stall(reply).await;

        let start = std::time::Instant::now();
        let (body, is_complete) = read_body_prefix(&mut response, Duration::from_secs(1)).await;

        assert!(start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
        assert_eq!(body, b"denied fe");
        assert!(!is_complete);
        assert_eq!(redacted_body_excerpt(&body, is_complete).as_deref(), Some("denied"));
        assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn test_body_read_stops_at_the_cap() {
        let mut reply = b"HTTP/1.1 403 Forbidden\r\nContent-Length: 10000\r\n\r\n".to_vec();
        reply.extend_from_slice(&b"denied ".repeat(1000));
        let mut response = get_then_stall(reply).await;

        let (body, is_complete) = read_body_prefix(&mut response, Duration::from_secs(5)).await;

        assert_eq!(body.len(), MAX_BODY_READ_BYTES);
        assert!(!is_complete);
    }

    #[tokio::test]
    async fn test_whole_body_is_read() {
        let reply = b"HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\n\r\ndenied".to_vec();
        let mut response = get_then_stall(reply).await;

        assert_eq!(read_body_prefix(&mut response, Duration::from_secs(5)).await, (b"denied".to_vec(), true));
    }

    #[test]
    fn test_excerpt_is_capped_and_on_one_line() {
        let redacted = excerpt(&"denied\r\n".repeat(1000)).unwrap();
        assert_eq!(redacted.chars().count(), MAX_EXCERPT_CHARS + 3);
        assert!(redacted.ends_with("..."));
        assert!(!redacted.contains(['\r', '\n']));

        // Multi-byte text is cut on a character boundary.
        let redacted = excerpt(&"é".repeat(1000)).unwrap();
        assert_eq!(redacted.chars().count(), MAX_EXCERPT_CHARS + 3);

        // Bytes that are not UTF-8 are dropped.
        assert_eq!(redacted_body_excerpt(b"denied \xff\xfe", true).as_deref(), Some("denied"));

        // Nor do characters that reorder the text shown stay.
        assert_eq!(excerpt("denied\u{202e}dellac").as_deref(), Some("denied dellac"));
    }
}
