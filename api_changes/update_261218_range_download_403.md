This update changes how a range download (`RemoteClient::get_file_term_data`, API tag `s3::get_range`) handles a 403 (Forbidden) from a presigned URL. No types or signatures changed.

What changed
- A range download that fails with 403 still returns `ClientError::ReqwestError`, but when the reply had a body, the error's second field (the URL without its query) is followed by `, server response: ` and a redacted excerpt of the body, at most 256 characters. The error text becomes `Request error: HTTP status client error (403 Forbidden), domain: {url}, server response: {excerpt}`. Its status, `XetError` category and telemetry class are unchanged.
- New config value `client.max_refreshed_url_403s` (`HF_XET_CLIENT_MAX_REFRESHED_URL_403S`, default 2). A 403 still refreshes the URL and retries, but after this many 403 replies in a row on refreshed URLs the range fails at once instead of using up `retry_max_attempts`. With the defaults that is 3 requests with at most about 12 s of backoff between them, where it was 6 requests over as long as 6 minutes. Values below 1 count as 1; a value above `retry_max_attempts` restores the old behavior.
- Each 403 on a range download is logged with the excerpt: at INFO for the first, at WARN once the URL has been refreshed.
- On wasm the body is not read: the log lines show `(no response body)` and the error has no suffix. The limit and the log levels apply there too.
- Reading the body for the excerpt stops at 4096 bytes or after 5 seconds, whichever comes first, so a 403 whose body stalls adds up to 5 seconds to its attempt.

Why this matters
- A 403 that a fresh URL cannot fix, such as a CDN misconfiguration, looked like a hang of minutes per range, and the server's reason was dropped (#956).

Migration
- None needed. Code that parses the second field of `ClientError::ReqwestError` as a URL should expect the suffix on a 403 from a range download.
