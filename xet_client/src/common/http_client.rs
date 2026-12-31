use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use http::{Extensions, HeaderMap, StatusCode};
use reqwest::header::{AUTHORIZATION, COOKIE, HeaderValue, SET_COOKIE};
use reqwest::{Error as ReqwestError, Request, Response};
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware, Middleware, Next};
use tokio::sync::Mutex;
use tracing::{Instrument, info, info_span, warn};
use xet_runtime::config::XetConfig;
use xet_runtime::core::XetContext;
use xet_runtime::error_printer::{ErrorPrinter, OptionPrinter};

use crate::cas_client::auth::{AuthConfig, TokenProvider};
use crate::cas_types::{REQUEST_ID_HEADER, SESSION_ID_HEADER};
use crate::error::{ClientError, Result};

/// Middleware that rewrites https:// URLs to http:// when using Unix socket.
/// This allows the proxy to parse plain HTTP and upgrade to HTTPS when forwarding.
#[cfg(unix)]
struct HttpsToHttpMiddleware;

#[cfg(unix)]
#[async_trait::async_trait]
impl Middleware for HttpsToHttpMiddleware {
    async fn handle(
        &self,
        mut req: Request,
        extensions: &mut Extensions,
        next: Next<'_>,
    ) -> std::result::Result<Response, reqwest_middleware::Error> {
        let url = req.url_mut();
        if url.scheme() == "https" {
            let original_scheme = url.scheme().to_string();
            url.set_scheme("http").ok();
            info!(original_scheme, new_scheme = "http", url = %url_without_query(url), "Rewriting URL scheme for Unix socket proxy");
        }
        next.run(req, extensions).await
    }
}

/// Returns the URL without its query so presigned URL signatures are not logged.
#[cfg(unix)]
fn url_without_query(url: &reqwest::Url) -> reqwest::Url {
    let mut url = url.clone();
    url.set_query(None);
    url
}

/// Removes the query from the error's URL so presigned URL signatures are not logged.
pub(crate) fn strip_url_query(mut err: ReqwestError) -> ReqwestError {
    if let Some(url) = err.url_mut() {
        url.set_query(None);
    }
    err
}

/// Utility to redact sensitive headers from a HeaderMap before logging
fn redact_headers(headers: &HeaderMap) -> HeaderMap {
    let mut sanitized_headers = headers.clone();
    let sensitive_keys = vec![AUTHORIZATION, COOKIE, SET_COOKIE];

    for key in sensitive_keys {
        if sanitized_headers.contains_key(&key) {
            sanitized_headers.insert(key, "[REDACTED]".parse().unwrap());
        }
    }
    sanitized_headers
}

/// Produces a stable hash tag for `custom_headers` that can be included in the
/// client cache key.  Header names are sorted for order-independence.  Values are
/// hashed rather than included verbatim to avoid persisting auth tokens (e.g.
/// `Authorization: Bearer …`) as plaintext in a long-lived map key.
fn headers_tag(headers: Option<&HeaderMap>) -> String {
    let Some(headers) = headers else {
        return String::new();
    };
    let mut pairs: Vec<(&str, &[u8])> = headers.iter().map(|(k, v)| (k.as_str(), v.as_bytes())).collect();
    pairs.sort_by_key(|(k, _)| *k);
    let mut hasher = DefaultHasher::new();
    pairs.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// Adds the CA certificates named by `SSL_CERT_FILE` and `SSL_CERT_DIR` to the trusted roots.
///
/// The rustls backend verifies certificates with `rustls-platform-verifier`. On Linux and other
/// Unix systems that verifier loads these variables itself, through `rustls-native-certs`. On macOS
/// and Windows it consults only the system trust store, so a CA trusted only through
/// `SSL_CERT_FILE`, such as that of a TLS-inspecting proxy, was rejected there. Certificates added
/// here are trusted in addition to the system store, not instead of it.
#[cfg(not(target_family = "wasm"))]
fn with_env_root_certs(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    #[cfg(all(
        any(target_vendor = "apple", windows),
        any(
            feature = "rustls-tls",
            feature = "rustls-no-provider",
            feature = "native-tls",
            feature = "native-tls-vendored"
        )
    ))]
    {
        let certs = env_root_certs::from_env();
        if !certs.is_empty() {
            return builder.tls_certs_merge(certs.iter().cloned());
        }
    }
    builder
}

/// Loading of CA certificates from `SSL_CERT_FILE` / `SSL_CERT_DIR`. Compiled on every platform with
/// a TLS backend so that it is tested everywhere; only used where the verifier ignores the variables.
#[cfg(all(
    not(target_family = "wasm"),
    any(
        feature = "rustls-tls",
        feature = "rustls-no-provider",
        feature = "native-tls",
        feature = "native-tls-vendored"
    )
))]
#[cfg_attr(not(any(target_vendor = "apple", windows)), allow(dead_code))]
mod env_root_certs {
    use std::collections::HashSet;
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    use tracing::{info, warn};

    /// The certificates named by `SSL_CERT_FILE` and `SSL_CERT_DIR`, read once per process.
    pub(super) fn from_env() -> &'static [reqwest::Certificate] {
        static CERTS: std::sync::OnceLock<Vec<reqwest::Certificate>> = std::sync::OnceLock::new();
        CERTS.get_or_init(|| {
            let certs = load(std::env::var_os("SSL_CERT_FILE"), std::env::var_os("SSL_CERT_DIR"));
            if !certs.is_empty() {
                info!(count = certs.len(), "Trusting CA certificates from SSL_CERT_FILE / SSL_CERT_DIR");
            }
            certs
        })
    }

    /// Reads the certificates in `cert_file` and in the files of each directory listed in
    /// `cert_dir` (separated like `PATH`). Unreadable or unparsable files are logged and skipped.
    /// A file reached through several paths, such as the links `openssl rehash` creates, is read once.
    pub(super) fn load(cert_file: Option<OsString>, cert_dir: Option<OsString>) -> Vec<reqwest::Certificate> {
        let mut paths: Vec<PathBuf> = Vec::new();
        if let Some(file) = cert_file.filter(|f| !f.is_empty()) {
            paths.push(file.into());
        }
        if let Some(dirs) = cert_dir.filter(|d| !d.is_empty()) {
            for dir in std::env::split_paths(&dirs) {
                match std::fs::read_dir(&dir) {
                    Ok(entries) => {
                        let mut files: Vec<PathBuf> = entries
                            .filter_map(|e| e.ok())
                            .map(|e| e.path())
                            .filter(|p| p.is_file())
                            .collect();
                        files.sort();
                        paths.extend(files);
                    },
                    Err(e) => warn!(dir = %dir.display(), error = %e, "Cannot read SSL_CERT_DIR directory"),
                }
            }
        }
        let mut seen = HashSet::new();
        paths
            .iter()
            .filter(|p| seen.insert(std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())))
            .flat_map(|p| load_file(p))
            .collect()
    }

    fn load_file(path: &Path) -> Vec<reqwest::Certificate> {
        let pem = match std::fs::read(path) {
            Ok(pem) => pem,
            Err(e) => {
                warn!(path = %path.display(), error = %e, "Cannot read CA certificate file");
                return Vec::new();
            },
        };
        match reqwest::Certificate::from_pem_bundle(&pem) {
            Ok(certs) => certs,
            Err(e) => {
                warn!(path = %path.display(), error = %e, "Cannot parse CA certificate file");
                Vec::new()
            },
        }
    }
}

#[allow(unused_variables)]
#[cfg(not(target_family = "wasm"))]
fn reqwest_client_raw(
    config: &XetConfig,
    unix_socket_path: Option<&str>,
    custom_headers: Option<Arc<HeaderMap>>,
) -> std::result::Result<reqwest::Client, reqwest::Error> {
    let socket_path = unix_socket_path
        .map(|s| s.to_string())
        .or_else(|| config.client.unix_socket_path.clone());

    let socket_path_for_builder = socket_path.clone();
    let custom_headers_for_client = custom_headers.clone();
    let client_cfg = &config.client;
    let mut builder = reqwest::Client::builder()
        .pool_idle_timeout(client_cfg.idle_connection_timeout)
        .pool_max_idle_per_host(client_cfg.max_idle_connections)
        .connect_timeout(client_cfg.connect_timeout)
        .read_timeout(client_cfg.read_timeout)
        .http1_only();
    builder = with_env_root_certs(builder);

    #[cfg(unix)]
    if let Some(ref path) = socket_path_for_builder {
        builder = builder.unix_socket(path.clone());
    }

    if let Some(headers) = custom_headers_for_client {
        builder = builder.default_headers((*headers).clone());
    }

    builder.build()
}

/// Creates a reqwest client with no read_timeout. Used for shard uploads where server-side
/// processing time is unbounded and would otherwise be killed by the global read_timeout.
/// Not cached — uses a separate connection pool from the main client.
#[cfg(not(target_family = "wasm"))]
#[allow(unused_variables)]
fn reqwest_client_no_read_timeout(
    config: &XetConfig,
    unix_socket_path: Option<&str>,
    custom_headers: Option<Arc<HeaderMap>>,
) -> Result<reqwest::Client> {
    let socket_path = unix_socket_path
        .map(|s| s.to_string())
        .or_else(|| config.client.unix_socket_path.clone());

    let client_cfg = &config.client;
    let mut builder = reqwest::Client::builder()
        .pool_idle_timeout(client_cfg.idle_connection_timeout)
        .pool_max_idle_per_host(client_cfg.max_idle_connections)
        .connect_timeout(client_cfg.connect_timeout)
        .http1_only();
    builder = with_env_root_certs(builder);

    #[cfg(unix)]
    if let Some(ref path) = socket_path {
        builder = builder.unix_socket(path.clone());
    }

    if let Some(headers) = custom_headers {
        builder = builder.default_headers((*headers).clone());
    }

    let client = builder.build()?;

    info!(
        connect_timeout=?client_cfg.connect_timeout,
        "No-read-timeout HTTP client configured (for shard uploads)"
    );

    Ok(client)
}

#[cfg(target_family = "wasm")]
fn reqwest_client_raw(
    _config: &XetConfig,
    _unix_socket_path: Option<&str>,
    custom_headers: Option<Arc<HeaderMap>>,
) -> std::result::Result<reqwest::Client, reqwest::Error> {
    let mut builder = reqwest::Client::builder();
    if let Some(custom_headers) = custom_headers {
        builder = builder.default_headers((*custom_headers).clone());
    }
    builder.build()
}

/// Builds authenticated HTTP Client to talk to CAS.
#[allow(unused_mut)]
pub fn build_auth_http_client(
    ctx: &XetContext,
    auth_config: &Option<AuthConfig>,
    session_id: &str,
    unix_socket_path: Option<&str>,
    custom_headers: Option<Arc<HeaderMap>>,
) -> Result<ClientWithMiddleware> {
    let auth_middleware = auth_config.as_ref().map(AuthMiddleware::from).info_none("CAS auth disabled");
    let logging_middleware = Some(LoggingMiddleware);
    let session_middleware = (!session_id.is_empty()).then(|| SessionMiddleware(session_id.to_owned()));

    let config_arc = ctx.config.clone();
    let unix_owned = unix_socket_path.map(|s| s.to_string());
    let custom_for_client = custom_headers.clone();
    let socket_path = unix_socket_path
        .map(|s| s.to_string())
        .or_else(|| config_arc.client.unix_socket_path.clone());
    let tag = format!("{}|{}", socket_path.as_deref().unwrap_or("tcp"), headers_tag(custom_headers.as_deref()));

    let raw_client = ctx.common.get_or_create_reqwest_client(tag, move || {
        reqwest_client_raw(config_arc.as_ref(), unix_owned.as_deref(), custom_for_client)
    })?;

    if socket_path.is_some() {
        info!(socket_path=?socket_path, "HTTP client configured with Unix socket");
    } else {
        let client_cfg = &ctx.config.client;
        let custom_headers_log = custom_headers.as_deref().map(redact_headers);
        info!(
            idle_timeout=?client_cfg.idle_connection_timeout,
            max_idle_connections=client_cfg.max_idle_connections,
            custom_headers=?custom_headers_log,
            "HTTP client configured"
        );
    }

    let mut builder = ClientBuilder::new(raw_client);

    #[cfg(unix)]
    if unix_socket_path.is_some() {
        builder = builder.with(HttpsToHttpMiddleware);
    }

    Ok(builder
        .maybe_with(auth_middleware)
        .maybe_with(logging_middleware)
        .maybe_with(session_middleware)
        .build())
}

/// Builds an authenticated HTTP Client with no read_timeout.
///
/// All other settings (connect timeout, pool config, middleware) are identical
/// to the standard client. Used for shard uploads where server-side processing time
/// scales with file entry count and can exceed the global read_timeout.
#[cfg(not(target_family = "wasm"))]
#[allow(unused_mut)]
pub fn build_auth_http_client_no_read_timeout(
    ctx: &XetContext,
    auth_config: &Option<AuthConfig>,
    session_id: &str,
    unix_socket_path: Option<&str>,
    custom_headers: Option<Arc<HeaderMap>>,
) -> Result<ClientWithMiddleware> {
    let auth_middleware = auth_config.as_ref().map(AuthMiddleware::from).info_none("CAS auth disabled");
    let logging_middleware = Some(LoggingMiddleware);
    let session_middleware = (!session_id.is_empty()).then(|| SessionMiddleware(session_id.to_owned()));

    let raw_client = reqwest_client_no_read_timeout(ctx.config.as_ref(), unix_socket_path, custom_headers)?;
    let mut builder = ClientBuilder::new(raw_client);

    #[cfg(unix)]
    if unix_socket_path.is_some() {
        builder = builder.with(HttpsToHttpMiddleware);
    }

    Ok(builder
        .maybe_with(auth_middleware)
        .maybe_with(logging_middleware)
        .maybe_with(session_middleware)
        .build())
}

/// Builds HTTP Client to talk to CAS.
pub fn build_http_client(
    ctx: &XetContext,
    session_id: &str,
    unix_socket_path: Option<&str>,
    custom_headers: Option<Arc<HeaderMap>>,
) -> Result<ClientWithMiddleware> {
    build_auth_http_client(ctx, &None, session_id, unix_socket_path, custom_headers)
}

/// Helper trait to allow the reqwest_middleware client to optionally add a middleware.
trait OptionalMiddleware {
    fn maybe_with<M: Middleware>(self, middleware: Option<M>) -> Self;
}

impl OptionalMiddleware for ClientBuilder {
    fn maybe_with<M: Middleware>(self, middleware: Option<M>) -> Self {
        match middleware {
            Some(m) => self.with(m),
            None => self,
        }
    }
}

#[derive(Copy, Clone)]
pub struct Api(pub &'static str);

/// Adds logging middleware that logs requests and responses.
pub struct LoggingMiddleware;

#[cfg_attr(not(target_family = "wasm"), async_trait::async_trait)]
#[cfg_attr(target_family = "wasm", async_trait::async_trait(?Send))]
impl Middleware for LoggingMiddleware {
    async fn handle(
        &self,
        req: Request,
        extensions: &mut http::Extensions,
        next: Next<'_>,
    ) -> reqwest_middleware::Result<Response> {
        let api = extensions.get::<Api>().map(|a| a.0);
        next.run(req, extensions)
            .instrument(info_span!("client::request", api))
            .await
            .inspect(|res| {
                let status_code = res.status().as_u16();
                let request_id = request_id_from_response(res);
                info!(request_id, status_code, "Received CAS response");
            })
            .map_err(|err| match err {
                reqwest_middleware::Error::Reqwest(e) => reqwest_middleware::Error::Reqwest(strip_url_query(e)),
                other => other,
            })
            .inspect_err(|err| {
                warn!(?err, "Request error");
            })
    }
}

/// AuthMiddleware is a thread-safe middleware that adds a CAS auth token to outbound requests.
/// If the token it holds is expired, it will automatically be refreshed.
pub struct AuthMiddleware {
    token_provider: Arc<Mutex<TokenProvider>>,
}

impl AuthMiddleware {
    /// Fetches a token from our TokenProvider. This locks the TokenProvider as we might need
    /// to refresh the token if it has expired.
    ///
    /// In the common case, this lock is held only to read the underlying token stored
    /// in memory. However, in the event of an expired token (e.g. once every 15 min),
    /// we will need to hold the lock while making a call to refresh the token
    /// (e.g. to a remote service). During this time, no other CAS requests can proceed
    /// from this client until the token has been fetched. This is expected/ok since we
    /// don't have a valid token and thus any calls would fail.
    async fn get_token(&self) -> Result<String> {
        let mut provider = self.token_provider.lock().await;
        provider.get_valid_token().await.map_err(|err| {
            warn!(?err, "Token refresh failed");
            ClientError::AuthError(err)
        })
    }
}

impl From<&AuthConfig> for AuthMiddleware {
    fn from(cfg: &AuthConfig) -> Self {
        Self {
            token_provider: Arc::new(Mutex::new(TokenProvider::new(cfg))),
        }
    }
}

#[cfg_attr(not(target_family = "wasm"), async_trait::async_trait)]
#[cfg_attr(target_family = "wasm", async_trait::async_trait(?Send))]
impl Middleware for AuthMiddleware {
    async fn handle(
        &self,
        mut req: Request,
        extensions: &mut http::Extensions,
        next: Next<'_>,
    ) -> reqwest_middleware::Result<Response> {
        let token = self.get_token().await.map_err(reqwest_middleware::Error::middleware)?;

        let headers = req.headers_mut();
        headers.insert(AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {token}")).unwrap());
        next.run(req, extensions).await
    }
}

pub struct SessionMiddleware(String);

// WASM compatibility; note the use of the pattern:
//
// #[cfg_attr(not(target_family = "wasm"), async_trait::async_trait)]
// #[cfg_attr(target_family = "wasm", async_trait::async_trait(?Send))]
// instead of just #[async_trait::async_trait]
// this makes the use of the async_trait wasm compatible to not enforce `Send` bounds when
// compiling for wasm, while those Send bounds are useful in non-wasm mode.

#[cfg_attr(not(target_family = "wasm"), async_trait::async_trait)]
#[cfg_attr(target_family = "wasm", async_trait::async_trait(?Send))]
impl Middleware for SessionMiddleware {
    async fn handle(
        &self,
        mut req: Request,
        extensions: &mut Extensions,
        next: Next<'_>,
    ) -> reqwest_middleware::Result<Response> {
        req.headers_mut()
            .insert(SESSION_ID_HEADER, HeaderValue::from_str(&self.0).unwrap());
        next.run(req, extensions).await
    }
}

/// Helper trait to log the different types of errors that come back from a request to CAS,
/// transforming the implementation into some new error type.
pub trait ResponseErrorLogger<T> {
    fn process_error(self, api: &str) -> T;
}

/// Add ResponseErrorLogger to Result<Response> for our requests.
/// This logs an error if one occurred before receiving a response or
/// if the status code indicates a failure.
/// As a result of these checks, the response is also transformed into a
/// crate::error::Result instead of the raw reqwest_middleware::Result.
impl ResponseErrorLogger<Result<Response>> for reqwest_middleware::Result<Response> {
    fn process_error(self, api: &str) -> Result<Response> {
        let res = self.map_err(ClientError::from).log_error(format!("error invoking {api} api"))?;
        let request_id = request_id_from_response(&res);
        let error_message = format!("{api} api failed: request id: {request_id}");
        let status = res.status();
        let res = res.error_for_status().map_err(ClientError::from);
        match (api, status) {
            ("get_reconstruction", StatusCode::RANGE_NOT_SATISFIABLE) => res.debug_error(&error_message),
            // not all status codes mean fatal error
            _ => res.info_error(&error_message),
        }
    }
}

pub fn request_id_from_response(res: &Response) -> &str {
    res.headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|h| h.to_str().ok())
        .unwrap_or_default()
}

#[cfg(test)]
#[cfg(not(target_family = "wasm"))]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn test_url_without_query_drops_query() {
        let url = reqwest::Url::parse("https://example.com/xorb?X-Amz-Credential=abc&X-Amz-Signature=secret").unwrap();
        let stripped = url_without_query(&url);
        assert_eq!(stripped.as_str(), "https://example.com/xorb");
        assert!(url.query().is_some());
    }

    #[tokio::test]
    async fn test_strip_url_query_removes_query_from_error_debug() {
        let err = reqwest::Client::new()
            .get("http://127.0.0.1:1/xorb?X-Amz-Signature=secret")
            .send()
            .await
            .unwrap_err();
        assert!(format!("{err:?}").contains("X-Amz-Signature=secret"));

        let err = strip_url_query(err);
        let debug = format!("{err:?}");
        assert!(!debug.contains("X-Amz-Signature"), "{debug}");
        assert!(debug.contains("/xorb"));
    }

    #[cfg(unix)]
    mod uds_tests {
        use super::*;

        #[tokio::test]
        async fn test_https_to_http_middleware_rewrites_https() {
            let _middleware = HttpsToHttpMiddleware;

            let client = reqwest::Client::new();
            let mut test_request = client.get("https://example.com/api/data").build().unwrap();

            let url = test_request.url_mut();
            assert_eq!(url.scheme(), "https");

            if url.scheme() == "https" {
                url.set_scheme("http").ok();
            }

            assert_eq!(test_request.url().scheme(), "http");
            assert_eq!(test_request.url().host_str(), Some("example.com"));
            assert_eq!(test_request.url().path(), "/api/data");
        }

        #[tokio::test]
        async fn test_https_to_http_middleware_preserves_http() {
            let client = reqwest::Client::new();
            let mut test_request = client.get("http://example.com/api/data").build().unwrap();

            let url = test_request.url_mut();
            let original_scheme = url.scheme().to_string();

            if url.scheme() == "https" {
                url.set_scheme("http").ok();
            }

            assert_eq!(test_request.url().scheme(), "http");
            assert_eq!(original_scheme, "http");
        }

        #[tokio::test]
        async fn test_https_to_http_middleware_preserves_url_components() {
            let client = reqwest::Client::new();
            let mut test_request = client
                .get("https://example.com:8443/path/to/resource?query=value&foo=bar")
                .build()
                .unwrap();

            let url = test_request.url_mut();
            if url.scheme() == "https" {
                url.set_scheme("http").ok();
            }

            assert_eq!(test_request.url().scheme(), "http");
            assert_eq!(test_request.url().host_str(), Some("example.com"));
            assert_eq!(test_request.url().port(), Some(8443));
            assert_eq!(test_request.url().path(), "/path/to/resource");
            assert_eq!(test_request.url().query(), Some("query=value&foo=bar"));
        }
    }

    #[test]
    fn test_build_http_client_without_uds() {
        let ctx = XetContext::default().expect("xet context");
        let result = build_http_client(&ctx, "test-session", None, None);
        assert!(result.is_ok());
    }

    #[cfg(any(
        feature = "rustls-tls",
        feature = "rustls-no-provider",
        feature = "native-tls",
        feature = "native-tls-vendored"
    ))]
    mod env_root_certs_tests {
        use std::ffi::OsString;

        use super::super::env_root_certs::load;

        const TEST_CA: &str = "\
-----BEGIN CERTIFICATE-----
MIIBjjCCATOgAwIBAgIUBE67j1quZVeniO3Iwbq+tK7Vf3kwCgYIKoZIzj0EAwIw
GzEZMBcGA1UEAwwQeGV0LWNvcmUgdGVzdCBDQTAgFw0yNjEyMTYwNzU1MjRaGA8y
MTI2MTEyMjA3NTUyNFowGzEZMBcGA1UEAwwQeGV0LWNvcmUgdGVzdCBDQTBZMBMG
ByqGSM49AgEGCCqGSM49AwEHA0IABKKjgh88rTmj5+EQTIDq83YVSih5THKJYOu4
mbzUyKfQOOXmywuMcEPDmBKx4DrPS4SLm7Y2os6lDHZ9UtixWdWjUzBRMB0GA1Ud
DgQWBBTqaH9mUn7PU8+V4bOKbujF18hu5TAfBgNVHSMEGDAWgBTqaH9mUn7PU8+V
4bOKbujF18hu5TAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0kAMEYCIQDo
EJuqbEyEd76QOqMETBFkynEnYXg0awLgKP8GIswglAIhALC6j0OYygXfe3QgVOcx
hu2vhOhsasqwAPCag8ENB6B1
-----END CERTIFICATE-----
";

        #[test]
        fn test_unset_or_empty_loads_nothing() {
            assert!(load(None, None).is_empty());
            assert!(load(Some(OsString::new()), Some(OsString::new())).is_empty());
        }

        #[test]
        fn test_cert_file_bundle() {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("bundle.pem");
            std::fs::write(&file, format!("{TEST_CA}\n{TEST_CA}")).unwrap();
            assert_eq!(load(Some(file.into()), None).len(), 2);
        }

        #[test]
        fn test_missing_or_invalid_files_are_skipped() {
            let dir = tempfile::tempdir().unwrap();
            assert!(load(Some(dir.path().join("missing.pem").into()), None).is_empty());

            let junk = dir.path().join("junk.pem");
            std::fs::write(&junk, "-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n").unwrap();
            assert!(load(Some(junk.into()), None).is_empty());
        }

        #[test]
        fn test_cert_dirs() {
            let a = tempfile::tempdir().unwrap();
            let b = tempfile::tempdir().unwrap();
            std::fs::write(a.path().join("ca.pem"), TEST_CA).unwrap();
            std::fs::write(a.path().join("README"), "not a certificate").unwrap();
            std::fs::create_dir(a.path().join("subdir")).unwrap();
            std::fs::write(b.path().join("ca.crt"), TEST_CA).unwrap();
            let missing = a.path().join("missing");

            let dirs = std::env::join_paths([a.path(), missing.as_path(), b.path()]).unwrap();
            assert_eq!(load(None, Some(dirs)).len(), 2);
        }

        #[test]
        fn test_cert_file_and_dir_combined() {
            let file_dir = tempfile::tempdir().unwrap();
            let file = file_dir.path().join("ca.pem");
            std::fs::write(&file, TEST_CA).unwrap();
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("ca.pem"), TEST_CA).unwrap();
            let certs = load(Some(file.into()), Some(dir.path().as_os_str().to_owned()));
            assert_eq!(certs.len(), 2);
        }

        #[cfg(unix)]
        #[test]
        fn test_file_reached_through_several_paths_is_read_once() {
            // Layout made by `openssl rehash`: the certificate and a hash-named link to it.
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("ca.pem");
            std::fs::write(&file, TEST_CA).unwrap();
            std::os::unix::fs::symlink(&file, dir.path().join("0a1b2c3d.0")).unwrap();

            assert_eq!(load(None, Some(dir.path().as_os_str().to_owned())).len(), 1);
            assert_eq!(load(Some(file.clone().into()), Some(dir.path().as_os_str().to_owned())).len(), 1);
        }
    }

    mod shard_upload_client_tests {
        use super::*;

        #[test]
        fn test_build_no_read_timeout_succeeds() {
            let ctx = XetContext::default().expect("xet context");
            let result = build_auth_http_client_no_read_timeout(&ctx, &None, "test-session", None, None);
            assert!(result.is_ok());
        }

        #[test]
        fn test_build_no_read_timeout_with_empty_session_id() {
            let ctx = XetContext::default().expect("xet context");
            let result = build_auth_http_client_no_read_timeout(&ctx, &None, "", None, None);
            assert!(result.is_ok());
        }

        #[test]
        fn test_build_no_read_timeout_with_custom_headers() {
            let ctx = XetContext::default().expect("xet context");
            let mut headers = HeaderMap::new();
            headers.insert("X-Custom-Header", HeaderValue::from_static("test-value"));
            headers.insert(reqwest::header::USER_AGENT, HeaderValue::from_static("test-agent/1.0"));

            let result =
                build_auth_http_client_no_read_timeout(&ctx, &None, "test-session", None, Some(Arc::new(headers)));
            assert!(result.is_ok());
        }

        #[test]
        fn test_no_read_timeout_client_is_distinct_from_standard_client() {
            let ctx = XetContext::default().expect("xet context");
            let standard = build_auth_http_client(&ctx, &None, "test-session", None, None).unwrap();
            let no_timeout = build_auth_http_client_no_read_timeout(&ctx, &None, "test-session", None, None).unwrap();

            assert_ne!(
                format!("{:p}", &standard),
                format!("{:p}", &no_timeout),
                "Standard and no-timeout clients should be distinct instances"
            );
        }
    }
}
