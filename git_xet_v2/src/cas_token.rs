//! Connects to a repository's CAS endpoint through the Hub's Xet token API.
use std::sync::Arc;

use git_extension_common::GitUrl;
use xet_client::ClientError;
use xet_client::cas_client::auth::AuthConfig;
use xet_client::cas_client::{Client, RemoteClient};
use xet_client::hub_client::{CredentialHelper, HubClient, HubClientTokenRefresher, Operation};
use xet_runtime::core::XetContext;

use crate::constants::HUB_ENDPOINT;

pub(crate) struct CasConnection {
    pub(crate) client: Arc<dyn Client>,
    pub(crate) endpoint: String,
    pub(crate) auth: Option<AuthConfig>,
}

/// Requests a CAS token for `operation` on `reference` (a branch name or full ref; the Hub defaults
/// to `main`) and returns a client for the CAS endpoint the Hub names, refreshing the token as needed.
/// The caller's credential decides whether this may prompt.
pub(crate) async fn connect(
    ctx: &XetContext,
    url: &GitUrl,
    reference: Option<String>,
    operation: Operation,
    credential: Arc<dyn CredentialHelper>,
    session_id: &str,
) -> Result<CasConnection, ClientError> {
    let hub = Arc::new(HubClient::new(
        ctx.clone(),
        &hub_endpoint(url).map_err(|e| ClientError::Other(e.to_string()))?,
        url.repo_info().map_err(|e| ClientError::Other(e.to_string()))?,
        reference,
        session_id,
        Some(credential),
        None,
    )?);
    let info = hub.get_cas_jwt(operation).await?;
    let auth = Some(AuthConfig {
        token: info.access_token,
        token_expiration: info.exp,
        token_refresher: Arc::new(HubClientTokenRefresher { operation, client: hub }),
    });
    let client = RemoteClient::new(ctx.clone(), &info.cas_url, &auth, session_id, false, None);
    Ok(CasConnection {
        client,
        endpoint: info.cas_url,
        auth,
    })
}

/// The endpoint of the Hub API for `url`'s repository. `hf.co`, which every SSH remote uses, redirects API requests to
/// `huggingface.co`, and `reqwest` drops the credentials when a redirect changes host, so it is replaced here.
fn hub_endpoint(url: &GitUrl) -> git_extension_common::Result<String> {
    let endpoint = url.to_derived_http_host_url()?;
    if url.host()?.eq_ignore_ascii_case("hf.co") {
        return Ok(HUB_ENDPOINT.to_owned());
    }
    Ok(endpoint)
}

#[cfg(test)]
mod tests {
    use super::hub_endpoint;

    #[test]
    fn hub_endpoint_skips_the_hf_co_redirect() -> anyhow::Result<()> {
        for (remote, expected) in [
            ("git@hf.co:user/repo", "https://huggingface.co"),
            ("ssh://git@hf.co/datasets/user/repo", "https://huggingface.co"),
            ("https://hf.co/user/repo", "https://huggingface.co"),
            ("https://huggingface.co/user/repo", "https://huggingface.co"),
            ("https://hub-ci.huggingface.co/user/repo", "https://hub-ci.huggingface.co"),
            ("http://localhost:5564/user/repo", "http://localhost:5564"),
        ] {
            assert_eq!(hub_endpoint(&remote.parse()?)?, expected, "{remote}");
        }
        Ok(())
    }
}
