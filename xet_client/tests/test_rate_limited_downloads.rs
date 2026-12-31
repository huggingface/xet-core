#![cfg(feature = "simulation")]
//! Adaptive concurrency against a server that answers 429 with a Retry-After above a request limit, as a CDN edge does.
//!
//! The real download client, with its default configuration, downloads from a [`LocalTestServer`].  Time is simulated,
//! so minutes of downloading take seconds; see [`run_clock`].

use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until};
use xet_client::cas_client::adaptive_concurrency::download_controller;
use xet_client::cas_client::simulation::local_server::ServerLatencyProfile;
use xet_client::cas_client::{Client, ClientTestingUtils, LocalTestServerBuilder, RemoteClient, URLProvider};
use xet_client::cas_types::HttpRange;
use xet_client::error::Result;
use xet_runtime::config::XetConfig;
use xet_runtime::core::XetContext;

/// The size of every download, about 1.1 MB when compressed.
const N_CHUNKS: u64 = 24;
const CHUNK_SIZE: usize = 64 * 1024;
/// Downloads that are always waiting to run: more than the 64 that adaptive concurrency allows by default.
const N_WORKERS: usize = 80;

/// With 8 downloads at once, each takes about 2.5 s on this link, and 25 s on the slow one.
const FAST_LINK: u64 = 3_700_000;
const SLOW_LINK: u64 = 370_000;

#[derive(Clone)]
struct TermUrl {
    url: String,
    range: HttpRange,
}

#[async_trait::async_trait]
impl URLProvider for TermUrl {
    async fn retrieve_url(&self) -> Result<(String, Vec<HttpRange>)> {
        Ok((self.url.clone(), vec![self.range]))
    }

    async fn refresh_url(&self) -> Result<()> {
        Ok(())
    }
}

struct Scenario {
    link_bytes_per_sec: u64,
    /// Number of downloads in progress above which the server answers 429 with Retry-After: 5.
    limit: Option<u64>,
    /// When the server stops answering 429, if it does.
    limit_ends_at_secs: Option<u64>,
    duration_secs: u64,
}

struct Outcome {
    /// Number of 429s.
    n_refused: u64,
    /// The controller's concurrency at the end of each second.
    concurrency: Vec<usize>,
}

/// Runs a scenario on its own simulated clock.  Panics if a download fails, that is, if its retries run out.
fn simulate(scenario: Scenario) -> Outcome {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::spawn(run_clock());
        download(scenario).await
    })
}

/// Advances the paused clock, at up to 100 times real time.
///
/// Left alone, tokio advances a paused clock to the next timer as soon as every task is waiting, even when they wait
/// for data that the kernel is still passing from one local socket to another.
async fn run_clock() {
    loop {
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_micros(50) {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_millis(5)).await;
    }
}

async fn download(scenario: Scenario) -> Outcome {
    let server = LocalTestServerBuilder::new().start().await;
    let file = server
        .client()
        .upload_random_file(&[(1, (0, N_CHUNKS))], CHUNK_SIZE)
        .await
        .unwrap();

    let ctx = XetContext::from_external(tokio::runtime::Handle::current(), XetConfig::new());
    let client = RemoteClient::new(ctx.clone(), server.http_endpoint(), &None, "test-session", false, None);
    let controller = download_controller(&ctx, server.http_endpoint());

    let reconstruction = client.get_reconstruction(&file.file_hash, None).await.unwrap().unwrap();
    let fetch = &reconstruction.xorbs.values().next().unwrap()[0];
    let term_url = TermUrl {
        url: fetch.url.clone(),
        range: fetch.ranges[0].bytes,
    };

    let profile = ServerLatencyProfile {
        term_download_bytes_per_sec: Some(scenario.link_bytes_per_sec),
        connection_degradation_threshold: scenario.limit,
        congestion_error_rate: Some(1.0),
        congestion_retry_after_secs: Some(5),
        ..Default::default()
    };
    server.set_server_latency_profile(profile).await.unwrap();

    let start = Instant::now();
    let mut workers = JoinSet::new();
    for _ in 0..N_WORKERS {
        let (client, term_url) = (client.clone(), term_url.clone());
        workers.spawn(async move {
            loop {
                let permit = client.acquire_download_permit().await.unwrap();
                client
                    .get_file_term_data(Box::new(term_url.clone()), permit, None, None)
                    .await
                    .unwrap();
            }
        });
    }

    let mut concurrency = Vec::new();
    for second in 0..scenario.duration_secs {
        if scenario.limit_ends_at_secs == Some(second) {
            let profile = ServerLatencyProfile {
                congestion_error_rate: Some(0.0),
                ..Default::default()
            };
            server.set_server_latency_profile(profile).await.unwrap();
        }
        sleep_until(start + Duration::from_secs(second + 1)).await;
        concurrency.push(controller.total_permits());
        if let Some(Err(e)) = workers.try_join_next() {
            panic!("a download failed: {e}");
        }
    }

    let n_refused = server.congestion_errors();
    println!("{n_refused} 429s in {} s; concurrency each second: {concurrency:?}", scenario.duration_secs);
    Outcome { n_refused, concurrency }
}

/// Checks that after the first minute, concurrency stays close to a limit of 8 instead of climbing away from it or
/// collapsing.
fn assert_concurrency_stays_near_8(outcome: &Outcome) {
    for (second, concurrency) in outcome.concurrency.iter().enumerate().skip(60) {
        assert!((4..=12).contains(concurrency), "concurrency was {concurrency} at {second} s");
    }
}

/// When downloads are short, twice their predicted time is a short hold as well.  The minimum hold keeps 429s down to 6
/// a minute; without it there are about 15.
#[test]
#[cfg_attr(feature = "smoke-test", ignore)]
fn test_request_limit_on_a_fast_link() {
    let outcome = simulate(Scenario {
        link_bytes_per_sec: FAST_LINK,
        limit: Some(8),
        limit_ends_at_secs: None,
        duration_secs: 180,
    });

    assert_concurrency_stays_near_8(&outcome);
    assert!(outcome.n_refused <= 3 * 8, "{} 429s in 3 minutes", outcome.n_refused);
}

/// When downloads are long, the hold grows with them: about 50 s here, which leaves 2 or 3 429s a minute.
#[test]
#[cfg_attr(feature = "smoke-test", ignore)]
fn test_request_limit_on_a_slow_link() {
    let outcome = simulate(Scenario {
        link_bytes_per_sec: SLOW_LINK,
        limit: Some(8),
        limit_ends_at_secs: None,
        duration_secs: 480,
    });

    assert_concurrency_stays_near_8(&outcome);
    assert!(outcome.n_refused <= 8 * 4, "{} 429s in 8 minutes", outcome.n_refused);
}

/// A short overload doesn't hold concurrency down for long after it ends.
#[test]
#[cfg_attr(feature = "smoke-test", ignore)]
fn test_recovery_from_a_short_overload() {
    let outcome = simulate(Scenario {
        link_bytes_per_sec: FAST_LINK,
        limit: Some(0),
        limit_ends_at_secs: Some(15),
        duration_secs: 45,
    });

    assert!(outcome.n_refused > 0);
    assert!(outcome.concurrency[..15].iter().all(|c| *c <= 4), "concurrency rose during the overload");
    let after_30_secs = outcome.concurrency[44];
    assert!(after_30_secs >= 12, "concurrency was only {after_30_secs} 30 s after the overload");
}

/// Without 429s, nothing holds concurrency back from its maximum.
#[test]
#[cfg_attr(feature = "smoke-test", ignore)]
fn test_no_request_limit() {
    let outcome = simulate(Scenario {
        link_bytes_per_sec: FAST_LINK,
        limit: None,
        limit_ends_at_secs: None,
        duration_secs: 60,
    });

    assert_eq!(outcome.n_refused, 0);
    assert_eq!(outcome.concurrency[59], 64);
}
