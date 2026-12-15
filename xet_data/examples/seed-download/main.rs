//! Downloads a xet file from the Hub using a local seed file (an older revision) as a chunk source.
//!
//! Usage: seed-download <cas_endpoint> <new_file_hash> <new_size> <seed_path> <seed_file_hash> <out_path>
//! The CAS read token is read from the HF_XET_POC_TOKEN environment variable.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use xet_client::cas_client::auth::AuthConfig;
use xet_core_structures::merklehash::MerkleHash;
use xet_data::processing::configurations::{SessionContext, TranslatorConfig};
use xet_data::processing::{FileDownloadSession, SeedChunkSource, XetFileInfo, create_remote_client};
use xet_runtime::core::XetContext;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert_eq!(args.len(), 7, "usage: seed-download <endpoint> <hash> <size> <seed_path|-> <seed_hash> <out>");
    let ctx = XetContext::default().expect("runtime");
    let ctx2 = ctx.clone();
    ctx.runtime
        .bridge_sync(async move {
            let token = std::env::var("HF_XET_POC_TOKEN").expect("HF_XET_POC_TOKEN");
            let session = SessionContext {
                endpoint: args[1].clone(),
                auth: AuthConfig::maybe_new(Some(token), None, None),
                custom_headers: None,
                repo_paths: vec!["".into()],
                session_id: None,
                cache_root: Some(std::env::temp_dir().join("xet-seed-poc-cache")),
            };
            let config = Arc::new(TranslatorConfig::new(&ctx2, session).unwrap());
            let client = create_remote_client(&config, "seed-poc", false).await.unwrap();

            let seed = if args[4] == "-" {
                None
            } else {
                let start = Instant::now();
                let seed_hash = MerkleHash::from_hex(&args[5]).unwrap();
                let seed = SeedChunkSource::new(client.clone(), &PathBuf::from(&args[4]), &seed_hash)
                    .await
                    .unwrap();
                eprintln!("seed indexed in {:.2}s", start.elapsed().as_secs_f64());
                Some(seed)
            };

            let download = FileDownloadSession::from_client(
                &ctx2,
                client,
                seed.clone().map(|s| s as Arc<dyn xet_data::processing::ChunkCache>),
            );
            let start = Instant::now();
            let info = XetFileInfo::new(args[2].clone(), args[3].parse().unwrap());
            let (_id, n) = download.download_file(&info, &PathBuf::from(&args[6]), false).await.unwrap();
            eprintln!("downloaded {n} bytes in {:.2}s", start.elapsed().as_secs_f64());
            if let Some(seed) = seed {
                eprintln!("seed hit bytes={} seed miss ranges={}", seed.hit_bytes(), seed.miss_ranges());
            }
        })
        .unwrap();
}
