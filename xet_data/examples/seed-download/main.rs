//! Downloads a xet file from the Hub using a local seed file (an older revision) as a chunk source.
//!
//! Usage: seed-download <cas_endpoint> <new_file_hash> <new_size> <seed_path> <seed_file_hash> <out_path>
//! The CAS read token is read from the HF_XET_POC_TOKEN environment variable.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use xet_core_structures::merklehash::MerkleHash;
use xet_data::processing::data_client::default_config;
use xet_data::processing::{ChunkCache, FileDownloadSession, SeedChunkSource, XetFileInfo, create_remote_client};
use xet_runtime::core::XetContext;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert_eq!(args.len(), 7, "usage: seed-download <endpoint> <hash> <size> <seed_path|-> <seed_hash> <out>");
    let ctx = XetContext::default().expect("runtime");
    let ctx2 = ctx.clone();
    ctx.runtime
        .bridge_sync(async move {
            let token = std::env::var("HF_XET_POC_TOKEN").expect("HF_XET_POC_TOKEN");
            let config = Arc::new(default_config(&ctx2, args[1].clone(), Some((token, u64::MAX)), None, None).unwrap());
            let client = create_remote_client(&config, "seed-poc", false).await.unwrap();

            let seed = if args[4] == "-" {
                None
            } else {
                let start = Instant::now();
                let seed_hash = MerkleHash::from_hex(&args[5]).unwrap();
                let seed = SeedChunkSource::new(&ctx2, client.clone(), Path::new(&args[4]), &seed_hash)
                    .await
                    .unwrap();
                eprintln!("seed indexed in {:.2}s", start.elapsed().as_secs_f64());
                Some(seed)
            };

            let download =
                FileDownloadSession::from_client(&ctx2, client, seed.clone().map(|s| s as Arc<dyn ChunkCache>));
            let start = Instant::now();
            let info = XetFileInfo::new(args[2].clone(), args[3].parse().unwrap());
            let (_id, n) = download.download_file(&info, Path::new(&args[6]), false).await.unwrap();
            eprintln!("downloaded {n} bytes in {:.2}s", start.elapsed().as_secs_f64());
            if let Some(seed) = seed {
                eprintln!("seed hit bytes={}", seed.hit_bytes());
            }
        })
        .unwrap();
}
