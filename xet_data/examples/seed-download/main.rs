//! Downloads a xet file from the Hub using a local seed file (an older revision) as a chunk source.
//!
//! Usage: seed-download <cas_endpoint> <new_file_hash> <new_size> <seed_path|-> <seed_file_hash|-> <out_path>
//! The CAS read token is read from the HF_XET_POC_TOKEN environment variable.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use xet_core_structures::merklehash::MerkleHash;
use xet_data::processing::data_client::default_config;
use xet_data::processing::{FileDownloadSession, XetFileInfo, create_remote_client};
use xet_runtime::core::XetContext;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert_eq!(args.len(), 7, "usage: seed-download <endpoint> <hash> <size> <seed_path|-> <seed_hash|-> <out>");
    let ctx = XetContext::default().expect("runtime");
    let ctx2 = ctx.clone();
    ctx.runtime
        .bridge_sync(async move {
            let token = std::env::var("HF_XET_POC_TOKEN").expect("HF_XET_POC_TOKEN");
            let config = Arc::new(default_config(&ctx2, args[1].clone(), Some((token, u64::MAX)), None, None).unwrap());
            let client = create_remote_client(&config, "seed-poc", false).await.unwrap();
            let session = FileDownloadSession::from_client(&ctx2, client, None);
            let info = XetFileInfo::new(args[2].clone(), args[3].parse().unwrap());
            let out = Path::new(&args[6]);

            let start = Instant::now();
            if args[4] == "-" {
                let (_id, n) = session.download_file(&info, out, false).await.unwrap();
                eprintln!("downloaded {n} bytes in {:.2}s", start.elapsed().as_secs_f64());
            } else {
                let seed_hash = MerkleHash::from_hex(&args[5]).unwrap();
                let (_id, n, from_seed) = session
                    .download_file_with_seed(&info, out, Path::new(&args[4]), Some(seed_hash))
                    .await
                    .unwrap();
                eprintln!(
                    "downloaded {n} bytes ({from_seed} from seed) in {:.2}s including seed indexing",
                    start.elapsed().as_secs_f64()
                );
            }
            let report = session.report();
            eprintln!("transfer bytes reported={}", report.total_transfer_bytes_completed);
        })
        .unwrap();
}
