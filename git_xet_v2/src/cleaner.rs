//! Selects one file, then streams it into the caller's shared clean session.
use tokio::io::AsyncRead;
use xet_core_structures::merklehash::MerkleHash;
use xet_data::processing::Sha256Policy;

use crate::clean_session::CleanSession;
use crate::filter_protocol::{Content, READ_CHUNK_SIZE};
use crate::selection::{BINARY_LIMIT, BINARY_SAMPLE_SIZE, FILE_LIMIT, TEXT_LIMIT, is_binary};
use crate::utils::crlf_to_lf;
use crate::{GitXetError, HexHash, MAX_POINTER_SIZE, PointerError, Result, XetPointer};

pub(crate) struct SelectingFileCleaner<'a> {
    session: &'a CleanSession,
    pathname: &'a [u8],
}

impl<'a> SelectingFileCleaner<'a> {
    /// `pathname` is Git's request path, recorded only to report a failed finalization.
    pub(crate) fn new(session: &'a CleanSession, pathname: &'a [u8]) -> Self {
        Self { session, pathname }
    }

    pub(crate) async fn clean(self, input: &mut Content<'_, impl AsyncRead + Unpin>) -> Result<Vec<u8>> {
        // The binary sample covers any pointer; `parse` treats input over MAX_POINTER_SIZE as data.
        const _: () = assert!(BINARY_SAMPLE_SIZE > MAX_POINTER_SIZE);
        let mut prefix = Vec::new();
        input.read_up_to(&mut prefix, BINARY_SAMPLE_SIZE).await?;
        let invalid = |source| GitXetError::InvalidPointer {
            path: String::from_utf8_lossy(self.pathname).into_owned(),
            source,
        };
        let pointer = match XetPointer::parse(&prefix) {
            Ok(pointer) => pointer.map(|_| prefix.clone()),
            // Git's EOL conversion on checkout leaves CRLF in a pointer; undo it as Git's `crlf_to_git`
            // would, so the stored pointer is correct even where Git doesn't convert clean's output.
            Err(PointerError::InvalidEncoding) if prefix.windows(2).any(|w| w == b"\r\n") => {
                let lf = crlf_to_lf(&prefix);
                XetPointer::parse(&lf).map_err(invalid)?.map(|_| lf)
            },
            Err(e) => return Err(invalid(e)),
        };
        if let Some(pointer) = pointer {
            return Ok(pointer);
        }
        let threshold = if is_binary(&prefix) { BINARY_LIMIT } else { TEXT_LIMIT };
        input.read_up_to(&mut prefix, threshold + 1).await?;
        if prefix.len() <= threshold {
            return Ok(prefix);
        }
        let state = self.session.state().await?;
        state.dedup.refresh().await?;
        // Any error below leaves this file's background work running; the caller must exit
        // without finalizing the shared session.
        let (_, mut cleaner) = state.session.start_clean(None, None, Sha256Policy::Skip)?;
        cleaner.add_data(&prefix).await?;
        state.progress.add_bytes(prefix.len() as u64);
        let mut size = prefix.len() as u64;
        drop(prefix);
        let mut buffer = vec![0; READ_CHUNK_SIZE];
        loop {
            let n = input.read(&mut buffer).await?;
            if n == 0 {
                break;
            }
            size += n as u64;
            if size > FILE_LIMIT {
                return Err(GitXetError::NotSupported(format!("File exceeds {} GB", FILE_LIMIT / 1_000_000_000)));
            }
            cleaner.add_data(&buffer[..n]).await?;
            state.progress.add_bytes(n as u64);
        }
        let (info, _) = cleaner.finish().await?;
        state.progress.add_file();
        let hash = MerkleHash::from_hex(&info.hash).map_err(|e| GitXetError::Internal(e.to_string()))?;
        let pointer_hash = HexHash::from_hex(&hash.hex())
            .ok_or_else(|| GitXetError::Internal(format!("file hash {} isn't a pointer hash", info.hash)))?;
        state.record_file(self.pathname)?;
        Ok(XetPointer::new(pointer_hash, size).to_string().into_bytes())
    }
}
