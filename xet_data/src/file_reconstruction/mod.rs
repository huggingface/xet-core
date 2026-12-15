mod data_writer;
mod error;
mod file_reconstructor;
mod reconstruction_terms;
mod run_state;
#[cfg(not(target_family = "wasm"))]
mod seed_file;

#[cfg(not(target_family = "wasm"))]
pub use data_writer::resume_metadata::{ResumeMetadataError, ResumeMetadataReader, ResumeMetadataWriter};
pub use data_writer::{DataWriter, DownloadStream, SequentialWriter, UnorderedDownloadStream, UnorderedWriter};
pub use error::{FileReconstructionError, Result};
pub use file_reconstructor::FileReconstructor;
pub use reconstruction_terms::{ChunkPosition, FileTerm, ReconstructionTermManager, XorbBlock, XorbBlockData};
#[cfg(not(target_family = "wasm"))]
pub(crate) use seed_file::{SeedFile, SegmentSource, write_all_at};
