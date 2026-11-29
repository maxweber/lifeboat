//! # lifeboat
//!
//! Keeps an AI agent's working folder safe in an object store (S3, Tigris,
//! or a local folder), so a dead disk or machine loses nothing that was
//! committed.

mod error;
mod format;
mod local;
mod location;
mod rules;
mod scan;

pub use error::{Error, Result};
pub use format::{CommitRecord, Content, FileEntry, CHUNK_SIZE, FORMAT_VERSION, INLINE_LIMIT};
pub use local::{find_folder, STATE_DIR};
pub use location::StoreLocation;
pub use rules::{DEFAULT_IGNORES, IGNORE_FILE};
