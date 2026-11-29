//! # lifeboat
//!
//! Keeps an AI agent's working folder safe in an object store (S3, Tigris,
//! or a local folder), so a dead disk or machine loses nothing that was
//! committed. Think "git for agents with big files", without branches.
//!
//! - A **store** is one [SlateDB](https://slatedb.io) database per agent,
//!   plus a shared area for big-file chunks.
//! - A **commit** writes all changed files of the folder to the store in
//!   one atomic step. When it returns, the data is durable.
//! - **Restore** rebuilds the folder from the store on any machine.
//! - Every version of every file is kept: [`file_log`] lists a file's
//!   versions, [`cat`] reads an old one, [`restore_copy`] rebuilds the
//!   whole folder as it was at an older commit.
//!
//! ```no_run
//! # async fn demo() -> lifeboat::Result<()> {
//! use lifeboat::Folder;
//!
//! let (mut folder, _) = Folder::init("/agent/work", "s3://my-bucket/lifeboat/agent-1").await?;
//! std::fs::write("/agent/work/events/0000001.edn", "{:event :sent-email}").unwrap();
//! folder.commit("sent email", &[]).await?;
//!
//! // Later, on a new machine:
//! lifeboat::restore("s3://my-bucket/lifeboat/agent-1", "/agent/work").await?;
//! # Ok(())
//! # }
//! ```
//!
//! See the README for the full story.

mod cache;
mod chunks;
mod error;
mod failfast;
mod folder;
mod format;
mod history;
mod local;
mod location;
mod restore;
mod rules;
mod scan;
mod store;

pub use error::{Error, Result};
pub use folder::{CheckpointInfo, CommitOptions, CommitReport, Folder, InitReport, Status};
pub use format::{
    ChunkList, ChunkRef, CommitObject, CommitRecord, Content, FileEntry, PathEntry, Stored,
    VersionValue, CHUNK_SIZE, FORMAT_VERSION, INLINE_COMMIT_LIMIT, INLINE_LIMIT,
};
pub use history::{
    cat, cat_to_file, file_log, stored_path, CatReport, Change, FileLog, FileVersion,
};
pub use local::{find_folder, STATE_DIR};
pub use location::StoreLocation;
pub use restore::{restore, restore_at, restore_copy, restore_copy_at, RestoreReport};
pub use rules::{DEFAULT_IGNORES, IGNORE_FILE};
pub use scan::Skipped;
pub use store::{clone_store, log, CloneReport};
