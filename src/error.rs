//! The one error type of lifeboat.

use std::path::{Path, PathBuf};

use slatedb::{CloseReason, ErrorKind};

/// Everything that can go wrong in lifeboat.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A newer writer opened the store, so this folder may no longer commit to it.
    #[error(
        "another machine took over this store; this folder can no longer commit to it \
         (run `lifeboat init <store-url>` again to re-attach and see the differences)"
    )]
    Fenced,

    /// No `.lifeboat/` folder was found.
    #[error("not a lifeboat folder: no .lifeboat/ in {0} or its parents (run `lifeboat init <store-url>` first)")]
    NotAFolder(PathBuf),

    /// The store URL points at a store that does not exist.
    #[error("no store found at {0}")]
    StoreNotFound(String),

    /// A new store was requested where one already exists.
    #[error("a store already exists at {0}")]
    StoreExists(String),

    /// The store URL could not be understood.
    #[error("invalid store URL {url:?}: {reason}")]
    BadUrl {
        /// The URL as given.
        url: String,
        /// Why it was rejected.
        reason: String,
    },

    /// The store moved ahead of what this folder knows about.
    #[error(
        "the store has commits this folder has not seen (store is at commit {store}, \
         folder at {folder}); restore it into a new folder, or run `lifeboat init` again"
    )]
    StaleFolder {
        /// Latest commit number in the store.
        store: u64,
        /// Latest commit number this folder knows.
        folder: u64,
    },

    /// `restore` only writes into an empty or missing folder.
    #[error("restore target {0} exists and is not empty")]
    TargetNotEmpty(PathBuf),

    /// Checkpoint names are unique per store.
    #[error("a checkpoint named {0:?} already exists")]
    CheckpointExists(String),

    /// `clone` was asked for a checkpoint that does not exist.
    #[error("no checkpoint named {0:?}")]
    CheckpointNotFound(String),

    /// The caller asked for something lifeboat cannot do.
    #[error("{0}")]
    Invalid(String),

    /// Data in the object store is not what lifeboat expects.
    #[error("stored data is damaged: {0}")]
    Corrupt(String),

    /// A local file operation failed.
    #[error("{path}: {source}")]
    Io {
        /// The file or folder involved.
        path: PathBuf,
        /// The underlying error.
        source: std::io::Error,
    },

    /// SlateDB reported an error.
    #[error("database error: {0}")]
    Db(slatedb::Error),

    /// The object store reported an error.
    #[error("object store error: {0}")]
    ObjectStore(#[from] slatedb::object_store::Error),

    /// A failure injected by a test (see `CommitOptions::fail_before_batch`).
    #[error("injected failure: {0}")]
    Injected(&'static str),
}

/// Short for `std::result::Result<T, lifeboat::Error>`.
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<slatedb::Error> for Error {
    /// SlateDB reports "a newer writer took over" as a closed database with
    /// reason `Fenced`. We turn that into our own clear [`Error::Fenced`].
    fn from(e: slatedb::Error) -> Self {
        if e.kind() == ErrorKind::Closed(CloseReason::Fenced) {
            Error::Fenced
        } else {
            Error::Db(e)
        }
    }
}

impl Error {
    /// A stable, machine-readable name for the error, used by `--json`.
    pub fn kind(&self) -> &'static str {
        match self {
            Error::Fenced => "fenced",
            Error::NotAFolder(_) => "not_a_folder",
            Error::StoreNotFound(_) => "store_not_found",
            Error::StoreExists(_) => "store_exists",
            Error::BadUrl { .. } => "bad_url",
            Error::StaleFolder { .. } => "stale_folder",
            Error::TargetNotEmpty(_) => "target_not_empty",
            Error::CheckpointExists(_) => "checkpoint_exists",
            Error::CheckpointNotFound(_) => "checkpoint_not_found",
            Error::Invalid(_) => "invalid",
            Error::Corrupt(_) => "corrupt",
            Error::Io { .. } => "io",
            Error::Db(_) => "db",
            Error::ObjectStore(_) => "object_store",
            Error::Injected(_) => "injected",
        }
    }
}

/// Adds the file path to `std::io` errors, so messages say which file failed.
pub(crate) trait IoContext<T> {
    fn at(self, path: &Path) -> Result<T>;
}

impl<T> IoContext<T> for std::io::Result<T> {
    fn at(self, path: &Path) -> Result<T> {
        self.map_err(|source| Error::Io {
            path: path.to_path_buf(),
            source,
        })
    }
}
