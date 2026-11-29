//! The local state folder `.lifeboat/` inside the working folder.
//!
//! It holds two small files:
//! - `config.json`: which store this folder belongs to.
//! - `state.json`: a cache of what the store contains (the last known file
//!   entries, the latest commit number and the writer epoch). It makes
//!   `status` and `commit` fast because unchanged files are recognised by
//!   size and modification time without reading them.
//!
//! The folder is never committed. Losing `state.json` is fine: lifeboat
//! rebuilds it from the store.

use std::collections::BTreeMap;
use std::fs::Metadata;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::error::{Error, IoContext, Result};
use crate::format::FileEntry;

/// Name of the local state folder.
pub const STATE_DIR: &str = ".lifeboat";
const CONFIG_FILE: &str = "config.json";
const STATE_FILE: &str = "state.json";

/// A file whose modification time is this close to (or after) the moment
/// lifeboat last looked at it is read again next time. File systems store
/// times with limited precision, so a quick second write could otherwise
/// keep the same size and time and go unnoticed.
const RACY_WINDOW_NS: i64 = 2_000_000_000;

/// `.lifeboat/config.json`
#[derive(Serialize, Deserialize, Debug, Clone)]
pub(crate) struct Config {
    /// The store URL.
    pub store: String,
}

/// `.lifeboat/state.json`
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub(crate) struct LocalState {
    /// The latest commit number this folder knows the store has.
    pub head: u64,
    /// The SlateDB writer epoch this folder last held or saw. The next
    /// commit only goes ahead if nobody else opened the store for writing
    /// since then.
    pub writer_epoch: u64,
    /// True when this folder itself opened the store with `writer_epoch`
    /// (false when it only saw that epoch, after `restore` or `init`). Then
    /// every commit made since that epoch came from this folder.
    #[serde(default)]
    pub epoch_is_ours: bool,
    /// The stored file entries, by path.
    pub entries: BTreeMap<String, Known>,
}

/// A stored file entry plus when this machine last checked the file on disk.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub(crate) struct Known {
    /// The entry (its `mtime_ns` is the time last seen on this disk).
    pub entry: FileEntry,
    /// When lifeboat last read or checked the file, in ns since 1970.
    pub verified_ns: i64,
}

impl Known {
    /// See [`RACY_WINDOW_NS`].
    pub(crate) fn is_racy(&self) -> bool {
        self.verified_ns - self.entry.mtime_ns < RACY_WINDOW_NS
    }
}

fn state_dir(root: &Path) -> PathBuf {
    root.join(STATE_DIR)
}

/// Writes `.lifeboat/config.json`, creating the folder if needed.
pub(crate) fn write_config(root: &Path, config: &Config) -> Result<()> {
    let dir = state_dir(root);
    std::fs::create_dir_all(&dir).at(&dir)?;
    write_json_atomically(&dir.join(CONFIG_FILE), config)
}

/// Reads `.lifeboat/config.json`.
pub(crate) fn read_config(root: &Path) -> Result<Config> {
    let path = state_dir(root).join(CONFIG_FILE);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(Error::NotAFolder(root.to_path_buf()))
        }
        Err(e) => return Err(e).at(&path),
    };
    serde_json::from_slice(&bytes).map_err(|e| Error::Invalid(format!("{}: {e}", path.display())))
}

/// Reads `.lifeboat/state.json`. Returns `None` when it is missing or
/// unreadable; the caller then rebuilds it from the store.
pub(crate) fn read_state(root: &Path) -> Option<LocalState> {
    let bytes = std::fs::read(state_dir(root).join(STATE_FILE)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Writes `.lifeboat/state.json` (to a temporary file first, then renamed,
/// so a crash never leaves a half-written file behind).
pub(crate) fn write_state(root: &Path, state: &LocalState) -> Result<()> {
    let dir = state_dir(root);
    std::fs::create_dir_all(&dir).at(&dir)?;
    write_json_atomically(&dir.join(STATE_FILE), state)
}

fn write_json_atomically<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec_pretty(value).expect("local state always serializes");
    std::fs::write(&tmp, bytes).at(&tmp)?;
    std::fs::rename(&tmp, path).at(path)
}

/// Finds the working folder that contains `start`: the nearest folder,
/// going upwards, that has a `.lifeboat/config.json`.
pub fn find_folder(start: &Path) -> Result<PathBuf> {
    let start = std::path::absolute(start).at(start)?;
    let mut dir = Some(start.as_path());
    while let Some(d) = dir {
        if state_dir(d).join(CONFIG_FILE).is_file() {
            return Ok(d.to_path_buf());
        }
        dir = d.parent();
    }
    Err(Error::NotAFolder(start))
}

/// Now, in nanoseconds since 1970.
pub(crate) fn now_ns() -> i64 {
    system_time_ns(SystemTime::now())
}

/// A file's modification time in nanoseconds since 1970.
pub(crate) fn mtime_ns(meta: &Metadata) -> i64 {
    meta.modified().map(system_time_ns).unwrap_or(0)
}

fn system_time_ns(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_nanos()).unwrap_or(i64::MAX),
    }
}

/// The inverse of [`system_time_ns`].
pub(crate) fn ns_to_system_time(ns: i64) -> SystemTime {
    let abs = std::time::Duration::from_nanos(ns.unsigned_abs());
    if ns >= 0 {
        UNIX_EPOCH + abs
    } else {
        UNIX_EPOCH - abs
    }
}
