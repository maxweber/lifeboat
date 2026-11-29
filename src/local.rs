//! The local state folder `.lifeboat/` inside the working folder.
//!
//! It holds three small files:
//! - `config.json`: which store this folder belongs to, this folder's
//!   writer id and the SlateDB writer epoch it last held. This file is the
//!   folder's identity; it is written with `fsync` and never rebuilt.
//! - `state.json`: a cache of what the store contains (the last known file
//!   entries and the latest commit number). It makes `status` and `commit`
//!   fast because unchanged files are recognised without reading them.
//!   Losing it is fine: lifeboat rebuilds it from the store.
//! - `lock`: held by every lifeboat command working in the folder, so two
//!   commands never run at the same time. A second command waits.
//!
//! The folder is never committed.

use std::collections::BTreeMap;
use std::fs::{File, Metadata, TryLockError};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::error::{Error, IoContext, Result};
use crate::format::FileEntry;

/// Name of the local state folder.
pub const STATE_DIR: &str = ".lifeboat";
pub(crate) const CONFIG_FILE: &str = "config.json";
const STATE_FILE: &str = "state.json";
pub(crate) const LOCK_FILE: &str = "lock";

/// How long a command waits for another lifeboat command in the same folder.
const LOCK_WAIT: Duration = Duration::from_secs(10 * 60);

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
    /// A random id for this folder. Every commit records it, so `log`
    /// shows which folder made a commit.
    pub writer_id: String,
    /// The SlateDB writer epoch this folder last held or saw. The next
    /// commit only goes ahead if nobody else opened the store since then.
    pub writer_epoch: u64,
    /// Set just before opening the store: the epoch that opening will claim.
    /// If the process dies before it can record the new epoch, the next
    /// command sees this and knows the claim was its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claiming_epoch: Option<u64>,
    /// The SHA-256 of the store's newest commit as this folder last knew it
    /// (written by this folder, or seen at `restore`/`init`). `None` before
    /// the store's first commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_commit: Option<String>,
    /// Set just before a commit is written: that commit's SHA-256. If the
    /// process dies before the commit returns, the next command can tell
    /// whether the store's newest commit is exactly that one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_commit: Option<String>,
    /// The store's storage format, once lifeboat has checked it (a store
    /// never changes its format). Without it, the next commit checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_format: Option<u32>,
}

/// `.lifeboat/state.json`
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub(crate) struct LocalState {
    /// The latest commit number this folder knows the store has.
    pub head: u64,
    /// The SHA-256 of the commit these entries reflect (`None` before the
    /// first commit). A cache whose commit is neither config.json's
    /// `last_commit` nor its `pending_commit` is out of date (for example
    /// an old state.json next to a newer config.json after a live copy)
    /// and is rebuilt from the store.
    #[serde(default)]
    pub commit: Option<String>,
    /// True when the cache was rebuilt from the store (because it was lost
    /// or damaged). Then lifeboat cannot tell a deleted file from one that
    /// was never in this folder, so the next commit refuses to delete
    /// stored files unless forced.
    #[serde(default)]
    pub rebuilt: bool,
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
    /// The file's change time (ctime) on this disk. Unlike the modification
    /// time, programs cannot set it back (`cp -p`, `touch -r`, `tar` do set
    /// mtime back), so a rewrite that restores the old mtime is still seen.
    #[serde(default)]
    pub ctime_ns: i64,
    /// The file's inode number on this disk (changes when a file is
    /// replaced by another one, e.g. by a rename).
    #[serde(default)]
    pub ino: u64,
}

impl Known {
    /// See [`RACY_WINDOW_NS`].
    pub(crate) fn is_racy(&self) -> bool {
        self.verified_ns - self.entry.mtime_ns.max(self.ctime_ns) < RACY_WINDOW_NS
    }
}

fn state_dir(root: &Path) -> PathBuf {
    root.join(STATE_DIR)
}

/// Creates `.lifeboat/`, refusing a symlink in its place.
fn ensure_state_dir(root: &Path) -> Result<PathBuf> {
    let dir = state_dir(root);
    match std::fs::symlink_metadata(&dir) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(Error::Invalid(format!(
                "{} is a symlink; lifeboat will not write through it",
                dir.display()
            )))
        }
        Ok(_) => {}
        Err(_) => std::fs::create_dir_all(&dir).at(&dir)?,
    }
    Ok(dir)
}

/// Writes `.lifeboat/config.json` durably (fsync of file and folder).
pub(crate) fn write_config(root: &Path, config: &Config) -> Result<()> {
    let dir = ensure_state_dir(root)?;
    let bytes = serde_json::to_vec_pretty(config).expect("config always serializes");
    write_durably(&dir.join(CONFIG_FILE), &bytes)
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

/// Writes `.lifeboat/state.json` durably.
pub(crate) fn write_state(root: &Path, state: &LocalState) -> Result<()> {
    let dir = ensure_state_dir(root)?;
    let bytes = serde_json::to_vec(state).expect("local state always serializes");
    write_durably(&dir.join(STATE_FILE), &bytes)
}

/// Writes a temporary file, flushes it to disk, renames it into place and
/// flushes the folder, so after a crash the file is either old or new,
/// never half-written or missing.
pub(crate) fn write_durably(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp).at(&tmp)?;
    file.write_all(bytes).at(&tmp)?;
    file.sync_all().at(&tmp)?;
    drop(file);
    std::fs::rename(&tmp, path).at(path)?;
    sync_dir(path.parent().unwrap_or(Path::new(".")))
}

/// Flushes a folder's entries (new names, renames) to disk.
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir).at(dir)?.sync_all().at(dir)
}

/// The folder lock: held by a command for as long as it works in the folder.
pub(crate) struct FolderLock {
    _file: File,
}

impl FolderLock {
    /// Takes the lock on `<root>/.lifeboat/lock`. If another command holds
    /// it, waits until it is released (at most [`LOCK_WAIT`]).
    pub(crate) async fn acquire(root: &Path) -> Result<Self> {
        let dir = ensure_state_dir(root)?;
        let path = dir.join(LOCK_FILE);
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .at(&path)?;
        let deadline = Instant::now() + LOCK_WAIT;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Self { _file: file }),
                Err(TryLockError::WouldBlock) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(TryLockError::WouldBlock) => return Err(Error::Busy(root.to_path_buf())),
                Err(TryLockError::Error(e)) => return Err(e).at(&path),
            }
        }
    }
}

/// Name of the folder for temporary files inside `.lifeboat/`.
const TMP_DIR: &str = "tmp";

/// `<root>/.lifeboat/tmp/`, created and emptied. Only a command that holds
/// the folder lock uses it, so anything found there was left behind by an
/// interrupted command. Files written there are never committed (all of
/// `.lifeboat/` is ignored) and can be renamed into the folder.
pub(crate) fn fresh_tmp_dir(root: &Path) -> Result<PathBuf> {
    let dir = ensure_state_dir(root)?.join(TMP_DIR);
    if std::fs::symlink_metadata(&dir).is_ok() {
        std::fs::remove_dir_all(&dir).at(&dir)?;
    }
    std::fs::create_dir(&dir).at(&dir)?;
    Ok(dir)
}

/// Removes the files and folders in `parent` named `<prefix><pid>-…` whose
/// process is no longer alive: hidden temporary files left behind by a
/// lifeboat command that was killed.
pub(crate) fn remove_stale_temps(parent: &Path, prefix: &str) {
    let Ok(items) = std::fs::read_dir(parent) else {
        return;
    };
    for item in items.flatten() {
        let file_name = item.file_name();
        let Some(rest) = file_name.to_str().and_then(|n| n.strip_prefix(prefix)) else {
            continue;
        };
        let pid = rest.split('-').next().unwrap_or("");
        let alive = !pid.is_empty() && Path::new("/proc").join(pid).exists();
        if alive {
            continue;
        }
        let path = item.path();
        let _ = match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(&path),
            _ => std::fs::remove_file(&path),
        };
    }
}

/// A new random writer id like `myhost-3f9a0c1e5b7d2a46`.
pub(crate) fn new_writer_id() -> String {
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .unwrap_or_default()
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .take(32)
        .collect::<String>();
    let host = if host.is_empty() {
        "folder".to_string()
    } else {
        host
    };
    format!("{host}-{}", random_hex())
}

/// 16 random hex characters (64 bits from the kernel's random source).
pub(crate) fn random_hex() -> String {
    let mut random = [0u8; 8];
    let filled =
        File::open("/dev/urandom").and_then(|mut f| std::io::Read::read_exact(&mut f, &mut random));
    if filled.is_err() {
        // Extremely unlikely; fall back to time and process id.
        let mix = now_ns() as u64 ^ (u64::from(std::process::id()) << 32);
        random = mix.to_le_bytes();
    }
    hex::encode(random)
}

/// Removes `.lifeboat/` again if it holds nothing but the lock file (used
/// when `init` fails, so it leaves nothing behind).
pub(crate) fn remove_bare_state_dir(root: &Path) {
    let dir = state_dir(root);
    let only_lock = std::fs::read_dir(&dir)
        .map(|items| items.flatten().all(|e| e.file_name() == LOCK_FILE))
        .unwrap_or(false);
    if only_lock {
        let _ = std::fs::remove_file(dir.join(LOCK_FILE));
        let _ = std::fs::remove_dir(&dir);
    }
}

/// True if `root/.lifeboat` is missing or holds nothing but the lock file.
pub(crate) fn state_dir_is_bare(root: &Path) -> bool {
    match std::fs::read_dir(state_dir(root)) {
        Ok(items) => items.flatten().all(|e| e.file_name() == LOCK_FILE),
        Err(_) => true,
    }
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

/// A file's change time (ctime) in nanoseconds since 1970.
pub(crate) fn ctime_ns(meta: &Metadata) -> i64 {
    use std::os::unix::fs::MetadataExt;
    meta.ctime()
        .saturating_mul(1_000_000_000)
        .saturating_add(meta.ctime_nsec())
}

fn system_time_ns(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_nanos()).unwrap_or(i64::MAX),
    }
}

/// The inverse of [`system_time_ns`].
pub(crate) fn ns_to_system_time(ns: i64) -> SystemTime {
    let abs = Duration::from_nanos(ns.unsigned_abs());
    if ns >= 0 {
        UNIX_EPOCH + abs
    } else {
        UNIX_EPOCH - abs
    }
}
