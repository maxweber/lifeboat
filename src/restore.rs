//! Rebuilding a folder from a store, for example on a new machine after the
//! old one died.
//!
//! Restore is all or nothing, and `.lifeboat/config.json` is always written
//! last: a folder counts as restored only when that file exists.
//!
//! - If the target folder does not exist, everything is written into a
//!   hidden folder next to it (`.<name>.lifeboat-restore-<pid>-…`), which is
//!   renamed into place at the end.
//! - If the target exists and is empty (for example a volume mounted at the
//!   agent folder, which cannot be renamed), restore writes directly into
//!   it. A marker file `.lifeboat/restoring` says "restore in progress"; a
//!   retry recognises a half-done restore by it and clears it first.
//!
//! [`restore_copy`] restores an older commit instead, as a plain copy
//! without `.lifeboat/`. It always writes into a hidden folder next to the
//! target and renames it into place (over the target, if that is an empty
//! folder).

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};

use futures::StreamExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::chunks::{self, PARALLEL_TRANSFERS};
use crate::error::{Error, IoContext, Result};
use crate::format::{
    decode_entry, decode_version, parse_version_key, sha256_hex, Content, FileEntry, Head, Version,
    CHUNK_SIZE, FORMAT_VERSION,
};
use crate::local::{
    self, now_ns, ns_to_system_time, Config, FolderLock, Known, LocalState, CONFIG_FILE, LOCK_FILE,
    STATE_DIR,
};
use crate::location::StoreLocation;
use crate::store::{current_epoch, Reader};

/// What `restore` did.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    /// The store URL.
    pub store: String,
    /// The restored folder.
    pub folder: String,
    /// The commit that was restored (the latest one, or the one asked for).
    pub commit: u64,
    /// Number of files written (including symlinks).
    pub files: usize,
    /// Total size of the files in bytes.
    pub bytes: u64,
    /// Number of chunks downloaded.
    pub chunks_downloaded: usize,
}

/// Restores the latest commit of the store at `url` into `dir`, which must
/// be empty or not exist yet. Afterwards `dir` is a working folder connected
/// to the store, ready for the next commit. If restore fails, `dir` is left
/// as it was.
pub async fn restore(url: &str, dir: impl AsRef<Path>) -> Result<RestoreReport> {
    restore_at(StoreLocation::parse(url)?, dir).await
}

/// Like [`restore`], with a store location you built yourself.
pub async fn restore_at(location: StoreLocation, dir: impl AsRef<Path>) -> Result<RestoreReport> {
    let (target, parent, name) = split_target(dir.as_ref())?;
    remove_stale_temp_folders(&parent, &name);
    let mut report = match std::fs::symlink_metadata(&target) {
        // Two restores racing for a missing target each write their own
        // hidden folder; the second rename fails because the target then
        // exists and is not empty, so no lock is needed on this path.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            restore_next_to(&location, &target, &parent, &name, None).await?
        }
        Err(e) => return Err(e).at(&target),
        Ok(meta) if !meta.is_dir() => return Err(Error::TargetNotEmpty(target.clone())),
        Ok(_) => {
            // Look first, so a folder with other content is refused
            // without leaving a lock file in it.
            target_kind(&target)?;
            // Like every command working in a folder, an in-place restore
            // holds the folder lock for its whole duration. A second
            // restore into the same folder waits here, then looks again:
            // it finds the folder restored (and refuses), or truly
            // half-done (whoever wrote the marker no longer holds the
            // lock, so it is gone).
            let _lock = FolderLock::acquire(&target).await?;
            match target_kind(&target)? {
                TargetKind::Empty => restore_in_place(&location, &target).await?,
                TargetKind::HalfRestored => {
                    clear_half_restore(&target)?;
                    restore_in_place(&location, &target).await?
                }
            }
        }
    };
    report.folder = target.display().to_string();
    Ok(report)
}

/// Restores the folder as it was at commit `commit` of the store at `url`
/// into `dir`, which must be an empty folder or not exist yet.
///
/// The result is a **plain copy**: it has no `.lifeboat/` folder and is not
/// connected to the store. (Connected, it would be a rolled-back copy that
/// may never commit.) If restore fails, `dir` is left as it was.
pub async fn restore_copy(url: &str, dir: impl AsRef<Path>, commit: u64) -> Result<RestoreReport> {
    restore_copy_at(StoreLocation::parse(url)?, dir, commit).await
}

/// Like [`restore_copy`], with a store location you built yourself.
pub async fn restore_copy_at(
    location: StoreLocation,
    dir: impl AsRef<Path>,
    commit: u64,
) -> Result<RestoreReport> {
    let (target, parent, name) = split_target(dir.as_ref())?;
    remove_stale_temp_folders(&parent, &name);
    match std::fs::symlink_metadata(&target) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).at(&target),
        Ok(meta) if !meta.is_dir() => return Err(Error::TargetNotEmpty(target.clone())),
        Ok(_) => {
            if std::fs::read_dir(&target).at(&target)?.next().is_some() {
                return Err(Error::TargetNotEmpty(target.clone()));
            }
        }
    }
    // The finished hidden folder replaces a missing target, or an empty
    // one (a rename may replace an empty folder). If anything appeared in
    // the target meanwhile, the rename fails and nothing is changed.
    let mut report = restore_next_to(&location, &target, &parent, &name, Some(commit)).await?;
    report.folder = target.display().to_string();
    Ok(report)
}

/// The absolute target folder, its parent and its name.
fn split_target(dir: &Path) -> Result<(PathBuf, PathBuf, String)> {
    let target = std::path::absolute(dir).at(dir)?;
    let parent = target
        .parent()
        .ok_or_else(|| Error::Invalid("cannot restore into the root folder".into()))?
        .to_path_buf();
    let name = target
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| Error::Invalid(format!("{}: unusable folder name", target.display())))?
        .to_string();
    Ok((target, parent, name))
}

/// Restores into a hidden folder next to `target` and renames it into place:
/// the latest commit as a connected folder, or (with `commit`) that commit
/// as a plain copy.
async fn restore_next_to(
    location: &StoreLocation,
    target: &Path,
    parent: &Path,
    name: &str,
    commit: Option<u64>,
) -> Result<RestoreReport> {
    std::fs::create_dir_all(parent).at(parent)?;
    let temp = parent.join(format!(
        "{}{}-{}",
        temp_prefix(name),
        std::process::id(),
        now_ns()
    ));
    std::fs::create_dir(&temp).at(&temp)?;
    let restored = match commit {
        None => restore_into(location, &temp).await,
        Some(commit) => restore_copy_into(location, &temp, commit).await,
    };
    let moved = restored.and_then(|report| {
        std::fs::rename(&temp, target).at(target)?;
        local::sync_dir(parent)?;
        Ok(report)
    });
    if moved.is_err() {
        // Best effort: the half-written temporary folder is ours alone.
        let _ = std::fs::remove_dir_all(&temp);
    }
    moved
}

/// Restores directly into the existing, empty `target`.
async fn restore_in_place(location: &StoreLocation, target: &Path) -> Result<RestoreReport> {
    let state_dir = target.join(STATE_DIR);
    std::fs::create_dir_all(&state_dir).at(&state_dir)?;
    let marker = state_dir.join(RESTORING_MARKER);
    local::write_durably(&marker, std::process::id().to_string().as_bytes())?;
    match restore_into(location, target).await {
        Ok(report) => {
            // restore_into wrote config.json last: the restore is complete.
            // Only now is the marker removed. This order is safe: while we
            // hold the lock nobody looks, and after a crash between the two
            // steps `target_kind` sees config.json and never treats the
            // folder as half-done (a marker counts only without config.json).
            // The other order could leave neither file after a crash, and a
            // half-written folder would then look like user data.
            std::fs::remove_file(&marker).at(&marker)?;
            local::sync_dir(&state_dir)?;
            Ok(report)
        }
        Err(e) => {
            // Best effort; if this fails, the marker stays and the next
            // restore clears the rest.
            let _ = clear_half_restore(target);
            Err(e)
        }
    }
}

/// Writes the whole folder into `root` (a new, empty folder only we use).
async fn restore_into(location: &StoreLocation, root: &Path) -> Result<RestoreReport> {
    // Read the epoch before the data, so the epoch is never newer than what we saw.
    let writer_epoch = current_epoch(location)
        .await?
        .ok_or_else(|| Error::StoreNotFound(location.url().to_string()))?;

    let reader = Reader::open(location).await?;
    // Reader::open checked the storage format; an unfinished store (no
    // `meta` yet) is checked again by the first commit, which writes it.
    let store_format = (!reader.unfinished()).then_some(FORMAT_VERSION);
    let scanned = write_small_files(&reader, root).await;
    reader.close().await?;
    let (stored_head, mut entries, big_files, symlinks) = scanned?;
    let head = stored_head.commit;
    let head_token = stored_head.token;

    let chunks_downloaded = write_big_files(location, root, &big_files).await?;
    create_symlinks(root, &symlinks)?;
    // Remember how each restored file looks on this disk now, so the first
    // `status` does not need to read them all again.
    let started_ns = now_ns();
    for known in entries.values_mut() {
        let path = safe_join(root, &known.entry.path)?;
        let meta = std::fs::symlink_metadata(&path).at(&path)?;
        known.verified_ns = started_ns;
        known.ctime_ns = local::ctime_ns(&meta);
        known.ino = std::os::unix::fs::MetadataExt::ino(&meta);
        known.entry.mtime_ns = local::mtime_ns(&meta);
    }

    let report = RestoreReport {
        store: location.url().to_string(),
        folder: root.display().to_string(),
        commit: head,
        files: entries.len(),
        bytes: entries.values().map(|k| k.entry.size).sum(),
        chunks_downloaded,
    };
    local::write_state(
        root,
        &LocalState {
            head,
            rebuilt: false,
            entries,
        },
    )?;
    // config.json last: it marks the folder as completely restored.
    local::write_config(
        root,
        &Config {
            store: location.url().to_string(),
            writer_id: local::new_writer_id(),
            writer_epoch,
            claiming_epoch: None,
            last_token: head_token,
            pending_token: None,
            store_format,
        },
    )?;
    Ok(report)
}

/// Writes commit `commit` of the store into `root` (a new, empty folder only
/// we use) as a plain copy: no `.lifeboat/`, no local state.
async fn restore_copy_into(
    location: &StoreLocation,
    root: &Path,
    commit: u64,
) -> Result<RestoreReport> {
    let reader = Reader::open(location).await?;
    let scanned = write_small_files_at(&reader, root, commit).await;
    reader.close().await?;
    let later = scanned?;
    let chunks_downloaded = write_big_files(location, root, &later.big_files).await?;
    create_symlinks(root, &later.symlinks)?;
    Ok(RestoreReport {
        store: location.url().to_string(),
        folder: root.display().to_string(),
        commit,
        files: later.files,
        bytes: later.bytes,
        chunks_downloaded,
    })
}

/// Files that are written after the small ones, and what was found in all.
#[derive(Default)]
struct Later {
    big_files: Vec<FileEntry>,
    symlinks: Vec<FileEntry>,
    files: usize,
    bytes: u64,
}

/// One streaming pass over the whole history (`version/` keys, sorted by
/// path, and per path oldest first). For each path the newest version from
/// commit `commit` or before wins; a deleted path is left out. Small files
/// are written right away; big files and symlinks are returned for later.
async fn write_small_files_at(reader: &Reader, root: &Path, commit: u64) -> Result<Later> {
    let latest = reader.head().await?.commit;
    if commit == 0 || commit > latest {
        return Err(Error::CommitNotFound { commit, latest });
    }
    let mut later = Later::default();
    // The path being looked at, and its newest value so far.
    let mut current: Option<(String, Option<slatedb::bytes::Bytes>)> = None;
    let mut iter = reader.all_versions().await?;
    while let Some(kv) = iter.next().await? {
        let (path, number) = parse_version_key(&kv.key)?;
        if current.as_ref().is_none_or(|(p, _)| p != path) {
            if let Some((p, Some(value))) = current.take() {
                place_version(root, &p, &value, &mut later).await?;
            }
            current = Some((path.to_string(), None));
        }
        if number <= commit {
            if let Some((_, newest)) = current.as_mut() {
                *newest = Some(kv.value);
            }
        }
    }
    if let Some((p, Some(value))) = current.take() {
        place_version(root, &p, &value, &mut later).await?;
    }
    Ok(later)
}

/// Writes one history value of `path` (unless it is a delete).
async fn place_version(root: &Path, path: &str, value: &[u8], later: &mut Later) -> Result<()> {
    let Version::File(entry, inline) = decode_version(value)? else {
        return Ok(());
    };
    if entry.path != path {
        return Err(Error::Corrupt(format!(
            "history of {path} holds {}",
            entry.path
        )));
    }
    later.files += 1;
    later.bytes += entry.size;
    place_entry(
        root,
        entry,
        inline,
        &mut later.big_files,
        &mut later.symlinks,
    )
    .await
}

/// Writes a small file right away; remembers a big file or symlink for later.
async fn place_entry(
    root: &Path,
    entry: FileEntry,
    inline: &[u8],
    big_files: &mut Vec<FileEntry>,
    symlinks: &mut Vec<FileEntry>,
) -> Result<()> {
    let path = safe_join(root, &entry.path)?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).at(parent)?;
    }
    match &entry.content {
        Content::Inline => {
            if sha256_hex(inline) != entry.sha256 {
                return Err(Error::Corrupt(format!(
                    "{} does not match its hash",
                    entry.path
                )));
            }
            let mut file = create_new(&path, &entry).await?;
            file.write_all(inline).await.at(&path)?;
            finish_file(file, &path, &entry).await?;
        }
        Content::Chunks { .. } => big_files.push(entry),
        Content::Symlink { .. } => symlinks.push(entry),
    }
    Ok(())
}

/// Creates the symlinks. Links come last: then no file write can ever go
/// through a restored link.
fn create_symlinks(root: &Path, symlinks: &[FileEntry]) -> Result<()> {
    for entry in symlinks {
        if let Content::Symlink { target } = &entry.content {
            let path = safe_join(root, &entry.path)?;
            std::os::unix::fs::symlink(target, &path).at(&path)?;
        }
    }
    Ok(())
}

type Scanned = (
    Head,
    BTreeMap<String, Known>,
    Vec<FileEntry>,
    Vec<FileEntry>,
);

/// Reads all file entries. Writes the inline (small) files right away and
/// returns the big files and symlinks for later.
async fn write_small_files(reader: &Reader, root: &Path) -> Result<Scanned> {
    let head = reader.head().await?;
    let mut entries = BTreeMap::new();
    let mut big_files = Vec::new();
    let mut symlinks = Vec::new();
    let mut iter = reader.files().await?;
    while let Some(kv) = iter.next().await? {
        let (entry, inline) = decode_entry(&kv.value)?;
        place_entry(root, entry.clone(), inline, &mut big_files, &mut symlinks).await?;
        let known = Known {
            entry,
            verified_ns: 0,
            ctime_ns: 0,
            ino: 0,
        };
        entries.insert(known.entry.path.clone(), known);
    }
    Ok((head, entries, big_files, symlinks))
}

/// Downloads the chunks of all big files, several at a time, and writes
/// them in order. Returns the number of chunks downloaded.
async fn write_big_files(
    location: &StoreLocation,
    root: &Path,
    files: &[FileEntry],
) -> Result<usize> {
    let mut jobs = Vec::new();
    for (file_index, entry) in files.iter().enumerate() {
        if let Content::Chunks { chunk_size, chunks } = &entry.content {
            check_chunk_list(entry, *chunk_size, chunks.len())?;
            for (chunk_index, sha256) in chunks.iter().enumerate() {
                let start = chunk_index as u64 * chunk_size;
                let len = (*chunk_size).min(entry.size - start);
                jobs.push((file_index, chunk_index, sha256.clone(), len));
            }
        }
    }
    let count = jobs.len();
    let store = location.root().clone();
    // `buffered` downloads up to PARALLEL_TRANSFERS chunks at once but hands
    // them to us in the original order, so each file is written front to back.
    let mut downloads = futures::stream::iter(jobs)
        .map(|(file_index, chunk_index, sha256, len)| {
            let store = store.clone();
            async move {
                let bytes = chunks::download(&store, &sha256, len).await?;
                Ok::<_, Error>((file_index, chunk_index, bytes))
            }
        })
        .buffered(PARALLEL_TRANSFERS);

    let mut open: Option<(tokio::fs::File, Sha256, u64)> = None;
    while let Some(item) = downloads.next().await {
        let (file_index, chunk_index, bytes) = item?;
        let entry = &files[file_index];
        let path = safe_join(root, &entry.path)?;
        if chunk_index == 0 {
            open = Some((create_new(&path, entry).await?, Sha256::new(), 0));
        }
        let (file, hasher, written) = open.as_mut().expect("a file is open");
        file.write_all(&bytes).await.at(&path)?;
        hasher.update(&bytes);
        *written += bytes.len() as u64;

        let last = matches!(&entry.content, Content::Chunks { chunks, .. } if chunk_index + 1 == chunks.len());
        if last {
            let (file, hasher, written) = open.take().expect("a file is open");
            if written != entry.size || hex::encode(hasher.finalize()) != entry.sha256 {
                return Err(Error::Corrupt(format!(
                    "{} does not match its hash",
                    entry.path
                )));
            }
            finish_file(file, &path, entry).await?;
        }
    }
    Ok(count)
}

/// A chunk list must fit the file size, and chunks may not be bigger than
/// lifeboat's chunk size, so a damaged entry cannot make us load a huge
/// object into memory.
pub(crate) fn check_chunk_list(entry: &FileEntry, chunk_size: u64, count: usize) -> Result<()> {
    let fits = chunk_size > 0
        && chunk_size <= CHUNK_SIZE
        && entry.size.div_ceil(chunk_size) == count as u64;
    if !fits {
        return Err(Error::Corrupt(format!(
            "{}: chunk list does not fit the file size",
            entry.path
        )));
    }
    Ok(())
}

/// The permission bits to restore: the stored ones, or (for entries written
/// before permissions were stored) 755/644 from the exec bit.
pub(crate) fn restore_mode(entry: &FileEntry) -> u32 {
    match entry.mode {
        0 if entry.exec => 0o755,
        0 => 0o644,
        mode => mode & 0o777,
    }
}

/// Creates a new file. Fails if anything (including a symlink) already has
/// that name, so a write can never go through a link.
pub(crate) async fn create_new(path: &Path, entry: &FileEntry) -> Result<tokio::fs::File> {
    tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(restore_mode(entry))
        .open(path)
        .await
        .at(path)
}

/// Flushes a restored file and sets its permissions and modification time,
/// all through the open file handle.
async fn finish_file(mut file: tokio::fs::File, path: &Path, entry: &FileEntry) -> Result<()> {
    file.flush().await.at(path)?;
    let file = file.into_std().await;
    file.set_permissions(std::fs::Permissions::from_mode(restore_mode(entry)))
        .at(path)?;
    file.set_modified(ns_to_system_time(entry.mtime_ns))
        .at(path)
}

/// `root` joined with a stored path, refusing anything that could escape
/// `root` (absolute paths, `..`) or touch lifeboat's own `.lifeboat/`
/// folder, in case the store holds bad data.
fn safe_join(root: &Path, rel: &str) -> Result<PathBuf> {
    let path = Path::new(rel);
    let only_names =
        !rel.is_empty() && path.components().all(|c| matches!(c, Component::Normal(_)));
    let own_folder = path.components().next() == Some(Component::Normal(STATE_DIR.as_ref()));
    if !only_names || own_folder {
        return Err(Error::Corrupt(format!("unsafe path in store: {rel:?}")));
    }
    Ok(root.join(path))
}

/// Marks a restore in progress inside an existing target folder.
const RESTORING_MARKER: &str = "restoring";

/// What an existing restore target folder looks like.
enum TargetKind {
    /// Empty, or holding nothing but `.lifeboat/lock`.
    Empty,
    /// A restore into this folder was interrupted (marker, no config.json).
    /// Only meaningful while holding the folder lock.
    HalfRestored,
}

/// Restore only writes into an empty folder (not a symlink), or one it
/// recognises as an interrupted restore. Anything else is refused.
fn target_kind(target: &Path) -> Result<TargetKind> {
    let state_dir = target.join(STATE_DIR);
    if std::fs::symlink_metadata(&state_dir).is_ok_and(|m| !m.is_dir()) {
        return Err(Error::TargetNotEmpty(target.to_path_buf()));
    }
    if state_dir.join(RESTORING_MARKER).is_file() && !state_dir.join(CONFIG_FILE).exists() {
        return Ok(TargetKind::HalfRestored);
    }
    let others = std::fs::read_dir(target)
        .at(target)?
        .flatten()
        .any(|e| e.file_name() != STATE_DIR);
    if others || !local::state_dir_is_bare(target) {
        return Err(Error::TargetNotEmpty(target.to_path_buf()));
    }
    Ok(TargetKind::Empty)
}

/// Removes everything an interrupted in-place restore wrote into `target`,
/// keeping the folder itself (it may be a mount point) and the lock file
/// (the caller holds the lock; deleting a held lock file would let a new
/// command lock a fresh file next to it). The marker goes last, so a
/// failure here is still recognised next time.
fn clear_half_restore(target: &Path) -> Result<()> {
    let remove = |path: &Path| -> Result<()> {
        let meta = std::fs::symlink_metadata(path).at(path)?;
        if meta.is_dir() {
            std::fs::remove_dir_all(path).at(path)
        } else {
            std::fs::remove_file(path).at(path)
        }
    };
    for item in std::fs::read_dir(target).at(target)?.flatten() {
        if item.file_name() != STATE_DIR {
            remove(&item.path())?;
        }
    }
    let state_dir = target.join(STATE_DIR);
    for item in std::fs::read_dir(&state_dir).at(&state_dir)?.flatten() {
        let name = item.file_name();
        if name != RESTORING_MARKER && name != LOCK_FILE {
            remove(&item.path())?;
        }
    }
    remove(&state_dir.join(RESTORING_MARKER))
}

/// The name prefix of hidden restore folders for the target `name`.
fn temp_prefix(name: &str) -> String {
    format!(".{name}.lifeboat-restore-")
}

/// Removes hidden restore folders left behind by a restore that was killed
/// (its process id is no longer alive).
fn remove_stale_temp_folders(parent: &Path, name: &str) {
    let prefix = temp_prefix(name);
    let Ok(items) = std::fs::read_dir(parent) else {
        return;
    };
    for item in items.flatten() {
        let file_name = item.file_name();
        let Some(rest) = file_name.to_str().and_then(|n| n.strip_prefix(&prefix)) else {
            continue;
        };
        let pid = rest.split('-').next().unwrap_or("");
        let alive = !pid.is_empty() && Path::new("/proc").join(pid).exists();
        if !alive {
            let _ = std::fs::remove_dir_all(item.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsafe_paths_are_refused() {
        let root = Path::new("/r");
        assert!(safe_join(root, "a/b").is_ok());
        assert!(safe_join(root, ".lifeboat").is_err());
        assert!(safe_join(root, ".lifeboat/config.json").is_err());
        assert!(safe_join(root, "../x").is_err());
        assert!(safe_join(root, "/etc/passwd").is_err());
        assert!(safe_join(root, "a/../../x").is_err());
        assert!(safe_join(root, "").is_err());
        assert!(safe_join(root, "sub/.lifeboat").is_ok());
    }
}
