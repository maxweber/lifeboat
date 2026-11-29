//! Rebuilding a folder from a store, for example on a new machine after the
//! old one died.
//!
//! Restore is all or nothing: everything is written into a hidden folder
//! next to the target (`.<name>.lifeboat-restore-…`), `.lifeboat/config.json`
//! is written last, and only then is the folder renamed into place. A
//! folder counts as restored only when `.lifeboat/config.json` exists.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};

use futures::StreamExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::chunks::{self, PARALLEL_TRANSFERS};
use crate::error::{Error, IoContext, Result};
use crate::format::{decode_entry, sha256_hex, Content, FileEntry, Head, CHUNK_SIZE};
use crate::local::{self, now_ns, ns_to_system_time, Config, Known, LocalState, STATE_DIR};
use crate::location::StoreLocation;
use crate::store::{current_epoch, Reader};

/// What `restore` did.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    /// The store URL.
    pub store: String,
    /// The restored folder.
    pub folder: String,
    /// The commit that was restored (the latest one).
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
    let target = std::path::absolute(dir.as_ref()).at(dir.as_ref())?;
    ensure_empty(&target)?;
    let parent = target
        .parent()
        .ok_or_else(|| Error::Invalid("cannot restore into the root folder".into()))?;
    let name = target
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| Error::Invalid(format!("{}: unusable folder name", target.display())))?;
    std::fs::create_dir_all(parent).at(parent)?;
    let temp = parent.join(format!(
        ".{name}.lifeboat-restore-{}-{}",
        std::process::id(),
        now_ns()
    ));
    std::fs::create_dir(&temp).at(&temp)?;

    let restored = restore_into(&location, &temp).await;
    let moved = restored.and_then(|report| {
        // A rename replaces a missing or empty target in one step.
        std::fs::rename(&temp, &target).at(&target)?;
        local::sync_dir(parent)?;
        Ok(report)
    });
    match moved {
        Ok(mut report) => {
            report.folder = target.display().to_string();
            Ok(report)
        }
        Err(e) => {
            // Best effort: the half-written temporary folder is ours alone.
            let _ = std::fs::remove_dir_all(&temp);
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
    let scanned = write_small_files(&reader, root).await;
    reader.close().await?;
    let (stored_head, mut entries, big_files, symlinks) = scanned?;
    let head = stored_head.commit;
    let head_token = stored_head.token;

    let chunks_downloaded = write_big_files(location, root, &big_files).await?;
    // Links last: then no file write can ever go through a restored link.
    for entry in &symlinks {
        if let Content::Symlink { target } = &entry.content {
            let path = safe_join(root, &entry.path)?;
            std::os::unix::fs::symlink(target, &path).at(&path)?;
        }
    }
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
        },
    )?;
    Ok(report)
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
            Content::Chunks { .. } => big_files.push(entry.clone()),
            Content::Symlink { .. } => symlinks.push(entry.clone()),
        }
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
fn check_chunk_list(entry: &FileEntry, chunk_size: u64, count: usize) -> Result<()> {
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
fn restore_mode(entry: &FileEntry) -> u32 {
    match entry.mode {
        0 if entry.exec => 0o755,
        0 => 0o644,
        mode => mode & 0o777,
    }
}

/// Creates a new file. Fails if anything (including a symlink) already has
/// that name, so a write can never go through a link.
async fn create_new(path: &Path, entry: &FileEntry) -> Result<tokio::fs::File> {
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

/// Restore only writes into a missing or empty folder (not a symlink).
fn ensure_empty(root: &Path) -> Result<()> {
    match std::fs::symlink_metadata(root) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).at(root),
        Ok(meta) if !meta.is_dir() => return Err(Error::TargetNotEmpty(root.to_path_buf())),
        Ok(_) => {}
    }
    let mut items = std::fs::read_dir(root).at(root)?;
    if items.next().is_some() {
        return Err(Error::TargetNotEmpty(root.to_path_buf()));
    }
    Ok(())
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
