//! Rebuilding a folder from a store, for example on a new machine after the
//! old one died.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};

use futures::StreamExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::chunks::{self, PARALLEL_TRANSFERS};
use crate::error::{Error, IoContext, Result};
use crate::format::{decode_entry, sha256_hex, Content, FileEntry};
use crate::local::{self, now_ns, ns_to_system_time, Config, Known, LocalState};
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
/// to the store, ready for the next commit.
pub async fn restore(url: &str, dir: impl AsRef<Path>) -> Result<RestoreReport> {
    restore_at(StoreLocation::parse(url)?, dir).await
}

/// Like [`restore`], with a store location you built yourself.
pub async fn restore_at(location: StoreLocation, dir: impl AsRef<Path>) -> Result<RestoreReport> {
    let root = std::path::absolute(dir.as_ref()).at(dir.as_ref())?;
    ensure_empty(&root)?;
    // Read the epoch before the data, so the epoch is never newer than what we saw.
    let writer_epoch = current_epoch(&location)
        .await?
        .ok_or_else(|| Error::StoreNotFound(location.url().to_string()))?;
    std::fs::create_dir_all(&root).at(&root)?;

    let reader = Reader::open(&location).await?;
    let scanned = write_small_files(&reader, &root).await;
    reader.close().await?;
    let (head, entries, big_files, symlinks) = scanned?;

    let chunks_downloaded = write_big_files(&location, &root, &big_files).await?;
    // Links last: then no file write can ever follow a restored link.
    for entry in &symlinks {
        if let Content::Symlink { target } = &entry.content {
            let path = safe_join(&root, &entry.path)?;
            std::os::unix::fs::symlink(target, &path).at(&path)?;
        }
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
        &root,
        &LocalState {
            head,
            rebuilt: false,
            entries,
        },
    )?;
    local::write_config(
        &root,
        &Config {
            store: location.url().to_string(),
            writer_id: local::new_writer_id(),
            writer_epoch,
            claiming_epoch: None,
        },
    )?;
    Ok(report)
}

type Scanned = (u64, BTreeMap<String, Known>, Vec<FileEntry>, Vec<FileEntry>);

/// Reads all file entries. Writes the inline (small) files right away and
/// returns the big files and symlinks for later.
async fn write_small_files(reader: &Reader, root: &Path) -> Result<Scanned> {
    let head = reader.head().await?.commit;
    let started_ns = now_ns();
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
                tokio::fs::write(&path, inline).await.at(&path)?;
                finish_file(&path, &entry)?;
            }
            Content::Chunks { .. } => big_files.push(entry.clone()),
            Content::Symlink { .. } => symlinks.push(entry.clone()),
        }
        let known = Known {
            entry,
            verified_ns: started_ns,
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
        if let Content::Chunks { chunks, .. } = &entry.content {
            for (chunk_index, sha256) in chunks.iter().enumerate() {
                jobs.push((file_index, chunk_index, sha256.clone()));
            }
        }
    }
    let count = jobs.len();
    let store = location.root().clone();
    // `buffered` downloads up to PARALLEL_TRANSFERS chunks at once but hands
    // them to us in the original order, so each file is written front to back.
    let mut downloads = futures::stream::iter(jobs)
        .map(|(file_index, chunk_index, sha256)| {
            let store = store.clone();
            async move {
                let bytes = chunks::download(&store, &sha256).await?;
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
            let file = tokio::fs::File::create(&path).await.at(&path)?;
            open = Some((file, Sha256::new(), 0));
        }
        let (file, hasher, written) = open.as_mut().expect("a file is open");
        file.write_all(&bytes).await.at(&path)?;
        hasher.update(&bytes);
        *written += bytes.len() as u64;

        let last = matches!(&entry.content, Content::Chunks { chunks, .. } if chunk_index + 1 == chunks.len());
        if last {
            let (mut file, hasher, written) = open.take().expect("a file is open");
            file.flush().await.at(&path)?;
            drop(file);
            if written != entry.size || hex::encode(hasher.finalize()) != entry.sha256 {
                return Err(Error::Corrupt(format!(
                    "{} does not match its hash",
                    entry.path
                )));
            }
            finish_file(&path, entry)?;
        }
    }
    Ok(count)
}

/// Sets the exec bit and the modification time of a restored file.
fn finish_file(path: &Path, entry: &FileEntry) -> Result<()> {
    let mode = if entry.exec { 0o755 } else { 0o644 };
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).at(path)?;
    let file = std::fs::File::options().write(true).open(path).at(path)?;
    file.set_modified(ns_to_system_time(entry.mtime_ns))
        .at(path)
}

/// `root` joined with a stored path, refusing anything that could escape
/// `root` (absolute paths, `..`), in case the store holds bad data.
fn safe_join(root: &Path, rel: &str) -> Result<PathBuf> {
    let path = Path::new(rel);
    let only_names =
        !rel.is_empty() && path.components().all(|c| matches!(c, Component::Normal(_)));
    if !only_names {
        return Err(Error::Corrupt(format!("unsafe path in store: {rel:?}")));
    }
    Ok(root.join(path))
}

/// Restore only writes into a missing or empty folder.
fn ensure_empty(root: &Path) -> Result<()> {
    match std::fs::read_dir(root) {
        Ok(mut items) => {
            if items.next().is_some() {
                return Err(Error::TargetNotEmpty(root.to_path_buf()));
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).at(root),
    }
}
