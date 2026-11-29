//! Reading older versions of files: `lifeboat log <path>` and
//! `lifeboat cat <path> [--commit N]`.
//!
//! Every commit writes a small entry `version/<path>\0<inverted number>`
//! for each path it added, changed or deleted (see [`crate::format`]). The
//! entries of one path sit next to each other, newest first, so the newest
//! versions are found without reading the older ones.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use futures::{StreamExt, TryStreamExt};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::chunks::{self, PARALLEL_TRANSFERS};
use crate::error::{Error, IoContext, Result};
use crate::format::{Content, FileEntry, Stored};
use crate::local::{self, now_ns, FolderLock};
use crate::location::StoreLocation;
use crate::restore::{create_new, restore_mode};
use crate::scan::normalize_paths;
use crate::store::{Reader, PARALLEL_READS};

/// What a commit did to one path.
#[derive(Serialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Change {
    /// The path was new (or came back after a delete).
    Added,
    /// The path's content or permissions changed.
    Modified,
    /// The path was removed.
    Deleted,
}

/// One version of a file, as shown by `lifeboat log <path>`.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct FileVersion {
    /// The commit that wrote this version.
    pub number: u64,
    /// When that commit was written (RFC 3339, UTC).
    pub time: String,
    /// That commit's message.
    pub message: String,
    /// Added, modified or deleted.
    pub change: Change,
    /// Size in bytes (`None` for a delete).
    pub size: Option<u64>,
    /// Hex SHA-256 of the content (`None` for a delete).
    pub sha256: Option<String>,
}

/// The history of one path, newest first.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct FileLog {
    /// The path, relative to the folder.
    pub path: String,
    /// Its versions, newest first.
    pub versions: Vec<FileVersion>,
}

/// What `cat` wrote.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct CatReport {
    /// The path, relative to the folder.
    pub path: String,
    /// The commit asked for (the latest one if none was given).
    pub commit: u64,
    /// The commit that wrote this version (the same or an earlier one).
    pub changed_in: u64,
    /// Size in bytes (for a symbolic link: the length of its target).
    pub size: u64,
    /// Hex SHA-256 of the content.
    pub sha256: String,
    /// True for a symbolic link.
    pub symlink: bool,
    /// The file written, or `None` for standard output.
    pub output: Option<String>,
}

/// Turns a path as stored (relative to the top of the folder, with `/`
/// between parts) into lifeboat's form: `.` parts dropped, `..` resolved,
/// a leading `/` ignored. The whole folder is refused: give a file.
pub fn stored_path(given: &str) -> Result<String> {
    let mut paths = normalize_paths(Path::new("/"), &[given.to_string()])?;
    paths
        .pop()
        .ok_or_else(|| Error::Invalid(format!("{given:?} is the whole folder; give a file path")))
}

/// The versions of `path` in the store, newest first; at most `limit`
/// (all when `None`). A path the store never held has no versions; a
/// folder is refused (only files are stored).
///
/// Reads at most `limit + 1` small history entries (the one after the last
/// shown tells whether that one was added or modified), then each shown
/// commit's object for its time and message.
pub async fn file_log(
    location: &StoreLocation,
    path: &str,
    limit: Option<usize>,
) -> Result<FileLog> {
    let reader = Reader::open_protected(location).await?;
    let result = read_file_log(&reader, path, limit).await;
    reader.close().await?;
    result
}

async fn read_file_log(reader: &Reader, path: &str, limit: Option<usize>) -> Result<FileLog> {
    let found = reader
        .versions(path, limit.map(|l| l.saturating_add(1)))
        .await?;
    if found.is_empty() && limit != Some(0) && reader.has_paths_under(path).await? {
        return Err(Error::Invalid(format!(
            "{path} is a folder; lifeboat log takes a file path"
        )));
    }
    let shown = limit.unwrap_or(found.len()).min(found.len());
    let versions = (0..shown).map(|i| {
        let (number, stored) = &found[i];
        let existed_before = found
            .get(i + 1)
            .is_some_and(|(_, older)| *older != Stored::Deleted);
        let change = match stored {
            Stored::Deleted => Change::Deleted,
            _ if existed_before => Change::Modified,
            _ => Change::Added,
        };
        (*number, change, stored.size_and_sha256())
    });
    let versions = futures::stream::iter(versions)
        .map(|(number, change, content)| async move {
            let (_, commit) = reader.commit_by_number(number).await?;
            Ok::<_, Error>(FileVersion {
                number,
                time: commit.time,
                message: commit.message,
                change,
                size: content.as_ref().map(|(size, _)| *size),
                sha256: content.map(|(_, sha)| sha),
            })
        })
        .buffered(PARALLEL_READS)
        .try_collect()
        .await?;
    Ok(FileLog {
        path: path.to_string(),
        versions,
    })
}

/// One version of a file, found in the history.
struct Found {
    entry: FileEntry,
    commit: u64,
    changed_in: u64,
}

impl Found {
    fn report(&self, output: Option<String>) -> CatReport {
        CatReport {
            path: self.entry.path.clone(),
            commit: self.commit,
            changed_in: self.changed_in,
            size: self.entry.size,
            sha256: self.entry.sha256.clone(),
            symlink: matches!(self.entry.content, Content::Symlink { .. }),
            output,
        }
    }
}

/// Finds `path` as it was at commit `commit` (the latest when `None`).
async fn find(reader: &Reader, path: &str, commit: Option<u64>) -> Result<Found> {
    let (_, latest) = reader.head_and_number().await?;
    let number = commit.unwrap_or(latest);
    if commit.is_some() && (number == 0 || number > latest) {
        return Err(Error::CommitNotFound {
            commit: number,
            latest,
        });
    }
    let not_found = |why: String| Error::FileNotFound {
        path: path.to_string(),
        commit: number,
        why,
    };
    match reader.version_at(path, number).await? {
        Some((changed_in, Stored::Deleted)) => {
            Err(not_found(format!("it was deleted in commit {changed_in}")))
        }
        Some((changed_in, stored)) => Ok(Found {
            entry: stored.entry(path, Vec::new()).expect("not a delete"),
            commit: number,
            changed_in,
        }),
        None => {
            let why = match reader.first_version_after(path, number).await? {
                Some(first) => format!("it was first committed in commit {first}"),
                None if reader.has_paths_under(path).await? => {
                    "it is a folder; give a file path".to_string()
                }
                None => "no commit has stored it".to_string(),
            };
            Err(not_found(why))
        }
    }
}

/// Writes the content of `path` at commit `commit` (the latest when
/// `None`) to `out`, for example standard output. The content is checked
/// against its SHA-256 on the way; a mismatch is an error, but the bytes
/// before it have been written already. For a symbolic link, the link's
/// target is written.
pub async fn cat<W: AsyncWrite + Unpin>(
    location: &StoreLocation,
    path: &str,
    commit: Option<u64>,
    out: &mut W,
) -> Result<CatReport> {
    let reader = Reader::open_protected(location).await?;
    let result = async {
        let found = find(&reader, path, commit).await?;
        let name = Path::new("<output>");
        match &found.entry.content {
            Content::Symlink { target } => {
                out.write_all(target.as_bytes()).await.at(name)?;
            }
            _ => write_content(&reader, location, &found.entry, out, name).await?,
        }
        out.flush().await.at(name)?;
        Ok(found.report(None))
    }
    .await;
    reader.close().await?;
    result
}

/// Like [`cat`], but into the file `output`, all or nothing: the content
/// goes into a hidden file first, which replaces `output` only when it is
/// complete and checked. The file gets the stored permission bits; a
/// symbolic link is recreated as a link.
///
/// When `output` lies inside a connected lifeboat folder, the hidden file
/// is in that folder's `.lifeboat/tmp/` (never committed, removed by the
/// next such command if this one is interrupted), and the folder lock is
/// held meanwhile, so a commit never sees a half-written file. Elsewhere it
/// is `.<name>.lifeboat-cat-<pid>-<time>` next to `output`.
pub async fn cat_to_file(
    location: &StoreLocation,
    path: &str,
    commit: Option<u64>,
    output: impl AsRef<Path>,
) -> Result<CatReport> {
    let target = std::path::absolute(output.as_ref()).at(output.as_ref())?;
    let (Some(parent), Some(name)) = (target.parent(), target.file_name()) else {
        return Err(Error::Invalid(format!(
            "{}: not a file name",
            target.display()
        )));
    };
    let name = name.to_string_lossy().into_owned();
    let (temp, _lock) = match local::find_folder(parent).ok() {
        Some(host) => {
            let lock = FolderLock::acquire(&host).await?;
            let tmp = local::fresh_tmp_dir(&host)?;
            let temp = tmp.join(format!("cat-{}-{}", std::process::id(), now_ns()));
            (temp, Some(lock))
        }
        None => {
            let prefix = format!(".{name}.lifeboat-cat-");
            local::remove_stale_temps(parent, &prefix);
            let temp = parent.join(format!("{prefix}{}-{}", std::process::id(), now_ns()));
            (temp, None)
        }
    };
    let reader = Reader::open_protected(location).await?;
    let written = async {
        let found = find(&reader, path, commit).await?;
        write_file(&reader, location, &found.entry, &temp).await?;
        std::fs::rename(&temp, &target).at(&target)?;
        local::sync_dir(parent)?;
        Ok::<_, Error>(found)
    }
    .await;
    let closed = reader.close().await;
    if written.is_err() {
        // Best effort: the hidden file is ours alone.
        let _ = std::fs::remove_file(&temp);
    }
    let found = written?;
    closed?;
    Ok(found.report(Some(target.display().to_string())))
}

/// Writes one found version into the new file (or link) `path`.
async fn write_file(
    reader: &Reader,
    location: &StoreLocation,
    entry: &FileEntry,
    path: &Path,
) -> Result<()> {
    if let Content::Symlink { target } = &entry.content {
        return std::os::unix::fs::symlink(target, path).at(path);
    }
    let mut file = create_new(path, entry).await?;
    write_content(reader, location, entry, &mut file, path).await?;
    file.flush().await.at(path)?;
    let file = file.into_std().await;
    file.set_permissions(std::fs::Permissions::from_mode(restore_mode(entry)))
        .at(path)?;
    file.sync_all().at(path)
}

/// Writes a file's bytes (from `blob/`, or downloaded chunk by chunk) to
/// `out`, checking sizes and hashes the way restore does.
async fn write_content<W: AsyncWrite + Unpin>(
    reader: &Reader,
    location: &StoreLocation,
    entry: &FileEntry,
    out: &mut W,
    name: &Path,
) -> Result<()> {
    if matches!(entry.content, Content::Inline) {
        let bytes = reader.blob(&entry.sha256).await?;
        if bytes.len() as u64 != entry.size {
            return Err(Error::Corrupt(format!(
                "{} does not match its size",
                entry.path
            )));
        }
        return out.write_all(&bytes).await.at(name);
    }
    let list = reader
        .chunklist(&entry.path, &entry.sha256, entry.size)
        .await?;
    let store = location.root().clone();
    let mut downloads = futures::stream::iter(list.chunks)
        .map(|chunk| {
            let store = store.clone();
            async move { chunks::download(&store, &chunk.sha256, chunk.size).await }
        })
        .buffered(PARALLEL_TRANSFERS);
    let mut hasher = Sha256::new();
    let mut written = 0u64;
    while let Some(bytes) = downloads.next().await {
        let bytes = bytes?;
        out.write_all(&bytes).await.at(name)?;
        hasher.update(&bytes);
        written += bytes.len() as u64;
    }
    if written != entry.size || hex::encode(hasher.finalize()) != entry.sha256 {
        return Err(Error::Corrupt(format!(
            "{} does not match its hash",
            entry.path
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_paths() {
        assert_eq!(stored_path("events/1.edn").unwrap(), "events/1.edn");
        assert_eq!(stored_path("./a/../b").unwrap(), "b");
        assert_eq!(stored_path("/notes.md").unwrap(), "notes.md");
        assert!(stored_path("../x").is_err());
        assert!(stored_path(".").is_err());
        assert!(stored_path("").is_err());
    }
}
