//! Reading older versions of files: `lifeboat log <path>` and
//! `lifeboat cat <path> [--commit N]`.
//!
//! Every commit writes, next to the latest entry `file/<path>`, a history
//! entry `version/<path>\0<commit>` for each path it added, changed or
//! deleted (see [`crate::format`]). The versions of one path sit next to
//! each other, oldest first, so one short scan finds them all.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use futures::StreamExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use slatedb::bytes::Bytes;
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::chunks::{self, PARALLEL_TRANSFERS};
use crate::error::{Error, IoContext, Result};
use crate::format::{decode_version, parse_version_key, sha256_hex, Content, FileEntry, Version};
use crate::local::{self, now_ns};
use crate::location::StoreLocation;
use crate::restore::{check_chunk_list, create_new, restore_mode};
use crate::scan::normalize_paths;
use crate::store::Reader;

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
/// (all when `None`). A path the store never held has no versions.
pub async fn file_log(
    location: &StoreLocation,
    path: &str,
    limit: Option<usize>,
) -> Result<FileLog> {
    let reader = Reader::open(location).await?;
    let result = read_file_log(&reader, path, limit).await;
    reader.close().await?;
    result
}

async fn read_file_log(reader: &Reader, path: &str, limit: Option<usize>) -> Result<FileLog> {
    // One pass over the path's history, oldest first. Whether a version
    // was "added" or "modified" follows from the version before it.
    let mut found: Vec<(u64, Change, Option<u64>, Option<String>)> = Vec::new();
    let mut iter = reader.versions(path).await?;
    while let Some(kv) = iter.next().await? {
        let (stored, number) = parse_version_key(&kv.key)?;
        if stored != path {
            return Err(Error::Corrupt(format!("history of {path} holds {stored}")));
        }
        let existed = matches!(found.last(), Some((_, c, _, _)) if *c != Change::Deleted);
        found.push(match decode_version(&kv.value)? {
            Version::Deleted => (number, Change::Deleted, None, None),
            Version::File(entry, _) => {
                let change = if existed {
                    Change::Modified
                } else {
                    Change::Added
                };
                (number, change, Some(entry.size), Some(entry.sha256))
            }
        });
    }
    found.reverse();
    if let Some(limit) = limit {
        found.truncate(limit);
    }
    let mut versions = Vec::with_capacity(found.len());
    for (number, change, size, sha256) in found {
        let record = reader
            .commit(number)
            .await?
            .ok_or_else(|| Error::Corrupt(format!("commit {number} of {path} has no record")))?;
        versions.push(FileVersion {
            number,
            time: record.time,
            message: record.message,
            change,
            size,
            sha256,
        });
    }
    Ok(FileLog {
        path: path.to_string(),
        versions,
    })
}

/// One version of a file, found in the history.
struct Found {
    entry: FileEntry,
    inline: Bytes,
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
async fn find(location: &StoreLocation, path: &str, commit: Option<u64>) -> Result<Found> {
    let reader = Reader::open(location).await?;
    let result = find_in(&reader, path, commit).await;
    reader.close().await?;
    result
}

async fn find_in(reader: &Reader, path: &str, commit: Option<u64>) -> Result<Found> {
    let latest = reader.head().await?.commit;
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
    let Some((key, value)) = reader.version_at(path, number).await? else {
        let why = match reader.first_version_after(path, number).await? {
            Some(key) => format!(
                "it was first committed in commit {}",
                parse_version_key(&key)?.1
            ),
            None => "no commit has stored it".to_string(),
        };
        return Err(not_found(why));
    };
    let (stored, changed_in) = parse_version_key(&key)?;
    match decode_version(&value)? {
        Version::Deleted => Err(not_found(format!("it was deleted in commit {changed_in}"))),
        Version::File(entry, inline) => {
            if stored != path || entry.path != path {
                return Err(Error::Corrupt(format!(
                    "history of {path} holds {}",
                    entry.path
                )));
            }
            let inline = value.slice_ref(inline);
            Ok(Found {
                entry,
                inline,
                commit: number,
                changed_in,
            })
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
    let found = find(location, path, commit).await?;
    let stdout = Path::new("<output>");
    match &found.entry.content {
        Content::Symlink { target } => {
            check_inline(&found.entry, target.as_bytes())?;
            out.write_all(target.as_bytes()).await.at(stdout)?;
        }
        _ => write_content(location, &found, out, stdout).await?,
    }
    out.flush().await.at(stdout)?;
    Ok(found.report(None))
}

/// Like [`cat`], but into the file `output`, all or nothing: the content
/// goes into a hidden file next to `output`, which replaces `output` only
/// when it is complete and checked. The file gets the stored permission
/// bits. A symbolic link is recreated as a link.
pub async fn cat_to_file(
    location: &StoreLocation,
    path: &str,
    commit: Option<u64>,
    output: impl AsRef<Path>,
) -> Result<CatReport> {
    let found = find(location, path, commit).await?;
    let target = std::path::absolute(output.as_ref()).at(output.as_ref())?;
    let (Some(parent), Some(name)) = (target.parent(), target.file_name()) else {
        return Err(Error::Invalid(format!(
            "{}: not a file name",
            target.display()
        )));
    };
    let temp = parent.join(format!(
        ".{}.lifeboat-cat-{}-{}",
        name.to_string_lossy(),
        std::process::id(),
        now_ns()
    ));
    let written = write_file(location, &found, &temp).await.and_then(|()| {
        std::fs::rename(&temp, &target).at(&target)?;
        local::sync_dir(parent)
    });
    if written.is_err() {
        // Best effort: the hidden file is ours alone.
        let _ = std::fs::remove_file(&temp);
    }
    written?;
    Ok(found.report(Some(target.display().to_string())))
}

/// Writes one found version into the new file (or link) `path`.
async fn write_file(location: &StoreLocation, found: &Found, path: &Path) -> Result<()> {
    if let Content::Symlink { target } = &found.entry.content {
        check_inline(&found.entry, target.as_bytes())?;
        return std::os::unix::fs::symlink(target, path).at(path);
    }
    let mut file = create_new(path, &found.entry).await?;
    write_content(location, found, &mut file, path).await?;
    file.flush().await.at(path)?;
    let file = file.into_std().await;
    file.set_permissions(std::fs::Permissions::from_mode(restore_mode(&found.entry)))
        .at(path)?;
    file.sync_all().at(path)
}

/// Writes a file's bytes (inline, or downloaded chunk by chunk) to `out`,
/// checking sizes and hashes the way restore does.
async fn write_content<W: AsyncWrite + Unpin>(
    location: &StoreLocation,
    found: &Found,
    out: &mut W,
    name: &Path,
) -> Result<()> {
    let entry = &found.entry;
    let Content::Chunks { chunk_size, chunks } = &entry.content else {
        check_inline(entry, &found.inline)?;
        return out.write_all(&found.inline).await.at(name);
    };
    check_chunk_list(entry, *chunk_size, chunks.len())?;
    let store = location.root().clone();
    let mut downloads = futures::stream::iter(chunks.iter().enumerate())
        .map(|(index, sha256)| {
            let store = store.clone();
            let len = (*chunk_size).min(entry.size - index as u64 * chunk_size);
            async move { chunks::download(&store, sha256, len).await }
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

/// Inline bytes (or a link target) must match the entry's size and hash.
fn check_inline(entry: &FileEntry, bytes: &[u8]) -> Result<()> {
    if bytes.len() as u64 != entry.size || sha256_hex(bytes) != entry.sha256 {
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
