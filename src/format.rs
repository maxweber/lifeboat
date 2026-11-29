//! How lifeboat stores things in its SlateDB database: the keys, the file
//! entries and the commit records.
//!
//! | key                    | value                                         |
//! |------------------------|-----------------------------------------------|
//! | `meta`                 | JSON: format version, chunk size, inline limit |
//! | `head`                 | JSON: latest commit number, writer id, token   |
//! | `commit/<20 digits>`   | JSON: one [`CommitRecord`]                     |
//! | `file/<path>`          | one [`FileEntry`], see [`encode_entry`]        |

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};

/// Files up to this size are stored inside the database ("inline").
pub const INLINE_LIMIT: u64 = 256 * 1024;

/// At most this many bytes of small files go inline into one commit. Further
/// small files of the same commit are stored as one-chunk files instead, so
/// a commit's write-ahead-log object stays small.
pub const INLINE_COMMIT_LIMIT: u64 = 64 * 1024 * 1024;

/// Bigger files are split into chunks of this size (the last one may be shorter).
pub const CHUNK_SIZE: u64 = 8 * 1024 * 1024;

/// Version of the stored format. Bumped if the layout ever changes.
pub const FORMAT_VERSION: u32 = 1;

pub(crate) const META_KEY: &str = "meta";
pub(crate) const HEAD_KEY: &str = "head";
pub(crate) const COMMIT_PREFIX: &str = "commit/";
pub(crate) const FILE_PREFIX: &str = "file/";

/// Starts every stored file entry, so we can recognise (and later evolve) it.
const ENTRY_MAGIC: &[u8] = b"LB1\n";

/// The key of a file entry.
pub(crate) fn file_key(path: &str) -> String {
    format!("{FILE_PREFIX}{path}")
}

/// The key of a commit record. Zero-padded so keys sort in commit order.
pub(crate) fn commit_key(number: u64) -> String {
    format!("{COMMIT_PREFIX}{number:020}")
}

/// Hex-encoded SHA-256 of some bytes.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Everything lifeboat knows about one file in the folder.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct FileEntry {
    /// Path relative to the folder, with `/` between parts.
    pub path: String,
    /// Size in bytes (for a symlink: length of its target).
    pub size: u64,
    /// Whether the file is executable.
    pub exec: bool,
    /// Permission bits (`rwx` for user, group and others, like `0o640`).
    /// 0 for symlinks and for entries from before permissions were stored.
    #[serde(default)]
    pub mode: u32,
    /// Last modification time, in nanoseconds since 1970-01-01 UTC.
    pub mtime_ns: i64,
    /// Hex SHA-256 of the whole file (for a symlink: of its target).
    pub sha256: String,
    /// Where the bytes are.
    #[serde(flatten)]
    pub content: Content,
}

/// Where a file's bytes are kept.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Content {
    /// Small file: the bytes are stored right after the entry, in the database.
    Inline,
    /// Big file: the bytes are in `chunks/<sha256>` objects, in this order.
    Chunks {
        /// Size of every chunk except possibly the last.
        chunk_size: u64,
        /// Hex SHA-256 of each chunk, which is also its object name.
        chunks: Vec<String>,
    },
    /// A symbolic link pointing at `target`.
    Symlink {
        /// What the link points to.
        target: String,
    },
}

/// Encodes a file entry as a database value:
/// `LB1\n`, then the entry as one line of JSON, then `\n`, then (for inline
/// files) the file's raw bytes.
pub(crate) fn encode_entry(entry: &FileEntry, inline: &[u8]) -> Vec<u8> {
    let json = serde_json::to_vec(entry).expect("file entries always serialize");
    let mut out = Vec::with_capacity(ENTRY_MAGIC.len() + json.len() + 1 + inline.len());
    out.extend_from_slice(ENTRY_MAGIC);
    out.extend_from_slice(&json);
    out.push(b'\n');
    out.extend_from_slice(inline);
    out
}

/// Decodes a value written by [`encode_entry`] into the entry and its inline bytes.
pub(crate) fn decode_entry(value: &[u8]) -> Result<(FileEntry, &[u8])> {
    let rest = value
        .strip_prefix(ENTRY_MAGIC)
        .ok_or_else(|| Error::Corrupt("file entry has an unknown format".into()))?;
    // JSON never contains a raw newline, so the first one ends the header.
    let end = rest
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| Error::Corrupt("file entry has no header end".into()))?;
    let entry: FileEntry = serde_json::from_slice(&rest[..end])
        .map_err(|e| Error::Corrupt(format!("file entry header: {e}")))?;
    Ok((entry, &rest[end + 1..]))
}

/// One commit, as shown by `lifeboat log`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct CommitRecord {
    /// Commit number: 1, 2, 3, ... per store.
    pub number: u64,
    /// When the commit was written (RFC 3339, UTC).
    pub time: String,
    /// The commit message.
    pub message: String,
    /// Writer id of the folder that made the commit.
    #[serde(default)]
    pub writer: String,
    /// Paths that are new in this commit.
    pub added: Vec<String>,
    /// Paths whose content changed.
    pub modified: Vec<String>,
    /// Paths that were removed.
    pub deleted: Vec<String>,
}

/// The `head` value: number of the latest commit and who made it.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Head {
    pub commit: u64,
    /// Writer id of the folder that made the latest commit (or created the store).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer: Option<String>,
    /// A random token, new for every commit. A folder recognises its own
    /// newest commit by this token, not by its writer id: copies of a
    /// folder (a forked VM, a disk snapshot) share the writer id, but never
    /// a commit token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

/// The `meta` value, written once when the store is created.
#[derive(Serialize, Deserialize, Debug)]
pub(crate) struct Meta {
    pub format: u32,
    pub chunk_size: u64,
    pub inline_limit: u64,
}

impl Meta {
    pub(crate) fn current() -> Self {
        Meta {
            format: FORMAT_VERSION,
            chunk_size: CHUNK_SIZE,
            inline_limit: INLINE_LIMIT,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entry_round_trip() {
        let entry = FileEntry {
            path: "events/0000001.edn".into(),
            size: 5,
            exec: false,
            mode: 0o644,
            mtime_ns: 1_700_000_000_000_000_000,
            sha256: sha256_hex(b"hello"),
            content: Content::Inline,
        };
        let value = encode_entry(&entry, b"hel\nlo");
        let (back, bytes) = decode_entry(&value).unwrap();
        assert_eq!(back, entry);
        assert_eq!(bytes, b"hel\nlo");
    }

    #[test]
    fn commit_keys_sort_numerically() {
        assert!(commit_key(9) < commit_key(10));
        assert!(commit_key(99) < commit_key(1000));
    }
}
