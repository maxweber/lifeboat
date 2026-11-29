//! How lifeboat stores things in its SlateDB database: the keys, the file
//! entries and the commit records.
//!
//! | key                             | value                                          |
//! |---------------------------------|------------------------------------------------|
//! | `meta`                          | JSON: format version, chunk size, inline limit |
//! | `head`                          | JSON: latest commit number, writer id, token   |
//! | `commit/<20 digits>`            | JSON: one [`CommitRecord`]                     |
//! | `file/<path>`                   | the latest [`FileEntry`], see [`encode_entry`] |
//! | `version/<path>\0<20 digits>`   | that path as of that commit: a file entry like |
//! |                                 | `file/<path>`, or [`TOMBSTONE`] if deleted     |

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};

/// Files up to this size are stored inside the database ("inline").
pub const INLINE_LIMIT: u64 = 256 * 1024;

/// At most this many bytes of small files go inline into one commit. Further
/// small files of the same commit are stored as one-chunk files instead, so
/// a commit's write-ahead-log object stays small. Each inline file is
/// written twice (latest entry and history entry), so the object holds up
/// to twice this much.
pub const INLINE_COMMIT_LIMIT: u64 = 32 * 1024 * 1024;

/// Bigger files are split into chunks of this size (the last one may be shorter).
pub const CHUNK_SIZE: u64 = 8 * 1024 * 1024;

/// Version of the stored format. Bumped if the layout ever changes.
///
/// - 1: only the latest version of each file (`file/<path>`).
/// - 2: also every earlier version (`version/<path>\0<commit>`).
///
/// lifeboat only opens stores of exactly this format.
pub const FORMAT_VERSION: u32 = 2;

pub(crate) const META_KEY: &str = "meta";
pub(crate) const HEAD_KEY: &str = "head";
pub(crate) const COMMIT_PREFIX: &str = "commit/";
pub(crate) const FILE_PREFIX: &str = "file/";
pub(crate) const VERSION_PREFIX: &str = "version/";

/// Starts every stored file entry, so we can recognise (and later evolve) it.
const ENTRY_MAGIC: &[u8] = b"LB1\n";

/// The whole value of a history key whose path was deleted in that commit.
///
/// Four fixed bytes, "lifeboat: deleted". They can never be mistaken for a
/// file entry (those start with `LB1\n`), and an empty or cut-off value is
/// reported as damaged instead of being read as "deleted". The commit
/// number is in the key and the time is in the commit record, so the
/// tombstone needs nothing else.
pub const TOMBSTONE: &[u8] = b"LBD\n";

/// Separates the path from the commit number in a history key. Unix file
/// names cannot contain it, so `version/<path>\0` is the prefix of exactly
/// one path's history, and it sorts before every other byte, so a path's
/// history comes before the history of longer paths that start with it.
const VERSION_SEPARATOR: u8 = 0;

/// The key of a file entry.
pub(crate) fn file_key(path: &str) -> String {
    format!("{FILE_PREFIX}{path}")
}

/// The key of a commit record. Zero-padded so keys sort in commit order.
pub(crate) fn commit_key(number: u64) -> String {
    format!("{COMMIT_PREFIX}{number:020}")
}

/// The prefix of every history key of `path`.
pub(crate) fn version_prefix(path: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(VERSION_PREFIX.len() + path.len() + 1);
    key.extend_from_slice(VERSION_PREFIX.as_bytes());
    key.extend_from_slice(path.as_bytes());
    key.push(VERSION_SEPARATOR);
    key
}

/// The commit-number part of a history key (zero-padded, so keys sort in
/// commit order).
pub(crate) fn version_suffix(number: u64) -> String {
    format!("{number:020}")
}

/// The history key of `path` in commit `number`.
pub(crate) fn version_key(path: &str, number: u64) -> Vec<u8> {
    let mut key = version_prefix(path);
    key.extend_from_slice(version_suffix(number).as_bytes());
    key
}

/// Splits a history key into its path and commit number.
pub(crate) fn parse_version_key(key: &[u8]) -> Result<(&str, u64)> {
    let bad = || {
        Error::Corrupt(format!(
            "bad history key {:?}",
            String::from_utf8_lossy(key)
        ))
    };
    let rest = key
        .strip_prefix(VERSION_PREFIX.as_bytes())
        .ok_or_else(bad)?;
    let split = rest.len().checked_sub(21).ok_or_else(bad)?;
    let (path, number) = (&rest[..split], &rest[split..]);
    if number[0] != VERSION_SEPARATOR || !number[1..].iter().all(u8::is_ascii_digit) {
        return Err(bad());
    }
    let path = std::str::from_utf8(path).map_err(|_| bad())?;
    let number = std::str::from_utf8(&number[1..])
        .ok()
        .and_then(|n| n.parse().ok())
        .ok_or_else(bad)?;
    Ok((path, number))
}

/// A history value: the file as it was after a commit, or "deleted".
pub(crate) enum Version<'a> {
    /// The path was added or changed: its entry and inline bytes.
    File(FileEntry, &'a [u8]),
    /// The path was deleted.
    Deleted,
}

/// Decodes a history value: a file entry or the [`TOMBSTONE`].
pub(crate) fn decode_version(value: &[u8]) -> Result<Version<'_>> {
    if value == TOMBSTONE {
        return Ok(Version::Deleted);
    }
    let (entry, inline) = decode_entry(value)?;
    Ok(Version::File(entry, inline))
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

    #[test]
    fn version_keys_round_trip_and_sort() {
        let key = version_key("events/0000001.edn", 42);
        assert_eq!(key, b"version/events/0000001.edn\x0000000000000000000042");
        assert_eq!(parse_version_key(&key).unwrap(), ("events/0000001.edn", 42));
        // In commit order within one path ...
        assert!(version_key("a", 9) < version_key("a", 10));
        // ... and all of `a` before `a/b`, `a-b` and `a.txt`.
        for longer in ["a/b", "a-b", "a.txt", "a\u{1}"] {
            assert!(
                version_key("a", u64::MAX) < version_key(longer, 0),
                "{longer}"
            );
        }
        assert!(version_key("a", 1).starts_with(&version_prefix("a")));
        assert!(!version_key("a/b", 1).starts_with(&version_prefix("a")));
        assert!(parse_version_key(b"version/a").is_err());
        assert!(parse_version_key(b"version/a/00000000000000000001").is_err());
        assert!(parse_version_key(b"file/a\x0000000000000000000001").is_err());
    }

    #[test]
    fn tombstones_are_not_file_entries() {
        assert!(matches!(decode_version(TOMBSTONE), Ok(Version::Deleted)));
        assert!(decode_version(b"").is_err());
        assert!(decode_version(b"LBD").is_err());
        assert!(decode_version(b"LBD\nx").is_err());
        let entry = FileEntry {
            path: "a".into(),
            size: 1,
            exec: false,
            mode: 0o644,
            mtime_ns: 0,
            sha256: sha256_hex(b"x"),
            content: Content::Inline,
        };
        let value = encode_entry(&entry, b"x");
        assert!(matches!(decode_version(&value), Ok(Version::File(e, b"x")) if e == entry));
    }
}
