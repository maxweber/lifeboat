//! How lifeboat stores things in its SlateDB database: the keys and their
//! values.
//!
//! The store only ever adds keys. The one key that is replaced is `head`.
//!
//! | key                                  | value                                            |
//! |--------------------------------------|--------------------------------------------------|
//! | `meta`                               | JSON: format version, chunk size, inline limit   |
//! | `head`                               | the newest commit's SHA-256 (64 hex characters)  |
//! | `commit/<sha256>`                    | one [`CommitObject`] (JSON); the key is the      |
//! |                                      | SHA-256 of exactly these bytes                   |
//! | `number/<inverted commit number>`    | the SHA-256 of that commit (64 hex characters)   |
//! | `version/<path>\0<inverted number>`  | that path as that commit left it: [`VersionValue`] |
//! | `blob/<sha256>`                      | a small file's bytes; the key is their SHA-256   |
//! | `chunklist/<sha256>`                 | a big file's [`ChunkList`] (JSON); the key is    |
//! |                                      | the SHA-256 of the whole file                    |
//!
//! "Inverted" numbers are `u64::MAX - n` with 20 digits, so the newest
//! commit sorts first. `number/` and `version/` are indexes: both can be
//! rebuilt by walking the commits from `head` through their parents.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};

/// Files up to this size are stored inside the database (in `blob/`).
pub const INLINE_LIMIT: u64 = 256 * 1024;

/// At most this many bytes of small files go into the database with one
/// commit. Further small files of the same commit are stored as one-chunk
/// files instead, so a commit's write-ahead-log object stays small.
pub const INLINE_COMMIT_LIMIT: u64 = 64 * 1024 * 1024;

/// Bigger files are split into chunks of this size (the last one may be shorter).
pub const CHUNK_SIZE: u64 = 8 * 1024 * 1024;

/// Version of the stored format. Bumped if the layout ever changes.
///
/// - 1: only the latest version of each file (`file/<path>`).
/// - 2: add-only: every version, a chain of commits pinned by `head`.
///
/// lifeboat only opens stores of exactly this format.
pub const FORMAT_VERSION: u32 = 2;

pub(crate) const META_KEY: &str = "meta";
pub(crate) const HEAD_KEY: &str = "head";
pub(crate) const COMMIT_PREFIX: &str = "commit/";
pub(crate) const NUMBER_PREFIX: &str = "number/";
pub(crate) const VERSION_PREFIX: &str = "version/";
pub(crate) const BLOB_PREFIX: &str = "blob/";
pub(crate) const CHUNKLIST_PREFIX: &str = "chunklist/";

/// Separates the path from the commit number in a `version/` key. Unix
/// file names cannot contain it, so `version/<path>\0` is the prefix of
/// exactly one path's history, and it sorts before every other byte, so a
/// path's history comes before the history of longer paths that start with
/// it.
const VERSION_SEPARATOR: u8 = 0;

/// Hex-encoded SHA-256 of some bytes.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// True for 64 lowercase hex characters (a SHA-256 as lifeboat writes it).
pub(crate) fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// `u64::MAX - number` with 20 digits: sorts the newest commit first.
pub(crate) fn inverted(number: u64) -> String {
    format!("{:020}", u64::MAX - number)
}

/// The inverse of [`inverted`].
fn parse_inverted(digits: &[u8]) -> Option<u64> {
    if digits.len() != 20 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value: u64 = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some(u64::MAX - value)
}

pub(crate) fn blob_key(sha256: &str) -> String {
    format!("{BLOB_PREFIX}{sha256}")
}

pub(crate) fn chunklist_key(sha256: &str) -> String {
    format!("{CHUNKLIST_PREFIX}{sha256}")
}

pub(crate) fn commit_key(sha256: &str) -> String {
    format!("{COMMIT_PREFIX}{sha256}")
}

pub(crate) fn number_key(number: u64) -> String {
    format!("{NUMBER_PREFIX}{}", inverted(number))
}

/// Splits a `number/` key into the commit number.
pub(crate) fn parse_number_key(key: &[u8]) -> Result<u64> {
    key.strip_prefix(NUMBER_PREFIX.as_bytes())
        .and_then(parse_inverted)
        .ok_or_else(|| {
            Error::Corrupt(format!(
                "bad commit index key {:?}",
                String::from_utf8_lossy(key)
            ))
        })
}

/// The prefix of every `version/` key of `path`.
pub(crate) fn version_prefix(path: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(VERSION_PREFIX.len() + path.len() + 1);
    key.extend_from_slice(VERSION_PREFIX.as_bytes());
    key.extend_from_slice(path.as_bytes());
    key.push(VERSION_SEPARATOR);
    key
}

/// The `version/` key of `path` in commit `number`.
pub(crate) fn version_key(path: &str, number: u64) -> Vec<u8> {
    let mut key = version_prefix(path);
    key.extend_from_slice(inverted(number).as_bytes());
    key
}

/// The smallest key after every `version/` key of `path`.
pub(crate) fn version_group_end(path: &str) -> Vec<u8> {
    let mut key = version_prefix(path);
    *key.last_mut().expect("never empty") = VERSION_SEPARATOR + 1;
    key
}

/// Splits a `version/` key into its path and commit number.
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
    if number[0] != VERSION_SEPARATOR {
        return Err(bad());
    }
    let number = parse_inverted(&number[1..]).ok_or_else(bad)?;
    let path = std::str::from_utf8(path).map_err(|_| bad())?;
    Ok((path, number))
}

/// Everything lifeboat knows about one file in the folder (kept in the
/// local cache `.lifeboat/state.json` and used while committing).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct FileEntry {
    /// Path relative to the folder, with `/` between parts.
    pub path: String,
    /// Size in bytes (for a symlink: length of its target).
    pub size: u64,
    /// Whether the file is executable.
    pub exec: bool,
    /// Permission bits (`rwx` for user, group and others, like `0o640`).
    /// 0 for symlinks.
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
    /// Small file: the bytes are in `blob/<sha256>`, in the database.
    Inline,
    /// Big file: the bytes are in `chunks/<sha256>` objects, in this order.
    Chunks {
        /// Size of every chunk except possibly the last.
        chunk_size: u64,
        /// Hex SHA-256 of each chunk, which is also its object name. Empty
        /// when the local cache was rebuilt and the list is not known.
        chunks: Vec<String>,
    },
    /// A symbolic link pointing at `target`.
    Symlink {
        /// What the link points to.
        target: String,
    },
}

/// How a commit stores one path: the small description that goes into the
/// commit object and the `version/` index. File bytes are never in here.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Stored {
    /// A small file; its bytes are in `blob/<sha256>`.
    Blob {
        sha256: String,
        size: u64,
        mode: u32,
        mtime_ns: i64,
    },
    /// A big file; its chunk list is in `chunklist/<sha256>`.
    Chunks {
        sha256: String,
        size: u64,
        mode: u32,
        mtime_ns: i64,
    },
    /// A symbolic link.
    Symlink {
        target: String,
        mode: u32,
        mtime_ns: i64,
    },
    /// The path was deleted.
    Deleted,
}

impl Stored {
    /// The stored form of a file entry.
    pub(crate) fn of(entry: &FileEntry) -> Stored {
        match &entry.content {
            Content::Inline => Stored::Blob {
                sha256: entry.sha256.clone(),
                size: entry.size,
                mode: entry.mode,
                mtime_ns: entry.mtime_ns,
            },
            Content::Chunks { .. } => Stored::Chunks {
                sha256: entry.sha256.clone(),
                size: entry.size,
                mode: entry.mode,
                mtime_ns: entry.mtime_ns,
            },
            Content::Symlink { target } => Stored::Symlink {
                target: target.clone(),
                mode: entry.mode,
                mtime_ns: entry.mtime_ns,
            },
        }
    }

    /// The file entry for `path` (`None` for a delete). For a big file the
    /// chunk hashes are filled in from `chunks` (empty when not known).
    pub(crate) fn entry(&self, path: &str, chunks: Vec<String>) -> Option<FileEntry> {
        let file = |sha256: &str, size, mode: u32, mtime_ns, content| FileEntry {
            path: path.to_string(),
            size,
            exec: mode & 0o111 != 0,
            mode,
            mtime_ns,
            sha256: sha256.to_string(),
            content,
        };
        Some(match self {
            Stored::Blob {
                sha256,
                size,
                mode,
                mtime_ns,
            } => file(sha256, *size, *mode, *mtime_ns, Content::Inline),
            Stored::Chunks {
                sha256,
                size,
                mode,
                mtime_ns,
            } => file(
                sha256,
                *size,
                *mode,
                *mtime_ns,
                Content::Chunks {
                    chunk_size: CHUNK_SIZE,
                    chunks,
                },
            ),
            Stored::Symlink {
                target,
                mode,
                mtime_ns,
            } => FileEntry {
                path: path.to_string(),
                size: target.len() as u64,
                exec: false,
                mode: *mode,
                mtime_ns: *mtime_ns,
                sha256: sha256_hex(target.as_bytes()),
                content: Content::Symlink {
                    target: target.clone(),
                },
            },
            Stored::Deleted => return None,
        })
    }

    /// Size and SHA-256 of the content (`None` for a delete).
    pub(crate) fn size_and_sha256(&self) -> Option<(u64, String)> {
        match self {
            Stored::Blob { sha256, size, .. } | Stored::Chunks { sha256, size, .. } => {
                Some((*size, sha256.clone()))
            }
            Stored::Symlink { target, .. } => {
                Some((target.len() as u64, sha256_hex(target.as_bytes())))
            }
            Stored::Deleted => None,
        }
    }
}

/// One path in a commit object's `added` or `modified` list.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PathEntry {
    pub path: String,
    #[serde(flatten)]
    pub stored: Stored,
}

/// The value of a `version/` key: how the path looked after that commit.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct VersionValue {
    #[serde(flatten)]
    pub stored: Stored,
    /// The commit (the same number as in the key).
    pub commit: u64,
}

/// Decodes a `version/` value and checks that it belongs to `number`.
pub(crate) fn decode_version(value: &[u8], number: u64) -> Result<Stored> {
    let version: VersionValue =
        serde_json::from_slice(value).map_err(|e| Error::Corrupt(format!("history entry: {e}")))?;
    if version.commit != number {
        return Err(Error::Corrupt(format!(
            "history entry of commit {number} says commit {}",
            version.commit
        )));
    }
    Ok(version.stored)
}

/// A big file's chunks, in order: the value of `chunklist/<sha256>`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ChunkList {
    pub chunks: Vec<ChunkRef>,
}

/// One chunk: its SHA-256 (also its object name) and size.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ChunkRef {
    pub sha256: String,
    pub size: u64,
}

impl ChunkList {
    /// The chunk list of a big file entry.
    pub(crate) fn of(entry: &FileEntry) -> Option<ChunkList> {
        let Content::Chunks { chunk_size, chunks } = &entry.content else {
            return None;
        };
        let chunks = chunks
            .iter()
            .enumerate()
            .map(|(index, sha256)| ChunkRef {
                sha256: sha256.clone(),
                size: (*chunk_size).min(entry.size - index as u64 * chunk_size),
            })
            .collect();
        Some(ChunkList { chunks })
    }

    /// Checks the list against the file size: every chunk between 1 byte
    /// and [`CHUNK_SIZE`] (so a damaged list cannot make us load a huge
    /// object into memory), all together exactly `size` bytes.
    pub(crate) fn check(&self, path: &str, size: u64) -> Result<()> {
        let sizes_ok = self
            .chunks
            .iter()
            .all(|c| c.size > 0 && c.size <= CHUNK_SIZE && is_sha256_hex(&c.sha256));
        let total = self
            .chunks
            .iter()
            .try_fold(0u64, |sum, c| sum.checked_add(c.size));
        if self.chunks.is_empty() || !sizes_ok || total != Some(size) {
            return Err(Error::Corrupt(format!(
                "{path}: chunk list does not fit the file size"
            )));
        }
        Ok(())
    }
}

/// A commit, as stored under `commit/<sha256>`.
///
/// Serialised as one line of JSON with the fields in exactly this order,
/// no spaces, the paths of each list sorted by their bytes. The key is the
/// SHA-256 of the stored bytes, so the bytes of a commit never change; a
/// reader checks the hash and then parses the JSON.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct CommitObject {
    /// Commit number: 1, 2, 3, ... per store.
    pub number: u64,
    /// SHA-256 of the previous commit (`null` for the first one).
    pub parent: Option<String>,
    /// When the commit was written (RFC 3339, UTC).
    pub time: String,
    /// The commit message.
    pub message: String,
    /// Writer id of the folder that made the commit.
    pub writer: String,
    /// A random token, new for every commit, so no two commits are equal.
    pub token: String,
    /// Paths that are new in this commit.
    pub added: Vec<PathEntry>,
    /// Paths whose content or permissions changed.
    pub modified: Vec<PathEntry>,
    /// Paths that were removed.
    pub deleted: Vec<String>,
}

impl CommitObject {
    /// The stored bytes and their SHA-256 (the commit's key and name).
    pub(crate) fn encode(&self) -> (Vec<u8>, String) {
        let bytes = serde_json::to_vec(self).expect("commit objects always serialize");
        let sha256 = sha256_hex(&bytes);
        (bytes, sha256)
    }

    /// Decodes stored bytes, checking that they hash to `sha256`.
    pub(crate) fn decode(sha256: &str, bytes: &[u8]) -> Result<CommitObject> {
        if sha256_hex(bytes) != sha256 {
            return Err(Error::Corrupt(format!(
                "commit {sha256} does not match its hash"
            )));
        }
        let commit: CommitObject = serde_json::from_slice(bytes)
            .map_err(|e| Error::Corrupt(format!("commit {sha256}: {e}")))?;
        let files = commit.added.iter().chain(&commit.modified);
        if files.into_iter().any(|p| p.stored == Stored::Deleted) {
            return Err(Error::Corrupt(format!(
                "commit {sha256} lists a deleted path as added or modified"
            )));
        }
        Ok(commit)
    }

    /// The summary shown by `log` and `commit`.
    pub(crate) fn record(&self, sha256: &str) -> CommitRecord {
        let paths = |list: &[PathEntry]| list.iter().map(|p| p.path.clone()).collect();
        CommitRecord {
            number: self.number,
            sha: sha256.to_string(),
            time: self.time.clone(),
            message: self.message.clone(),
            writer: self.writer.clone(),
            added: paths(&self.added),
            modified: paths(&self.modified),
            deleted: self.deleted.clone(),
        }
    }
}

/// One commit, as shown by `lifeboat log`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct CommitRecord {
    /// Commit number: 1, 2, 3, ... per store.
    pub number: u64,
    /// The commit's SHA-256 (its name in the store).
    pub sha: String,
    /// When the commit was written (RFC 3339, UTC).
    pub time: String,
    /// The commit message.
    pub message: String,
    /// Writer id of the folder that made the commit.
    pub writer: String,
    /// Paths that are new in this commit.
    pub added: Vec<String>,
    /// Paths whose content changed.
    pub modified: Vec<String>,
    /// Paths that were removed.
    pub deleted: Vec<String>,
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

    fn blob(sha: &str) -> Stored {
        Stored::Blob {
            sha256: sha.into(),
            size: 5,
            mode: 0o644,
            mtime_ns: 1,
        }
    }

    #[test]
    fn number_keys_sort_newest_first() {
        assert!(number_key(10) < number_key(9));
        assert!(number_key(1000) < number_key(99));
        assert_eq!(number_key(0), "number/18446744073709551615");
        assert_eq!(number_key(u64::MAX), "number/00000000000000000000");
        for n in [0, 1, 42, u64::MAX] {
            assert_eq!(parse_number_key(number_key(n).as_bytes()).unwrap(), n);
        }
        assert!(parse_number_key(b"number/42").is_err());
    }

    #[test]
    fn version_keys_round_trip_and_sort() {
        let key = version_key("events/0000001.edn", 42);
        assert_eq!(
            key,
            b"version/events/0000001.edn\x0018446744073709551573".to_vec()
        );
        assert_eq!(parse_version_key(&key).unwrap(), ("events/0000001.edn", 42));
        // Newest first within one path ...
        assert!(version_key("a", 10) < version_key("a", 9));
        // ... and all of `a` before `a/b`, `a-b`, `a.txt`, and before the
        // end of its group.
        for longer in ["a/b", "a-b", "a.txt", "a\u{1}x"] {
            assert!(
                version_key("a", 0) < version_key(longer, u64::MAX),
                "{longer}"
            );
            assert!(
                version_group_end("a") <= version_key(longer, u64::MAX),
                "{longer}"
            );
        }
        assert!(version_key("a", 0) < version_group_end("a"));
        assert!(version_key("a", 1).starts_with(&version_prefix("a")));
        assert!(!version_key("a/b", 1).starts_with(&version_prefix("a")));
        assert!(parse_version_key(b"version/a").is_err());
        assert!(parse_version_key(b"version/a/18446744073709551573").is_err());
    }

    #[test]
    fn version_values() {
        let value = serde_json::to_vec(&VersionValue {
            stored: blob("ab"),
            commit: 7,
        })
        .unwrap();
        assert_eq!(
            value,
            br#"{"kind":"blob","sha256":"ab","size":5,"mode":420,"mtime_ns":1,"commit":7}"#
        );
        assert_eq!(decode_version(&value, 7).unwrap(), blob("ab"));
        assert!(decode_version(&value, 8).is_err());
        let deleted = serde_json::to_vec(&VersionValue {
            stored: Stored::Deleted,
            commit: 9,
        })
        .unwrap();
        assert_eq!(deleted, br#"{"kind":"deleted","commit":9}"#);
        assert_eq!(decode_version(&deleted, 9).unwrap(), Stored::Deleted);
        assert!(decode_version(b"", 9).is_err());
    }

    #[test]
    fn commit_objects_are_pinned_by_their_hash() {
        let commit = CommitObject {
            number: 1,
            parent: None,
            time: "2026-11-29T10:00:00.000Z".into(),
            message: "first".into(),
            writer: "vm-1".into(),
            token: "00ff".into(),
            added: vec![PathEntry {
                path: "a.txt".into(),
                stored: blob(&"0".repeat(64)),
            }],
            modified: vec![],
            deleted: vec!["old.txt".into()],
        };
        let (bytes, sha) = commit.encode();
        assert_eq!(
            String::from_utf8(bytes.clone()).unwrap(),
            format!(
                r#"{{"number":1,"parent":null,"time":"2026-11-29T10:00:00.000Z","message":"first","writer":"vm-1","token":"00ff","added":[{{"path":"a.txt","kind":"blob","sha256":"{}","size":5,"mode":420,"mtime_ns":1}}],"modified":[],"deleted":["old.txt"]}}"#,
                "0".repeat(64)
            )
        );
        assert_eq!(CommitObject::decode(&sha, &bytes).unwrap(), commit);
        let mut changed = bytes.clone();
        *changed.last_mut().unwrap() = b' ';
        assert!(CommitObject::decode(&sha, &changed).is_err());
    }

    #[test]
    fn chunk_lists_must_fit() {
        let sha = "1".repeat(64);
        let list = ChunkList {
            chunks: vec![
                ChunkRef {
                    sha256: sha.clone(),
                    size: CHUNK_SIZE,
                },
                ChunkRef {
                    sha256: sha.clone(),
                    size: 3,
                },
            ],
        };
        assert!(list.check("f", CHUNK_SIZE + 3).is_ok());
        assert!(list.check("f", CHUNK_SIZE + 4).is_err());
        let huge = ChunkList {
            chunks: vec![ChunkRef {
                sha256: sha,
                size: 1 << 40,
            }],
        };
        assert!(huge.check("f", 1 << 40).is_err());
    }
}
