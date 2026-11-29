//! Finding what changed in the folder since the last commit.
//!
//! For each file we compare size, modification time, change time (ctime),
//! inode number and permissions with the last known entry. Only when one of
//! them differs (or the entry is "racy", see [`Known::is_racy`]) do we read
//! the file and compute its SHA-256. Files that are known but no longer on
//! disk (or now ignored) are deletions.
//!
//! A file that cannot be stored (its name is not UTF-8, or it cannot be
//! read) is skipped and reported; it never stops the other files from
//! being saved. A stored file that becomes unreadable keeps its stored
//! version.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{File, Metadata};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use serde::Serialize;
use sha2::{Digest, Sha256};
use walkdir::WalkDir;

use crate::error::{Error, Result};
use crate::format::{
    sha256_hex, Content, FileEntry, CHUNK_SIZE, INLINE_COMMIT_LIMIT, INLINE_LIMIT,
};
use crate::local::{ctime_ns, mtime_ns, now_ns, Known};
use crate::rules::IgnoreRules;

/// A new or changed file, ready to be committed.
pub(crate) struct Scanned {
    /// The entry to store.
    pub entry: FileEntry,
    /// The file's bytes when it is stored inline, otherwise empty.
    pub inline: Vec<u8>,
    /// Where the file is on disk (chunks are read from here when uploading).
    pub abs: PathBuf,
    /// Change time and inode seen while scanning (for the local cache).
    pub ctime_ns: i64,
    pub ino: u64,
}

/// A file that was left out, and why.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    /// The path relative to the folder (invalid UTF-8 shown as U+FFFD).
    pub path_lossy: String,
    /// Why it was skipped.
    pub reason: String,
}

/// The result of comparing the folder with the last known entries.
#[derive(Default)]
pub(crate) struct Changes {
    pub added: Vec<Scanned>,
    pub modified: Vec<Scanned>,
    pub deleted: Vec<String>,
    /// Files whose content did not change but which were checked again
    /// (for example because only their modification time changed). Only the
    /// local cache is updated for these; nothing is committed.
    pub refreshed: Vec<Known>,
    /// Files that could not be looked at.
    pub skipped: Vec<Skipped>,
    /// When the scan started (ns since 1970).
    pub started_ns: i64,
}

impl Changes {
    /// True when there is nothing to commit.
    pub(crate) fn is_empty(&self) -> bool {
        self.added.is_empty() && self.modified.is_empty() && self.deleted.is_empty()
    }
}

/// Compares the folder at `root` with `known`.
///
/// `only` limits the comparison to these paths (relative to `root`, already
/// normalised by [`normalize_paths`]); empty means the whole folder.
pub(crate) fn find_changes(
    root: &Path,
    known: &BTreeMap<String, Known>,
    only: &[String],
) -> Result<Changes> {
    let rules = IgnoreRules::load(root)?;
    let scopes: Vec<String> = if only.is_empty() {
        vec![String::new()]
    } else {
        only.to_vec()
    };
    let mut scan = Scan {
        root,
        known,
        changes: Changes {
            started_ns: now_ns(),
            ..Changes::default()
        },
        seen: HashSet::new(),
        protected: Vec::new(),
        inline_bytes: 0,
        buf: Vec::new(),
    };

    for scope in &scopes {
        if goes_through_symlink(root, scope) {
            // `link/x` where `link` is a symlink: the file belongs to the
            // link's target, not to this folder. Treat it as not there.
            continue;
        }
        let start = root.join(scope);
        let meta = match std::fs::symlink_metadata(&start) {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                scan.skip(&start, &e.to_string());
                continue;
            }
        };
        if rules.is_ignored(Path::new(scope), meta.is_dir()) {
            continue;
        }
        if !meta.is_dir() {
            scan.look_at(&start, scope.clone(), &meta);
            continue;
        }
        let mut walker = WalkDir::new(&start)
            .follow_links(false)
            .sort_by_file_name()
            .into_iter();
        while let Some(item) = walker.next() {
            let item = match item {
                Ok(item) => item,
                Err(e) => {
                    // An unreadable folder: skip it, keep what is stored.
                    let path = e.path().unwrap_or(root).to_path_buf();
                    scan.skip(&path, &e.to_string());
                    continue;
                }
            };
            let is_dir = item.file_type().is_dir();
            let Some(rel) = rel_string(root, item.path()) else {
                scan.skip(item.path(), "the name is not valid UTF-8");
                if is_dir {
                    walker.skip_current_dir();
                }
                continue;
            };
            if !rel.is_empty() && rules.is_ignored(Path::new(&rel), is_dir) {
                if is_dir {
                    walker.skip_current_dir();
                }
                continue;
            }
            if is_dir {
                continue;
            }
            match item.metadata() {
                Ok(meta) => scan.look_at(item.path(), rel, &meta),
                // The file vanished while we were looking: treat it as gone.
                Err(_) if std::fs::symlink_metadata(item.path()).is_err() => {}
                Err(e) => scan.skip(item.path(), &e.to_string()),
            }
        }
    }

    let protected = std::mem::take(&mut scan.protected);
    let mut deleted: BTreeSet<String> = known
        .keys()
        .filter(|path| scopes.iter().any(|s| is_within(path, s)))
        .filter(|path| !scan.seen.contains(*path))
        .filter(|path| !protected.iter().any(|p| is_within(path, p)))
        .cloned()
        .collect();
    // A new file can take the place of an old one outside `only`: `a`
    // became the folder `a/` (now holding `a/b`), or the folder `a/` became
    // the file `a`. The old entries must go too, or the store would hold
    // both `a` and `a/b` and a restore could not write them.
    for added in &scan.changes.added {
        let path = &added.entry.path;
        for (i, _) in path.match_indices('/') {
            let parent = &path[..i];
            if known.contains_key(parent) && !scan.seen.contains(parent) {
                deleted.insert(parent.to_string());
            }
        }
        let inside = format!("{path}/");
        for old in known.range(inside.clone()..).map(|(k, _)| k) {
            if !old.starts_with(&inside) {
                break;
            }
            deleted.insert(old.clone());
        }
    }
    scan.changes.deleted = deleted.into_iter().collect();
    Ok(scan.changes)
}

/// State of one run of [`find_changes`].
struct Scan<'a> {
    root: &'a Path,
    known: &'a BTreeMap<String, Known>,
    changes: Changes,
    /// Paths that exist and are not ignored.
    seen: HashSet<String>,
    /// Skipped paths (files or folders): stored entries at or under them
    /// are kept, not deleted.
    protected: Vec<String>,
    /// Inline bytes of this commit so far (see [`INLINE_COMMIT_LIMIT`]).
    inline_bytes: u64,
    /// Read buffer, reused for every file.
    buf: Vec<u8>,
}

impl Scan<'_> {
    /// Records a skipped path. Its stored entries (if any) stay as they are.
    fn skip(&mut self, abs: &Path, reason: &str) {
        let rel = abs.strip_prefix(self.root).unwrap_or(abs);
        if let Some(rel) = rel.to_str() {
            self.protected.push(rel.to_string());
        }
        self.changes.skipped.push(Skipped {
            path_lossy: rel.to_string_lossy().into_owned(),
            reason: reason.to_string(),
        });
    }

    fn look_at(&mut self, abs: &Path, rel: String, meta: &Metadata) {
        let known = self.known.get(&rel);
        let file_type = meta.file_type();
        let (ctime, ino) = (ctime_ns(meta), meta.ino());
        if file_type.is_symlink() {
            let target = match std::fs::read_link(abs) {
                Ok(target) => target,
                Err(e) => return self.skip(abs, &e.to_string()),
            };
            let Some(target) = target.to_str().map(str::to_string) else {
                return self.skip(abs, "the link target is not valid UTF-8");
            };
            self.seen.insert(rel.clone());
            if let Some(Content::Symlink { target: old }) = known.map(|k| &k.entry.content) {
                if *old == target {
                    return;
                }
            }
            let entry = FileEntry {
                path: rel,
                size: target.len() as u64,
                exec: false,
                mode: 0,
                mtime_ns: mtime_ns(meta),
                sha256: sha256_hex(target.as_bytes()),
                content: Content::Symlink { target },
            };
            self.push(known.is_some(), entry, Vec::new(), abs, ctime, ino);
        } else if file_type.is_file() {
            let size = meta.len();
            let mtime = mtime_ns(meta);
            let mode = meta.permissions().mode() & 0o777;
            if let Some(k) = known {
                let quick_match = !matches!(k.entry.content, Content::Symlink { .. })
                    && k.entry.size == size
                    && k.entry.mtime_ns == mtime
                    && k.entry.mode == mode
                    && k.ctime_ns == ctime
                    && k.ino == ino
                    && !k.is_racy();
                if quick_match {
                    self.seen.insert(rel);
                    return;
                }
            }
            let hashed = match hash_file(abs, &mut self.buf) {
                Ok(hashed) => hashed,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
                Err(e) => return self.skip(abs, &e.to_string()),
            };
            self.seen.insert(rel.clone());
            let content = match hashed.chunks {
                Some(chunks) => Content::Chunks {
                    chunk_size: CHUNK_SIZE,
                    chunks,
                },
                None => Content::Inline,
            };
            let mut entry = FileEntry {
                path: rel,
                size: hashed.size,
                exec: mode & 0o111 != 0,
                mode,
                mtime_ns: mtime,
                sha256: hashed.sha256,
                content,
            };
            if let Some(k) = known {
                // Same bytes and permissions: nothing to commit, however
                // the bytes are stored (inline or as a chunk).
                let same_content = k.entry.sha256 == entry.sha256
                    && k.entry.mode == entry.mode
                    && !matches!(k.entry.content, Content::Symlink { .. });
                if same_content {
                    entry.content = k.entry.content.clone();
                    self.changes.refreshed.push(Known {
                        entry,
                        verified_ns: self.changes.started_ns,
                        ctime_ns: ctime,
                        ino,
                    });
                    return;
                }
            }
            let mut inline = hashed.inline;
            if !inline.is_empty() {
                if self.inline_bytes + inline.len() as u64 > INLINE_COMMIT_LIMIT {
                    // This commit already carries a lot of small files: store
                    // this one as a single chunk, so the commit's write-ahead
                    // log object stays small.
                    entry.content = Content::Chunks {
                        chunk_size: CHUNK_SIZE,
                        chunks: vec![entry.sha256.clone()],
                    };
                    inline = Vec::new();
                } else {
                    self.inline_bytes += inline.len() as u64;
                }
            }
            self.push(known.is_some(), entry, inline, abs, ctime, ino);
        }
        // Sockets, pipes and device files are not stored.
    }

    fn push(
        &mut self,
        existed: bool,
        entry: FileEntry,
        inline: Vec<u8>,
        abs: &Path,
        ctime_ns: i64,
        ino: u64,
    ) {
        let scanned = Scanned {
            entry,
            inline,
            abs: abs.to_path_buf(),
            ctime_ns,
            ino,
        };
        if existed {
            self.changes.modified.push(scanned);
        } else {
            self.changes.added.push(scanned);
        }
    }
}

/// What reading a file produced.
struct Hashed {
    size: u64,
    sha256: String,
    /// The bytes, for small files.
    inline: Vec<u8>,
    /// Chunk hashes, for big files.
    chunks: Option<Vec<String>>,
}

/// Reads a file once, computing the whole-file SHA-256 and, for big files,
/// the SHA-256 of every [`CHUNK_SIZE`] piece.
fn hash_file(path: &Path, buf: &mut Vec<u8>) -> std::io::Result<Hashed> {
    let mut file = File::open(path)?;
    buf.resize(CHUNK_SIZE as usize, 0);
    let mut whole = Sha256::new();
    let mut chunks = Vec::new();
    let mut size = 0u64;
    loop {
        let n = read_full(&mut file, buf)?;
        if n == 0 {
            break;
        }
        let piece = &buf[..n];
        size += n as u64;
        whole.update(piece);
        if chunks.is_empty() && n < buf.len() && size <= INLINE_LIMIT {
            // The whole file came in one read and is small: store it inline.
            return Ok(Hashed {
                size,
                sha256: hex::encode(whole.finalize()),
                inline: piece.to_vec(),
                chunks: None,
            });
        }
        chunks.push(sha256_hex(piece));
        if n < buf.len() {
            break;
        }
    }
    let sha256 = hex::encode(whole.finalize());
    if size == 0 {
        return Ok(Hashed {
            size,
            sha256,
            inline: Vec::new(),
            chunks: None,
        });
    }
    Ok(Hashed {
        size,
        sha256,
        inline: Vec::new(),
        chunks: Some(chunks),
    })
}

/// Reads until `buf` is full or the file ends. Returns the number of bytes read.
fn read_full(file: &mut File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

/// Does a parent folder of `rel` (inside `root`) turn out to be a symlink?
fn goes_through_symlink(root: &Path, rel: &str) -> bool {
    rel.match_indices('/').any(|(i, _)| {
        std::fs::symlink_metadata(root.join(&rel[..i])).is_ok_and(|m| m.file_type().is_symlink())
    })
}

/// Is `path` equal to `scope` or inside it? The empty scope contains everything.
fn is_within(path: &str, scope: &str) -> bool {
    scope.is_empty()
        || path == scope
        || (path.starts_with(scope) && path.as_bytes().get(scope.len()) == Some(&b'/'))
}

/// `abs` relative to `root`, with `/` between parts, or `None` if a part
/// of the name is not valid UTF-8.
fn rel_string(root: &Path, abs: &Path) -> Option<String> {
    let rel = abs.strip_prefix(root).unwrap_or(abs);
    let parts: Option<Vec<&str>> = rel.components().map(|c| c.as_os_str().to_str()).collect();
    Some(parts?.join("/"))
}

/// Turns user-given paths into paths relative to `root`.
///
/// Absolute paths must be inside `root`; relative paths are taken relative
/// to `root`. `.` parts are dropped and `..` parts are resolved. A path that
/// means the whole folder makes the result empty (= everything).
pub(crate) fn normalize_paths(root: &Path, paths: &[String]) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for given in paths {
        let path = Path::new(given);
        let rel = if path.is_absolute() {
            path.strip_prefix(root).map_err(|_| {
                Error::Invalid(format!(
                    "{given}: path is outside the folder {}",
                    root.display()
                ))
            })?
        } else {
            path
        };
        let mut parts: Vec<String> = Vec::new();
        for c in rel.components() {
            match c {
                Component::CurDir => {}
                Component::ParentDir => {
                    if parts.pop().is_none() {
                        return Err(Error::Invalid(format!(
                            "{given}: path is outside the folder"
                        )));
                    }
                }
                Component::Normal(p) => parts.push(
                    p.to_str()
                        .ok_or_else(|| Error::Invalid(format!("{given}: paths must be UTF-8")))?
                        .to_string(),
                ),
                Component::RootDir | Component::Prefix(_) => {}
            }
        }
        if parts.is_empty() {
            return Ok(Vec::new());
        }
        out.push(parts.join("/"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_through_symlinks_are_detected() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("real")).unwrap();
        std::fs::write(dir.path().join("real/x"), "x").unwrap();
        std::os::unix::fs::symlink("real", dir.path().join("link")).unwrap();
        assert!(goes_through_symlink(dir.path(), "link/x"));
        assert!(!goes_through_symlink(dir.path(), "real/x"));
        assert!(!goes_through_symlink(dir.path(), "link"));

        let changes = find_changes(dir.path(), &BTreeMap::new(), &["link/x".to_string()]).unwrap();
        assert!(changes.added.is_empty());
    }

    #[test]
    fn scope_matching() {
        assert!(is_within("a/b", ""));
        assert!(is_within("a/b", "a"));
        assert!(is_within("a", "a"));
        assert!(!is_within("ab", "a"));
    }

    #[test]
    fn path_normalisation() {
        let root = Path::new("/w");
        let n = |p: &[&str]| {
            normalize_paths(root, &p.iter().map(|s| s.to_string()).collect::<Vec<_>>())
        };
        assert_eq!(n(&["./a/../b/c/"]).unwrap(), vec!["b/c"]);
        assert_eq!(n(&["/w/events/1.edn"]).unwrap(), vec!["events/1.edn"]);
        assert!(n(&["/elsewhere/x"]).is_err());
        assert!(n(&["../x"]).is_err());
        assert!(n(&["a", "."]).unwrap().is_empty());
    }

    #[test]
    fn small_and_big_files_hash_differently() {
        let dir = tempfile::tempdir().unwrap();
        let small = dir.path().join("small");
        std::fs::write(&small, b"hello").unwrap();
        let mut buf = Vec::new();
        let h = hash_file(&small, &mut buf).unwrap();
        assert_eq!(h.inline, b"hello");
        assert!(h.chunks.is_none());

        let big = dir.path().join("big");
        let data = vec![7u8; CHUNK_SIZE as usize + 10];
        std::fs::write(&big, &data).unwrap();
        let h = hash_file(&big, &mut buf).unwrap();
        assert!(h.inline.is_empty());
        assert_eq!(h.chunks.as_ref().unwrap().len(), 2);
        assert_eq!(h.sha256, sha256_hex(&data));
        assert_eq!(h.size, data.len() as u64);
    }
}
