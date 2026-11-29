//! Helpers shared by the integration tests.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fmt;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path as ObjectPath;
use slatedb::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// What we compare between two folders: for every path, the bytes (or the
/// link target) and the exec bit.
#[derive(Debug, PartialEq, Eq)]
pub enum Item {
    File { bytes: Vec<u8>, exec: bool },
    Link(String),
}

/// Reads a folder into a map, skipping `.lifeboat/`.
pub fn snapshot(root: &Path) -> BTreeMap<String, Item> {
    let mut out = BTreeMap::new();
    for entry in walkdir::WalkDir::new(root).follow_links(false) {
        let entry = entry.unwrap();
        let rel = entry.path().strip_prefix(root).unwrap();
        let rel_str = rel.to_str().unwrap().to_string();
        if rel_str.is_empty() || rel_str == ".lifeboat" || rel_str.starts_with(".lifeboat/") {
            continue;
        }
        let ft = entry.file_type();
        if ft.is_symlink() {
            let target = std::fs::read_link(entry.path()).unwrap();
            out.insert(rel_str, Item::Link(target.to_str().unwrap().to_string()));
        } else if ft.is_file() {
            let mode = entry.metadata().unwrap().permissions().mode();
            out.insert(
                rel_str,
                Item::File {
                    bytes: std::fs::read(entry.path()).unwrap(),
                    exec: mode & 0o111 != 0,
                },
            );
        }
    }
    out
}

/// Like [`Item`], with the permission bits and modification time of files.
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum FullItem {
    File {
        bytes: Vec<u8>,
        mode: u32,
        mtime_ns: i64,
    },
    Link(String),
}

/// Reads a folder into a map with full permission bits and modification
/// times (of files; a link's own time is not restored), skipping
/// `.lifeboat/`.
pub fn full_snapshot(root: &Path) -> BTreeMap<String, FullItem> {
    use std::os::unix::fs::MetadataExt;
    let mut out = BTreeMap::new();
    for entry in walkdir::WalkDir::new(root).follow_links(false) {
        let entry = entry.unwrap();
        let rel = entry.path().strip_prefix(root).unwrap();
        let rel_str = rel.to_str().unwrap().to_string();
        if rel_str.is_empty() || rel_str == ".lifeboat" || rel_str.starts_with(".lifeboat/") {
            continue;
        }
        let meta = std::fs::symlink_metadata(entry.path()).unwrap();
        if meta.file_type().is_symlink() {
            let target = std::fs::read_link(entry.path()).unwrap();
            out.insert(
                rel_str,
                FullItem::Link(target.to_str().unwrap().to_string()),
            );
        } else if meta.is_file() {
            out.insert(
                rel_str,
                FullItem::File {
                    bytes: std::fs::read(entry.path()).unwrap(),
                    mode: meta.permissions().mode() & 0o777,
                    mtime_ns: meta.mtime() * 1_000_000_000 + meta.mtime_nsec(),
                },
            );
        }
    }
    out
}

/// Reads a JSON file.
pub fn read_json(path: &Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// Writes a file, creating parent folders.
pub fn write(root: &Path, rel: &str, bytes: impl AsRef<[u8]>) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

/// Makes a file executable.
pub fn make_exec(root: &Path, rel: &str) {
    std::fs::set_permissions(root.join(rel), std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Bytes that do not repeat, so every chunk has a different hash.
pub fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

/// A `file://` URL for a store called `name` under `dir`.
pub fn file_url(dir: &Path, name: &str) -> String {
    format!("file://{}/{name}", dir.display())
}

/// Number of objects under `chunks/` of a `file://` store root.
pub fn chunk_objects(bucket: &Path) -> usize {
    match std::fs::read_dir(bucket.join("chunks")) {
        Ok(items) => items.count(),
        Err(_) => 0,
    }
}

/// Requests an object store received, by type.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Requests {
    pub puts: usize,
    pub gets: usize,
    pub heads: usize,
    pub lists: usize,
    pub deletes: usize,
}

impl std::ops::Sub for Requests {
    type Output = Requests;
    fn sub(self, before: Requests) -> Requests {
        Requests {
            puts: self.puts - before.puts,
            gets: self.gets - before.gets,
            heads: self.heads - before.heads,
            lists: self.lists - before.lists,
            deletes: self.deletes - before.deletes,
        }
    }
}

/// An in-memory object store that counts its requests, and uploads to
/// `chunks/` separately.
#[derive(Debug)]
pub struct CountingStore {
    inner: InMemory,
    chunk_puts: AtomicUsize,
    chunk_heads: AtomicUsize,
    /// This many upcoming chunk downloads fail with a network-like error.
    failing_chunk_gets: AtomicUsize,
    puts: AtomicUsize,
    gets: AtomicUsize,
    heads: AtomicUsize,
    lists: AtomicUsize,
    deletes: Arc<AtomicUsize>,
    get_bytes: AtomicUsize,
}

impl CountingStore {
    /// Bytes returned by GETs so far.
    pub fn get_bytes(&self) -> usize {
        self.get_bytes.load(Ordering::SeqCst)
    }

    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: InMemory::new(),
            chunk_puts: AtomicUsize::new(0),
            chunk_heads: AtomicUsize::new(0),
            failing_chunk_gets: AtomicUsize::new(0),
            puts: AtomicUsize::new(0),
            gets: AtomicUsize::new(0),
            heads: AtomicUsize::new(0),
            lists: AtomicUsize::new(0),
            deletes: Arc::new(AtomicUsize::new(0)),
            get_bytes: AtomicUsize::new(0),
        })
    }

    /// All requests so far, by type.
    pub fn requests(&self) -> Requests {
        Requests {
            puts: self.puts.load(Ordering::SeqCst),
            gets: self.gets.load(Ordering::SeqCst),
            heads: self.heads.load(Ordering::SeqCst),
            lists: self.lists.load(Ordering::SeqCst),
            deletes: self.deletes.load(Ordering::SeqCst),
        }
    }

    /// How many objects were written under `chunks/` so far.
    pub fn chunk_puts(&self) -> usize {
        self.chunk_puts.load(Ordering::SeqCst)
    }

    /// Makes the next `n` chunk downloads fail like a dropped connection.
    pub fn fail_next_chunk_gets(&self, n: usize) {
        self.failing_chunk_gets.store(n, Ordering::SeqCst);
    }

    /// Uses up one planned failure, if any is left.
    fn take_failure(&self) -> bool {
        let mut left = self.failing_chunk_gets.load(Ordering::SeqCst);
        while left > 0 {
            match self.failing_chunk_gets.compare_exchange(
                left,
                left - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(now) => left = now,
            }
        }
        false
    }

    /// How many planned chunk download failures have not happened yet.
    pub fn pending_chunk_failures(&self) -> usize {
        self.failing_chunk_gets.load(Ordering::SeqCst)
    }

    /// How many HEAD requests asked about objects under `chunks/`.
    pub fn chunk_heads(&self) -> usize {
        self.chunk_heads.load(Ordering::SeqCst)
    }
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        let result = self.inner.put_opts(location, payload, opts).await;
        if result.is_ok() && location.as_ref().starts_with("chunks/") {
            self.chunk_puts.fetch_add(1, Ordering::SeqCst);
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        assert!(
            !location.as_ref().starts_with("chunks/"),
            "chunks use single puts"
        );
        self.puts.fetch_add(1, Ordering::SeqCst);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> Result<GetResult> {
        let chunk = location.as_ref().starts_with("chunks/");
        if options.head {
            self.heads.fetch_add(1, Ordering::SeqCst);
        } else {
            self.gets.fetch_add(1, Ordering::SeqCst);
        }
        if options.head && chunk {
            self.chunk_heads.fetch_add(1, Ordering::SeqCst);
        }
        let fail = !options.head && chunk && self.take_failure();
        if fail {
            return Err(slatedb::object_store::Error::Generic {
                store: "CountingStore",
                source: "connection reset by peer".into(),
            });
        }
        let head = options.head;
        let r = self.inner.get_opts(location, options).await?;
        if !head {
            self.get_bytes
                .fetch_add((r.range.end - r.range.start) as usize, Ordering::SeqCst);
        }
        Ok(r)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<ObjectPath>>,
    ) -> BoxStream<'static, Result<ObjectPath>> {
        let deletes = self.deletes.clone();
        let counted = futures::StreamExt::inspect(locations, move |_| {
            deletes.fetch_add(1, Ordering::SeqCst);
        });
        self.inner.delete_stream(Box::pin(counted))
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> Result<ListResult> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Copies a folder like a VM fork or disk snapshot would (`cp -a`).
pub fn copy_folder(from: &Path, to: &Path) {
    let ok = std::process::Command::new("cp")
        .arg("-a")
        .arg(from)
        .arg(to)
        .status()
        .unwrap()
        .success();
    assert!(ok, "cp -a failed");
}
