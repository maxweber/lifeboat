//! Big-file chunks in the object store.
//!
//! Every chunk is one object at `chunks/<sha256>`, where `<sha256>` is the
//! hex SHA-256 of its bytes. Because the name is the content's hash, two
//! files (or two stores) with the same chunk store it only once, and a chunk
//! never changes after it is written.

use std::collections::HashSet;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use slatedb::bytes::Bytes;
use slatedb::object_store::path::Path as ObjectPath;
use slatedb::object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};

use crate::error::{Error, IoContext, Result};
use crate::format::sha256_hex;

/// How many chunks are uploaded or downloaded at the same time.
pub(crate) const PARALLEL_TRANSFERS: usize = 8;

/// Object name of a chunk, relative to the store root.
pub(crate) fn chunk_path(sha256: &str) -> ObjectPath {
    ObjectPath::from(format!("chunks/{sha256}"))
}

/// One chunk of a file on disk that may need uploading.
pub(crate) struct ChunkJob {
    /// The file the chunk is part of.
    pub file: PathBuf,
    /// Where the chunk starts in the file, in bytes.
    pub offset: u64,
    /// Expected SHA-256 (computed while scanning).
    pub sha256: String,
    /// Length of the chunk in bytes.
    pub len: u64,
}

/// What an upload round did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UploadStats {
    pub uploaded: usize,
    pub reused: usize,
    pub bytes_uploaded: u64,
}

/// Uploads every chunk that is not in the store yet, a few at a time, and
/// waits until all are done.
///
/// Chunks in `known` are skipped without asking the store: they belong to
/// committed file entries, so they were uploaded before. Every other chunk
/// is checked with one HEAD request first.
pub(crate) async fn upload_missing(
    root: &Arc<dyn ObjectStore>,
    jobs: Vec<ChunkJob>,
    known: &HashSet<String>,
) -> Result<UploadStats> {
    let mut planned = HashSet::new();
    let mut unique = Vec::new();
    let mut stats = UploadStats::default();
    for job in jobs {
        if known.contains(&job.sha256) {
            stats.reused += 1;
        } else if planned.insert(job.sha256.clone()) {
            unique.push(job);
        } else {
            stats.reused += 1;
        }
    }
    futures::stream::iter(unique)
        .map(|job| upload_one(root, job))
        .buffer_unordered(PARALLEL_TRANSFERS)
        .try_fold(stats, |mut stats, uploaded| async move {
            match uploaded {
                Some(bytes) => {
                    stats.uploaded += 1;
                    stats.bytes_uploaded += bytes;
                }
                None => stats.reused += 1,
            }
            Ok(stats)
        })
        .await
}

/// Uploads one chunk unless it exists. Returns the bytes uploaded, or `None`
/// when the chunk was already there.
async fn upload_one(root: &Arc<dyn ObjectStore>, job: ChunkJob) -> Result<Option<u64>> {
    let path = chunk_path(&job.sha256);
    // An object with the right name but the wrong size is junk (for
    // example planted by someone with the bucket keys): replace it.
    let mut mode = PutMode::Create;
    match root.head(&path).await {
        Ok(meta) if meta.size == job.len => return Ok(None),
        Ok(_) => mode = PutMode::Overwrite,
        Err(slatedb::object_store::Error::NotFound { .. }) => {}
        Err(e) => return Err(e.into()),
    }
    let changed = || {
        Error::Invalid(format!(
            "{} changed while it was being committed; run the commit again",
            job.file.display()
        ))
    };
    let data = match read_chunk(job.file.clone(), job.offset, job.len).await {
        Ok(data) => data,
        // The file got shorter (or vanished) since it was scanned.
        Err(Error::Io { source, .. })
            if matches!(
                source.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::NotFound
            ) =>
        {
            return Err(changed())
        }
        Err(e) => return Err(e),
    };
    if sha256_hex(&data) != job.sha256 {
        return Err(changed());
    }
    let len = data.len() as u64;
    // "Create" means put-if-absent: if another upload won the race, the
    // object already holds exactly these bytes, which is fine.
    let options = PutOptions {
        mode,
        ..PutOptions::default()
    };
    match root.put_opts(&path, PutPayload::from(data), options).await {
        Ok(_) => Ok(Some(len)),
        Err(slatedb::object_store::Error::AlreadyExists { .. }) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Reads `len` bytes at `offset` of a file from disk.
async fn read_chunk(file: PathBuf, offset: u64, len: u64) -> Result<Bytes> {
    tokio::task::spawn_blocking(move || {
        let f = std::fs::File::open(&file).at(&file)?;
        let mut buf = vec![0u8; len as usize];
        f.read_exact_at(&mut buf, offset).at(&file)?;
        Ok(Bytes::from(buf))
    })
    .await
    .expect("chunk reader task panicked")
}

/// How often a chunk download is tried before restore gives up, and the
/// wait before the first retry (doubled each time). Each try already
/// includes the S3 client's own quick retries.
const DOWNLOAD_ATTEMPTS: u32 = 5;
const DOWNLOAD_BACKOFF: std::time::Duration = std::time::Duration::from_millis(500);

/// Downloads a chunk of `expected_len` bytes and checks that its bytes
/// match its name, retrying network failures a few times with growing
/// pauses (about 7.5 s of waiting in total), so one hiccup does not undo a
/// long restore.
pub(crate) async fn download(
    root: &Arc<dyn ObjectStore>,
    sha256: &str,
    expected_len: u64,
) -> Result<Bytes> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match download_once(root, sha256, expected_len).await {
            Err(Error::ObjectStore(_)) if attempt < DOWNLOAD_ATTEMPTS => {
                tokio::time::sleep(DOWNLOAD_BACKOFF * 2u32.pow(attempt - 1)).await;
            }
            other => return other,
        }
    }
}

/// One download attempt. The size is checked before the body is read, so a
/// huge junk object is never loaded into memory.
async fn download_once(
    root: &Arc<dyn ObjectStore>,
    sha256: &str,
    expected_len: u64,
) -> Result<Bytes> {
    let path = chunk_path(sha256);
    let result = match root.get(&path).await {
        Ok(result) => result,
        Err(slatedb::object_store::Error::NotFound { .. }) => {
            return Err(Error::Corrupt(format!("chunk {sha256} is missing")))
        }
        Err(e) => return Err(e.into()),
    };
    if result.meta.size != expected_len {
        return Err(Error::Corrupt(format!(
            "chunk {sha256} has {} bytes, expected {expected_len}",
            result.meta.size
        )));
    }
    let bytes = result.bytes().await?;
    if sha256_hex(&bytes) != sha256 {
        return Err(Error::Corrupt(format!(
            "chunk {sha256} does not match its hash"
        )));
    }
    Ok(bytes)
}
