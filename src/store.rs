//! The SlateDB side of a store: opening its database for writing or
//! reading, writing a commit, reading commits and the history,
//! checkpoints and clones.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt};
use serde::Serialize;
use slatedb::admin::{Admin, CloneSourceSpec};
use slatedb::bytes::Bytes;
use slatedb::config::{
    CheckpointOptions, CheckpointScope, DbReaderOptions, GarbageCollectorOptions, ScanOptions,
    Settings,
};
use slatedb::{Db, DbReader, DbReaderMode, IterationOrder, WriteBatch};

use crate::cache::ReadCache;
use crate::error::{Error, Result};
use crate::format::{
    blob_key, chunklist_key, commit_key, decode_version, inverted, is_sha256_hex, number_key,
    parse_number_key, parse_version_key, sha256_hex, version_group_end, version_key,
    version_prefix, ChunkList, CommitObject, CommitRecord, Stored, FORMAT_VERSION, HEAD_KEY,
    META_KEY, NUMBER_PREFIX, VERSION_PREFIX,
};
use crate::location::StoreLocation;

/// How often SlateDB's compactor and compaction worker look for work while
/// a writer is open. See [`writer_settings`].
const COMPACTION_POLL: Duration = Duration::from_millis(100);

/// SlateDB settings for our writers.
///
/// lifeboat opens the store for each commit and closes it right after, so
/// an idle agent makes no requests at all. SlateDB's background work
/// (compaction) therefore only runs while a commit is in progress. With
/// SlateDB's default 5-second polling, a commit that has to wait for a
/// compaction would wait 5 to 10 seconds; with fast polling it waits a few
/// hundred milliseconds, roughly once every 8 commits. Polling costs
/// nothing between commits because nothing is running then.
///
/// The background garbage collector is off because a short-lived writer
/// never reaches its 10-minute cycle; [`collect_garbage`] runs it
/// explicitly instead.
fn writer_settings() -> Settings {
    let mut settings = Settings::default();
    if let Some(compactor) = settings.compactor_options.as_mut() {
        compactor.poll_interval = COMPACTION_POLL;
        compactor.commit_compacted_interval = COMPACTION_POLL;
        if let Some(worker) = compactor.worker.as_mut() {
            worker.compactions_poll_interval = COMPACTION_POLL;
        }
    }
    settings.garbage_collector_options = None;
    settings
}

/// Deletes SlateDB files the store no longer needs (old write-ahead log
/// files, compacted tables, old manifests). A table file is deleted only
/// when neither the newest manifest nor any checkpoint refers to it and it
/// was created more than 5 minutes ago. The age is the file's, not that of
/// the last read, so long reads protect themselves with a checkpoint (see
/// [`Reader::open_protected`]). Never touches chunks.
pub(crate) async fn collect_garbage(location: &StoreLocation) -> Result<()> {
    let admin = Admin::builder(location.db_path(), location.root().clone()).build();
    admin
        .run_gc_once(GarbageCollectorOptions::default())
        .await?;
    Ok(())
}

/// Checks the store's `meta` value: the store must have exactly
/// [`FORMAT_VERSION`]. Returns `true` for an unfinished store, one with
/// neither `meta` nor `head`: its creation stopped before the first write,
/// so it holds no data in any format. `has_head` is only asked then.
async fn check_format<F, Fut>(
    location: &StoreLocation,
    meta: Option<Bytes>,
    has_head: F,
) -> Result<bool>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let unsupported = |found: String| Error::UnsupportedFormat {
        store: location.url().to_string(),
        found,
        expected: FORMAT_VERSION,
    };
    let Some(meta) = meta else {
        return if has_head().await? {
            Err(unsupported("unknown".into()))
        } else {
            Ok(true)
        };
    };
    let value: serde_json::Value =
        serde_json::from_slice(&meta).map_err(|e| Error::Corrupt(format!("meta: {e}")))?;
    match value.get("format").and_then(|f| f.as_u64()) {
        Some(format) if format == u64::from(FORMAT_VERSION) => Ok(false),
        Some(format) => Err(unsupported(format.to_string())),
        None => Err(Error::Corrupt("meta has no format version".into())),
    }
}

/// Reads `head`: the newest commit's SHA-256, or `None` before the first
/// commit.
fn decode_head(value: Option<Bytes>) -> Result<Option<String>> {
    let Some(value) = value else {
        return Ok(None);
    };
    match std::str::from_utf8(&value) {
        Ok(sha) if is_sha256_hex(sha) => Ok(Some(sha.to_string())),
        _ => Err(Error::Corrupt("head is not a commit hash".into())),
    }
}

/// Decodes a stored commit object, which must exist.
fn decode_commit(sha256: &str, value: Option<Bytes>) -> Result<CommitObject> {
    let value = value.ok_or_else(|| Error::Corrupt(format!("commit {sha256} is missing")))?;
    CommitObject::decode(sha256, &value)
}

/// The store opened for writing. Only one writer can be active per store:
/// opening a new one "fences" the older one, whose writes then fail with
/// [`Error::Fenced`].
pub(crate) struct Writer {
    db: Db,
    epoch: u64,
    unfinished: bool,
}

impl Writer {
    /// Opens (or creates) the store's database for writing.
    ///
    /// With `expected_epoch`, opening succeeds only if nobody else opened the
    /// store for writing since this folder last did (SlateDB's writer epoch
    /// is still `expected_epoch`). Otherwise it fails with [`Error::Fenced`].
    pub(crate) async fn open(
        location: &StoreLocation,
        expected_epoch: Option<u64>,
    ) -> Result<Self> {
        let mut builder = Db::builder(location.db_path(), location.root().clone())
            .with_settings(writer_settings());
        if let Some(epoch) = expected_epoch {
            builder = builder.with_expected_epoch(epoch);
        }
        let db = builder.build().await?;
        let epoch = db.manifest().writer_epoch();
        Ok(Self {
            db,
            epoch,
            unfinished: false,
        })
    }

    /// Checks that the store has lifeboat's storage format, refusing
    /// others with [`Error::UnsupportedFormat`].
    ///
    /// The format is a key inside the database, so it can only be read
    /// after opening (which has already fenced any older writer). The key
    /// never changes, so it sits in the oldest table files and finding it
    /// costs a few requests more with every commit since the last
    /// compaction. A folder therefore checks once and remembers the result
    /// (see `Folder::open_writer`).
    pub(crate) async fn check_format(&mut self, location: &StoreLocation) -> Result<()> {
        let meta = self.db.get(META_KEY).await?;
        let db = &self.db;
        self.unfinished = check_format(location, meta, || async {
            Ok(db.get(HEAD_KEY).await?.is_some())
        })
        .await?;
        Ok(())
    }

    /// True when [`Self::check_format`] found no `meta` yet (the store's
    /// creation was interrupted before the first write). The next commit
    /// writes it.
    pub(crate) fn unfinished(&self) -> bool {
        self.unfinished
    }

    /// This writer's epoch (a counter SlateDB bumps for every new writer).
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The newest commit's SHA-256 (`None` before the first commit).
    pub(crate) async fn head(&self) -> Result<Option<String>> {
        decode_head(self.db.get(HEAD_KEY).await?)
    }

    /// The commit object stored under `sha256`.
    pub(crate) async fn commit(&self, sha256: &str) -> Result<CommitObject> {
        decode_commit(sha256, self.db.get(commit_key(sha256)).await?)
    }

    /// True if the store has a value under `key`.
    pub(crate) async fn has(&self, key: &str) -> Result<bool> {
        Ok(self.db.get(key).await?.is_some())
    }

    /// Writes a batch atomically and waits until it is durable in object
    /// storage. Either every key in the batch becomes visible or none does.
    pub(crate) async fn write_durably(&self, batch: WriteBatch) -> Result<()> {
        let handle = self.db.write(batch).await?;
        // Push the write-ahead log to object storage now instead of waiting
        // for the next periodic flush, then confirm this write made it.
        self.db.flush().await?;
        handle.await_durable().await?;
        Ok(())
    }

    /// Creates a named checkpoint of everything written so far.
    pub(crate) async fn checkpoint(&self, location: &StoreLocation, name: &str) -> Result<String> {
        if name.is_empty() {
            return Err(Error::Invalid("checkpoint names cannot be empty".into()));
        }
        let admin = Admin::builder(location.db_path(), location.root().clone()).build();
        if !admin.list_checkpoints(Some(name)).await?.is_empty() {
            return Err(Error::CheckpointExists(name.to_string()));
        }
        let options = CheckpointOptions {
            name: Some(name.to_string()),
            ..CheckpointOptions::default()
        };
        let result = self
            .db
            .create_checkpoint(CheckpointScope::All, &options)
            .await?;
        Ok(result.id.to_string())
    }

    /// Closes the database cleanly.
    pub(crate) async fn close(self) -> Result<()> {
        self.db.close().await?;
        Ok(())
    }
}

/// How many bytes one request fetches while scanning the history of all
/// paths. SlateDB's default is one table block (a few KiB) per request.
const HISTORY_READ_AHEAD: usize = 1024 * 1024;

/// The same while scanning the history of one path or the commit list:
/// enough for hundreds of entries, small enough to not waste a download
/// when only a few are needed.
const SHORT_READ_AHEAD: usize = 64 * 1024;

/// How many small objects (commits, blobs, chunk lists) are read at once.
pub(crate) const PARALLEL_READS: usize = 16;

/// How a protected reader keeps its checkpoint: SlateDB refreshes it when
/// half of its lifetime has passed, and replaces it with one of the newest
/// state when it looks for a newer manifest. lifeboat reads the history
/// (the only long scan) right after opening, well within the first poll.
const PROTECTED_POLL: Duration = Duration::from_secs(60);
const PROTECTED_LIFETIME: Duration = Duration::from_secs(10 * 60);

fn scan_options(read_ahead: usize) -> ScanOptions {
    ScanOptions {
        read_ahead_bytes: read_ahead,
        ..ScanOptions::default()
    }
}

/// The store opened read-only. Reading never changes the store's data and
/// never fences a writer.
pub(crate) struct Reader {
    reader: DbReader,
    unfinished: bool,
}

impl Reader {
    /// Opens an existing store for short reads. A store in another storage
    /// format is refused with [`Error::UnsupportedFormat`].
    ///
    /// "Follow latest" reads the newest state and writes nothing (no
    /// checkpoint). It suits reads of a few keys; see
    /// [`Self::open_protected`] for long ones.
    pub(crate) async fn open(location: &StoreLocation) -> Result<Self> {
        Self::open_with(location, DbReaderMode::FollowLatest).await
    }

    /// Opens an existing store for long reads (restore, `log`, `cat`).
    ///
    /// SlateDB's cleanup deletes a table file once no manifest or
    /// checkpoint refers to it and it is older than 5 minutes, however long
    /// a reader has been using it. So this reader keeps its own expiring
    /// checkpoint (a small change to the store's manifest), refreshed while
    /// it is open and removed when it closes. A reader that is killed
    /// leaves the checkpoint behind until it expires (10 minutes).
    pub(crate) async fn open_protected(location: &StoreLocation) -> Result<Self> {
        Self::open_with(location, DbReaderMode::ManagedCheckpoint).await
    }

    async fn open_with(location: &StoreLocation, mode: DbReaderMode) -> Result<Self> {
        if current_epoch(location).await?.is_none() {
            return Err(Error::StoreNotFound(location.url().to_string()));
        }
        let options = DbReaderOptions {
            manifest_poll_interval: PROTECTED_POLL,
            checkpoint_lifetime: PROTECTED_LIFETIME,
            ..DbReaderOptions::default()
        };
        let reader = DbReader::builder(location.db_path(), location.root().clone())
            .with_reader_mode(mode)
            .with_options(options)
            .with_db_cache(Arc::new(ReadCache::default()), 0)
            .build()
            .await?;
        let format = async {
            let meta = reader.get(META_KEY).await?;
            check_format(location, meta, || async {
                Ok(reader.get(HEAD_KEY).await?.is_some())
            })
            .await
        }
        .await;
        match format {
            Ok(unfinished) => Ok(Self { reader, unfinished }),
            Err(e) => {
                let _ = reader.close().await;
                Err(e)
            }
        }
    }

    /// True when the store's creation was interrupted before its first
    /// write (no `meta`, no `head`): it holds nothing yet.
    pub(crate) fn unfinished(&self) -> bool {
        self.unfinished
    }

    /// The newest commit's SHA-256 (`None` before the first commit).
    pub(crate) async fn head(&self) -> Result<Option<String>> {
        decode_head(self.reader.get(HEAD_KEY).await?)
    }

    /// The newest commit's SHA-256 and number (`(None, 0)` before the first
    /// commit).
    pub(crate) async fn head_and_number(&self) -> Result<(Option<String>, u64)> {
        match self.head().await? {
            None => Ok((None, 0)),
            Some(sha) => {
                let number = self.commit(&sha).await?.number;
                Ok((Some(sha), number))
            }
        }
    }

    /// The commit object stored under `sha256`.
    pub(crate) async fn commit(&self, sha256: &str) -> Result<CommitObject> {
        decode_commit(sha256, self.reader.get(commit_key(sha256)).await?)
    }

    /// The SHA-256 of commit `number`, from the `number/` index.
    pub(crate) async fn commit_sha(&self, number: u64) -> Result<String> {
        let value = self
            .reader
            .get(number_key(number))
            .await?
            .ok_or_else(|| Error::Corrupt(format!("commit {number} is not in the index")))?;
        match std::str::from_utf8(&value) {
            Ok(sha) if is_sha256_hex(sha) => Ok(sha.to_string()),
            _ => Err(Error::Corrupt(format!(
                "index entry of commit {number} is not a commit hash"
            ))),
        }
    }

    /// The commit object of commit `number` (checked against the number).
    pub(crate) async fn commit_by_number(&self, number: u64) -> Result<(String, CommitObject)> {
        let sha = self.commit_sha(number).await?;
        let commit = self.commit(&sha).await?;
        if commit.number != number {
            return Err(Error::Corrupt(format!(
                "index entry of commit {number} points to commit {}",
                commit.number
            )));
        }
        Ok((sha, commit))
    }

    /// The newest `limit` commits (all when `None`), newest first.
    pub(crate) async fn commits(&self, limit: Option<usize>) -> Result<Vec<CommitRecord>> {
        let mut numbers = Vec::new();
        let mut iter = self
            .reader
            .scan_prefix_with_options(NUMBER_PREFIX, .., &scan_options(SHORT_READ_AHEAD))
            .await?;
        while limit.is_none_or(|l| numbers.len() < l) {
            let Some(kv) = iter.next().await? else {
                break;
            };
            numbers.push(parse_number_key(&kv.key)?);
        }
        drop(iter);
        futures::stream::iter(numbers)
            .map(|number| async move {
                let (sha, commit) = self.commit_by_number(number).await?;
                Ok::<_, Error>(commit.record(&sha))
            })
            .buffered(PARALLEL_READS)
            .try_collect()
            .await
    }

    /// The newest `limit` versions of `path` (all when `None`), newest
    /// first, as (commit number, stored form).
    pub(crate) async fn versions(
        &self,
        path: &str,
        limit: Option<usize>,
    ) -> Result<Vec<(u64, Stored)>> {
        let mut out = Vec::new();
        let mut iter = self
            .reader
            .scan_prefix_with_options(version_prefix(path), .., &scan_options(SHORT_READ_AHEAD))
            .await?;
        while limit.is_none_or(|l| out.len() < l) {
            let Some(kv) = iter.next().await? else {
                break;
            };
            let (stored_path, number) = parse_version_key(&kv.key)?;
            if stored_path != path {
                return Err(Error::Corrupt(format!(
                    "history of {path} holds {stored_path}"
                )));
            }
            out.push((number, decode_version(&kv.value, number)?));
        }
        Ok(out)
    }

    /// The newest version of `path` from commit `number` or before.
    pub(crate) async fn version_at(
        &self,
        path: &str,
        number: u64,
    ) -> Result<Option<(u64, Stored)>> {
        let mut iter = self
            .reader
            .scan_prefix_with_options(
                version_prefix(path),
                inverted(number)..,
                &scan_options(SHORT_READ_AHEAD),
            )
            .await?;
        let Some(kv) = iter.next().await? else {
            return Ok(None);
        };
        let (_, found) = parse_version_key(&kv.key)?;
        Ok(Some((found, decode_version(&kv.value, found)?)))
    }

    /// The number of the oldest commit after `number` that changed `path`.
    pub(crate) async fn first_version_after(&self, path: &str, number: u64) -> Result<Option<u64>> {
        let options = ScanOptions {
            order: IterationOrder::Descending,
            ..ScanOptions::default()
        };
        let mut iter = self
            .reader
            .scan_prefix_with_options(version_prefix(path), ..inverted(number), &options)
            .await?;
        match iter.next().await? {
            None => Ok(None),
            Some(kv) => Ok(Some(parse_version_key(&kv.key)?.1)),
        }
    }

    /// True if some commit stored a path inside the folder `path`.
    pub(crate) async fn has_paths_under(&self, path: &str) -> Result<bool> {
        let prefix = format!("{VERSION_PREFIX}{path}/");
        let mut iter = self.reader.scan_prefix(prefix, ..).await?;
        Ok(iter.next().await?.is_some())
    }

    /// Every path as it was at commit `number`, sorted by path, without
    /// deleted ones.
    ///
    /// One pass over the `version/` keys, which hold no file contents.
    /// Within one path they come newest first: entries newer than `number`
    /// are skipped with a seek, and after the wanted entry a second seek
    /// jumps past the rest of that path's history.
    pub(crate) async fn state_at(&self, number: u64) -> Result<Vec<(String, Stored)>> {
        let mut out = Vec::new();
        let mut iter = self
            .reader
            .scan_prefix_with_options(VERSION_PREFIX, .., &scan_options(HISTORY_READ_AHEAD))
            .await?;
        let mut next = iter.next().await?;
        while let Some(kv) = next.take() {
            let (path, found) = parse_version_key(&kv.key)?;
            let path = path.to_string();
            let (found, value) = if found <= number {
                (found, kv.value)
            } else {
                // Newer than wanted: jump to this path's entry of commit
                // `number` or the first one before it.
                iter.seek(version_key(&path, number)).await?;
                match iter.next().await? {
                    None => break,
                    Some(kv) => {
                        let (other, older) = parse_version_key(&kv.key)?;
                        if other != path {
                            // The path did not exist yet at `number`.
                            next = Some(kv);
                            continue;
                        }
                        (older, kv.value)
                    }
                }
            };
            let stored = decode_version(&value, found)?;
            if stored != Stored::Deleted {
                out.push((path.clone(), stored));
            }
            iter.seek(version_group_end(&path)).await?;
            next = iter.next().await?;
        }
        Ok(out)
    }

    /// A small file's bytes, checked against their SHA-256.
    pub(crate) async fn blob(&self, sha256: &str) -> Result<Bytes> {
        let bytes = self
            .reader
            .get(blob_key(sha256))
            .await?
            .ok_or_else(|| Error::Corrupt(format!("file content {sha256} is missing")))?;
        if sha256_hex(&bytes) != sha256 {
            return Err(Error::Corrupt(format!(
                "file content {sha256} does not match its hash"
            )));
        }
        Ok(bytes)
    }

    /// A big file's chunk list, checked against the file size.
    pub(crate) async fn chunklist(&self, path: &str, sha256: &str, size: u64) -> Result<ChunkList> {
        let value = self
            .reader
            .get(chunklist_key(sha256))
            .await?
            .ok_or_else(|| Error::Corrupt(format!("chunk list of {path} is missing")))?;
        let list: ChunkList = serde_json::from_slice(&value)
            .map_err(|e| Error::Corrupt(format!("chunk list of {path}: {e}")))?;
        list.check(path, size)?;
        Ok(list)
    }

    /// Closes the reader (and removes its checkpoint, if it has one).
    pub(crate) async fn close(self) -> Result<()> {
        self.reader.close().await?;
        Ok(())
    }
}

/// The store's current writer epoch, or `None` if the store does not exist.
pub(crate) async fn current_epoch(location: &StoreLocation) -> Result<Option<u64>> {
    let admin = Admin::builder(location.db_path(), location.root().clone()).build();
    Ok(admin.read_manifest(None).await?.map(|m| m.writer_epoch()))
}

/// Lists commits of a store, newest first. `limit` caps how many.
pub async fn log(location: &StoreLocation, limit: Option<usize>) -> Result<Vec<CommitRecord>> {
    let reader = Reader::open_protected(location).await?;
    let commits = reader.commits(limit).await;
    reader.close().await?;
    commits
}

/// What `clone` did.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct CloneReport {
    /// Source store URL.
    pub source: String,
    /// New store URL.
    pub destination: String,
    /// Name of the checkpoint the clone was made from.
    pub checkpoint: String,
    /// Latest commit number in the new store (the one the checkpoint captured).
    pub commit: u64,
}

/// Creates a new, writable store `dst` from the checkpoint named `checkpoint`
/// of the store `src`.
///
/// The clone shares the source's SlateDB files and big-file chunks, so it is
/// cheap no matter how big the source is. Both stores must be in the same
/// bucket and prefix (that is where the shared `chunks/` area is).
pub async fn clone_store(
    src: &StoreLocation,
    dst: &StoreLocation,
    checkpoint: &str,
) -> Result<CloneReport> {
    if src.root_id() != dst.root_id() {
        return Err(Error::Invalid(format!(
            "clone needs both stores in the same bucket and prefix so they share chunks \
             ({} vs {})",
            src.root_id(),
            dst.root_id()
        )));
    }
    if src.name() == dst.name() {
        return Err(Error::Invalid(
            "source and destination are the same store".into(),
        ));
    }
    if current_epoch(dst).await?.is_some() {
        return Err(Error::StoreExists(dst.url().to_string()));
    }
    // Refuses a missing source or one in another storage format before
    // anything is created (`meta` never changes, so the checkpoint has
    // the same format).
    Reader::open(src).await?.close().await?;
    let src_admin = Admin::builder(src.db_path(), src.root().clone()).build();
    let found = src_admin
        .list_checkpoints(Some(checkpoint))
        .await?
        .into_iter()
        .max_by_key(|c| c.create_time)
        .ok_or_else(|| Error::CheckpointNotFound(checkpoint.to_string()))?;

    let dst_admin = Admin::builder(dst.db_path(), dst.root().clone()).build();
    dst_admin
        .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint(src.db_path(), found.id))
        .build()
        .await?;

    let reader = Reader::open(dst).await?;
    let head = reader.head_and_number().await;
    reader.close().await?;
    Ok(CloneReport {
        source: src.url().to_string(),
        destination: dst.url().to_string(),
        checkpoint: checkpoint.to_string(),
        commit: head?.1,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(key: &str) -> WriteBatch {
        let mut batch = WriteBatch::new();
        batch.put(key, b"value");
        batch
    }

    /// Two writers at the same time: the newer one fences the older one,
    /// whose next write fails with our clear `Fenced` error.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn newer_writer_fences_an_open_writer() {
        let location = StoreLocation::parse("memory://fencing-unit/agent").unwrap();
        let first = Writer::open(&location, None).await.unwrap();
        first.write_durably(batch("a")).await.unwrap();

        let second = Writer::open(&location, Some(first.epoch())).await.unwrap();
        assert_eq!(second.epoch(), first.epoch() + 1);

        let err = first.write_durably(batch("b")).await.unwrap_err();
        assert!(matches!(err, Error::Fenced), "got {err:?}");
        // Opening again with the old epoch is refused as well.
        let err = Writer::open(&location, Some(first.epoch()))
            .await
            .err()
            .unwrap();
        assert!(matches!(err, Error::Fenced), "got {err:?}");

        second.write_durably(batch("c")).await.unwrap();
        second.close().await.unwrap();
        let _ = first.close().await;
    }
}
