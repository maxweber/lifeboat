//! The SlateDB side of a store: opening its database for writing or
//! reading, writing a commit, listing commits, reading the history,
//! checkpoints and clones.

use std::future::Future;
use std::time::Duration;

use serde::Serialize;
use slatedb::admin::{Admin, CloneSourceSpec};
use slatedb::bytes::Bytes;
use slatedb::config::{
    CheckpointOptions, CheckpointScope, GarbageCollectorOptions, ScanOptions, Settings,
};
use slatedb::{Db, DbIterator, DbReader, DbReaderMode, IterationOrder, WriteBatch};

use crate::error::{Error, Result};
use crate::format::{
    commit_key, version_prefix, version_suffix, CommitRecord, Head, CHUNK_SIZE, COMMIT_PREFIX,
    FILE_PREFIX, FORMAT_VERSION, HEAD_KEY, META_KEY, VERSION_PREFIX,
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
/// files, compacted tables, old manifests). Files younger than 5 minutes
/// are kept, so readers that are still busy are safe. Never touches chunks.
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

    /// The latest commit number and its writer (commit 0 when there is none).
    pub(crate) async fn head(&self) -> Result<Head> {
        decode_head(self.db.get(HEAD_KEY).await?)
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

/// How many bytes one request fetches while scanning the whole history.
/// SlateDB's default is one table block (a few KiB) per request; the
/// history can be large, so fewer, bigger requests are cheaper.
const HISTORY_READ_AHEAD: usize = CHUNK_SIZE as usize;

/// The store opened read-only. Reading never changes the store and never
/// fences a writer.
pub(crate) struct Reader {
    reader: DbReader,
    unfinished: bool,
}

impl Reader {
    /// Opens an existing store for reading. A store in another storage
    /// format is refused with [`Error::UnsupportedFormat`].
    pub(crate) async fn open(location: &StoreLocation) -> Result<Self> {
        if current_epoch(location).await?.is_none() {
            return Err(Error::StoreNotFound(location.url().to_string()));
        }
        // "Follow latest" reads the newest state and writes nothing (no
        // reader checkpoint). Our reads are short, far below SlateDB's
        // 5-minute minimum age before old files may be cleaned up.
        let reader = DbReader::builder(location.db_path(), location.root().clone())
            .with_reader_mode(DbReaderMode::FollowLatest)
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

    /// The latest commit number and its writer (commit 0 when there is none).
    pub(crate) async fn head(&self) -> Result<Head> {
        decode_head(self.reader.get(HEAD_KEY).await?)
    }

    /// Iterates over all `file/` entries, in path order.
    pub(crate) async fn files(&self) -> Result<DbIterator> {
        Ok(self.reader.scan_prefix(FILE_PREFIX, ..).await?)
    }

    /// The commit record of commit `number`, if there is one.
    pub(crate) async fn commit(&self, number: u64) -> Result<Option<CommitRecord>> {
        match self.reader.get(commit_key(number)).await? {
            None => Ok(None),
            Some(value) => serde_json::from_slice(&value)
                .map(Some)
                .map_err(|e| Error::Corrupt(format!("commit record: {e}"))),
        }
    }

    /// Iterates over the history of `path`, oldest first. Keys are
    /// `version/<path>\0<commit>`, values file entries or tombstones.
    pub(crate) async fn versions(&self, path: &str) -> Result<DbIterator> {
        Ok(self.reader.scan_prefix(version_prefix(path), ..).await?)
    }

    /// The newest history entry of `path` from commit `number` or before:
    /// its key and value.
    pub(crate) async fn version_at(
        &self,
        path: &str,
        number: u64,
    ) -> Result<Option<(Bytes, Bytes)>> {
        let options = ScanOptions {
            order: IterationOrder::Descending,
            ..ScanOptions::default()
        };
        let mut iter = self
            .reader
            .scan_prefix_with_options(version_prefix(path), ..=version_suffix(number), &options)
            .await?;
        Ok(iter.next().await?.map(|kv| (kv.key, kv.value)))
    }

    /// The key of the oldest history entry of `path` after commit `number`.
    pub(crate) async fn first_version_after(
        &self,
        path: &str,
        number: u64,
    ) -> Result<Option<Bytes>> {
        let mut iter = self
            .reader
            .scan_prefix(
                version_prefix(path),
                version_suffix(number.saturating_add(1))..,
            )
            .await?;
        Ok(iter.next().await?.map(|kv| kv.key))
    }

    /// Iterates over the whole history of every path, sorted by path, and
    /// for each path oldest first.
    pub(crate) async fn all_versions(&self) -> Result<DbIterator> {
        let options = ScanOptions {
            read_ahead_bytes: HISTORY_READ_AHEAD,
            ..ScanOptions::default()
        };
        Ok(self
            .reader
            .scan_prefix_with_options(VERSION_PREFIX, .., &options)
            .await?)
    }

    /// The newest `limit` commits (all when `None`), newest first.
    pub(crate) async fn commits(&self, limit: Option<usize>) -> Result<Vec<CommitRecord>> {
        let options = ScanOptions {
            order: IterationOrder::Descending,
            ..ScanOptions::default()
        };
        let mut iter = self
            .reader
            .scan_prefix_with_options(COMMIT_PREFIX, .., &options)
            .await?;
        let mut out = Vec::new();
        while let Some(kv) = iter.next().await? {
            if limit.is_some_and(|l| out.len() >= l) {
                break;
            }
            let record: CommitRecord = serde_json::from_slice(&kv.value)
                .map_err(|e| Error::Corrupt(format!("commit record: {e}")))?;
            out.push(record);
        }
        Ok(out)
    }

    /// Closes the reader.
    pub(crate) async fn close(self) -> Result<()> {
        self.reader.close().await?;
        Ok(())
    }
}

fn decode_head(value: Option<slatedb::bytes::Bytes>) -> Result<Head> {
    match value {
        None => Ok(Head::default()),
        Some(bytes) => {
            serde_json::from_slice::<Head>(&bytes).map_err(|e| Error::Corrupt(format!("head: {e}")))
        }
    }
}

/// The store's current writer epoch, or `None` if the store does not exist.
pub(crate) async fn current_epoch(location: &StoreLocation) -> Result<Option<u64>> {
    let admin = Admin::builder(location.db_path(), location.root().clone()).build();
    Ok(admin.read_manifest(None).await?.map(|m| m.writer_epoch()))
}

/// Lists commits of a store, newest first. `limit` caps how many.
pub async fn log(location: &StoreLocation, limit: Option<usize>) -> Result<Vec<CommitRecord>> {
    let reader = Reader::open(location).await?;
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
    let src_admin = Admin::builder(src.db_path(), src.root().clone()).build();
    if src_admin.read_manifest(None).await?.is_none() {
        return Err(Error::StoreNotFound(src.url().to_string()));
    }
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
    let head = reader.head().await;
    reader.close().await?;
    Ok(CloneReport {
        source: src.url().to_string(),
        destination: dst.url().to_string(),
        checkpoint: checkpoint.to_string(),
        commit: head?.commit,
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
