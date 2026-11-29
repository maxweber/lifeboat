//! The SlateDB side of a store: opening its database for writing or
//! reading, writing a commit, listing commits, checkpoints and clones.

use std::time::Duration;

use serde::Serialize;
use slatedb::admin::{Admin, CloneSourceSpec};
use slatedb::config::{
    CheckpointOptions, CheckpointScope, GarbageCollectorOptions, ScanOptions, Settings,
};
use slatedb::{Db, DbIterator, DbReader, DbReaderMode, IterationOrder, WriteBatch};

use crate::error::{Error, Result};
use crate::format::{CommitRecord, Head, COMMIT_PREFIX, FILE_PREFIX, HEAD_KEY};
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

/// The store opened for writing. Only one writer can be active per store:
/// opening a new one "fences" the older one, whose writes then fail with
/// [`Error::Fenced`].
pub(crate) struct Writer {
    db: Db,
    epoch: u64,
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
        Ok(Self { db, epoch })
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

/// The store opened read-only. Reading never changes the store and never
/// fences a writer.
pub(crate) struct Reader {
    reader: DbReader,
}

impl Reader {
    /// Opens an existing store for reading.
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
        Ok(Self { reader })
    }

    /// The latest commit number and its writer (commit 0 when there is none).
    pub(crate) async fn head(&self) -> Result<Head> {
        decode_head(self.reader.get(HEAD_KEY).await?)
    }

    /// Iterates over all `file/` entries, in path order.
    pub(crate) async fn files(&self) -> Result<DbIterator> {
        Ok(self.reader.scan_prefix(FILE_PREFIX, ..).await?)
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
