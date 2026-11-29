//! A working folder connected to a store: `init`, `status`, `commit` and
//! `checkpoint`.

use std::path::{Path, PathBuf};

use serde::Serialize;
use slatedb::WriteBatch;

use crate::chunks::{self, ChunkJob};
use crate::error::{Error, IoContext, Result};
use crate::format::{
    commit_key, decode_entry, encode_entry, file_key, CommitRecord, Content, Head, Meta, HEAD_KEY,
    META_KEY,
};
use crate::local::{self, Config, FolderLock, Known, LocalState};
use crate::location::StoreLocation;
use crate::scan::{self, Changes, Scanned, Skipped};
use crate::store::{collect_garbage, current_epoch, Reader, Writer};

/// Run SlateDB's garbage collection on every commit whose number is a
/// multiple of this.
const GC_EVERY_COMMITS: u64 = 50;

/// A working folder connected to a store.
///
/// While a `Folder` exists it holds the folder lock, so other lifeboat
/// commands in the same folder wait until it is dropped.
pub struct Folder {
    root: PathBuf,
    location: StoreLocation,
    config: Config,
    state: LocalState,
    _lock: FolderLock,
}

/// What `init` did.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct InitReport {
    /// The store URL.
    pub store: String,
    /// The working folder.
    pub folder: String,
    /// True if the store was created, false if it already existed.
    pub created: bool,
    /// Latest commit number in the store.
    pub commit: u64,
    /// Number of files in the store.
    pub files: usize,
}

/// Differences between the folder and the latest commit.
#[derive(Serialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Status {
    /// The store URL.
    pub store: String,
    /// Latest commit number.
    pub commit: u64,
    /// New files.
    pub added: Vec<String>,
    /// Files whose content or permissions changed.
    pub modified: Vec<String>,
    /// Files that are gone (or are now ignored).
    pub deleted: Vec<String>,
    /// Files that could not be looked at (they keep their stored version).
    pub skipped: Vec<Skipped>,
}

impl Status {
    /// True when there is nothing to commit.
    pub fn is_clean(&self) -> bool {
        self.added.is_empty() && self.modified.is_empty() && self.deleted.is_empty()
    }
}

/// What a commit did.
#[derive(Serialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct CommitReport {
    /// False when there was nothing to commit.
    pub committed: bool,
    /// The new commit, if one was made.
    pub commit: Option<CommitRecord>,
    /// Changed files stored inside the database (small files and symlinks).
    pub inline_files: usize,
    /// Changed files stored as chunks.
    pub chunked_files: usize,
    /// Chunks uploaded by this commit.
    pub chunks_uploaded: usize,
    /// Chunks that were already in the store and were not uploaded again.
    pub chunks_reused: usize,
    /// Bytes uploaded as chunks.
    pub bytes_uploaded: u64,
    /// Files that could not be looked at and were left out of the commit
    /// (they keep their stored version, if any).
    pub skipped: Vec<Skipped>,
}

/// Options for [`Folder::commit_with`].
#[derive(Debug, Clone, Default)]
pub struct CommitOptions {
    /// The commit message.
    pub message: String,
    /// Only look at these paths (files or folders, absolute or relative to
    /// the folder). Empty means the whole folder.
    pub paths: Vec<String>,
    /// Allow deleting stored files right after the local cache was rebuilt
    /// (see [`Error::DeletionsNeedForce`]).
    pub force: bool,
    /// Test hook: fail after the chunks are uploaded and before the commit
    /// is written, as if the machine died at that moment.
    #[doc(hidden)]
    pub fail_before_batch: bool,
}

/// What `checkpoint` did.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct CheckpointInfo {
    /// The checkpoint's name.
    pub name: String,
    /// SlateDB's id for the checkpoint.
    pub id: String,
    /// The latest commit included in the checkpoint.
    pub commit: u64,
}

impl Folder {
    /// Connects the folder `root` to the store at `url`. The folder is
    /// created if needed.
    ///
    /// - If the store does not exist, it is created.
    /// - If it exists but holds no files, the folder is attached to it.
    /// - If it holds files, `init` refuses ([`Error::StoreNotEmpty`]): use
    ///   [`crate::restore`] to get them into a new folder.
    /// - Running `init` again in a folder already connected to this store
    ///   changes nothing.
    pub async fn init(root: impl AsRef<Path>, url: &str) -> Result<(Self, InitReport)> {
        Self::init_at(root, StoreLocation::parse(url)?).await
    }

    /// Like [`Folder::init`], with a store location you built yourself.
    pub async fn init_at(
        root: impl AsRef<Path>,
        location: StoreLocation,
    ) -> Result<(Self, InitReport)> {
        let root = std::path::absolute(root.as_ref()).at(root.as_ref())?;
        std::fs::create_dir_all(&root).at(&root)?;
        let lock = FolderLock::acquire(&root).await?;

        if let Ok(config) = local::read_config(&root) {
            if config.store != location.url() {
                return Err(Error::AlreadyConnected {
                    folder: root,
                    store: config.store,
                });
            }
            let folder = Self::load(root, location, config, lock).await?;
            let report = folder.init_report(false);
            return Ok((folder, report));
        }

        let writer_id = local::new_writer_id();
        let (writer_epoch, head, created) = match current_epoch(&location).await? {
            None => (create_store(&location, &writer_id).await?, 0, true),
            Some(epoch) => {
                let stored = stored_state(&location, false).await?;
                if !stored.entries.is_empty() {
                    return Err(Error::StoreNotEmpty {
                        store: location.url().to_string(),
                        files: stored.entries.len(),
                    });
                }
                (epoch, stored.head, false)
            }
        };
        let state = LocalState {
            head,
            ..LocalState::default()
        };
        let config = Config {
            store: location.url().to_string(),
            writer_id,
            writer_epoch,
            claiming_epoch: None,
        };
        // The config goes last: it is what makes the folder "connected".
        local::write_state(&root, &state)?;
        local::write_config(&root, &config)?;
        let folder = Self {
            root,
            location,
            config,
            state,
            _lock: lock,
        };
        let report = folder.init_report(created);
        Ok((folder, report))
    }

    /// Opens a folder that was set up with `init` or `restore`. Waits if
    /// another lifeboat command is working in the folder.
    pub async fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = std::path::absolute(root.as_ref()).at(root.as_ref())?;
        let config = local::read_config(&root)?;
        Self::open_at(root, StoreLocation::parse(&config.store)?).await
    }

    /// Like [`Folder::open`], with a store location you built yourself.
    pub async fn open_at(root: impl AsRef<Path>, location: StoreLocation) -> Result<Self> {
        let root = std::path::absolute(root.as_ref()).at(root.as_ref())?;
        local::read_config(&root)?;
        let lock = FolderLock::acquire(&root).await?;
        // Read the config again under the lock: another command may have
        // changed it while we waited.
        let config = local::read_config(&root)?;
        Self::load(root, location, config, lock).await
    }

    async fn load(
        root: PathBuf,
        location: StoreLocation,
        config: Config,
        lock: FolderLock,
    ) -> Result<Self> {
        let state = match local::read_state(&root) {
            Some(state) => state,
            None => {
                // The cache is gone or damaged: rebuild it from the store.
                // The writer epoch and id stay as they are in config.json.
                let state = stored_state(&location, true).await?;
                local::write_state(&root, &state)?;
                state
            }
        };
        Ok(Self {
            root,
            location,
            config,
            state,
            _lock: lock,
        })
    }

    fn init_report(&self, created: bool) -> InitReport {
        InitReport {
            store: self.location.url().to_string(),
            folder: self.root.display().to_string(),
            created,
            commit: self.state.head,
            files: self.state.entries.len(),
        }
    }

    /// The working folder.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The store this folder commits to.
    pub fn location(&self) -> &StoreLocation {
        &self.location
    }

    /// Latest commit number this folder knows.
    pub fn head(&self) -> u64 {
        self.state.head
    }

    /// This folder's writer id (recorded with every commit it makes).
    pub fn writer_id(&self) -> &str {
        &self.config.writer_id
    }

    /// Compares the folder with the latest commit. Works offline: it only
    /// uses the local cache in `.lifeboat/`.
    pub async fn status(&mut self) -> Result<Status> {
        let changes = self.find_changes(Vec::new()).await?;
        Ok(Status {
            store: self.location.url().to_string(),
            commit: self.state.head,
            added: paths(&changes.added),
            modified: paths(&changes.modified),
            deleted: changes.deleted.clone(),
            skipped: changes.skipped,
        })
    }

    /// Commits all changes (or only those under `paths`, if not empty).
    /// When this returns `Ok`, the commit is durable in object storage.
    pub async fn commit(&mut self, message: &str, paths: &[String]) -> Result<CommitReport> {
        self.commit_with(CommitOptions {
            message: message.to_string(),
            paths: paths.to_vec(),
            ..CommitOptions::default()
        })
        .await
    }

    /// Commits with more options. See [`CommitOptions`].
    ///
    /// The store is opened for writing at the start and closed at the end,
    /// so nothing runs (and nothing costs money) between commits.
    pub async fn commit_with(&mut self, options: CommitOptions) -> Result<CommitReport> {
        let only = scan::normalize_paths(&self.root, &options.paths)?;

        // Step 1: find the changes. With nothing to commit we stop here,
        // without touching the store at all.
        let changes = self.find_changes(only.clone()).await?;
        if changes.is_empty() {
            return Ok(CommitReport {
                skipped: changes.skipped,
                ..CommitReport::default()
            });
        }
        self.check_deletions(&changes, options.force)?;

        // Step 2: open the store for writing (fails if another machine
        // took over).
        let writer = self.open_writer().await?;
        let result = self.commit_using(&writer, options, only, changes).await;
        // Once the commit is durable, a failing close changes nothing: the
        // commit is in the write-ahead log and the next open replays it.
        let _ = writer.close().await;
        let report = result?;
        if let Some(record) = &report.commit {
            if record.number % GC_EVERY_COMMITS == 0 {
                // Best effort: garbage left behind costs storage, not correctness.
                let _ = collect_garbage(&self.location).await;
            }
        }
        Ok(report)
    }

    async fn commit_using(
        &mut self,
        writer: &Writer,
        options: CommitOptions,
        only: Vec<String>,
        mut changes: Changes,
    ) -> Result<CommitReport> {
        let head = writer.head().await?;
        if head.commit != self.state.head {
            if head.writer.as_deref() != Some(self.config.writer_id.as_str()) {
                return Err(Error::StaleFolder {
                    store: head.commit,
                    folder: self.state.head,
                });
            }
            // The newest commit is this folder's own: it reached the store,
            // but the process stopped before it updated the local cache.
            // When this folder made it, it had seen every earlier commit, so
            // the folder is up to date; only the cache is behind.
            let rebuilt = stored_state(&self.location, false).await?;
            self.state.head = rebuilt.head;
            self.state.entries = rebuilt.entries;
            changes = self.find_changes(only).await?;
            if changes.is_empty() {
                local::write_state(&self.root, &self.state)?;
                return Ok(CommitReport {
                    skipped: changes.skipped,
                    ..CommitReport::default()
                });
            }
        }

        // Step 3: upload new chunks of big files, and wait for all of them.
        let changed = || changes.added.iter().chain(changes.modified.iter());
        let stats = chunks::upload_missing(
            self.location.root(),
            chunk_jobs(changed()),
            &self.known_chunks(),
        )
        .await?;
        if options.fail_before_batch {
            return Err(Error::Injected(
                "after uploading chunks, before writing the commit",
            ));
        }

        // Step 4: one atomic, durable write with everything else.
        let number = head.commit + 1;
        let record = CommitRecord {
            number,
            time: humantime::format_rfc3339_millis(std::time::SystemTime::now()).to_string(),
            message: options.message,
            writer: self.config.writer_id.clone(),
            added: paths(&changes.added),
            modified: paths(&changes.modified),
            deleted: changes.deleted.clone(),
        };
        let mut batch = WriteBatch::new();
        for scanned in changed() {
            batch.put(
                file_key(&scanned.entry.path),
                encode_entry(&scanned.entry, &scanned.inline),
            );
        }
        for path in &changes.deleted {
            batch.delete(file_key(path));
        }
        batch.put(commit_key(number), to_json(&record));
        let new_head = Head {
            commit: number,
            writer: Some(self.config.writer_id.clone()),
        };
        batch.put(HEAD_KEY, to_json(&new_head));
        writer.write_durably(batch).await?;

        // Step 5: update the local cache.
        let mut report = CommitReport {
            committed: true,
            chunks_uploaded: stats.uploaded,
            chunks_reused: stats.reused,
            bytes_uploaded: stats.bytes_uploaded,
            skipped: std::mem::take(&mut changes.skipped),
            ..CommitReport::default()
        };
        for scanned in changed() {
            match scanned.entry.content {
                Content::Chunks { .. } => report.chunked_files += 1,
                _ => report.inline_files += 1,
            }
        }
        let started_ns = changes.started_ns;
        for scanned in changes.added.into_iter().chain(changes.modified) {
            let known = Known {
                entry: scanned.entry,
                verified_ns: started_ns,
                ctime_ns: scanned.ctime_ns,
                ino: scanned.ino,
            };
            self.state.entries.insert(known.entry.path.clone(), known);
        }
        for path in &changes.deleted {
            self.state.entries.remove(path);
        }
        self.state.head = number;
        self.state.rebuilt = false;
        local::write_state(&self.root, &self.state)?;
        report.commit = Some(record);
        Ok(report)
    }

    /// Creates a named checkpoint of the store at its latest commit. A
    /// checkpoint keeps that exact state readable and can be cloned.
    pub async fn checkpoint(&mut self, name: &str) -> Result<CheckpointInfo> {
        let writer = self.open_writer().await?;
        let result = async {
            let commit = writer.head().await?.commit;
            let id = writer.checkpoint(&self.location, name).await?;
            Ok::<_, Error>(CheckpointInfo {
                name: name.to_string(),
                id,
                commit,
            })
        }
        .await;
        let closed = writer.close().await;
        let info = result?;
        closed?;
        Ok(info)
    }

    /// Chunks referenced by committed file entries: they are in the store.
    fn known_chunks(&self) -> std::collections::HashSet<String> {
        let mut known = std::collections::HashSet::new();
        for k in self.state.entries.values() {
            if let Content::Chunks { chunks, .. } = &k.entry.content {
                known.extend(chunks.iter().cloned());
            }
        }
        known
    }

    /// After a cache rebuild, deleting stored files needs `force`.
    fn check_deletions(&self, changes: &Changes, force: bool) -> Result<()> {
        if !self.state.rebuilt || changes.deleted.is_empty() || force {
            return Ok(());
        }
        let mut examples: Vec<&str> = changes.deleted.iter().take(3).map(|s| s.as_str()).collect();
        if changes.deleted.len() > 3 {
            examples.push("...");
        }
        Err(Error::DeletionsNeedForce {
            count: changes.deleted.len(),
            examples: examples.join(", "),
        })
    }

    /// Opens the store for writing.
    ///
    /// Normally this only works if nobody else opened the store since this
    /// folder last did. Two cases still let this folder in, because then no
    /// other machine has written anything:
    /// - an earlier run of this folder claimed the epoch but died before it
    ///   could record it (`claiming_epoch` in config.json says so);
    /// - the newest commit in the store was made by this folder (its writer
    ///   id is in `head`): whoever opened the store since then did not
    ///   commit, so taking over loses nothing.
    async fn open_writer(&mut self) -> Result<Writer> {
        let mut expected = self.config.writer_epoch;
        if let Some(pending) = self.config.claiming_epoch {
            if current_epoch(&self.location).await? == Some(pending) {
                expected = pending;
            }
        }
        match self.claim(expected).await {
            Err(Error::Fenced) => {
                if !self.newest_commit_is_ours().await? {
                    return Err(Error::Fenced);
                }
                let current = current_epoch(&self.location)
                    .await?
                    .ok_or_else(|| Error::StoreNotFound(self.location.url().to_string()))?;
                self.claim(current).await
            }
            other => other,
        }
    }

    /// Opens the store expecting writer epoch `expected` (claiming
    /// `expected + 1`), and records the outcome durably in config.json.
    async fn claim(&mut self, expected: u64) -> Result<Writer> {
        self.config.claiming_epoch = Some(expected + 1);
        local::write_config(&self.root, &self.config)?;
        match Writer::open(&self.location, Some(expected)).await {
            Ok(writer) => {
                self.config.writer_epoch = writer.epoch();
                self.config.claiming_epoch = None;
                if let Err(e) = local::write_config(&self.root, &self.config) {
                    let _ = writer.close().await;
                    return Err(e);
                }
                Ok(writer)
            }
            Err(Error::Fenced) => {
                // Definitely not claimed: someone else holds a newer epoch.
                self.config.claiming_epoch = None;
                local::write_config(&self.root, &self.config)?;
                Err(Error::Fenced)
            }
            // Unknown whether the claim happened: keep `claiming_epoch`.
            Err(e) => Err(e),
        }
    }

    /// Was the newest commit in the store made by this folder?
    async fn newest_commit_is_ours(&self) -> Result<bool> {
        let reader = Reader::open(&self.location).await?;
        let head = reader.head().await;
        reader.close().await?;
        let head = head?;
        Ok(
            head.writer.as_deref() == Some(self.config.writer_id.as_str())
                && head.commit >= self.state.head,
        )
    }

    /// Runs the (blocking) folder scan on a worker thread, and remembers
    /// re-checked files in the local cache so the next scan is fast.
    async fn find_changes(&mut self, only: Vec<String>) -> Result<Changes> {
        let root = self.root.clone();
        let known = std::mem::take(&mut self.state.entries);
        let (known, result) = tokio::task::spawn_blocking(move || {
            let result = scan::find_changes(&root, &known, &only);
            (known, result)
        })
        .await
        .expect("folder scan panicked");
        self.state.entries = known;
        let mut changes = result?;
        self.remember_refreshed(&mut changes)?;
        Ok(changes)
    }

    /// Stores re-checked entries in the local cache.
    fn remember_refreshed(&mut self, changes: &mut Changes) -> Result<()> {
        if changes.refreshed.is_empty() {
            return Ok(());
        }
        for known in changes.refreshed.drain(..) {
            self.state.entries.insert(known.entry.path.clone(), known);
        }
        local::write_state(&self.root, &self.state)
    }
}

/// Creates a new, empty store and returns its writer epoch.
async fn create_store(location: &StoreLocation, writer_id: &str) -> Result<u64> {
    let writer = Writer::open(location, None).await?;
    let mut batch = WriteBatch::new();
    batch.put(META_KEY, to_json(&Meta::current()));
    let head = Head {
        commit: 0,
        writer: Some(writer_id.to_string()),
    };
    batch.put(HEAD_KEY, to_json(&head));
    let written = writer.write_durably(batch).await;
    let epoch = writer.epoch();
    writer.close().await?;
    written?;
    Ok(epoch)
}

/// Reads the store's file entries and head into a fresh local cache.
/// Every file will be re-read once on the next scan, because we cannot know
/// what is on this disk.
pub(crate) async fn stored_state(location: &StoreLocation, rebuilt: bool) -> Result<LocalState> {
    let reader = Reader::open(location).await?;
    let result = async {
        let head = reader.head().await?.commit;
        let mut entries = std::collections::BTreeMap::new();
        let mut iter = reader.files().await?;
        while let Some(kv) = iter.next().await? {
            let (entry, _) = decode_entry(&kv.value)?;
            let known = Known {
                entry,
                verified_ns: 0,
                ctime_ns: 0,
                ino: 0,
            };
            entries.insert(known.entry.path.clone(), known);
        }
        Ok(LocalState {
            head,
            rebuilt,
            entries,
        })
    }
    .await;
    reader.close().await?;
    result
}

/// Upload jobs for every chunk of the changed big files.
fn chunk_jobs<'a>(changed: impl Iterator<Item = &'a Scanned>) -> Vec<ChunkJob> {
    let mut jobs = Vec::new();
    for scanned in changed {
        if let Content::Chunks { chunk_size, chunks } = &scanned.entry.content {
            for (index, sha256) in chunks.iter().enumerate() {
                let start = index as u64 * chunk_size;
                jobs.push(ChunkJob {
                    file: scanned.abs.clone(),
                    offset: start,
                    sha256: sha256.clone(),
                    len: (*chunk_size).min(scanned.entry.size - start),
                });
            }
        }
    }
    jobs
}

fn paths(scanned: &[Scanned]) -> Vec<String> {
    scanned.iter().map(|s| s.entry.path.clone()).collect()
}

fn to_json<T: Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec(value).expect("records always serialize")
}
