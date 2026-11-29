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
use crate::local::{self, Config, Known, LocalState};
use crate::location::StoreLocation;
use crate::scan::{self, Changes, Scanned};
use crate::store::{collect_garbage, current_epoch, Reader, Writer};

/// Run SlateDB's garbage collection after every this many commits.
const GC_EVERY_COMMITS: u64 = 50;

/// A working folder connected to a store.
pub struct Folder {
    root: PathBuf,
    location: StoreLocation,
    state: LocalState,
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
    /// Files whose content or exec bit changed.
    pub modified: Vec<String>,
    /// Files that are gone (or are now ignored).
    pub deleted: Vec<String>,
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
}

/// Options for [`Folder::commit_with`].
#[derive(Debug, Clone, Default)]
pub struct CommitOptions {
    /// The commit message.
    pub message: String,
    /// Only look at these paths (files or folders, absolute or relative to
    /// the folder). Empty means the whole folder.
    pub paths: Vec<String>,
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
    /// Connects the folder `root` to the store at `url`, creating the store
    /// if it does not exist yet. The folder is created if needed.
    ///
    /// If the store already exists, the folder is attached to it and
    /// [`Folder::status`] then shows how the folder differs from the store.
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
        let (state, created) = match current_epoch(&location).await? {
            None => (create_store(&location).await?, true),
            Some(_) => (state_from_store(&location).await?, false),
        };
        local::write_config(
            &root,
            &Config {
                store: location.url().to_string(),
            },
        )?;
        local::write_state(&root, &state)?;
        let report = InitReport {
            store: location.url().to_string(),
            folder: root.display().to_string(),
            created,
            commit: state.head,
            files: state.entries.len(),
        };
        let folder = Self {
            root,
            location,
            state,
        };
        Ok((folder, report))
    }

    /// Opens a folder that was set up with `init` or `restore`.
    pub async fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = std::path::absolute(root.as_ref()).at(root.as_ref())?;
        let config = local::read_config(&root)?;
        Self::open_at(root, StoreLocation::parse(&config.store)?).await
    }

    /// Like [`Folder::open`], with a store location you built yourself.
    pub async fn open_at(root: impl AsRef<Path>, location: StoreLocation) -> Result<Self> {
        let root = std::path::absolute(root.as_ref()).at(root.as_ref())?;
        local::read_config(&root)?;
        let state = match local::read_state(&root) {
            Some(state) => state,
            None => {
                // The cache is gone or damaged: rebuild it from the store.
                let state = state_from_store(&location).await?;
                local::write_state(&root, &state)?;
                state
            }
        };
        Ok(Self {
            root,
            location,
            state,
        })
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
            return Ok(CommitReport::default());
        }

        // Step 2: open the store for writing (fails if another machine
        // took over). First note whether every commit since our recorded
        // epoch was made by this folder; opening makes the new epoch ours.
        let only_we_wrote = self.state.epoch_is_ours;
        let writer = self.open_writer().await?;
        let result = self
            .commit_using(&writer, options, only, changes, only_we_wrote)
            .await;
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
        only_we_wrote: bool,
    ) -> Result<CommitReport> {
        let head = writer.head().await?;
        if head != self.state.head {
            if !only_we_wrote {
                return Err(Error::StaleFolder {
                    store: head,
                    folder: self.state.head,
                });
            }
            // An earlier commit of this folder reached the store, but the
            // process stopped before it updated the local cache. Nobody
            // else wrote since (the epoch check proved it), so the store is
            // simply ahead of our cache: rebuild the cache from it.
            let rebuilt = state_from_store(&self.location).await?;
            self.state.head = rebuilt.head;
            self.state.entries = rebuilt.entries;
            changes = self.find_changes(only).await?;
        }
        if changes.is_empty() {
            return Ok(CommitReport::default());
        }

        // Step 3: upload new chunks of big files, and wait for all of them.
        let changed = || changes.added.iter().chain(changes.modified.iter());
        let stats = chunks::upload_missing(self.location.root(), chunk_jobs(changed())).await?;
        if options.fail_before_batch {
            return Err(Error::Injected(
                "after uploading chunks, before writing the commit",
            ));
        }

        // Step 4: one atomic, durable write with everything else.
        let number = head + 1;
        let record = CommitRecord {
            number,
            time: humantime::format_rfc3339_millis(std::time::SystemTime::now()).to_string(),
            message: options.message,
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
        batch.put(HEAD_KEY, to_json(&Head { commit: number }));
        writer.write_durably(batch).await?;

        // Step 5: update the local cache.
        let mut report = CommitReport {
            committed: true,
            chunks_uploaded: stats.uploaded,
            chunks_reused: stats.reused,
            bytes_uploaded: stats.bytes_uploaded,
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
            };
            self.state.entries.insert(known.entry.path.clone(), known);
        }
        for path in &changes.deleted {
            self.state.entries.remove(path);
        }
        self.state.head = number;
        local::write_state(&self.root, &self.state)?;
        report.commit = Some(record);
        Ok(report)
    }

    /// Creates a named checkpoint of the store at its latest commit. A
    /// checkpoint keeps that exact state readable and can be cloned.
    pub async fn checkpoint(&mut self, name: &str) -> Result<CheckpointInfo> {
        let writer = self.open_writer().await?;
        let result = async {
            let commit = writer.head().await?;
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

    /// Opens the store for writing. This only works if no other writer
    /// opened the store since this folder last did; otherwise it fails
    /// with [`Error::Fenced`].
    async fn open_writer(&mut self) -> Result<Writer> {
        let writer = Writer::open(&self.location, Some(self.state.writer_epoch)).await?;
        self.state.writer_epoch = writer.epoch();
        self.state.epoch_is_ours = true;
        if let Err(e) = local::write_state(&self.root, &self.state) {
            let _ = writer.close().await;
            return Err(e);
        }
        Ok(writer)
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

/// Creates a new, empty store and returns the matching local state.
async fn create_store(location: &StoreLocation) -> Result<LocalState> {
    let writer = Writer::open(location, None).await?;
    let mut batch = WriteBatch::new();
    batch.put(META_KEY, to_json(&Meta::current()));
    let written = writer.write_durably(batch).await;
    let epoch = writer.epoch();
    writer.close().await?;
    written?;
    Ok(LocalState {
        head: 0,
        writer_epoch: epoch,
        epoch_is_ours: true,
        entries: Default::default(),
    })
}

/// Rebuilds the local state from the store. Every file will be re-read once
/// on the next scan, because we cannot know what is on this disk.
pub(crate) async fn state_from_store(location: &StoreLocation) -> Result<LocalState> {
    // Read the epoch before the data, so the epoch is never newer than what we saw.
    let writer_epoch = current_epoch(location)
        .await?
        .ok_or_else(|| Error::StoreNotFound(location.url().to_string()))?;
    let reader = Reader::open(location).await?;
    let result = async {
        let head = reader.head().await?;
        let mut entries = std::collections::BTreeMap::new();
        let mut iter = reader.files().await?;
        while let Some(kv) = iter.next().await? {
            let (entry, _) = decode_entry(&kv.value)?;
            let known = Known {
                entry,
                verified_ns: 0,
            };
            entries.insert(known.entry.path.clone(), known);
        }
        Ok(LocalState {
            head,
            writer_epoch,
            epoch_is_ours: false,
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
