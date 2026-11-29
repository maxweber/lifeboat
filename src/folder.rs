//! A working folder connected to a store: `init`, `status`, `commit` and
//! `checkpoint`.

use std::path::{Path, PathBuf};

use serde::Serialize;
use slatedb::WriteBatch;

use crate::chunks::{self, ChunkJob};
use crate::error::{Error, IoContext, Result};
use crate::format::{
    blob_key, chunklist_key, commit_key, number_key, version_key, ChunkList, CommitObject,
    CommitRecord, Content, Meta, PathEntry, Stored, VersionValue, FORMAT_VERSION, HEAD_KEY,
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
        if local::read_config(&root).is_ok() {
            return Self::reinit(root, location).await;
        }
        // Look at the store before touching the folder, so a refused init
        // leaves nothing behind.
        let existing = match current_epoch(&location).await? {
            None => None,
            Some(epoch) => {
                let (stored, head, unfinished) = stored_state(&location, false).await?;
                if unfinished {
                    // An earlier `init` created the store but stopped
                    // before its first write. Finish creating it.
                    None
                } else if !stored.entries.is_empty() {
                    return Err(Error::StoreNotEmpty {
                        store: location.url().to_string(),
                        files: stored.entries.len(),
                    });
                } else {
                    Some((epoch, stored.head, head))
                }
            }
        };
        std::fs::create_dir_all(&root).at(&root)?;
        let lock = FolderLock::acquire(&root).await?;
        if local::read_config(&root).is_ok() {
            // Another `init` finished while we were looking at the store.
            drop(lock);
            return Self::reinit(root, location).await;
        }
        let result = Self::connect(&root, &location, existing).await;
        match result {
            Ok((config, state, created)) => {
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
            Err(e) => {
                drop(lock);
                local::remove_bare_state_dir(&root);
                Err(e)
            }
        }
    }

    /// Creates the store if needed and writes the folder's config and state.
    async fn connect(
        root: &Path,
        location: &StoreLocation,
        existing: Option<(u64, u64, Option<String>)>,
    ) -> Result<(Config, LocalState, bool)> {
        let writer_id = local::new_writer_id();
        let (writer_epoch, head, last_commit, created) = match existing {
            None => (create_store(location).await?, 0, None, true),
            Some((epoch, head, sha)) => (epoch, head, sha, false),
        };
        let state = LocalState {
            head,
            commit: last_commit.clone(),
            ..LocalState::default()
        };
        let config = Config {
            store: location.url().to_string(),
            writer_id,
            writer_epoch,
            claiming_epoch: None,
            last_commit,
            pending_commit: None,
            // Just created, or checked while reading the existing store.
            store_format: Some(FORMAT_VERSION),
        };
        // The config goes last: it is what makes the folder "connected".
        local::write_state(root, &state)?;
        local::write_config(root, &config)?;
        Ok((config, state, created))
    }

    /// `init` in a folder that is already connected: changes nothing if it
    /// is the same store, refuses another one.
    async fn reinit(root: PathBuf, location: StoreLocation) -> Result<(Self, InitReport)> {
        let lock = FolderLock::acquire(&root).await?;
        let config = local::read_config(&root)?;
        if config.store != location.url() {
            return Err(Error::AlreadyConnected {
                folder: root,
                store: config.store,
            });
        }
        let folder = Self::load(root, location, config, lock).await?;
        let report = folder.init_report(false);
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
        // A cache that belongs to another commit than the one config.json
        // knows (an old state.json next to a newer config.json) is as good
        // as lost.
        let current = |state: &LocalState| {
            state.commit == config.last_commit
                || (config.pending_commit.is_some() && state.commit == config.pending_commit)
        };
        let state = match local::read_state(&root) {
            Some(state) if current(&state) => state,
            _ => {
                // The cache is gone, damaged or out of date: rebuild it from
                // the store. The writer epoch and id stay as they are in
                // config.json.
                let (state, _, _) = stored_state(&location, true).await?;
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

    /// The stored name of `path` (absolute, or relative to the folder), as
    /// used by [`crate::file_log`] and [`crate::cat`]. The whole folder is
    /// refused: give a file.
    pub fn stored_path(&self, path: &Path) -> Result<String> {
        let given = path.to_string_lossy().into_owned();
        scan::normalize_paths(&self.root, std::slice::from_ref(&given))?
            .pop()
            .ok_or_else(|| Error::Invalid(format!("{given} is the whole folder; give a file path")))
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
            if only.is_empty() && self.state.rebuilt {
                // A full scan found every stored file here: the rebuilt
                // cache can be trusted again.
                self.state.rebuilt = false;
                local::write_state(&self.root, &self.state)?;
            }
            return Ok(CommitReport {
                skipped: changes.skipped,
                ..CommitReport::default()
            });
        }

        // Step 2: open the store for writing (fails if another machine
        // took over). This comes before the deletion check, so a fenced
        // folder always learns that first.
        let writer = self.open_writer().await?;
        if let Err(e) = self.check_deletions(&changes, options.force) {
            let _ = writer.close().await;
            return Err(e);
        }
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
        if !self.newest_commit_is_mine(head.as_deref()) {
            let store = match &head {
                Some(sha) => writer.commit(sha).await?.number,
                None => 0,
            };
            return Err(Error::StaleFolder {
                store,
                folder: self.state.head,
            });
        }
        let full_scan = only.is_empty();
        if head != self.config.last_commit {
            // The newest commit is exactly the one this folder was writing
            // when its process stopped: it reached the store, but the local
            // cache was not updated. The folder is up to date; only the
            // cache is behind.
            let (rebuilt, _, _) = stored_state(&self.location, false).await?;
            self.state.head = rebuilt.head;
            self.state.commit = rebuilt.commit;
            self.state.entries = rebuilt.entries;
            local::write_state(&self.root, &self.state)?;
            self.config.last_commit = head.clone();
            self.config.pending_commit = None;
            local::write_config(&self.root, &self.config)?;
            changes = self.find_changes(only).await?;
            if changes.is_empty() {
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

        // Step 4: one atomic, durable write with everything else. The new
        // number follows the store's newest commit, never the local cache.
        let parent_number = match &head {
            Some(sha) => writer.commit(sha).await?.number,
            None => 0,
        };
        let number = parent_number + 1;
        if writer.has(&number_key(number)).await? {
            // The index already has this number although `head` is older:
            // the store is damaged. Never overwrite an existing commit.
            return Err(Error::Corrupt(format!(
                "commit number {number} is already in the store's index, but its newest \
                 commit is {parent_number}; refusing to write over it"
            )));
        }
        let commit = CommitObject {
            number,
            parent: head,
            time: humantime::format_rfc3339_millis(std::time::SystemTime::now()).to_string(),
            message: options.message,
            writer: self.config.writer_id.clone(),
            token: local::random_hex(),
            added: path_entries(&changes.added),
            modified: path_entries(&changes.modified),
            deleted: changes.deleted.clone(),
        };
        let (bytes, sha) = commit.encode();
        let mut batch = WriteBatch::new();
        // File contents the store does not have yet. Content is named by
        // its hash, so writing a known one again would change nothing.
        let (mut known_blobs, mut known_lists) = self.known_contents();
        for scanned in changed() {
            let entry = &scanned.entry;
            match &entry.content {
                Content::Inline if known_blobs.insert(entry.sha256.clone()) => {
                    batch.put(blob_key(&entry.sha256), &scanned.inline);
                }
                Content::Chunks { .. } if known_lists.insert(entry.sha256.clone()) => {
                    let list = ChunkList::of(entry).expect("a big file has a chunk list");
                    batch.put(chunklist_key(&entry.sha256), to_json(&list));
                }
                _ => {}
            }
        }
        batch.put(commit_key(&sha), &bytes);
        batch.put(number_key(number), &sha);
        let versions = commit
            .added
            .iter()
            .chain(&commit.modified)
            .map(|p| (p.path.as_str(), p.stored.clone()))
            .chain(commit.deleted.iter().map(|p| (p.as_str(), Stored::Deleted)));
        for (path, stored) in versions {
            let value = VersionValue {
                stored,
                commit: number,
            };
            batch.put(version_key(path, number), to_json(&value));
        }
        if writer.unfinished() {
            // The store's creation stopped before its first write.
            batch.put(META_KEY, to_json(&Meta::current()));
        }
        batch.put(HEAD_KEY, &sha);
        // Note the commit durably before writing, so after a crash the next
        // command can recognise this exact commit in the store.
        self.config.pending_commit = Some(sha.clone());
        local::write_config(&self.root, &self.config)?;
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
        self.state.commit = Some(sha.clone());
        if full_scan && (options.force || changes.deleted.is_empty()) {
            // A full commit that deleted nothing, or was forced: the cache
            // matches the folder again.
            self.state.rebuilt = false;
        }
        // State first, then config: if we stop in between, the pending
        // commit still identifies this commit.
        local::write_state(&self.root, &self.state)?;
        self.config.last_commit = Some(sha.clone());
        self.config.pending_commit = None;
        local::write_config(&self.root, &self.config)?;
        report.commit = Some(commit.record(&sha));
        Ok(report)
    }

    /// Creates a named checkpoint of the store at its latest commit. A
    /// checkpoint keeps that exact state readable and can be cloned.
    pub async fn checkpoint(&mut self, name: &str) -> Result<CheckpointInfo> {
        let writer = self.open_writer().await?;
        let result = async {
            let commit = match writer.head().await? {
                Some(sha) => writer.commit(&sha).await?.number,
                None => 0,
            };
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

    /// Contents committed file entries refer to: the store has them. The
    /// SHA-256s of small files (in `blob/`) and of big files (in
    /// `chunklist/`).
    fn known_contents(
        &self,
    ) -> (
        std::collections::HashSet<String>,
        std::collections::HashSet<String>,
    ) {
        let mut blobs = std::collections::HashSet::new();
        let mut lists = std::collections::HashSet::new();
        for k in self.state.entries.values() {
            match &k.entry.content {
                Content::Inline => {
                    blobs.insert(k.entry.sha256.clone());
                }
                Content::Chunks { .. } => {
                    lists.insert(k.entry.sha256.clone());
                }
                Content::Symlink { .. } => {}
            }
        }
        (blobs, lists)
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
    /// - the store's newest commit is exactly the one this folder last
    ///   made or saw (same commit hash, see [`Self::newest_commit_is_mine`]):
    ///   whoever opened the store since then did not commit, so taking
    ///   over loses nothing.
    ///
    /// The first time, it also checks the store's storage format and notes
    /// the result in config.json.
    async fn open_writer(&mut self) -> Result<Writer> {
        let mut writer = self.claim_writer().await?;
        if self.config.store_format == Some(FORMAT_VERSION) {
            return Ok(writer);
        }
        if let Err(e) = writer.check_format(&self.location).await {
            let _ = writer.close().await;
            return Err(e);
        }
        if !writer.unfinished() {
            // An unfinished store gets its `meta` with the next commit and
            // is checked again until then.
            self.config.store_format = Some(FORMAT_VERSION);
            if let Err(e) = local::write_config(&self.root, &self.config) {
                let _ = writer.close().await;
                return Err(e);
            }
        }
        Ok(writer)
    }

    /// Opens the store for writing; see [`Self::open_writer`].
    async fn claim_writer(&mut self) -> Result<Writer> {
        let mut expected = self.config.writer_epoch;
        if let Some(pending) = self.config.claiming_epoch {
            if current_epoch(&self.location).await? == Some(pending) {
                expected = pending;
            }
        }
        match self.claim(expected).await {
            Err(Error::Fenced) => {
                if !self.newest_commit_is_mine(self.read_head().await?.as_deref()) {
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

    /// Is the store's newest commit exactly the one this folder knows as
    /// its latest? That is the case when the store's `head` is the commit
    /// this folder last made or saw, or the commit it was writing when it
    /// stopped. Every commit carries a new random token, so no two commits
    /// have the same hash: a copied or rolled-back folder fails this test
    /// once another copy has made a commit the copy does not know. (A copy
    /// taken while a commit was being written also knows that commit, as
    /// its pending one; both copies accept it, and the first to commit
    /// after it wins.)
    fn newest_commit_is_mine(&self, head: Option<&str>) -> bool {
        let pending =
            self.config.pending_commit.is_some() && head == self.config.pending_commit.as_deref();
        let last = head == self.config.last_commit.as_deref();
        pending || last
    }

    /// Reads the store's `head` without opening it for writing.
    async fn read_head(&self) -> Result<Option<String>> {
        let reader = Reader::open(&self.location).await?;
        let head = reader.head().await;
        reader.close().await?;
        head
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

/// Creates a new, empty store (only its `meta`) and returns its writer
/// epoch. The store has no `head` until its first commit.
async fn create_store(location: &StoreLocation) -> Result<u64> {
    let writer = Writer::open(location, None).await?;
    let mut batch = WriteBatch::new();
    batch.put(META_KEY, to_json(&Meta::current()));
    let written = writer.write_durably(batch).await;
    let epoch = writer.epoch();
    writer.close().await?;
    written?;
    Ok(epoch)
}

/// Reads the store's latest files and head into a fresh local cache, and
/// tells whether the store is unfinished (see [`Reader::unfinished`]).
/// Every file will be re-read once on the next scan, because we cannot know
/// what is on this disk. Chunk lists are not read (they only save a few
/// existence checks), so big files have an empty one.
pub(crate) async fn stored_state(
    location: &StoreLocation,
    rebuilt: bool,
) -> Result<(LocalState, Option<String>, bool)> {
    let reader = Reader::open_protected(location).await?;
    let unfinished = reader.unfinished();
    let result = async {
        let (head, number) = reader.head_and_number().await?;
        let mut entries = std::collections::BTreeMap::new();
        for (path, stored) in reader.state_at(number).await? {
            if let Some(entry) = stored.entry(&path, Vec::new()) {
                let known = Known {
                    entry,
                    verified_ns: 0,
                    ctime_ns: 0,
                    ino: 0,
                };
                entries.insert(path, known);
            }
        }
        let state = LocalState {
            head: number,
            commit: head.clone(),
            rebuilt,
            entries,
        };
        Ok((state, head, unfinished))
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

/// The stored form of changed files, sorted by path (by its bytes).
fn path_entries(scanned: &[Scanned]) -> Vec<PathEntry> {
    let mut entries: Vec<PathEntry> = scanned
        .iter()
        .map(|s| PathEntry {
            path: s.entry.path.clone(),
            stored: Stored::of(&s.entry),
        })
        .collect();
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    entries
}

fn to_json<T: Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec(value).expect("records always serialize")
}
