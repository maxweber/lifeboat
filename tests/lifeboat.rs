//! End-to-end tests of the library: the stories from the README.

mod common;

use common::*;
use lifeboat::{
    clone_store, log, restore, CommitOptions, Error, Folder, StoreLocation, CHUNK_SIZE,
    INLINE_LIMIT,
};

const MIB: usize = 1024 * 1024;

/// init → commit → the disk dies (folder deleted) → restore elsewhere →
/// identical tree, bytes, exec bits and modification times.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disk_failure_story() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent-1");
    let work = tmp.path().join("work");

    write(&work, "events/0000001.edn", "{:event :created}");
    write(&work, "events/0000002.edn", "{:event :sent-email}");
    write(&work, "notes/empty.txt", "");
    write(&work, "bin/run.sh", "#!/bin/sh\necho hi\n");
    make_exec(&work, "bin/run.sh");
    write(
        &work,
        "media/video.mp4",
        noise(2 * CHUNK_SIZE as usize + 123_456, 1),
    );
    write(&work, "media/thumb.jpg", noise(INLINE_LIMIT as usize, 2));
    std::os::unix::fs::symlink("events/0000002.edn", work.join("latest")).unwrap();

    let (mut folder, report) = Folder::init(&work, &url).await.unwrap();
    assert!(report.created);
    let commit = folder.commit("first", &[]).await.unwrap();
    assert!(commit.committed);
    assert_eq!(commit.chunked_files, 1);
    assert_eq!(commit.chunks_uploaded, 3);
    assert_eq!(commit.inline_files, 6);

    let before = snapshot(&work);
    let mtime = |root: &std::path::Path| {
        std::fs::metadata(root.join("media/video.mp4"))
            .unwrap()
            .modified()
            .unwrap()
    };
    let video_mtime = mtime(&work);
    drop(folder);
    std::fs::remove_dir_all(&work).unwrap();

    let elsewhere = tmp.path().join("new-machine/work");
    let restored = restore(&url, &elsewhere).await.unwrap();
    assert_eq!(restored.commit, 1);
    assert_eq!(restored.files, 7);
    assert_eq!(restored.chunks_downloaded, 3);
    assert_eq!(snapshot(&elsewhere), before);
    assert_eq!(mtime(&elsewhere), video_mtime);

    // The agent continues on the new machine.
    let mut folder = Folder::open(&elsewhere).await.unwrap();
    assert!(folder.status().await.unwrap().is_clean());
    write(&elsewhere, "events/0000003.edn", "{:event :restored}");
    let next = folder.commit("after restore", &[]).await.unwrap();
    assert_eq!(next.commit.unwrap().number, 2);
}

/// Big files are split into chunks; identical chunks are stored once; an
/// appended file only uploads its new last chunk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chunking_dedupe_and_append() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CountingStore::new();
    let location =
        StoreLocation::from_object_store(store.clone(), "memory://counting", "agent").unwrap();
    let work = tmp.path().join("work");

    // 20 MiB = two full 8 MiB chunks + one 4 MiB chunk.
    let video = noise(20 * MIB, 7);
    write(&work, "video.mp4", &video);
    write(&work, "small.txt", "tiny");
    write(&work, "exactly-inline.bin", noise(INLINE_LIMIT as usize, 8));
    write(&work, "just-over.bin", noise(INLINE_LIMIT as usize + 1, 9));

    let (mut folder, _) = Folder::init_at(&work, location.clone()).await.unwrap();
    let first = folder.commit("videos", &[]).await.unwrap();
    assert_eq!(
        first.chunks_uploaded, 4,
        "3 video chunks + 1 for just-over.bin"
    );
    assert_eq!(first.chunked_files, 2);
    assert_eq!(first.inline_files, 2);
    assert_eq!(store.chunk_puts(), 4);

    // A copy of the video shares every chunk: nothing is uploaded.
    write(&work, "copy.mp4", &video);
    let copy = folder.commit("copy", &[]).await.unwrap();
    assert_eq!(copy.chunks_uploaded, 0);
    assert_eq!(copy.chunks_reused, 3);
    assert_eq!(store.chunk_puts(), 4);

    // Appending 1 MiB changes only the last chunk.
    let mut longer = video.clone();
    longer.extend(noise(MIB, 10));
    write(&work, "video.mp4", &longer);
    let append = folder.commit("append", &[]).await.unwrap();
    assert_eq!(append.chunks_uploaded, 1);
    assert_eq!(append.chunks_reused, 2);
    assert_eq!(append.bytes_uploaded, 5 * MIB as u64);
    assert_eq!(store.chunk_puts(), 5);
    assert_eq!(append.commit.unwrap().modified, vec!["video.mp4"]);

    // And the restored bytes are right.
    let restored = tmp.path().join("restored");
    lifeboat::restore_at(location, &restored).await.unwrap();
    assert_eq!(std::fs::read(restored.join("video.mp4")).unwrap(), longer);
    assert_eq!(std::fs::read(restored.join("copy.mp4")).unwrap(), video);
}

/// node_modules/, .cache/, .lifeboatignore patterns and .lifeboat/ are never stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ignore_list() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");

    write(&work, ".lifeboatignore", "*.log\nbuild/\n!important.log\n");
    write(&work, "app/node_modules/react/index.js", "x");
    write(&work, "node_modules/left-pad/index.js", "x");
    write(&work, ".cache/pip/wheel", "x");
    write(&work, "debug.log", "x");
    write(&work, "important.log", "keep me");
    write(&work, "build/out.bin", "x");
    write(&work, "src/main.clj", "(ns main)");

    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    let status = folder.status().await.unwrap();
    assert_eq!(
        status.added,
        vec![".lifeboatignore", "important.log", "src/main.clj"]
    );
    folder.commit("first", &[]).await.unwrap();

    let restored = tmp.path().join("restored");
    restore(&url, &restored).await.unwrap();
    let names: Vec<String> = snapshot(&restored).into_keys().collect();
    assert_eq!(
        names,
        vec![".lifeboatignore", "important.log", "src/main.clj"]
    );

    // A file that becomes ignored is removed from the store.
    write(&work, ".lifeboatignore", "*.log\nbuild/\n");
    let status = folder.status().await.unwrap();
    assert_eq!(status.modified, vec![".lifeboatignore"]);
    assert_eq!(status.deleted, vec!["important.log"]);
}

/// Deleted files and folders are recorded and disappear on restore.
/// Committing only some paths leaves the other changes pending.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deletions_and_partial_commits() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://deletions-test/agent";
    let work = tmp.path().join("work");
    write(&work, "keep.txt", "keep");
    write(&work, "gone.txt", "gone");
    write(&work, "old/a.txt", "a");
    write(&work, "old/b.txt", "b");
    write(&work, "old/big.bin", noise(CHUNK_SIZE as usize + 1, 3));

    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("first", &[]).await.unwrap();

    std::fs::remove_file(work.join("gone.txt")).unwrap();
    std::fs::remove_dir_all(work.join("old")).unwrap();
    write(&work, "events/0000001.edn", "{:event 1}");

    // Commit only the event file: the deletions stay pending.
    let event_path = work
        .join("events/0000001.edn")
        .to_string_lossy()
        .into_owned();
    let partial = folder.commit("event", &[event_path]).await.unwrap();
    let record = partial.commit.unwrap();
    assert_eq!(record.added, vec!["events/0000001.edn"]);
    assert!(record.deleted.is_empty());

    let status = folder.status().await.unwrap();
    assert_eq!(
        status.deleted,
        vec!["gone.txt", "old/a.txt", "old/b.txt", "old/big.bin"]
    );
    assert!(status.added.is_empty());

    // Commit a deleted folder by name.
    let only_old = folder
        .commit("drop old/", &["old".to_string()])
        .await
        .unwrap();
    assert_eq!(
        only_old.commit.unwrap().deleted,
        vec!["old/a.txt", "old/b.txt", "old/big.bin"]
    );
    let rest = folder.commit("the rest", &[]).await.unwrap();
    assert_eq!(rest.commit.unwrap().deleted, vec!["gone.txt"]);

    let history = log(&StoreLocation::parse(url).unwrap(), None)
        .await
        .unwrap();
    let numbers: Vec<u64> = history.iter().map(|c| c.number).collect();
    assert_eq!(numbers, vec![4, 3, 2, 1]);
    assert_eq!(history[0].message, "the rest");

    let restored = tmp.path().join("restored");
    restore(url, &restored).await.unwrap();
    let names: Vec<String> = snapshot(&restored).into_keys().collect();
    assert_eq!(names, vec!["events/0000001.edn", "keep.txt"]);
}

/// Two machines, one store: once a second folder commits, the first one is
/// fenced out with a clear error and cannot overwrite the newer commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_writers_fencing() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let old_machine = tmp.path().join("old");
    write(&old_machine, "a.txt", "a");
    let (mut old, _) = Folder::init(&old_machine, &url).await.unwrap();
    old.commit("one", &[]).await.unwrap();

    // A new machine takes over (the old one is presumed dead).
    let new_machine = tmp.path().join("new");
    restore(&url, &new_machine).await.unwrap();
    let mut new = Folder::open(&new_machine).await.unwrap();
    write(&new_machine, "b.txt", "b");
    new.commit("two", &[]).await.unwrap();

    // The old machine wakes up and tries to commit.
    write(&old_machine, "c.txt", "c");
    let err = old.commit("three", &[]).await.unwrap_err();
    assert!(matches!(err, Error::Fenced), "got {err:?}");
    assert!(err
        .to_string()
        .contains("another machine took over this store"));
    assert_eq!(err.kind(), "fenced");
    // Checkpoints need the writer too, so they are refused as well.
    assert!(matches!(old.checkpoint("x").await, Err(Error::Fenced)));
    // The new machine is not disturbed.
    write(&new_machine, "d.txt", "d");
    assert_eq!(
        new.commit("four", &[])
            .await
            .unwrap()
            .commit
            .unwrap()
            .number,
        3
    );
    let messages: Vec<String> = log(&StoreLocation::parse(&url).unwrap(), None)
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.message)
        .collect();
    assert_eq!(messages, vec!["four", "two", "one"]);

    // `init` does not re-attach a folder to a store that holds files; the
    // way back is a restore into a new folder.
    drop(old);
    assert!(matches!(
        Folder::init(tmp.path().join("elsewhere"), &url).await,
        Err(Error::StoreNotEmpty { files: 3, .. })
    ));
    let fresh = tmp.path().join("old-again");
    assert_eq!(restore(&url, &fresh).await.unwrap().commit, 3);
}

/// A checkpoint names a state; a clone is a new writable store from it
/// that shares chunks with the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_and_clone() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let golden_url = file_url(&bucket, "golden");
    let hire_url = file_url(&bucket, "hire-1");
    let golden_dir = tmp.path().join("golden");

    write(&golden_dir, "skills/email.md", "how to write emails");
    write(
        &golden_dir,
        "models/weights.bin",
        noise(CHUNK_SIZE as usize + 5, 4),
    );
    let (mut golden, _) = Folder::init(&golden_dir, &golden_url).await.unwrap();
    golden.commit("golden setup", &[]).await.unwrap();
    let info = golden.checkpoint("v1").await.unwrap();
    assert_eq!(info.commit, 1);
    assert!(matches!(
        golden.checkpoint("v1").await,
        Err(Error::CheckpointExists(_))
    ));
    let at_checkpoint = snapshot(&golden_dir);

    // The golden agent keeps changing after the checkpoint.
    write(&golden_dir, "skills/email.md", "changed later");
    golden.commit("later", &[]).await.unwrap();

    let chunks_before = chunk_objects(&bucket);
    let src = StoreLocation::parse(&golden_url).unwrap();
    let dst = StoreLocation::parse(&hire_url).unwrap();
    let cloned = clone_store(&src, &dst, "v1").await.unwrap();
    assert_eq!(cloned.commit, 1);
    assert_eq!(chunk_objects(&bucket), chunks_before, "clones share chunks");
    assert!(matches!(
        clone_store(&src, &dst, "v1").await,
        Err(Error::StoreExists(_))
    ));
    let other = StoreLocation::parse("memory://elsewhere/x").unwrap();
    assert!(matches!(
        clone_store(&src, &other, "v1").await,
        Err(Error::Invalid(_))
    ));
    let missing = StoreLocation::parse(&file_url(&bucket, "hire-2")).unwrap();
    assert!(matches!(
        clone_store(&src, &missing, "nope").await,
        Err(Error::CheckpointNotFound(_))
    ));

    // The hire starts from the checkpoint, not from the later change.
    let hire_dir = tmp.path().join("hire");
    let restored = restore(&hire_url, &hire_dir).await.unwrap();
    assert_eq!(restored.chunks_downloaded, 2);
    assert_eq!(snapshot(&hire_dir), at_checkpoint);

    // Both stores move on independently.
    let mut hire = Folder::open(&hire_dir).await.unwrap();
    write(&hire_dir, "events/0000001.edn", "{:hired true}");
    assert_eq!(
        hire.commit("hired", &[])
            .await
            .unwrap()
            .commit
            .unwrap()
            .number,
        2
    );
    let golden_log = log(&src, None).await.unwrap();
    assert_eq!(golden_log[0].message, "later");
    let hire_log = log(&dst, None).await.unwrap();
    assert_eq!(hire_log[0].message, "hired");
    assert_eq!(hire_log[1].message, "golden setup");
}

/// If the machine dies after the chunks are uploaded but before the commit
/// is written, nothing of that commit is visible. Running the commit again
/// works and reuses the uploaded chunks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_partial_commit_after_failure() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CountingStore::new();
    let location =
        StoreLocation::from_object_store(store.clone(), "memory://crash", "agent").unwrap();
    let work = tmp.path().join("work");
    write(&work, "a.txt", "version 1");
    let (mut folder, _) = Folder::init_at(&work, location.clone()).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    write(&work, "a.txt", "version 2");
    write(&work, "b.txt", "new file");
    write(&work, "video.mp4", noise(CHUNK_SIZE as usize * 2, 5));
    let failed = folder
        .commit_with(CommitOptions {
            message: "two".into(),
            fail_before_batch: true,
            ..CommitOptions::default()
        })
        .await;
    assert!(matches!(failed, Err(Error::Injected(_))));
    assert_eq!(store.chunk_puts(), 2, "the chunks were uploaded");
    drop(folder); // the process "dies"

    // Nothing of commit two is visible.
    let history = log(&location, None).await.unwrap();
    assert_eq!(history.len(), 1);
    let restored = tmp.path().join("restored");
    lifeboat::restore_at(location.clone(), &restored)
        .await
        .unwrap();
    let names: Vec<String> = snapshot(&restored).into_keys().collect();
    assert_eq!(names, vec!["a.txt"]);
    assert_eq!(std::fs::read(restored.join("a.txt")).unwrap(), b"version 1");

    // After a restart the changes are still pending, and committing works.
    let mut folder = Folder::open_at(&work, location.clone()).await.unwrap();
    let status = folder.status().await.unwrap();
    assert_eq!(status.added, vec!["b.txt", "video.mp4"]);
    assert_eq!(status.modified, vec!["a.txt"]);
    let retry = folder.commit("two", &[]).await.unwrap();
    assert_eq!(retry.chunks_uploaded, 0);
    assert_eq!(retry.chunks_reused, 2);
    assert_eq!(retry.commit.unwrap().number, 2);
}

/// Losing `.lifeboat/state.json` is fine: it is rebuilt from the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_local_state_is_rebuilt() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://lost-state/agent";
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    write(&work, "big.bin", noise(CHUNK_SIZE as usize + 1, 6));
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);

    std::fs::remove_file(work.join(".lifeboat/state.json")).unwrap();
    let mut folder = Folder::open(&work).await.unwrap();
    assert_eq!(folder.head(), 1);
    assert!(folder.status().await.unwrap().is_clean());
    write(&work, "b.txt", "b");
    assert_eq!(
        folder
            .commit("two", &[])
            .await
            .unwrap()
            .commit
            .unwrap()
            .number,
        2
    );
}

/// A file rewritten with the same size and modification time right after a
/// commit is still noticed (file systems store times coarsely).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_size_same_mtime_rewrite_is_noticed() {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    write(&work, "state.json", "{\"n\": 1}");
    let (mut folder, _) = Folder::init(&work, "memory://racy/agent").await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    let path = work.join("state.json");
    let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::write(&path, "{\"n\": 2}").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(mtime)
        .unwrap();

    let status = folder.status().await.unwrap();
    assert_eq!(status.modified, vec!["state.json"]);
}

/// Restore refuses a folder that already has files, and unknown stores.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_safety_checks() {
    let tmp = tempfile::tempdir().unwrap();
    let busy = tmp.path().join("busy");
    write(&busy, "x.txt", "x");
    let url = "memory://restore-checks/agent";
    let (mut folder, _) = Folder::init(tmp.path().join("work"), url).await.unwrap();
    assert!(!folder.commit("nothing", &[]).await.unwrap().committed);
    assert!(matches!(
        restore(url, &busy).await,
        Err(Error::TargetNotEmpty(_))
    ));
    assert!(matches!(
        restore("memory://restore-checks/missing", tmp.path().join("new")).await,
        Err(Error::StoreNotFound(_))
    ));
}

/// If the process dies after a commit is durable but before the local cache
/// is updated, the next commit notices the newest commit is its own and
/// carries on. A folder whose view is behind someone else's commit refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_ahead_of_local_cache() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    let state_path = work.join(".lifeboat/state.json");

    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    // Commit two lands, but (as if the process died right after the
    // write) the cache and config keep the state from before it, with
    // commit two's token noted as pending.
    let config_path = work.join(".lifeboat/config.json");
    let state_before = std::fs::read(&state_path).unwrap();
    let mut config_before = read_json(&config_path);
    write(&work, "b.txt", "b");
    folder.commit("two", &[]).await.unwrap();
    drop(folder);
    let config_after = read_json(&config_path);
    config_before["writer_epoch"] = config_after["writer_epoch"].clone();
    config_before["pending_token"] = config_after["last_token"].clone();
    std::fs::write(&state_path, &state_before).unwrap();
    std::fs::write(&config_path, config_before.to_string()).unwrap();

    let mut folder = Folder::open(&work).await.unwrap();
    assert_eq!(folder.head(), 1);
    write(&work, "c.txt", "c");
    let three = folder.commit("three", &[]).await.unwrap().commit.unwrap();
    assert_eq!(three.number, 3);
    assert_eq!(three.added, vec!["c.txt"], "b.txt is already in the store");
    drop(folder);

    // Folder B restores, then (racing) A commits once more after B read
    // the epoch. B's next commit must not overwrite A's newer commit.
    let b_dir = tmp.path().join("b");
    restore(&url, &b_dir).await.unwrap();
    let mut a = Folder::open(&work).await.unwrap();
    write(&work, "d.txt", "d");
    a.commit("four", &[]).await.unwrap();
    drop(a);
    let a_config = read_json(&work.join(".lifeboat/config.json"));
    let b_config_path = b_dir.join(".lifeboat/config.json");
    let mut b_config = read_json(&b_config_path);
    b_config["writer_epoch"] = a_config["writer_epoch"].clone();
    std::fs::write(&b_config_path, b_config.to_string()).unwrap();

    let mut b = Folder::open(&b_dir).await.unwrap();
    write(&b_dir, "e.txt", "e");
    let err = b.commit("five", &[]).await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::StaleFolder {
                store: 4,
                folder: 3
            }
        ),
        "got {err:?}"
    );
}

/// Committing only `a/b` after the file `a` became a folder also removes
/// the old `a`, so the store never holds both and restore keeps working.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_replaced_by_folder_in_partial_commit() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://replaced/agent";
    let work = tmp.path().join("work");
    write(&work, "a", "a file");
    write(&work, "dir/x.txt", "x");
    write(&work, "other.txt", "other");
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    std::fs::remove_file(work.join("a")).unwrap();
    write(&work, "a/b", "now a folder");
    std::fs::remove_dir_all(work.join("dir")).unwrap();
    write(&work, "dir", "now a file");
    std::fs::remove_file(work.join("other.txt")).unwrap();

    let two = folder
        .commit("two", &["a/b".into(), "dir".into()])
        .await
        .unwrap();
    let record = two.commit.unwrap();
    assert_eq!(record.added, vec!["a/b", "dir"]);
    assert_eq!(record.deleted, vec!["a", "dir/x.txt"]);
    assert_eq!(folder.status().await.unwrap().deleted, vec!["other.txt"]);

    let restored = tmp.path().join("restored");
    restore(url, &restored).await.unwrap();
    let names: Vec<String> = snapshot(&restored).into_keys().collect();
    assert_eq!(names, vec!["a/b", "dir", "other.txt"]);
}

/// "Nothing to commit" does not even open the store, so it also works
/// (and reports nothing) for a folder that was fenced out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nothing_to_commit_does_not_open_the_store() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://quiet/agent";
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    let epoch = || read_json(&work.join(".lifeboat/config.json"))["writer_epoch"].clone();

    let before = epoch();
    assert!(!folder.commit("again", &[]).await.unwrap().committed);
    assert_eq!(epoch(), before, "no writer was opened");
}
