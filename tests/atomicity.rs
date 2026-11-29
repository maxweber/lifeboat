//! Checks the SlateDB 0.18.1 guarantee lifeboat's commits rely on: a
//! `WriteBatch` becomes visible all at once or not at all, even when it is
//! much bigger than one write-ahead-log (WAL) file and even when the
//! process dies at an unlucky moment.
//!
//! Why it holds (from reading the SlateDB source): the batch writer appends
//! all entries of a batch to the in-memory WAL buffer in one call, under one
//! lock, with one sequence number (`batch_write.rs`, `wal/slatedb/writer.rs`:
//! "WAL entries within a single write batch are guaranteed to be written
//! atomically to the same WAL file"). A WAL file is uploaded as a single
//! object, so it is either fully there or not there.
//!
//! The last tests check lifeboat's own commits: a commit's history entries
//! go into the same batch (and so the same WAL file) as its `head`.

mod common;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use common::*;
use lifeboat::{file_log, CommitOptions, Error, Folder, StoreLocation, CHUNK_SIZE};
use slatedb::config::Settings;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;
use slatedb::{Db, DbReader, WalReader, WriteBatch};

const DB: &str = "db/atomic";

fn settings() -> Settings {
    Settings {
        // No timed WAL flushes: only explicit or size-triggered ones.
        flush_interval: None,
        // Small WAL/L0 size so our batches are many times bigger than one file.
        l0_sst_size_bytes: 64 * 1024,
        ..Settings::default()
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn big_batch(tag: &str, keys: usize) -> WriteBatch {
    let mut batch = WriteBatch::new();
    for i in 0..keys {
        batch.put(format!("{tag}/{i:05}"), vec![b'x'; 1024]);
    }
    batch
}

/// Opens the database, runs `work`, then "crashes": the runtime is shut
/// down without closing the database, so nothing more is flushed.
fn run_then_crash<F>(store: &Arc<dyn ObjectStore>, work: F)
where
    F: FnOnce(Db) -> std::pin::Pin<Box<dyn std::future::Future<Output = Db> + Send>>,
{
    let rt = runtime();
    let db = rt.block_on(async {
        let db = Db::builder(DB, store.clone())
            .with_settings(settings())
            .build()
            .await
            .unwrap();
        work(db).await
    });
    rt.shutdown_background();
    std::mem::forget(db);
}

/// How many keys with this tag are visible after a fresh open.
fn visible(store: &Arc<dyn ObjectStore>, tag: &str) -> usize {
    let rt = runtime();
    rt.block_on(async {
        let db = Db::builder(DB, store.clone())
            .with_settings(settings())
            .build()
            .await
            .unwrap();
        let mut iter = db.scan_prefix(format!("{tag}/"), ..).await.unwrap();
        let mut count = 0;
        while iter.next().await.unwrap().is_some() {
            count += 1;
        }
        db.close().await.unwrap();
        count
    })
}

#[test]
fn big_batch_is_in_a_single_wal_file() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // 300 KiB in one batch, with a 64 KiB WAL size limit.
    run_then_crash(&store, |db| {
        Box::pin(async move {
            let handle = db.write(big_batch("big", 300)).await.unwrap();
            db.flush().await.unwrap();
            handle.await_durable().await.unwrap();
            db
        })
    });

    let rt = runtime();
    let files_per_key = rt.block_on(async {
        let wal = WalReader::new(DB, store.clone());
        let mut seen: HashMap<Vec<u8>, HashSet<u64>> = HashMap::new();
        for file in wal.list(..).await.unwrap() {
            let id = file.id;
            let mut rows = file.iterator().await.unwrap();
            while let Some(row) = rows.next().await.unwrap() {
                seen.entry(row.key.to_vec()).or_default().insert(id);
            }
        }
        seen
    });
    let files: HashSet<u64> = files_per_key
        .iter()
        .filter(|(key, _)| key.starts_with(b"big/"))
        .flat_map(|(_, ids)| ids.iter().copied())
        .collect();
    assert_eq!(
        files_per_key
            .keys()
            .filter(|k| k.starts_with(b"big/"))
            .count(),
        300
    );
    assert_eq!(
        files.len(),
        1,
        "the batch was split across WAL files: {files:?}"
    );
    assert_eq!(visible(&store, "big"), 300);
}

#[test]
fn crash_before_durable_loses_the_whole_batch() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    run_then_crash(&store, |db| {
        Box::pin(async move {
            let handle = db.write(big_batch("first", 10)).await.unwrap();
            db.flush().await.unwrap();
            handle.await_durable().await.unwrap();
            // Small and never flushed: lost in the crash, completely.
            db.write(big_batch("second", 10)).await.unwrap();
            db
        })
    });
    assert_eq!(visible(&store, "first"), 10);
    assert_eq!(visible(&store, "second"), 0);
}

#[test]
fn crash_at_random_moments_is_all_or_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for round in 0..12u64 {
        let tag = format!("round{round}");
        let batch_tag = tag.clone();
        // Big enough to trigger a WAL flush on its own; the crash may hit
        // before, during or after that flush.
        run_then_crash(&store, move |db| {
            Box::pin(async move {
                db.write(big_batch(&batch_tag, 200)).await.unwrap();
                // Wait a little longer each round, so the crash lands at
                // different points: before, during or after the WAL upload.
                for _ in 0..round {
                    tokio::task::yield_now().await;
                }
                if round >= 6 {
                    tokio::time::sleep(std::time::Duration::from_micros((round - 6) * 300)).await;
                }
                db
            })
        });
        let n = visible(&store, &tag);
        eprintln!("round {round}: {n} of 200 keys visible after the crash");
        assert!(n == 0 || n == 200, "round {round}: {n} of 200 keys visible");
    }
}

/// The history key of `path` in commit `number`, as lifeboat writes it.
fn version_key(path: &str, number: u64) -> Vec<u8> {
    format!("version/{path}\0{:020}", u64::MAX - number).into_bytes()
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(bytes))
}

/// All keys of lifeboat's store "agent" that start with `prefix`.
async fn stored_keys(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<Vec<u8>> {
    let reader = DbReader::builder("db/agent", store.clone())
        .build()
        .await
        .unwrap();
    let mut iter = reader.scan_prefix(prefix, ..).await.unwrap();
    let mut keys = Vec::new();
    while let Some(kv) = iter.next().await.unwrap() {
        keys.push(kv.key.to_vec());
    }
    reader.close().await.unwrap();
    keys
}

/// Everything a lifeboat commit writes (new file contents, the commit
/// object, its number in the index, the history entries including the one
/// of a deleted file, and `head`) is in one WAL file, so it becomes visible
/// together or not at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_and_its_history_share_one_wal_file() {
    let tmp = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let location =
        StoreLocation::from_object_store(store.clone(), "memory://atomic-history", "agent")
            .unwrap();
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a1");
    write(&work, "c.txt", "c");
    let (mut folder, _) = Folder::init_at(&work, location).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    write(&work, "a.txt", "a2");
    write(&work, "b.txt", "b");
    std::fs::remove_file(work.join("c.txt")).unwrap();
    folder.commit("two", &[]).await.unwrap();
    drop(folder);

    let wal = WalReader::new("db/agent", store.clone());
    let mut file_of_commit_two = None;
    for file in wal.list(..).await.unwrap() {
        let mut keys = HashSet::new();
        let mut rows = file.iterator().await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            keys.insert(row.key.to_vec());
        }
        if keys.contains(&version_key("a.txt", 2)) {
            assert!(file_of_commit_two.is_none(), "in two WAL files");
            file_of_commit_two = Some(keys);
        }
    }
    let keys = file_of_commit_two.expect("commit two is in a WAL file");
    for key in [
        version_key("a.txt", 2),
        version_key("b.txt", 2),
        version_key("c.txt", 2),
        format!("blob/{}", sha256_hex(b"a2")).into_bytes(),
        format!("blob/{}", sha256_hex(b"b")).into_bytes(),
        format!("number/{:020}", u64::MAX - 2).into_bytes(),
        b"head".to_vec(),
    ] {
        assert!(keys.contains(&key), "{}", String::from_utf8_lossy(&key));
    }
    let commits = keys.iter().filter(|k| k.starts_with(b"commit/")).count();
    assert_eq!(commits, 1, "the commit object is in the same file");
    // Nothing is overwritten except `head`: no key of commit one is
    // written again.
    assert!(!keys.contains(&version_key("a.txt", 1)));
    assert!(!keys.contains(&format!("blob/{}", sha256_hex(b"c")).into_bytes()));
}

/// A crash after the chunks are uploaded but before the commit's batch is
/// written leaves neither history entries nor a commit object nor a new
/// `head`; the retry writes them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_between_upload_and_batch_leaves_no_history() {
    let tmp = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let location =
        StoreLocation::from_object_store(store.clone(), "memory://atomic-crash", "agent").unwrap();
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a1");
    let (mut folder, _) = Folder::init_at(&work, location.clone()).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    write(&work, "a.txt", "a2");
    write(&work, "b.txt", "b");
    write(&work, "video.mp4", noise(CHUNK_SIZE as usize + 1, 1));
    let failed = folder
        .commit_with(CommitOptions {
            message: "two".into(),
            fail_before_batch: true,
            ..CommitOptions::default()
        })
        .await;
    assert!(matches!(failed, Err(Error::Injected(_))));
    drop(folder); // the process "dies"

    assert_eq!(
        stored_keys(&store, "version/").await,
        vec![version_key("a.txt", 1)]
    );
    assert_eq!(stored_keys(&store, "commit/").await.len(), 1);
    assert_eq!(stored_keys(&store, "number/").await.len(), 1);
    assert_eq!(stored_keys(&store, "chunklist/").await.len(), 0);
    assert_eq!(lifeboat::log(&location, None).await.unwrap()[0].number, 1);
    assert!(file_log(&location, "b.txt", None)
        .await
        .unwrap()
        .versions
        .is_empty());

    let mut folder = Folder::open_at(&work, location.clone()).await.unwrap();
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
    assert_eq!(
        stored_keys(&store, "version/").await,
        vec![
            version_key("a.txt", 2),
            version_key("a.txt", 1),
            version_key("b.txt", 2),
            version_key("video.mp4", 2),
        ]
    );
    assert_eq!(stored_keys(&store, "number/").await.len(), 2);
}
