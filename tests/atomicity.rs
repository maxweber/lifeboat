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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use slatedb::config::Settings;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;
use slatedb::{Db, WalReader, WriteBatch};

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
