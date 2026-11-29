//! The add-only store: `head` names the newest commit by its SHA-256, each
//! commit names its parent, nothing but `head` is ever written twice, and
//! the `number/` and `version/` indexes follow from the chain.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use common::*;
use lifeboat::{file_log, CommitObject, Folder, StoreLocation, Stored, VersionValue, CHUNK_SIZE};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;
use slatedb::{DbReader, WalReader};

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(bytes))
}

/// All keys and values of lifeboat's store "agent".
async fn all_keys(store: &Arc<dyn ObjectStore>) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let reader = DbReader::builder("db/agent", store.clone())
        .build()
        .await
        .unwrap();
    let mut iter = reader.scan(..).await.unwrap();
    let mut out = BTreeMap::new();
    while let Some(kv) = iter.next().await.unwrap() {
        out.insert(kv.key.to_vec(), kv.value.to_vec());
    }
    reader.close().await.unwrap();
    out
}

/// A few commits with new, changed, deleted, re-added, linked, big and
/// duplicate files.
async fn some_history(work: &std::path::Path, location: StoreLocation) {
    let (mut folder, _) = Folder::init_at(work, location).await.unwrap();
    write(work, "a.txt", "a1");
    write(work, "same-1.txt", "same bytes");
    write(work, "big.bin", noise(CHUNK_SIZE as usize + 10, 1));
    folder.commit("one", &[]).await.unwrap();
    write(work, "a.txt", "a2");
    write(work, "same-2.txt", "same bytes");
    std::os::unix::fs::symlink("a.txt", work.join("link")).unwrap();
    folder.commit("two", &[]).await.unwrap();
    std::fs::remove_file(work.join("a.txt")).unwrap();
    std::fs::remove_file(work.join("big.bin")).unwrap();
    folder.commit("three", &[]).await.unwrap();
    write(work, "a.txt", "a1");
    write(work, "events/1.edn", "{:e 1}");
    folder
        .commit("four", &["events/1.edn".into(), "a.txt".into()])
        .await
        .unwrap();
}

/// Walking from `head` through the parents finds every commit, each object
/// matches its hash, and the `number/` and `version/` indexes hold exactly
/// what the commits say: they could be rebuilt from the chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_indexes_follow_from_the_chain() {
    let tmp = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let location =
        StoreLocation::from_object_store(store.clone(), "memory://chain", "agent").unwrap();
    some_history(&tmp.path().join("work"), location).await;
    let keys = all_keys(&store).await;

    let head = String::from_utf8(keys[b"head".as_slice()].clone()).unwrap();
    assert_eq!(head.len(), 64);
    let mut expected_numbers = BTreeMap::new();
    let mut expected_versions = BTreeMap::new();
    let mut next = Some(head);
    let mut last_number = u64::MAX;
    while let Some(sha) = next {
        let bytes = &keys[format!("commit/{sha}").as_bytes()];
        assert_eq!(sha256_hex(bytes), sha, "a commit's key is its hash");
        let commit: CommitObject = serde_json::from_slice(bytes).unwrap();
        assert!(commit.number < last_number);
        last_number = commit.number;
        expected_numbers.insert(
            format!("number/{:020}", u64::MAX - commit.number).into_bytes(),
            sha.clone().into_bytes(),
        );
        let files = commit
            .added
            .iter()
            .chain(&commit.modified)
            .map(|p| (p.path.clone(), p.stored.clone()));
        let deleted = commit.deleted.iter().map(|p| (p.clone(), Stored::Deleted));
        for (path, stored) in files.chain(deleted) {
            match &stored {
                Stored::Blob { sha256, .. } => {
                    let blob = &keys[format!("blob/{sha256}").as_bytes()];
                    assert_eq!(&sha256_hex(blob), sha256);
                }
                Stored::Chunks { sha256, .. } => {
                    assert!(keys.contains_key(format!("chunklist/{sha256}").as_bytes()));
                }
                _ => {}
            }
            let key = format!("version/{path}\0{:020}", u64::MAX - commit.number);
            let value = VersionValue {
                stored,
                commit: commit.number,
            };
            expected_versions.insert(key.into_bytes(), value);
        }
        next = commit.parent;
    }
    assert_eq!(last_number, 1, "the chain reaches the first commit");

    let numbers: BTreeMap<Vec<u8>, Vec<u8>> = keys
        .iter()
        .filter(|(k, _)| k.starts_with(b"number/"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(numbers, expected_numbers);
    let versions: BTreeMap<Vec<u8>, VersionValue> = keys
        .iter()
        .filter(|(k, _)| k.starts_with(b"version/"))
        .map(|(k, v)| (k.clone(), serde_json::from_slice(v).unwrap()))
        .collect();
    assert_eq!(versions, expected_versions);
    // Identical files share one blob.
    let blobs = keys.keys().filter(|k| k.starts_with(b"blob/")).count();
    assert_eq!(blobs, 4, "a1, a2, same bytes, {{:e 1}}");
    assert!(!keys.keys().any(|k| k.starts_with(b"file/")));
}

/// Nothing but `head` is ever overwritten: across all write-ahead-log
/// files, every other key is written once. The only exception is content
/// named by its hash (`blob/`, `chunklist/`), which a folder may write
/// again when it no longer remembers that the store has it (here: a file
/// deleted and later added back with the same bytes); the bytes are then
/// exactly the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_head_is_ever_overwritten() {
    let tmp = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let location =
        StoreLocation::from_object_store(store.clone(), "memory://add-only", "agent").unwrap();
    some_history(&tmp.path().join("work"), location).await;

    let wal = WalReader::new("db/agent", store.clone());
    let mut writes: HashMap<Vec<u8>, Vec<Vec<u8>>> = HashMap::new();
    for file in wal.list(..).await.unwrap() {
        let mut rows = file.iterator().await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            let value = match row.value {
                slatedb::ValueDeletable::Value(v) => v.to_vec(),
                other => panic!("{:?} was not a plain write: {other:?}", row.key),
            };
            writes.entry(row.key.to_vec()).or_default().push(value);
        }
    }
    let mut rewritten = Vec::new();
    for (key, values) in &writes {
        if values.len() < 2 || key.as_slice() == b"head" {
            continue;
        }
        let by_hash = key.starts_with(b"blob/") || key.starts_with(b"chunklist/");
        assert!(by_hash, "{} was overwritten", String::from_utf8_lossy(key));
        assert!(values.windows(2).all(|w| w[0] == w[1]), "same bytes");
        rewritten.push(String::from_utf8_lossy(key).into_owned());
    }
    assert_eq!(rewritten, vec![format!("blob/{}", sha256_hex(b"a1"))]);
    assert_eq!(writes[b"head".as_slice()].len(), 4);
}

/// `log -n 1 <path>` reads a few small entries and one commit, however
/// many versions the file has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_of_one_version_does_not_grow_with_the_history() {
    let mut cost = Vec::new();
    for versions in [10, 200] {
        let tmp = tempfile::tempdir().unwrap();
        let store = CountingStore::new();
        let location =
            StoreLocation::from_object_store(store.clone(), "memory://log-cost", "agent").unwrap();
        let work = tmp.path().join("work");
        let (mut folder, _) = Folder::init_at(&work, location.clone()).await.unwrap();
        for i in 1..=versions {
            write(&work, "notes.md", noise(20 * 1024, i));
            folder
                .commit(&format!("c{i}"), &["notes.md".into()])
                .await
                .unwrap();
        }
        drop(folder);
        let (before, bytes_before) = (store.requests(), store.get_bytes());
        let log = file_log(&location, "notes.md", Some(1)).await.unwrap();
        let used = store.requests() - before;
        let bytes = store.get_bytes() - bytes_before;
        assert_eq!(log.versions.len(), 1);
        assert_eq!(log.versions[0].number, versions);
        assert_eq!(log.versions[0].change, lifeboat::Change::Modified);
        eprintln!(
            "{versions} versions: log -n 1 <path> {used:?}, {} KiB fetched",
            bytes / 1024
        );
        cost.push((used, bytes));
    }
    // Reading per version would take at least 200 GETs and fetch the 4 MB
    // of contents; opening a reader costs a few dozen requests that vary
    // with the state of the table files.
    let (small, large) = (cost[0], cost[1]);
    assert!(
        large.0.gets < 100 && large.0.gets <= 3 * small.0.gets,
        "GETs grew: {small:?} -> {large:?}"
    );
    assert!(large.1 < 1024 * 1024, "bytes grew: {small:?} -> {large:?}");
}

/// `restore`, `log` and `cat` hold a reader checkpoint while they read and
/// remove it when they are done. (If SlateDB happens to renew it in the
/// very moment the reader closes, the renewed one can stay behind; it
/// expires on its own within 10 minutes. Never a lasting one.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readers_leave_no_checkpoint_behind() {
    let tmp = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let location =
        StoreLocation::from_object_store(store.clone(), "memory://readers", "agent").unwrap();
    some_history(&tmp.path().join("work"), location.clone()).await;

    lifeboat::restore_at(location.clone(), tmp.path().join("restored"))
        .await
        .unwrap();
    lifeboat::log(&location, None).await.unwrap();
    let mut out = Vec::new();
    lifeboat::cat(&location, "a.txt", Some(1), &mut out)
        .await
        .unwrap();
    assert_eq!(out, b"a1");

    let admin = slatedb::admin::Admin::builder("db/agent", store.clone()).build();
    let left = admin.list_checkpoints(None).await.unwrap();
    let expiring = |c: &slatedb::Checkpoint| {
        c.name.is_none()
            && c.expire_time
                .is_some_and(|end| (end - c.create_time).num_seconds() <= 10 * 60)
    };
    assert!(left.iter().all(expiring), "{left:?}");
    assert!(left.len() <= 1, "{left:?}");
}
