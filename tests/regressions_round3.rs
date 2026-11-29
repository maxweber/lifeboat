//! Regression tests for the findings of the third review (most of them
//! the reviewer's own probes).

mod common;

use std::path::Path;
use std::sync::Arc;

use common::*;
use lifeboat::{cat, restore, restore_copy, Error, Folder, StoreLocation};
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::ObjectStore;
use slatedb::Db;

async fn put_raw(bucket: &Path, name: &str, pairs: &[(&[u8], &[u8])]) {
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(bucket).unwrap());
    let db = Db::builder(format!("db/{name}"), store)
        .build()
        .await
        .unwrap();
    let mut batch = slatedb::WriteBatch::new();
    for (key, value) in pairs {
        batch.put(key, value);
    }
    let handle = db.write(batch).await.unwrap();
    db.flush().await.unwrap();
    handle.await_durable().await.unwrap();
    db.close().await.unwrap();
}

async fn get_raw(bucket: &Path, name: &str, key: &[u8]) -> Option<Vec<u8>> {
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(bucket).unwrap());
    let reader = slatedb::DbReader::builder(format!("db/{name}"), store)
        .with_reader_mode(slatedb::DbReaderMode::FollowLatest)
        .build()
        .await
        .unwrap();
    let value = reader.get(key).await.unwrap().map(|b| b.to_vec());
    reader.close().await.unwrap();
    value
}

fn sha(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(bytes))
}

fn inv(n: u64) -> String {
    format!("{:020}", u64::MAX - n)
}

/// MEDIUM 1: an old state.json next to a current config.json (a live copy,
/// a restored backup) must not make the next commit reuse a commit number:
/// `number/2` stays, and the latest restore has every file of commit 3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_state_json_does_not_overwrite_history() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a1");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    let saved = std::fs::read(work.join(".lifeboat/state.json")).unwrap();
    write(&work, "a.txt", "a2");
    folder.commit("two", &[]).await.unwrap();
    write(&work, "only-in-3.txt", "x");
    folder.commit("three", &[]).await.unwrap();
    drop(folder);
    let number2 = format!("number/{}", inv(2));
    let number2_before = get_raw(&bucket, "agent", number2.as_bytes()).await;

    std::fs::write(work.join(".lifeboat/state.json"), &saved).unwrap();
    let mut folder = Folder::open(&work).await.unwrap();
    assert_eq!(folder.head(), 3, "the out-of-date cache was rebuilt");
    write(&work, "b.txt", "b");
    let four = folder.commit("four", &[]).await.unwrap().commit.unwrap();
    assert_eq!(four.number, 4);
    assert_eq!(four.added, vec!["b.txt"]);
    drop(folder);

    assert_eq!(
        get_raw(&bucket, "agent", number2.as_bytes()).await,
        number2_before
    );
    let numbers: Vec<u64> = lifeboat::log(&StoreLocation::parse(&url).unwrap(), None)
        .await
        .unwrap()
        .iter()
        .map(|c| c.number)
        .collect();
    assert_eq!(numbers, vec![4, 3, 2, 1]);
    let restored = tmp.path().join("r");
    restore(&url, &restored).await.unwrap();
    let names: Vec<String> = snapshot(&restored).into_keys().collect();
    assert_eq!(names, vec!["a.txt", "b.txt", "only-in-3.txt"]);
}

/// MEDIUM 1, X -> Y -> X: with an old state.json the latest restore must
/// still give X, which the folder and the newest commit hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_state_json_keeps_the_latest_content() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "X");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    let saved = std::fs::read(work.join(".lifeboat/state.json")).unwrap();
    write(&work, "a.txt", "Y");
    folder.commit("two", &[]).await.unwrap();
    write(&work, "a.txt", "X");
    folder.commit("three", &[]).await.unwrap();
    drop(folder);

    std::fs::write(work.join(".lifeboat/state.json"), &saved).unwrap();
    let mut folder = Folder::open(&work).await.unwrap();
    write(&work, "b.txt", "b");
    let four = folder.commit("four", &[]).await.unwrap().commit.unwrap();
    assert_eq!(four.number, 4);
    drop(folder);
    let restored = tmp.path().join("r");
    restore(&url, &restored).await.unwrap();
    assert_eq!(std::fs::read(restored.join("a.txt")).unwrap(), b"X");
}

/// MEDIUM 1 (defence in depth): if the index already holds the next
/// commit number, the commit is refused as damaged and nothing is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_taken_commit_number_is_never_overwritten() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);
    let planted = "f".repeat(64);
    let key = format!("number/{}", inv(2));
    put_raw(&bucket, "agent", &[(key.as_bytes(), planted.as_bytes())]).await;
    let head_before = get_raw(&bucket, "agent", b"head").await;

    // The raw write above claimed a writer epoch; let the folder expect it.
    let config_path = work.join(".lifeboat/config.json");
    let mut config = read_json(&config_path);
    config["writer_epoch"] = serde_json::json!(config["writer_epoch"].as_u64().unwrap() + 1);
    std::fs::write(&config_path, config.to_string()).unwrap();
    let mut folder = Folder::open(&work).await.unwrap();
    write(&work, "b.txt", "b");
    let err = folder.commit("two", &[]).await.unwrap_err();
    assert_eq!(err.kind(), "corrupt", "{err}");
    drop(folder);
    assert_eq!(get_raw(&bucket, "agent", b"head").await, head_before);
    assert_eq!(
        get_raw(&bucket, "agent", key.as_bytes()).await.unwrap(),
        planted.as_bytes()
    );
}

/// MEDIUM 2, as documented: restore, `restore --commit` and `cat` trust
/// the `version/` index as stored. Someone with write access to the bucket
/// can change what they return without changing `head`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_entries_are_trusted_as_stored() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "good-1");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    write(&work, "a.txt", "good-2");
    folder.commit("two", &[]).await.unwrap();
    drop(folder);
    let head_before = get_raw(&bucket, "agent", b"head").await.unwrap();

    let value = serde_json::json!({
        "kind": "blob", "sha256": sha(b"good-1"), "size": 6, "mode": 0o644,
        "mtime_ns": 0, "commit": 2
    });
    let key = format!("version/a.txt\0{}", inv(2)).into_bytes();
    let value = serde_json::to_vec(&value).unwrap();
    put_raw(&bucket, "agent", &[(key.as_slice(), value.as_slice())]).await;
    assert_eq!(
        get_raw(&bucket, "agent", b"head").await.unwrap(),
        head_before
    );

    let latest = tmp.path().join("latest");
    restore(&url, &latest).await.unwrap();
    assert_eq!(std::fs::read(latest.join("a.txt")).unwrap(), b"good-1");
    let copy = tmp.path().join("copy");
    restore_copy(&url, &copy, 2).await.unwrap();
    assert_eq!(std::fs::read(copy.join("a.txt")).unwrap(), b"good-1");
    let mut out = Vec::new();
    cat(
        &StoreLocation::parse(&url).unwrap(),
        "a.txt",
        None,
        &mut out,
    )
    .await
    .unwrap();
    assert_eq!(out, b"good-1");
}

/// MEDIUM 4: a copied folder and a rolled-back snapshot are refused with
/// `fenced` (exit code 3), once the other copy has committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copies_and_rollbacks_are_fenced() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a1");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);
    let copy = tmp.path().join("copy");
    copy_folder(&work, &copy);

    let mut a = Folder::open(&work).await.unwrap();
    write(&work, "x.txt", "x");
    a.commit("a wins", &[]).await.unwrap();
    drop(a);
    let mut b = Folder::open(&copy).await.unwrap();
    write(&copy, "y.txt", "y");
    let err = b.commit("copy", &[]).await.unwrap_err();
    assert!(matches!(err, Error::Fenced), "copy: {err:?}");
    drop(b);

    let snap = tmp.path().join("snap");
    copy_folder(&work, &snap);
    let mut a = Folder::open(&work).await.unwrap();
    write(&work, "z.txt", "z");
    a.commit("three", &[]).await.unwrap();
    drop(a);
    let mut s = Folder::open(&snap).await.unwrap();
    write(&snap, "w.txt", "w");
    let err = s.commit("rolled back", &[]).await.unwrap_err();
    assert!(matches!(err, Error::Fenced), "rollback: {err:?}");
}

/// A writer that dies after its batch is durable (in the write-ahead log
/// only, never closed): `log` and restore still see the commit, and the
/// folder that does not know it is fenced.
#[test]
fn readers_see_a_commit_of_a_crashed_writer() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let rt = runtime();
    let head1 = rt.block_on(async {
        write(&work, "a.txt", "a");
        let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
        folder.commit("one", &[]).await.unwrap().commit.unwrap().sha
    });
    drop(rt);
    let crash_rt = runtime();
    let db = crash_rt.block_on(async {
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&bucket).unwrap());
        let db = Db::builder("db/agent", store).build().await.unwrap();
        let commit = serde_json::json!({
            "number": 2, "parent": head1, "time": "2026-11-29T10:00:00.000Z",
            "message": "two (crashed)", "writer": "probe", "token": "00",
            "added": [{"path": "b.txt", "kind": "blob", "sha256": sha(b"b"), "size": 1,
                       "mode": 0o644, "mtime_ns": 0}],
            "modified": [], "deleted": []
        });
        let bytes = serde_json::to_vec(&commit).unwrap();
        let commit_sha = sha(&bytes);
        let version = serde_json::json!({
            "kind": "blob", "sha256": sha(b"b"), "size": 1, "mode": 0o644,
            "mtime_ns": 0, "commit": 2
        });
        let mut batch = slatedb::WriteBatch::new();
        batch.put(format!("blob/{}", sha(b"b")), b"b");
        batch.put(format!("commit/{commit_sha}"), &bytes);
        batch.put(format!("number/{}", inv(2)), commit_sha.as_bytes());
        batch.put(
            format!("version/b.txt\0{}", inv(2)).into_bytes(),
            serde_json::to_vec(&version).unwrap(),
        );
        batch.put("head", commit_sha.as_bytes());
        let handle = db.write(batch).await.unwrap();
        db.flush().await.unwrap();
        handle.await_durable().await.unwrap();
        db
    });
    crash_rt.shutdown_background();
    std::mem::forget(db);

    let rt = runtime();
    rt.block_on(async {
        let log = lifeboat::log(&StoreLocation::parse(&url).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(log[0].number, 2);
        let restored = tmp.path().join("r");
        assert_eq!(restore(&url, &restored).await.unwrap().commit, 2);
        assert_eq!(std::fs::read(restored.join("b.txt")).unwrap(), b"b");
        let mut folder = Folder::open(&work).await.unwrap();
        write(&work, "c.txt", "c");
        let err = folder.commit("three", &[]).await.unwrap_err();
        assert!(matches!(err, Error::Fenced), "{err:?}");
    });
}
