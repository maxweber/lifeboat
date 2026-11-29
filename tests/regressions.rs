//! Regression tests for the problems found in the first independent review.
//! Each test names the finding it covers.

mod common;

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use common::*;
use lifeboat::{restore, CommitOptions, Error, Folder};
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::ObjectStore;
use slatedb::Db;

fn set_mtime(path: &std::path::Path, t: SystemTime) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(t)
        .unwrap();
}

/// Opens the store's database for writing the way a lifeboat commit does
/// (claiming `epoch + 1`) and closes it again, without telling the folder.
async fn claim_epoch_behind_the_folders_back(bucket: &std::path::Path, epoch: u64) {
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(bucket).unwrap());
    let db = Db::builder("db/agent", store)
        .with_expected_epoch(epoch)
        .build()
        .await
        .unwrap();
    db.close().await.unwrap();
}

/// HIGH 1: the state folder cannot be written right when a commit wants to
/// record its claim. The commit fails, but the folder must not be fenced
/// out forever: the retry works once the disk is writable again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_state_write_does_not_fence_the_only_writer() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    set_mtime(
        &work.join("a.txt"),
        SystemTime::now() - Duration::from_secs(3600),
    );
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);

    write(&work, "b.txt", "b");
    let state_dir = work.join(".lifeboat");
    let mut folder = Folder::open(&work).await.unwrap();
    std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let first = folder.commit("two", &[]).await;
    std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(first, Err(Error::Io { .. })), "got {first:?}");
    drop(folder);

    let mut folder = Folder::open(&work).await.unwrap();
    let second = folder.commit("two", &[]).await.unwrap();
    assert_eq!(second.commit.unwrap().number, 2);
}

/// HIGH 1: the process dies after SlateDB claimed the new writer epoch but
/// before config.json recorded it. The recorded `claiming_epoch` (or the
/// writer id in the newest commit) lets the folder continue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_between_epoch_claim_and_record_recovers() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let work = tmp.path().join("work");
    let config_path = work.join(".lifeboat/config.json");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, &file_url(&bucket, "agent"))
        .await
        .unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);

    // Case 1: the claim was noted in config.json before the open.
    let mut config = read_json(&config_path);
    let epoch = config["writer_epoch"].as_u64().unwrap();
    config["claiming_epoch"] = (epoch + 1).into();
    std::fs::write(&config_path, config.to_string()).unwrap();
    claim_epoch_behind_the_folders_back(&bucket, epoch).await;
    let mut folder = Folder::open(&work).await.unwrap();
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
    drop(folder);

    // Case 2: no note at all, but the newest commit is this folder's own.
    let epoch = read_json(&config_path)["writer_epoch"].as_u64().unwrap();
    claim_epoch_behind_the_folders_back(&bucket, epoch).await;
    let mut folder = Folder::open(&work).await.unwrap();
    write(&work, "c.txt", "c");
    assert_eq!(
        folder
            .commit("three", &[])
            .await
            .unwrap()
            .commit
            .unwrap()
            .number,
        3
    );
}

/// HIGH 2: two lifeboat commands in one folder at the same time (an event
/// commit and a full commit). The second waits for the first; neither
/// reports a false "fenced".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_commands_in_one_folder_wait_for_each_other() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);

    for round in 0..10 {
        write(&work, &format!("events/{round}.edn"), "e");
        write(&work, &format!("notes/{round}.md"), "n");
        let event = work
            .join(format!("events/{round}.edn"))
            .to_string_lossy()
            .into_owned();
        let event_commit = async {
            let mut folder = Folder::open(&work).await?;
            folder.commit("event", &[event]).await
        };
        let full_commit = async {
            let mut folder = Folder::open(&work).await?;
            folder.commit("full", &[]).await
        };
        let (r1, r2) = tokio::join!(event_commit, full_commit);
        r1.unwrap();
        r2.unwrap();
    }
    let mut folder = Folder::open(&work).await.unwrap();
    assert!(folder.status().await.unwrap().is_clean());
}

/// MEDIUM 4: a fenced machine that loses state.json stays fenced, and the
/// other machine's work survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_cache_does_not_unfence() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let a_dir = tmp.path().join("a");
    write(&a_dir, "shared.txt", "v1");
    let (mut a, _) = Folder::init(&a_dir, &url).await.unwrap();
    a.commit("one", &[]).await.unwrap();

    let b_dir = tmp.path().join("b");
    restore(&url, &b_dir).await.unwrap();
    let mut b = Folder::open(&b_dir).await.unwrap();
    write(&b_dir, "b-work.txt", "important work from B");
    b.commit("B works", &[]).await.unwrap();

    write(&a_dir, "a-late.txt", "x");
    assert!(matches!(a.commit("A late", &[]).await, Err(Error::Fenced)));
    drop(a);
    std::fs::remove_file(a_dir.join(".lifeboat/state.json")).unwrap();
    let mut a = Folder::open(&a_dir).await.unwrap();
    let forced = a
        .commit_with(CommitOptions {
            message: "A after cache loss".into(),
            force: true,
            ..CommitOptions::default()
        })
        .await;
    assert!(matches!(forced, Err(Error::Fenced)), "got {forced:?}");

    write(&b_dir, "b2.txt", "y");
    assert!(b.commit("B again", &[]).await.unwrap().committed);
    let check = tmp.path().join("check");
    restore(&url, &check).await.unwrap();
    assert!(check.join("b-work.txt").exists());
}

/// MEDIUM 4: after a cache rebuild, a commit that would delete stored files
/// needs `force`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuilt_cache_needs_force_to_delete() {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    write(&work, "keep.txt", "k");
    write(&work, "gone.txt", "g");
    let (mut folder, _) = Folder::init(&work, "memory://rebuilt-force/agent")
        .await
        .unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);

    std::fs::remove_file(work.join(".lifeboat/state.json")).unwrap();
    std::fs::remove_file(work.join("gone.txt")).unwrap();
    let mut folder = Folder::open(&work).await.unwrap();
    let err = folder.commit("two", &[]).await.unwrap_err();
    assert!(
        matches!(err, Error::DeletionsNeedForce { count: 1, .. }),
        "got {err:?}"
    );
    assert_eq!(err.kind(), "deletions_need_force");

    let forced = folder
        .commit_with(CommitOptions {
            message: "two".into(),
            force: true,
            ..CommitOptions::default()
        })
        .await
        .unwrap();
    assert_eq!(forced.commit.unwrap().deleted, vec!["gone.txt"]);
    // After a successful commit the cache is trusted again.
    std::fs::remove_file(work.join("keep.txt")).unwrap();
    assert!(folder.commit("three", &[]).await.unwrap().committed);
}

/// MEDIUM 4: `init` from an empty folder on a store that holds files
/// refuses instead of letting the next commit delete everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn init_refuses_a_store_with_files() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://init-guard/agent";
    let work = tmp.path().join("work");
    write(&work, "notes/a.md", "a");
    write(&work, "notes/b.md", "b");
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    let err = Folder::init(tmp.path().join("fresh"), url)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(err, Error::StoreNotEmpty { files: 2, .. }),
        "got {err:?}"
    );
    assert!(err.to_string().contains("lifeboat restore"));

    // Another URL for an already connected folder is refused too.
    drop(folder);
    let other = Folder::init(&work, "memory://init-guard/other")
        .await
        .err()
        .unwrap();
    assert!(
        matches!(other, Error::AlreadyConnected { .. }),
        "got {other:?}"
    );
    // Running init again for the same store changes nothing.
    let (folder, report) = Folder::init(&work, url).await.unwrap();
    assert!(!report.created);
    assert_eq!(report.files, 2);
    drop(folder);

    // An existing store without files can be attached.
    let empty_url = "memory://init-guard/empty";
    let (first, _) = Folder::init(tmp.path().join("e1"), empty_url)
        .await
        .unwrap();
    drop(first);
    let (_, attached) = Folder::init(tmp.path().join("e2"), empty_url)
        .await
        .unwrap();
    assert!(!attached.created);
}

/// HIGH 2 / MEDIUM 4: config.json and state.json are written whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_files_are_complete_json() {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let old = SystemTime::now() - Duration::from_secs(3600);
    set_mtime(&work.join("a.txt"), old);
    let (mut folder, _) = Folder::init(&work, "memory://local-files/agent")
        .await
        .unwrap();
    folder.commit("one", &[]).await.unwrap();
    let config = read_json(&work.join(".lifeboat/config.json"));
    assert!(config["writer_id"].as_str().unwrap().len() > 8);
    assert!(config["writer_epoch"].as_u64().unwrap() > 0);
    let state = std::fs::read_to_string(work.join(".lifeboat/state.json")).unwrap();
    assert!(!state.contains('\n'), "state.json is written compact");
    assert!(!work.join(".lifeboat/state.tmp").exists());
}

/// The history key of `path` in commit `number`, as lifeboat writes it.
fn version_key(path: &str, number: u64) -> Vec<u8> {
    format!("version/{path}\0{:020}", u64::MAX - number).into_bytes()
}

/// Writes raw keys into a store, the way a hostile writer could.
async fn plant(bucket: &std::path::Path, pairs: &[(Vec<u8>, Vec<u8>)]) {
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(bucket).unwrap());
    let db = Db::builder("db/agent", store).build().await.unwrap();
    let mut batch = slatedb::WriteBatch::new();
    for (key, value) in pairs {
        batch.put(key, value);
    }
    let handle = db.write(batch).await.unwrap();
    db.flush().await.unwrap();
    handle.await_durable().await.unwrap();
    db.close().await.unwrap();
}

/// MEDIUM 5: a hostile store entry `.lifeboat` (a symlink to a folder
/// outside the target) must not make restore write anywhere else.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hostile_dot_lifeboat_entry_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);

    let outside = tmp.path().join("outside");
    write(&outside, "config.json", "victim's own config");
    let target = outside.to_str().unwrap().to_string();
    let entry = serde_json::json!({
        "kind": "symlink", "target": target, "mode": 0, "mtime_ns": 0, "commit": 1
    });
    let value = serde_json::to_vec(&entry).unwrap();
    plant(&bucket, &[(version_key(".lifeboat", 1), value)]).await;

    let restored = tmp.path().join("restored");
    let err = restore(&url, &restored).await.unwrap_err();
    assert!(matches!(err, Error::Corrupt(_)), "got {err:?}");
    let names: Vec<_> = std::fs::read_dir(&outside)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, vec!["config.json"]);
    assert_eq!(
        std::fs::read_to_string(outside.join("config.json")).unwrap(),
        "victim's own config"
    );
    assert!(!restored.exists(), "a failed restore leaves no folder");
}

/// MEDIUM 5: commits never store anything under `.lifeboat/`, even when
/// asked to by name, and restore refuses a target that is a symlink.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dot_lifeboat_is_never_stored_and_symlink_targets_are_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://dot-lifeboat/agent";
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    let named = folder
        .commit(
            "try",
            &[".lifeboat/config.json".to_string(), ".lifeboat".to_string()],
        )
        .await
        .unwrap();
    assert!(!named.committed);
    let all = folder.commit("all", &[]).await.unwrap().commit.unwrap();
    assert_eq!(all.added, vec!["a.txt"]);

    let real = tmp.path().join("real");
    std::fs::create_dir(&real).unwrap();
    let link = tmp.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    assert!(matches!(
        restore(url, &link).await,
        Err(Error::TargetNotEmpty(_))
    ));
}

/// MEDIUM 9: a restore that fails half-way leaves nothing behind: no target
/// folder and no temporary folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_restore_leaves_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    write(
        &work,
        "big.bin",
        noise(lifeboat::CHUNK_SIZE as usize + 10, 1),
    );
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    // Lose one chunk: the small file restores, the big one cannot.
    let chunk = std::fs::read_dir(bucket.join("chunks"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    std::fs::remove_file(chunk.path()).unwrap();

    let parent = tmp.path().join("machine-b");
    std::fs::create_dir(&parent).unwrap();
    let err = restore(&url, parent.join("work")).await.unwrap_err();
    assert!(matches!(err, Error::Corrupt(_)), "got {err:?}");
    let left: Vec<_> = std::fs::read_dir(&parent).unwrap().collect();
    assert!(left.is_empty(), "left behind: {left:?}");

    // An existing empty target folder is replaced by a successful restore.
    drop(folder);
    let empty = tmp.path().join("empty-target");
    std::fs::create_dir(&empty).unwrap();
    let good_url = "memory://restore-into-empty/agent";
    let good = tmp.path().join("good");
    write(&good, "x.txt", "x");
    let (mut g, _) = Folder::init(&good, good_url).await.unwrap();
    g.commit("one", &[]).await.unwrap();
    restore(good_url, &empty).await.unwrap();
    assert!(empty.join(".lifeboat/config.json").exists());
    assert_eq!(std::fs::read_to_string(empty.join("x.txt")).unwrap(), "x");
}

/// LOW: restore keeps the permission bits (a 0600 .env stays 0600).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_keeps_permission_bits() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://perm-bits/agent";
    let work = tmp.path().join("work");
    for (name, mode) in [(".env", 0o600), ("shared.txt", 0o640), ("run.sh", 0o750)] {
        write(&work, name, name);
        std::fs::set_permissions(work.join(name), std::fs::Permissions::from_mode(mode)).unwrap();
    }
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    // A permission change alone is a modification.
    std::fs::set_permissions(
        work.join("shared.txt"),
        std::fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    assert_eq!(folder.status().await.unwrap().modified, vec!["shared.txt"]);
    folder.commit("chmod", &[]).await.unwrap();

    let restored = tmp.path().join("r");
    restore(url, &restored).await.unwrap();
    let mode = |name: &str| {
        std::fs::metadata(restored.join(name))
            .unwrap()
            .permissions()
            .mode()
            & 0o777
    };
    assert_eq!(mode(".env"), 0o600);
    assert_eq!(mode("shared.txt"), 0o644);
    assert_eq!(mode("run.sh"), 0o750);
}

/// MEDIUM 6: an object planted at `chunks/<sha>` with the wrong size is not
/// trusted: the commit replaces it, and restore gets the right bytes. A
/// same-size fake cannot be spotted by a HEAD request, but restore checks
/// every chunk's hash and refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planted_chunks_are_not_trusted() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    // 300 KiB: one chunk, whose name is the hash of the whole file.
    let data = noise(300 * 1024, 11);
    let sha = lifeboat_sha(&data);
    write(
        &bucket,
        &format!("chunks/{sha}"),
        "junk planted by someone else",
    );
    write(&work, "video.mp4", &data);
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    let report = folder.commit("one", &[]).await.unwrap();
    assert_eq!(report.chunks_uploaded, 1, "the junk object was replaced");
    let restored = tmp.path().join("r1");
    restore(&url, &restored).await.unwrap();
    assert_eq!(std::fs::read(restored.join("video.mp4")).unwrap(), data);

    // Same-size junk for a second file: the commit cannot tell, restore can.
    let other = noise(300 * 1024, 12);
    let other_sha = lifeboat_sha(&other);
    write(
        &bucket,
        &format!("chunks/{other_sha}"),
        noise(300 * 1024, 13),
    );
    write(&work, "other.mp4", &other);
    let report = folder.commit("two", &[]).await.unwrap();
    assert_eq!(report.chunks_uploaded, 0);
    let err = restore(&url, tmp.path().join("r2")).await.unwrap_err();
    assert!(matches!(err, Error::Corrupt(_)), "got {err:?}");
}

/// LOW: a damaged entry claiming one enormous chunk is refused before any
/// chunk is read into memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_chunk_entries_are_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);
    let huge: u64 = 1 << 40;
    let sha = "1".repeat(64);
    let entry = serde_json::json!({
        "kind": "chunks", "sha256": sha, "size": huge, "mode": 420, "mtime_ns": 0, "commit": 1
    });
    let list = serde_json::json!({"chunks": [{"sha256": sha, "size": huge}]});
    plant(
        &bucket,
        &[
            (
                version_key("huge.bin", 1),
                serde_json::to_vec(&entry).unwrap(),
            ),
            (
                format!("chunklist/{sha}").into_bytes(),
                serde_json::to_vec(&list).unwrap(),
            ),
        ],
    )
    .await;
    let err = restore(&url, tmp.path().join("r")).await.unwrap_err();
    assert!(
        err.to_string().contains("chunk list does not fit"),
        "got {err}"
    );
}

/// LOW: chunks of a changed big file that are already committed are not
/// checked again with a HEAD request; only the new chunk is uploaded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_chunks_are_remembered() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CountingStore::new();
    let location =
        lifeboat::StoreLocation::from_object_store(store.clone(), "memory://remember", "agent")
            .unwrap();
    let work = tmp.path().join("work");
    let mut data = noise(2 * lifeboat::CHUNK_SIZE as usize + 100, 21);
    write(&work, "video.mp4", &data);
    let (mut folder, _) = Folder::init_at(&work, location).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    let heads_before = store.chunk_heads();
    data.extend(noise(1000, 22));
    write(&work, "video.mp4", &data);
    let two = folder.commit("two", &[]).await.unwrap();
    assert_eq!(two.chunks_uploaded, 1);
    assert_eq!(two.chunks_reused, 2);
    assert_eq!(
        store.chunk_heads() - heads_before,
        1,
        "only the new chunk was checked"
    );
}

fn lifeboat_sha(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(bytes))
}

/// MEDIUM 7: one unreadable or oddly named file never blocks saving the
/// rest, and a stored file that becomes unreadable keeps its stored version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_odd_file_never_blocks_a_commit() {
    use std::os::unix::ffi::OsStrExt;
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    write(
        &work,
        "private/notes.md",
        "stored before it became unreadable",
    );
    let url = "memory://odd-files/agent";
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    write(&work, "events/1.edn", "{:e 1}");
    let bad_name = work.join(std::ffi::OsStr::from_bytes(b"caf\xe9.txt"));
    std::fs::write(&bad_name, "latin-1 name").unwrap();
    write(&work, "secret", "s");
    let lock = |p: &std::path::Path, mode| {
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    lock(&work.join("secret"), 0o000);
    lock(&work.join("private"), 0o000);

    let status = folder.status().await;
    let commit = folder.commit("two", &[]).await;
    lock(&work.join("secret"), 0o600);
    lock(&work.join("private"), 0o755);
    let status = status.unwrap();
    let commit = commit.unwrap();
    let record = commit.commit.unwrap();
    assert_eq!(record.added, vec!["events/1.edn"]);
    assert!(
        record.deleted.is_empty(),
        "unreadable files are not deleted"
    );
    let skipped: Vec<&str> = commit
        .skipped
        .iter()
        .map(|s| s.path_lossy.as_str())
        .collect();
    assert_eq!(skipped, vec!["caf\u{fffd}.txt", "private", "secret"]);
    assert_eq!(status.skipped.len(), 3);

    let restored = tmp.path().join("r");
    restore(url, &restored).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(restored.join("private/notes.md")).unwrap(),
        "stored before it became unreadable"
    );
}

/// MEDIUM 8: same size, new content, old modification time put back (as
/// `cp -p`, `touch -r` or `tar` do): the change time and inode reveal it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rewrite_with_restored_mtime_is_noticed() {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    let url = "memory://mtime-restored/agent";
    write(&work, "f.txt", "AAAA");
    let old = SystemTime::now() - Duration::from_secs(3600);
    set_mtime(&work.join("f.txt"), old);
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    // A later scan, long after the change: nothing is racy any more.
    assert!(folder.status().await.unwrap().is_clean());

    std::fs::write(work.join("f.txt"), "BBBB").unwrap();
    set_mtime(&work.join("f.txt"), old);
    assert_eq!(folder.status().await.unwrap().modified, vec!["f.txt"]);
    assert!(folder.commit("two", &[]).await.unwrap().committed);
    let restored = tmp.path().join("r");
    restore(url, &restored).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(restored.join("f.txt")).unwrap(),
        "BBBB"
    );

    // Replacing the file by another one with the same size and times
    // (a rename) is noticed through the inode.
    write(&work, "g.tmp", "CCCC");
    set_mtime(&work.join("g.tmp"), old);
    std::fs::rename(work.join("g.tmp"), work.join("f.txt")).unwrap();
    assert_eq!(folder.status().await.unwrap().modified, vec!["f.txt"]);
}

/// LOW: one commit carries at most INLINE_COMMIT_LIMIT bytes of small files
/// inline; the rest are stored as one-chunk files. Nothing changes for the
/// reader, and the next scan does not see them as modified.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_bytes_per_commit_are_capped() {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    let url = "memory://inline-cap/agent";
    let size = 250 * 1024;
    let count = (lifeboat::INLINE_COMMIT_LIMIT as usize / size) + 4;
    for i in 0..count {
        write(&work, &format!("small/{i:04}.bin"), noise(size, i as u64));
    }
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    let report = folder.commit("many small files", &[]).await.unwrap();
    assert_eq!(report.inline_files + report.chunked_files, count);
    assert!(report.chunked_files >= 4, "{report:?}");
    assert!(report.inline_files as u64 * size as u64 <= lifeboat::INLINE_COMMIT_LIMIT);
    assert!(folder.status().await.unwrap().is_clean());

    let restored = tmp.path().join("r");
    restore(url, &restored).await.unwrap();
    assert_eq!(snapshot(&restored), snapshot(&work));
}

/// Probe 8: SlateDB's garbage collection runs on commit number 50. It must
/// work on a `file://` store and never break the commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn garbage_collection_on_the_fiftieth_commit() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    write(&work, "events/0.edn", "{:e 0}");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    for i in 1..=50 {
        write(&work, &format!("events/{i}.edn"), format!("{{:e {i}}}"));
        let event = work
            .join(format!("events/{i}.edn"))
            .to_string_lossy()
            .into_owned();
        let report = folder.commit("event", &[event]).await.unwrap();
        assert_eq!(report.commit.unwrap().number, i);
    }
    drop(folder);
    let restored = tmp.path().join("r");
    assert_eq!(restore(&url, &restored).await.unwrap().files, 50);
}
