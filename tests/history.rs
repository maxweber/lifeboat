//! Every version of every file is kept: `log <path>`, `cat --commit` and
//! `restore --commit`, also on clones, and the storage-format check.

mod common;

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use common::*;
use lifeboat::{
    cat, cat_to_file, clone_store, file_log, restore, restore_copy, Change, Error, Folder,
    StoreLocation, CHUNK_SIZE,
};
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::ObjectStore;
use slatedb::Db;

/// `cat` into memory.
async fn cat_bytes(url: &str, path: &str, commit: Option<u64>) -> lifeboat::Result<Vec<u8>> {
    let mut out = Vec::new();
    cat(&StoreLocation::parse(url).unwrap(), path, commit, &mut out).await?;
    Ok(out)
}

/// The commits listed by `log <path>`, newest first, with what they did.
async fn changes(url: &str, path: &str) -> Vec<(u64, Change)> {
    file_log(&StoreLocation::parse(url).unwrap(), path, None)
        .await
        .unwrap()
        .versions
        .iter()
        .map(|v| (v.number, v.change))
        .collect()
}

/// A path is modified, deleted and added again over several commits.
/// `log <path>` lists every change and `cat --commit` returns each version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn modify_delete_and_re_add_a_file() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    write(&work, "notes.md", "version 1");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    write(&work, "notes.md", "version 2, longer");
    folder.commit("two", &[]).await.unwrap();
    write(&work, "other.txt", "not notes");
    folder.commit("three", &[]).await.unwrap();
    std::fs::remove_file(work.join("notes.md")).unwrap();
    folder.commit("four", &[]).await.unwrap();
    write(&work, "notes.md", "version 3");
    folder.commit("five", &[]).await.unwrap();

    use Change::*;
    assert_eq!(
        changes(&url, "notes.md").await,
        vec![(5, Added), (4, Deleted), (2, Modified), (1, Added)]
    );
    let log = file_log(&StoreLocation::parse(&url).unwrap(), "notes.md", Some(2))
        .await
        .unwrap();
    assert_eq!(log.versions.len(), 2);
    assert_eq!(log.versions[0].message, "five");
    assert_eq!(log.versions[0].size, Some(9));
    assert_eq!(log.versions[1].change, Deleted);
    assert_eq!(log.versions[1].sha256, None);
    assert!(changes(&url, "never-there.txt").await.is_empty());

    assert_eq!(
        cat_bytes(&url, "notes.md", Some(1)).await.unwrap(),
        b"version 1"
    );
    assert_eq!(
        cat_bytes(&url, "notes.md", Some(2)).await.unwrap(),
        b"version 2, longer"
    );
    // Commit three did not touch the file: it still has version 2.
    assert_eq!(
        cat_bytes(&url, "notes.md", Some(3)).await.unwrap(),
        b"version 2, longer"
    );
    assert_eq!(
        cat_bytes(&url, "notes.md", Some(5)).await.unwrap(),
        b"version 3"
    );
    assert_eq!(
        cat_bytes(&url, "notes.md", None).await.unwrap(),
        b"version 3"
    );

    let err = cat_bytes(&url, "notes.md", Some(4)).await.unwrap_err();
    assert_eq!(err.kind(), "file_not_found");
    assert!(err.to_string().contains("deleted in commit 4"), "{err}");
    let err = cat_bytes(&url, "other.txt", Some(2)).await.unwrap_err();
    assert_eq!(err.kind(), "file_not_found");
    assert!(
        err.to_string().contains("first committed in commit 3"),
        "{err}"
    );
    let err = cat_bytes(&url, "never-there.txt", None).await.unwrap_err();
    assert_eq!(err.kind(), "file_not_found");
    for missing in [0, 6] {
        let err = cat_bytes(&url, "notes.md", Some(missing))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::CommitNotFound { latest: 5, .. }),
            "{err:?}"
        );
        assert_eq!(err.kind(), "commit_not_found");
    }

    // Undo one file: cat an old version over the working copy and commit.
    // (`cat --output` into the folder takes the folder lock, which an open
    // `Folder` holds.)
    drop(folder);
    let location = StoreLocation::parse(&url).unwrap();
    let report = cat_to_file(&location, "notes.md", Some(2), work.join("notes.md"))
        .await
        .unwrap();
    let mut folder = Folder::open(&work).await.unwrap();
    assert_eq!(report.changed_in, 2);
    assert_eq!(report.commit, 2);
    assert_eq!(
        std::fs::read(work.join("notes.md")).unwrap(),
        b"version 2, longer"
    );
    let undo = folder.commit("undo", &[]).await.unwrap().commit.unwrap();
    assert_eq!(undo.modified, vec!["notes.md"]);
    assert_eq!(changes(&url, "notes.md").await[0], (6, Modified));
    // No hidden temporary file is left next to it.
    let names: Vec<String> = snapshot(&work).into_keys().collect();
    assert_eq!(names, vec!["notes.md", "other.txt"]);
}

/// `cat` reads big files chunk by chunk, keeps permission bits with
/// `--output`, recreates symbolic links, and refuses damaged chunks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cat_big_files_links_and_permissions() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    let video = noise(2 * CHUNK_SIZE as usize + 77, 11);
    write(&work, "video.mp4", &video);
    write(&work, ".env", "SECRET=1");
    std::fs::set_permissions(work.join(".env"), std::fs::Permissions::from_mode(0o600)).unwrap();
    std::os::unix::fs::symlink("video.mp4", work.join("latest")).unwrap();
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    let mut longer = video.clone();
    longer.extend(noise(1000, 12));
    write(&work, "video.mp4", &longer);
    folder.commit("two", &[]).await.unwrap();

    assert_eq!(cat_bytes(&url, "video.mp4", Some(1)).await.unwrap(), video);
    assert_eq!(cat_bytes(&url, "video.mp4", None).await.unwrap(), longer);
    assert_eq!(cat_bytes(&url, "latest", None).await.unwrap(), b"video.mp4");

    let location = StoreLocation::parse(&url).unwrap();
    let out = tmp.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let report = cat_to_file(&location, ".env", Some(1), out.join("env"))
        .await
        .unwrap();
    assert!(!report.symlink);
    let mode = std::fs::metadata(out.join("env"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
    let report = cat_to_file(&location, "latest", Some(1), out.join("link"))
        .await
        .unwrap();
    assert!(report.symlink);
    assert_eq!(
        std::fs::read_link(out.join("link")).unwrap(),
        Path::new("video.mp4")
    );
    let report = cat_to_file(&location, "video.mp4", Some(1), out.join("v.mp4"))
        .await
        .unwrap();
    assert_eq!(report.size, video.len() as u64);
    assert_eq!(std::fs::read(out.join("v.mp4")).unwrap(), video);

    // A damaged chunk of the old version: the output file is not replaced.
    write(&out, "v1.mp4", "keep me");
    let first_chunk = lifeboat_sha(&video[..CHUNK_SIZE as usize]);
    let junk = noise(CHUNK_SIZE as usize, 99);
    std::fs::write(bucket.join("chunks").join(first_chunk), junk).unwrap();
    let err = cat_to_file(&location, "video.mp4", Some(1), out.join("v1.mp4"))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Corrupt(_)), "{err:?}");
    assert_eq!(std::fs::read(out.join("v1.mp4")).unwrap(), b"keep me");
    let mut names: Vec<String> = std::fs::read_dir(&out)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, vec!["env", "link", "v.mp4", "v1.mp4"]);
}

fn lifeboat_sha(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(bytes))
}

/// `restore --commit N` for every commit of a sequence with adds, changes,
/// deletes, symbolic links, permission changes, a file that becomes a
/// folder, a file that becomes ignored and a chunked file: each restored
/// copy equals the folder as it was at that commit, without `.lifeboat/`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_every_older_commit() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    // The folder as each commit saw it (minus ignored files); index = commit.
    let mut expected: Vec<BTreeMap<String, FullItem>> = vec![BTreeMap::new()];
    let mut record = |ignored: &[&str]| {
        let mut tree = full_snapshot(&work);
        tree.retain(|path, _| !ignored.contains(&path.as_str()));
        expected.push(tree);
        format!("commit {}", expected.len() - 1)
    };

    // 1: files, an executable, a big file, a link, a file inside a folder.
    write(&work, "a.txt", "a1");
    write(&work, "bin/run.sh", "#!/bin/sh\n");
    make_exec(&work, "bin/run.sh");
    write(&work, "big.bin", noise(CHUNK_SIZE as usize + 100, 1));
    std::os::unix::fs::symlink("a.txt", work.join("link")).unwrap();
    write(&work, "dir/x.txt", "x");
    write(&work, "x", "x is a file");
    write(&work, "scratch.tmp", "scratch");
    folder.commit(&record(&[]), &[]).await.unwrap();
    // 2: change a file, append to the big file, delete a file, drop the
    // exec bit.
    write(&work, "a.txt", "a2");
    let mut big = noise(CHUNK_SIZE as usize + 100, 1);
    big.extend(noise(5000, 2));
    write(&work, "big.bin", &big);
    std::fs::remove_dir_all(work.join("dir")).unwrap();
    std::fs::set_permissions(
        work.join("bin/run.sh"),
        std::fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    folder.commit(&record(&[]), &[]).await.unwrap();
    // 3: the folder `dir/` comes back as a file, the link points elsewhere,
    // the big file is deleted.
    write(&work, "dir", "dir is a file now");
    std::fs::remove_file(work.join("link")).unwrap();
    std::os::unix::fs::symlink("bin/run.sh", work.join("link")).unwrap();
    std::fs::remove_file(work.join("big.bin")).unwrap();
    folder.commit(&record(&[]), &[]).await.unwrap();
    // 4: the big file comes back with other bytes, the link is deleted.
    write(&work, "big.bin", noise(2 * CHUNK_SIZE as usize + 3, 3));
    std::fs::remove_file(work.join("link")).unwrap();
    write(&work, "a.txt", "a4");
    folder.commit(&record(&[]), &[]).await.unwrap();
    // 5: the file `x` becomes the folder `x/`, and `*.tmp` becomes ignored
    // (so scratch.tmp leaves the store but stays on disk).
    std::fs::remove_file(work.join("x")).unwrap();
    write(&work, "x/y", "inside x");
    write(&work, ".lifeboatignore", "*.tmp\n");
    folder.commit(&record(&["scratch.tmp"]), &[]).await.unwrap();
    // 6: delete a file, add a link into the new folder.
    std::fs::remove_file(work.join("a.txt")).unwrap();
    std::os::unix::fs::symlink("x/y", work.join("latest")).unwrap();
    folder.commit(&record(&["scratch.tmp"]), &[]).await.unwrap();
    drop(folder);

    for (number, tree) in expected.iter().enumerate().skip(1) {
        let dir = tmp.path().join(format!("at-{number}"));
        let report = restore_copy(&url, &dir, number as u64).await.unwrap();
        assert_eq!(report.commit, number as u64);
        assert_eq!(report.files, tree.len(), "commit {number}");
        assert_eq!(&full_snapshot(&dir), tree, "commit {number}");
        assert!(!dir.join(".lifeboat").exists(), "commit {number}");
        // A plain copy is not a lifeboat folder.
        assert!(matches!(
            Folder::open(&dir).await,
            Err(Error::NotAFolder(_))
        ));
    }
    assert_ne!(expected[1], expected[6]);

    // An existing empty folder is fine (it is replaced by the copy);
    // anything else is refused, and so are commits the store does not have.
    let empty = tmp.path().join("empty");
    std::fs::create_dir(&empty).unwrap();
    restore_copy(&url, &empty, 2).await.unwrap();
    assert_eq!(full_snapshot(&empty), expected[2]);
    assert!(matches!(
        restore_copy(&url, &empty, 3).await,
        Err(Error::TargetNotEmpty(_))
    ));
    for missing in [0, 7] {
        let err = restore_copy(&url, tmp.path().join("nope"), missing)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::CommitNotFound { latest: 6, .. }),
            "{err:?}"
        );
        assert!(!tmp.path().join("nope").exists());
    }

    // The plain restore still gives the latest commit, connected.
    let latest = tmp.path().join("latest");
    assert_eq!(restore(&url, &latest).await.unwrap().commit, 6);
    assert_eq!(full_snapshot(&latest), expected[6]);
    assert!(Folder::open(&latest)
        .await
        .unwrap()
        .status()
        .await
        .unwrap()
        .is_clean());
}

/// A clone carries the history from before its checkpoint: `restore
/// --commit`, `cat --commit` and `log <path>` read it on the clone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clones_carry_the_history() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let golden_url = file_url(&bucket, "golden");
    let hire_url = file_url(&bucket, "hire");
    let golden_dir = tmp.path().join("golden");
    let (mut golden, _) = Folder::init(&golden_dir, &golden_url).await.unwrap();
    let mut trees = vec![BTreeMap::new()];
    write(&golden_dir, "skills/email.md", "v1");
    write(&golden_dir, "model.bin", noise(CHUNK_SIZE as usize + 9, 5));
    golden.commit("one", &[]).await.unwrap();
    trees.push(full_snapshot(&golden_dir));
    write(&golden_dir, "skills/email.md", "v2");
    golden.commit("two", &[]).await.unwrap();
    trees.push(full_snapshot(&golden_dir));
    std::fs::remove_file(golden_dir.join("model.bin")).unwrap();
    golden.commit("three", &[]).await.unwrap();
    trees.push(full_snapshot(&golden_dir));
    golden.checkpoint("v1").await.unwrap();
    // The golden agent moves on after the checkpoint.
    write(&golden_dir, "skills/email.md", "golden v4");
    golden.commit("golden four", &[]).await.unwrap();

    let src = StoreLocation::parse(&golden_url).unwrap();
    let dst = StoreLocation::parse(&hire_url).unwrap();
    clone_store(&src, &dst, "v1").await.unwrap();

    // The hire makes its own commit four.
    let hire_dir = tmp.path().join("hire");
    restore(&hire_url, &hire_dir).await.unwrap();
    let mut hire = Folder::open(&hire_dir).await.unwrap();
    write(&hire_dir, "skills/email.md", "hire v4");
    hire.commit("hire four", &[]).await.unwrap();
    trees.push(full_snapshot(&hire_dir));

    for (number, tree) in trees.iter().enumerate().skip(1) {
        let dir = tmp.path().join(format!("hire-at-{number}"));
        restore_copy(&hire_url, &dir, number as u64).await.unwrap();
        assert_eq!(&full_snapshot(&dir), tree, "commit {number}");
    }
    assert_eq!(
        cat_bytes(&hire_url, "skills/email.md", Some(1))
            .await
            .unwrap(),
        b"v1"
    );
    assert_eq!(
        cat_bytes(&hire_url, "skills/email.md", Some(4))
            .await
            .unwrap(),
        b"hire v4"
    );
    assert_eq!(
        cat_bytes(&golden_url, "skills/email.md", Some(4))
            .await
            .unwrap(),
        b"golden v4"
    );
    let err = cat_bytes(&hire_url, "model.bin", Some(3))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), "file_not_found");
    assert_eq!(
        cat_bytes(&hire_url, "model.bin", Some(2))
            .await
            .unwrap()
            .len(),
        CHUNK_SIZE as usize + 9
    );
    let log = file_log(&dst, "skills/email.md", None).await.unwrap();
    let messages: Vec<&str> = log.versions.iter().map(|v| v.message.as_str()).collect();
    assert_eq!(messages, vec!["hire four", "two", "one"]);
}

/// Writes raw keys into the store `db/<name>` under a `file://` bucket.
async fn put_raw(bucket: &Path, name: &str, pairs: &[(&[u8], &[u8])]) {
    std::fs::create_dir_all(bucket).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(bucket).unwrap());
    let db = Db::builder(format!("db/{name}"), store)
        .build()
        .await
        .unwrap();
    if !pairs.is_empty() {
        let mut batch = slatedb::WriteBatch::new();
        for (key, value) in pairs {
            batch.put(key, value);
        }
        let handle = db.write(batch).await.unwrap();
        db.flush().await.unwrap();
        handle.await_durable().await.unwrap();
    }
    db.close().await.unwrap();
}

const FORMAT_1_META: &[u8] = br#"{"format":1,"chunk_size":8388608,"inline_limit":262144}"#;

/// A store in format 1 (only the latest versions) is refused by every
/// command, with the error kind `unsupported_format`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn format_1_stores_are_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "old");
    put_raw(
        &bucket,
        "old",
        &[
            (b"meta".as_slice(), FORMAT_1_META),
            (
                b"head".as_slice(),
                br#"{"commit":0,"token":"00"}"#.as_slice(),
            ),
        ],
    )
    .await;
    let location = StoreLocation::parse(&url).unwrap();
    let refused = |result: lifeboat::Result<()>| {
        let err = result.unwrap_err();
        assert!(
            matches!(&err, Error::UnsupportedFormat { found, expected: 2, .. } if found == "1"),
            "{err:?}"
        );
        assert_eq!(err.kind(), "unsupported_format");
    };
    refused(Folder::init(tmp.path().join("w"), &url).await.map(drop));
    assert!(!tmp.path().join("w/.lifeboat").exists());
    refused(restore(&url, tmp.path().join("r")).await.map(drop));
    refused(restore_copy(&url, tmp.path().join("r"), 1).await.map(drop));
    refused(lifeboat::log(&location, None).await.map(drop));
    refused(file_log(&location, "a", None).await.map(drop));
    refused(cat_bytes(&url, "a", None).await.map(drop));
    assert!(!tmp.path().join("r").exists());

    // A folder connected before the format change (its config.json does
    // not know the format yet): its commit is refused too, and nothing is
    // written.
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);
    put_raw(&bucket, "agent", &[(b"meta".as_slice(), FORMAT_1_META)]).await;
    let config_path = work.join(".lifeboat/config.json");
    let mut config = read_json(&config_path);
    assert_eq!(config["store_format"], 2);
    let epoch = config["writer_epoch"].as_u64().unwrap();
    config.as_object_mut().unwrap().remove("store_format");
    // The raw write above claimed the next epoch; let this folder expect it.
    config["writer_epoch"] = serde_json::json!(epoch + 1);
    std::fs::write(&config_path, config.to_string()).unwrap();
    write(&work, "b.txt", "b");
    let mut folder = Folder::open(&work).await.unwrap();
    refused(folder.commit("two", &[]).await.map(drop));
    assert!(read_json(&config_path).get("store_format").is_none());
    drop(folder);
    put_raw(
        &bucket,
        "agent",
        &[(
            b"meta".as_slice(),
            br#"{"format":2,"chunk_size":8388608,"inline_limit":262144}"#.as_slice(),
        )],
    )
    .await;
    let back = lifeboat::log(&StoreLocation::parse(&url).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(back.len(), 1, "the refused commit wrote nothing");
}

/// A store whose creation stopped before its first write (no `meta`, no
/// `head`) is not refused: `init` finishes creating it, and a folder
/// restored from it writes `meta` with its first commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unfinished_stores_are_completed() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");

    let url = file_url(&bucket, "a");
    put_raw(&bucket, "a", &[]).await;
    let work = tmp.path().join("a");
    write(&work, "x.txt", "x");
    let (mut folder, report) = Folder::init(&work, &url).await.unwrap();
    assert!(report.created);
    folder.commit("one", &[]).await.unwrap();
    assert_eq!(cat_bytes(&url, "x.txt", Some(1)).await.unwrap(), b"x");

    let url = file_url(&bucket, "b");
    put_raw(&bucket, "b", &[]).await;
    let work = tmp.path().join("b");
    assert_eq!(restore(&url, &work).await.unwrap().files, 0);
    write(&work, "y.txt", "y");
    let mut folder = Folder::open(&work).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    assert_eq!(
        read_json(&work.join(".lifeboat/config.json"))["store_format"],
        serde_json::Value::Null,
        "checked again by the next commit"
    );
    write(&work, "y.txt", "y2");
    folder.commit("two", &[]).await.unwrap();
    assert_eq!(
        read_json(&work.join(".lifeboat/config.json"))["store_format"],
        2
    );
    let copy = tmp.path().join("b-at-1");
    restore_copy(&url, &copy, 1).await.unwrap();
    assert_eq!(std::fs::read(copy.join("y.txt")).unwrap(), b"y");
}

/// A hostile history entry (a link named `.lifeboat` pointing outside)
/// makes `restore --commit` fail without writing anywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hostile_history_entries_are_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);

    let outside = tmp.path().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    let target = outside.to_str().unwrap();
    let entry = serde_json::json!({
        "kind": "symlink", "target": target, "mode": 0, "mtime_ns": 0, "commit": 1
    });
    let value = serde_json::to_vec(&entry).unwrap();
    let key = format!("version/.lifeboat\0{:020}", u64::MAX - 1).into_bytes();
    put_raw(&bucket, "agent", &[(key.as_slice(), value.as_slice())]).await;

    let copy = tmp.path().join("copy");
    let err = restore_copy(&url, &copy, 1).await.unwrap_err();
    assert!(matches!(err, Error::Corrupt(_)), "{err:?}");
    assert!(!copy.exists());
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
    let hidden: Vec<_> = std::fs::read_dir(tmp.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with('.'))
        .collect();
    assert!(hidden.is_empty(), "{hidden:?}");
}

/// Fenced and stale folders behave as before and leave no history.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_commits_leave_no_history() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let old_dir = tmp.path().join("old");
    write(&old_dir, "a.txt", "a");
    let (mut old, _) = Folder::init(&old_dir, &url).await.unwrap();
    old.commit("one", &[]).await.unwrap();

    let new_dir = tmp.path().join("new");
    restore(&url, &new_dir).await.unwrap();
    let mut new = Folder::open(&new_dir).await.unwrap();
    write(&new_dir, "b.txt", "b");
    new.commit("two", &[]).await.unwrap();

    write(&old_dir, "c.txt", "c");
    write(&old_dir, "a.txt", "changed on the old machine");
    let err = old.commit("three", &[]).await.unwrap_err();
    assert!(matches!(err, Error::Fenced), "{err:?}");
    assert!(changes(&url, "c.txt").await.is_empty());
    assert_eq!(changes(&url, "a.txt").await, vec![(1, Change::Added)]);
    assert_eq!(cat_bytes(&url, "a.txt", None).await.unwrap(), b"a");
}

/// `log <path>`, `cat` and `restore --commit` through the real binary.
#[test]
fn history_commands_in_json() {
    use std::process::Command;
    let run = |dir: &Path, args: &[&str]| -> (i32, serde_json::Value, Vec<u8>) {
        let out = Command::new(env!("CARGO_BIN_EXE_lifeboat"))
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        let json = serde_json::from_slice(&out.stdout).unwrap_or(serde_json::Value::Null);
        (out.status.code().unwrap(), json, out.stdout)
    };
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    assert_eq!(run(&work, &["init", &url]).0, 0);
    write(&work, "events/1.edn", "{:e 1}");
    assert_eq!(run(&work, &["commit", "-m", "one"]).0, 0);
    write(&work, "events/1.edn", "{:e 1 :fixed true}");
    assert_eq!(run(&work, &["commit", "-m", "two"]).0, 0);
    std::fs::remove_file(work.join("events/1.edn")).unwrap();
    assert_eq!(run(&work, &["commit", "-m", "three"]).0, 0);

    // log <path>, relative to the current directory.
    let (code, log, _) = run(&work.join("events"), &["--json", "log", "1.edn"]);
    assert_eq!(code, 0, "{log}");
    assert_eq!(log["path"], "events/1.edn");
    let versions = log["versions"].as_array().unwrap();
    assert_eq!(versions.len(), 3);
    let mut keys: Vec<&str> = versions[0]
        .as_object()
        .unwrap()
        .keys()
        .map(|k| k.as_str())
        .collect();
    keys.sort();
    assert_eq!(
        keys,
        ["change", "message", "number", "sha256", "size", "time"]
    );
    assert_eq!(versions[0]["change"], "deleted");
    assert_eq!(versions[0]["size"], serde_json::Value::Null);
    assert_eq!(versions[1]["change"], "modified");
    assert_eq!(versions[2]["change"], "added");
    assert_eq!(versions[2]["number"], 1);
    // With --store, the path is taken from the top of the folder.
    let (_, from_store, _) = run(
        tmp.path(),
        &["--json", "log", "--store", &url, "events/1.edn", "-n", "1"],
    );
    assert_eq!(from_store["versions"].as_array().unwrap().len(), 1);
    // Plain log is unchanged.
    let (_, plain, _) = run(&work, &["--json", "log"]);
    assert_eq!(plain["commits"].as_array().unwrap().len(), 3);

    // cat to standard output (text mode: just the bytes).
    let (code, _, bytes) = run(&work, &["cat", "events/1.edn", "--commit", "1"]);
    assert_eq!(code, 0);
    assert_eq!(bytes, b"{:e 1}");
    // cat --json needs --output: wrong usage, exit code 2.
    let (code, err, _) = run(&work, &["--json", "cat", "events/1.edn", "--commit", "1"]);
    assert_eq!(code, 2);
    assert_eq!(err["error"]["kind"], "usage");
    let (code, report, _) = run(
        &work,
        &[
            "--json",
            "cat",
            "events/1.edn",
            "--commit",
            "2",
            "-o",
            "back.edn",
        ],
    );
    assert_eq!(code, 0, "{report}");
    let mut keys: Vec<&str> = report
        .as_object()
        .unwrap()
        .keys()
        .map(|k| k.as_str())
        .collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "changed_in",
            "commit",
            "output",
            "path",
            "sha256",
            "size",
            "symlink"
        ]
    );
    assert_eq!(
        std::fs::read(work.join("back.edn")).unwrap(),
        b"{:e 1 :fixed true}"
    );
    let (code, err, _) = run(&work, &["--json", "cat", "events/1.edn", "-o", "x"]);
    assert_eq!(code, 1);
    assert_eq!(err["error"]["kind"], "file_not_found");
    let (code, err, _) = run(
        &work,
        &["--json", "cat", "events/1.edn", "--commit", "9", "-o", "x"],
    );
    assert_eq!(code, 1);
    assert_eq!(err["error"]["kind"], "commit_not_found");

    // restore --commit: same JSON shape as restore, a plain copy.
    let (code, restored, _) = run(
        tmp.path(),
        &["--json", "restore", &url, "copy", "--commit", "2"],
    );
    assert_eq!(code, 0, "{restored}");
    let mut keys: Vec<&str> = restored
        .as_object()
        .unwrap()
        .keys()
        .map(|k| k.as_str())
        .collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "bytes",
            "chunks_downloaded",
            "commit",
            "files",
            "folder",
            "store"
        ]
    );
    assert_eq!(restored["commit"], 2);
    assert_eq!(
        std::fs::read(tmp.path().join("copy/events/1.edn")).unwrap(),
        b"{:e 1 :fixed true}"
    );
    assert!(!tmp.path().join("copy/.lifeboat").exists());
}

/// A clone of a format-1 store is refused before anything is created, so
/// trying again gives the same answer (not "store exists").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clone_of_a_format_1_store_leaves_nothing_behind() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    std::fs::create_dir_all(&bucket).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&bucket).unwrap());
    let db = Db::builder("db/old", store).build().await.unwrap();
    let mut batch = slatedb::WriteBatch::new();
    batch.put(b"meta", FORMAT_1_META);
    let handle = db.write(batch).await.unwrap();
    db.flush().await.unwrap();
    handle.await_durable().await.unwrap();
    let options = slatedb::config::CheckpointOptions {
        name: Some("cp".into()),
        ..Default::default()
    };
    db.create_checkpoint(slatedb::config::CheckpointScope::All, &options)
        .await
        .unwrap();
    db.close().await.unwrap();

    let src = StoreLocation::parse(&file_url(&bucket, "old")).unwrap();
    let dst = StoreLocation::parse(&file_url(&bucket, "new")).unwrap();
    for _ in 0..2 {
        let err = clone_store(&src, &dst, "cp").await.unwrap_err();
        assert_eq!(err.kind(), "unsupported_format", "{err}");
    }
    assert!(!bucket.join("db/new").exists());
}

/// Paths that share a prefix, unicode, odd bytes, permission bits and
/// modification times: `restore --commit N` and `cat --commit N` give
/// exactly the state at N, also after a partial commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn odd_paths_modes_and_mtimes() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    let mut trees = vec![BTreeMap::new()];
    let set_mode = |rel: &str, mode: u32| {
        std::fs::set_permissions(work.join(rel), std::fs::Permissions::from_mode(mode)).unwrap()
    };

    write(&work, "a", "a file");
    write(&work, "a.b", "a.b");
    write(&work, "a-b", "a-b");
    write(&work, "a b", "a space b");
    write(&work, "\u{e4}.txt", "nfc");
    write(&work, "a\u{308}.txt", "nfd");
    write(&work, "\u{65e5}\u{672c}/\u{8a9e}.md", "jp");
    write(&work, "new\nline", "nl");
    write(&work, "back\\slash", "bs");
    write(&work, "secret", "s");
    set_mode("secret", 0o600);
    write(&work, "odd", "o");
    set_mode("odd", 0o751);
    folder.commit("1", &[]).await.unwrap();
    trees.push(full_snapshot(&work));
    // `a` becomes the folder `a/`.
    std::fs::remove_file(work.join("a")).unwrap();
    write(&work, "a/b", "inside a");
    write(&work, "a.b", "a.b v2");
    set_mode("secret", 0o400);
    folder.commit("2", &[]).await.unwrap();
    trees.push(full_snapshot(&work));
    // Back to the file `a`; a deleted file; a link to a unicode name.
    std::fs::remove_dir_all(work.join("a")).unwrap();
    write(&work, "a", "a file again");
    std::fs::remove_file(work.join("a\u{308}.txt")).unwrap();
    std::os::unix::fs::symlink("\u{e4}.txt", work.join("l\u{e4}nk")).unwrap();
    folder.commit("3", &[]).await.unwrap();
    trees.push(full_snapshot(&work));
    // A partial commit of one path only.
    write(&work, "a-b", "a-b v4");
    write(&work, "a b", "not committed in 4");
    folder.commit("4", &["a-b".into()]).await.unwrap();
    let mut t4 = trees[3].clone();
    t4.insert("a-b".into(), full_snapshot(&work)["a-b"].clone());
    trees.push(t4);
    drop(folder);

    let location = StoreLocation::parse(&url).unwrap();
    for (n, tree) in trees.iter().enumerate().skip(1) {
        let dir = tmp.path().join(format!("at-{n}"));
        restore_copy(&url, &dir, n as u64).await.unwrap();
        assert_eq!(&full_snapshot(&dir), tree, "restore --commit {n}");
        for (path, item) in tree {
            let mut out = Vec::new();
            cat(&location, path, Some(n as u64), &mut out)
                .await
                .unwrap();
            match item {
                FullItem::File { bytes, .. } => assert_eq!(&out, bytes, "cat {path:?} @{n}"),
                FullItem::Link(t) => assert_eq!(out, t.as_bytes(), "cat link {path:?} @{n}"),
            }
        }
    }
    use Change::*;
    assert_eq!(
        changes(&url, "a").await,
        vec![(3, Added), (2, Deleted), (1, Added)]
    );
    assert_eq!(changes(&url, "a/b").await, vec![(3, Deleted), (2, Added)]);
}

/// `log -n 0` shows nothing; `log <folder>` says that it takes a file.
#[test]
fn log_edge_cases_in_the_cli() {
    use std::process::Command;
    let run = |dir: &Path, args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_lifeboat"))
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        (
            out.status.code().unwrap(),
            String::from_utf8(out.stdout).unwrap(),
            String::from_utf8(out.stderr).unwrap(),
        )
    };
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    assert_eq!(run(&work, &["init", &url]).0, 0);
    write(&work, "events/1.edn", "{:e 1}");
    assert_eq!(run(&work, &["commit", "-m", "one"]).0, 0);

    assert_eq!(
        run(&work, &["log", "-n", "0", "events/1.edn"]),
        (0, String::new(), String::new())
    );
    assert_eq!(
        run(&work, &["log", "-n", "0"]),
        (0, String::new(), String::new())
    );
    let (code, out, _) = run(&work, &["log", "nope.md"]);
    assert_eq!((code, out.as_str()), (0, "No commit has stored nope.md.\n"));
    let (code, _, err) = run(&work, &["log", "events"]);
    assert_eq!(code, 1);
    assert!(err.contains("events is a folder"), "{err}");
    let (code, _, err) = run(&work, &["cat", "events"]);
    assert_eq!(code, 1);
    assert!(err.contains("it is a folder"), "{err}");
}
