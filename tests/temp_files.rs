//! `cat --output` and `restore` never leave a half-written temporary file
//! where a commit could store it.

mod common;

use std::time::Duration;

use common::*;
use lifeboat::{cat_to_file, restore_copy, Folder, StoreLocation, CHUNK_SIZE};

/// Names in a folder (not recursive), sorted.
fn names(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// Inside a connected folder, `cat --output` writes its temporary file
/// into `.lifeboat/tmp/` and holds the folder lock: a commit waits for it,
/// and a temporary file left by an interrupted `cat` is removed by the next
/// one and never committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cat_into_a_connected_folder() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    let video = noise(CHUNK_SIZE as usize + 5, 1);
    write(&work, "big.bin", &video);
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    write(&work, "big.bin", "replaced");
    folder.commit("two", &[]).await.unwrap();

    // What an interrupted `cat` leaves behind.
    write(&work, ".lifeboat/tmp/cat-999999-1", "half");
    let location = StoreLocation::parse(&url).unwrap();

    // While a command holds the folder lock, cat waits.
    let target = work.join("big.bin");
    let pending = tokio::spawn({
        let location = location.clone();
        let target = target.clone();
        async move { cat_to_file(&location, "big.bin", Some(1), target).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!pending.is_finished(), "cat waits for the folder lock");
    drop(folder);
    let report = pending.await.unwrap().unwrap();
    assert_eq!(report.changed_in, 1);
    assert_eq!(std::fs::read(&target).unwrap(), video);
    assert_eq!(names(&work), vec![".lifeboat", "big.bin"]);
    assert!(names(&work.join(".lifeboat/tmp")).is_empty());

    let mut folder = Folder::open(&work).await.unwrap();
    let commit = folder.commit("undo", &[]).await.unwrap().commit.unwrap();
    assert_eq!(commit.modified, vec!["big.bin"]);
    assert!(commit.added.is_empty());
}

/// Outside a connected folder, the temporary file sits next to the output.
/// One left by a killed `cat` is removed by the next one; one of a running
/// process stays. Inside a connected folder such names are ignored, so a
/// leftover can never be committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cat_next_to_a_plain_file() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    write(&work, "notes.md", "v1");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    let out = tmp.path().join("out");
    let live = format!(".notes.md.lifeboat-cat-{}-1", std::process::id());
    write(&out, ".notes.md.lifeboat-cat-999999-1", "killed");
    write(&out, &live, "running");
    let location = StoreLocation::parse(&url).unwrap();
    cat_to_file(&location, "notes.md", None, out.join("notes.md"))
        .await
        .unwrap();
    assert_eq!(names(&out), vec![live, "notes.md".to_string()]);

    write(&work, ".notes.md.lifeboat-cat-999999-2", "left over");
    write(&work, ".copy.lifeboat-restore-999999-3/a.txt", "left over");
    assert!(folder.status().await.unwrap().is_clean());
}

/// `restore --commit` into a folder inside a connected folder builds the
/// copy in that folder's `.lifeboat/tmp/`, so nothing half-written ever
/// shows up next to it, and removes what an interrupted one left there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_copy_into_a_connected_folder() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    write(&work, "notes.md", "v1");
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    write(&work, "notes.md", "v2");
    folder.commit("two", &[]).await.unwrap();
    drop(folder);

    write(&work, ".lifeboat/tmp/restore-999999-1/x", "half");
    restore_copy(&url, work.join("old"), 1).await.unwrap();
    assert_eq!(names(&work), vec![".lifeboat", "notes.md", "old"]);
    assert_eq!(std::fs::read(work.join("old/notes.md")).unwrap(), b"v1");
    assert!(names(&work.join(".lifeboat/tmp")).is_empty());
}

/// A restore into an existing empty folder inside a connected folder holds
/// that folder's lock (its commits wait), and the outer folder never stores
/// the nested `.lifeboat/`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_place_restore_inside_a_connected_folder() {
    let tmp = tempfile::tempdir().unwrap();
    let source_url = file_url(&tmp.path().join("bucket"), "source");
    let source = tmp.path().join("source");
    write(&source, "notes.md", "from the other agent");
    let (mut other, _) = Folder::init(&source, &source_url).await.unwrap();
    other.commit("one", &[]).await.unwrap();
    drop(other);

    let host_url = file_url(&tmp.path().join("bucket"), "host");
    let host = tmp.path().join("host");
    write(&host, "a.txt", "a");
    let (mut folder, _) = Folder::init(&host, &host_url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    std::fs::create_dir(host.join("mounted")).unwrap();

    let pending = tokio::spawn({
        let url = source_url.clone();
        let target = host.join("mounted");
        async move { lifeboat::restore(&url, target).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!pending.is_finished(), "restore waits for the host's lock");
    drop(folder);
    pending.await.unwrap().unwrap();
    assert!(host.join("mounted/.lifeboat/config.json").exists());

    let mut folder = Folder::open(&host).await.unwrap();
    let commit = folder.commit("two", &[]).await.unwrap().commit.unwrap();
    assert_eq!(commit.added, vec!["mounted/notes.md"]);
    let status = folder.status().await.unwrap();
    assert!(status.is_clean(), "{status:?}");
}
