//! Regression tests for the findings of the second independent review.

mod common;

use common::*;
use lifeboat::{restore, CommitOptions, Error, Folder};

fn names(dir: &std::path::Path) -> Vec<String> {
    snapshot(dir).into_keys().collect()
}

fn path_arg(root: &std::path::Path, rel: &str) -> Vec<String> {
    vec![root.join(rel).to_string_lossy().into_owned()]
}

/// HIGH 1: a connected folder is copied (VM fork, `cp -a`). Both copies
/// share one writer id. Once one copy has committed, the other must not
/// re-claim the store and delete that work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forked_folder_cannot_undo_the_other_copy() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let a = tmp.path().join("a");
    write(&a, "base.txt", "base");
    let (mut folder, _) = Folder::init(&a, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);
    let b = tmp.path().join("b");
    copy_folder(&a, &b);

    write(&b, "from-b.txt", "B's work");
    let mut fb = Folder::open(&b).await.unwrap();
    assert_eq!(fb.commit("B", &[]).await.unwrap().commit.unwrap().number, 2);
    drop(fb);

    write(&a, "from-a.txt", "A's work");
    let mut fa = Folder::open(&a).await.unwrap();
    let err = fa.commit("A", &[]).await.unwrap_err();
    assert!(matches!(err, Error::Fenced), "got {err:?}");
    drop(fa);
    // Losing its cache does not help copy A either.
    std::fs::remove_file(a.join(".lifeboat/state.json")).unwrap();
    let mut fa = Folder::open(&a).await.unwrap();
    let forced = fa
        .commit_with(CommitOptions {
            message: "A".into(),
            force: true,
            ..CommitOptions::default()
        })
        .await;
    assert!(matches!(forced, Err(Error::Fenced)), "got {forced:?}");

    let restored = tmp.path().join("restored");
    restore(&url, &restored).await.unwrap();
    assert_eq!(names(&restored), vec!["base.txt", "from-b.txt"]);
}

/// HIGH 1: the disk is rolled back to an older snapshot of the folder. It
/// must not commit on top of the later work, neither with a path commit nor
/// with a full commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolled_back_disk_cannot_undo_later_work() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let a = tmp.path().join("a");
    write(&a, "x.txt", "x");
    let (mut folder, _) = Folder::init(&a, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);
    let snapshot_dir = tmp.path().join("snapshot");
    copy_folder(&a, &snapshot_dir);
    for name in ["y.txt", "z.txt"] {
        write(&a, name, "later work");
        let mut folder = Folder::open(&a).await.unwrap();
        folder.commit(name, &[]).await.unwrap();
    }
    // The disk dies; the volume comes back from the older snapshot.
    std::fs::remove_dir_all(&a).unwrap();
    std::fs::rename(&snapshot_dir, &a).unwrap();
    write(&a, "events/1.edn", "{:e 1}");
    let mut folder = Folder::open(&a).await.unwrap();
    let path_commit = folder.commit("event", &path_arg(&a, "events/1.edn")).await;
    assert!(
        matches!(path_commit, Err(Error::Fenced)),
        "got {path_commit:?}"
    );
    let full_commit = folder.commit("full", &[]).await;
    assert!(
        matches!(full_commit, Err(Error::Fenced)),
        "got {full_commit:?}"
    );

    let restored = tmp.path().join("restored");
    restore(&url, &restored).await.unwrap();
    assert_eq!(names(&restored), vec!["x.txt", "y.txt", "z.txt"]);
}

/// HIGH 1: a copy whose epoch still matches (copied while nobody had
/// committed since) is caught by the commit token check instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_with_a_current_epoch_is_stale_after_the_other_commits() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let a = tmp.path().join("a");
    write(&a, "base.txt", "base");
    let (mut folder, _) = Folder::init(&a, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);
    let b = tmp.path().join("b");
    copy_folder(&a, &b);
    write(&a, "from-a.txt", "A");
    let mut fa = Folder::open(&a).await.unwrap();
    fa.commit("A", &[]).await.unwrap();
    drop(fa);
    // Give B the store's current epoch, as if it had been copied later.
    let a_config = read_json(&a.join(".lifeboat/config.json"));
    let b_config_path = b.join(".lifeboat/config.json");
    let mut b_config = read_json(&b_config_path);
    b_config["writer_epoch"] = a_config["writer_epoch"].clone();
    std::fs::write(&b_config_path, b_config.to_string()).unwrap();

    std::fs::remove_file(b.join("base.txt")).unwrap();
    let mut fb = Folder::open(&b).await.unwrap();
    let err = fb.commit("B", &[]).await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::StaleFolder {
                store: 2,
                folder: 1
            }
        ),
        "got {err:?}"
    );
}

/// LOW 5: after a cache rebuild, path commits keep the `--force` guard
/// armed; only a forced full commit (or one deleting nothing) disarms it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn force_guard_survives_path_commits() {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("w");
    write(&work, "keep.txt", "k");
    write(&work, "lost.txt", "l");
    let (mut folder, _) = Folder::init(&work, "memory://force-guard/agent")
        .await
        .unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);
    std::fs::remove_file(work.join(".lifeboat/state.json")).unwrap();
    std::fs::remove_file(work.join("lost.txt")).unwrap();
    write(&work, "events/1.edn", "e");

    let mut folder = Folder::open(&work).await.unwrap();
    let full = folder.commit("full", &[]).await;
    assert!(
        matches!(full, Err(Error::DeletionsNeedForce { .. })),
        "got {full:?}"
    );
    let event = folder
        .commit("event", &path_arg(&work, "events/1.edn"))
        .await
        .unwrap();
    assert!(event.committed);
    let again = folder.commit("full", &[]).await;
    assert!(
        matches!(again, Err(Error::DeletionsNeedForce { .. })),
        "got {again:?}"
    );
    let forced = folder
        .commit_with(CommitOptions {
            message: "full".into(),
            force: true,
            ..CommitOptions::default()
        })
        .await
        .unwrap();
    assert_eq!(forced.commit.unwrap().deleted, vec!["lost.txt"]);
}

/// LOW 5: a fenced folder hears "fenced" (exit 3), not "use --force".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fenced_is_reported_before_deletions_need_force() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let a = tmp.path().join("a");
    write(&a, "one.txt", "1");
    write(&a, "two.txt", "2");
    let (mut fa, _) = Folder::init(&a, &url).await.unwrap();
    fa.commit("one", &[]).await.unwrap();
    drop(fa);
    let b = tmp.path().join("b");
    restore(&url, &b).await.unwrap();
    write(&b, "b.txt", "b");
    Folder::open(&b)
        .await
        .unwrap()
        .commit("B", &[])
        .await
        .unwrap();

    std::fs::remove_file(a.join(".lifeboat/state.json")).unwrap();
    std::fs::remove_file(a.join("two.txt")).unwrap();
    let mut fa = Folder::open(&a).await.unwrap();
    let err = fa.commit("A", &[]).await.unwrap_err();
    assert!(matches!(err, Error::Fenced), "got {err:?}");
}

/// Probe R4: the old machine opened the store after a restore elsewhere
/// (here for a checkpoint) but committed nothing. The restored folder still
/// knows the newest commit, so it may take over; from then on the old
/// machine is refused. The first to commit wins; the store is never mixed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_folder_takes_over_after_a_stray_open() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let a = tmp.path().join("a");
    write(&a, "x.txt", "x");
    let (mut fa, _) = Folder::init(&a, &url).await.unwrap();
    fa.commit("one", &[]).await.unwrap();
    let b = tmp.path().join("b");
    restore(&url, &b).await.unwrap();
    fa.checkpoint("nightly").await.unwrap();
    write(&b, "y.txt", "y");
    let mut fb = Folder::open(&b).await.unwrap();
    assert_eq!(fb.commit("B", &[]).await.unwrap().commit.unwrap().number, 2);
    write(&a, "late.txt", "late");
    assert!(matches!(fa.commit("A", &[]).await, Err(Error::Fenced)));
}

/// LOW 4: a refused `init` leaves nothing behind, so the suggested
/// `restore` into the same folder works.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_init_leaves_nothing_behind() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://refused-init/agent";
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);

    let fresh = tmp.path().join("fresh");
    std::fs::create_dir(&fresh).unwrap();
    let err = Folder::init(&fresh, url).await.err().unwrap();
    assert!(matches!(err, Error::StoreNotEmpty { .. }), "got {err:?}");
    assert_eq!(
        std::fs::read_dir(&fresh).unwrap().count(),
        0,
        "nothing left behind"
    );
    restore(url, &fresh).await.unwrap();
    assert_eq!(names(&fresh), vec!["a.txt"]);
}
