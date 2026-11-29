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

/// MEDIUM 2: an existing empty target (for example a mounted volume, which
/// cannot be replaced by a rename) is restored in place: same folder, no
/// hidden folder next to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn existing_empty_target_is_restored_in_place() {
    use std::os::unix::fs::MetadataExt;
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://in-place/agent";
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    write(
        &work,
        "big.bin",
        noise(lifeboat::CHUNK_SIZE as usize + 1, 3),
    );
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    let parent = tmp.path().join("volumes");
    let target = parent.join("agent");
    std::fs::create_dir_all(&target).unwrap();
    let inode = std::fs::metadata(&target).unwrap().ino();
    restore(url, &target).await.unwrap();
    assert_eq!(
        std::fs::metadata(&target).unwrap().ino(),
        inode,
        "same folder"
    );
    assert_eq!(snapshot(&target), snapshot(&work));
    assert!(target.join(".lifeboat/config.json").exists());
    assert!(!target.join(".lifeboat/restoring").exists());
    let siblings: Vec<_> = std::fs::read_dir(&parent).unwrap().collect();
    assert_eq!(siblings.len(), 1);
    Folder::open(&target).await.unwrap();
}

/// MEDIUM 2: an in-place restore that was killed half-way (marker present,
/// no config.json) is cleared and redone by the next restore. A folder
/// with other content is still refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn half_done_in_place_restore_is_redone() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://half-done/agent";
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    let target = tmp.path().join("target");
    write(&target, ".lifeboat/restoring", "12345");
    write(&target, "a.txt", "half writ");
    write(&target, "junk/left.over", "x");
    restore(url, &target).await.unwrap();
    assert_eq!(names(&target), vec!["a.txt"]);
    assert_eq!(std::fs::read_to_string(target.join("a.txt")).unwrap(), "a");

    let busy = tmp.path().join("busy");
    write(&busy, "mine.txt", "user data");
    assert!(matches!(
        restore(url, &busy).await,
        Err(Error::TargetNotEmpty(_))
    ));
    // A folder holding only `.lifeboat/lock` (left by an old init) counts as empty.
    let locked = tmp.path().join("locked");
    write(&locked, ".lifeboat/lock", "");
    restore(url, &locked).await.unwrap();
    assert_eq!(names(&locked), vec!["a.txt"]);
}

/// MEDIUM 2: a real mount point. Runs inside an unprivileged user and mount
/// namespace with a tmpfs mounted at the target; skipped where that is not
/// allowed.
#[test]
fn restore_onto_a_mount_point() {
    let usable = std::process::Command::new("unshare")
        .args(["-rm", "true"])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false);
    if !usable {
        eprintln!("skipped: unprivileged mount namespaces are not available here");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
        folder.commit("one", &[]).await.unwrap();
    });
    let target = tmp.path().join("mnt");
    std::fs::create_dir(&target).unwrap();
    let script = r#"mount -t tmpfs none "$2" && "$1" --json restore "$3" "$2" && test -f "$2/.lifeboat/config.json" && test "$(cat "$2/a.txt")" = a && test -z "$(ls -A "$4" | grep -v '^mnt$' | grep -v '^work$' | grep -v '^bucket$')""#;
    let out = std::process::Command::new("unshare")
        .args(["-rm", "sh", "-c", script, "sh"])
        .arg(env!("CARGO_BIN_EXE_lifeboat"))
        .arg(&target)
        .arg(&url)
        .arg(tmp.path())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// LOW 3: hidden restore folders left by a killed restore are removed by
/// the next restore (those of a running restore are left alone).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_hidden_restore_folders_are_removed() {
    let tmp = tempfile::tempdir().unwrap();
    let url = "memory://stale-temp/agent";
    let work = tmp.path().join("work");
    write(&work, "a.txt", "a");
    let (mut folder, _) = Folder::init(&work, url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    let parent = tmp.path().join("machine");
    let dead = parent.join(".agent.lifeboat-restore-999999999-1");
    let alive = parent.join(format!(".agent.lifeboat-restore-{}-2", std::process::id()));
    write(&dead, "half.bin", "x");
    write(&alive, "busy.bin", "x");
    restore(url, parent.join("agent")).await.unwrap();
    assert!(!dead.exists(), "stale folder removed");
    assert!(alive.exists(), "a live restore's folder is kept");
}

/// LOW 6: a chunk download that fails a few times (dropped connection) is
/// retried, so the restore still succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chunk_downloads_are_retried() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CountingStore::new();
    let location =
        lifeboat::StoreLocation::from_object_store(store.clone(), "memory://flaky", "agent")
            .unwrap();
    let work = tmp.path().join("work");
    let data = noise(2 * lifeboat::CHUNK_SIZE as usize + 7, 4);
    write(&work, "video.mp4", &data);
    let (mut folder, _) = Folder::init_at(&work, location.clone()).await.unwrap();
    folder.commit("one", &[]).await.unwrap();

    store.fail_next_chunk_gets(3);
    let restored = tmp.path().join("r");
    lifeboat::restore_at(location, &restored).await.unwrap();
    assert_eq!(store.pending_chunk_failures(), 0);
    assert_eq!(std::fs::read(restored.join("video.mp4")).unwrap(), data);
}

/// Round 3: two restores into the same existing folder at the same time.
/// The second waits for the first (folder lock) and then refuses; it never
/// wipes a restore that is still running. Never "Ok" with missing files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_in_place_restores_never_lose_files() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    for i in 0..20 {
        write(&work, &format!("notes/{i:02}.md"), format!("note {i}"));
    }
    write(
        &work,
        "video.mp4",
        noise(lifeboat::CHUNK_SIZE as usize + 1000, 5),
    );
    let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
    folder.commit("one", &[]).await.unwrap();
    drop(folder);
    let expected = snapshot(&work);

    for round in 0..30 {
        let target = tmp.path().join(format!("target-{round}"));
        std::fs::create_dir(&target).unwrap();
        let first = tokio::spawn(restore_owned(url.clone(), target.clone()));
        let second = tokio::spawn(restore_owned(url.clone(), target.clone()));
        let results = [first.await.unwrap(), second.await.unwrap()];
        let oks = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(oks, 1, "round {round}: {results:?}");
        for result in &results {
            if let Err(e) = result {
                assert!(
                    matches!(e, Error::TargetNotEmpty(_) | Error::Busy(_)),
                    "round {round}: unexpected {e:?}"
                );
            }
        }
        assert!(
            target.join(".lifeboat/config.json").exists(),
            "round {round}"
        );
        assert!(
            !target.join(".lifeboat/restoring").exists(),
            "round {round}"
        );
        assert_eq!(snapshot(&target), expected, "round {round}");
    }
}

async fn restore_owned(
    url: String,
    target: std::path::PathBuf,
) -> lifeboat::Result<lifeboat::RestoreReport> {
    restore(&url, &target).await
}
