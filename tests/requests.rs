//! How many object-store requests a commit makes (the numbers in the
//! README's "Costs" section). See them with
//! `cargo test --test requests -- --nocapture`. Commits that run a
//! compaction make about twice as many; the medians leave those out.

mod common;

use common::*;
use lifeboat::{Folder, StoreLocation};

/// The middle value of each request type over several commits.
fn median(samples: &[Requests]) -> Requests {
    let pick = |f: fn(&Requests) -> usize| {
        let mut values: Vec<usize> = samples.iter().map(f).collect();
        values.sort();
        values[values.len() / 2]
    };
    Requests {
        puts: pick(|r| r.puts),
        gets: pick(|r| r.gets),
        heads: pick(|r| r.heads),
        lists: pick(|r| r.lists),
        deletes: pick(|r| r.deletes),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_per_commit() {
    let tmp = tempfile::tempdir().unwrap();
    let store = CountingStore::new();
    let location =
        StoreLocation::from_object_store(store.clone(), "memory://requests", "agent").unwrap();
    let work = tmp.path().join("work");
    let (mut folder, _) = Folder::init_at(&work, location.clone()).await.unwrap();

    // Like nchat: one small event file per commit, committed by path.
    let mut samples = Vec::new();
    for i in 1..=24 {
        let rel = format!("events/{i:07}.edn");
        write(&work, &rel, format!("{{:event {i}}}"));
        let before = store.requests();
        folder.commit(&format!("event {i}"), &[rel]).await.unwrap();
        let used = store.requests() - before;
        eprintln!("commit {i:>2} (1 small file): {used:?}");
        samples.push(used);
    }
    let one = median(&samples);
    eprintln!("median, 1 small file: {one:?}");

    // Commits of 1,000 small files each (all of them new or changed).
    let mut samples = Vec::new();
    for round in 1..=6 {
        for i in 0..1000 {
            write(
                &work,
                &format!("notes/{i:04}.md"),
                format!("note {i}, round {round}\n"),
            );
        }
        let before = store.requests();
        folder.commit("1000 notes", &[]).await.unwrap();
        let used = store.requests() - before;
        eprintln!("1,000 small files, round {round}: {used:?}");
        samples.push(used);
    }
    let thousand = median(&samples);
    eprintln!("median, 1,000 small files: {thousand:?}");

    // Generous limits: a commit's requests must not grow with the number
    // of small files, and must stay in the tens.
    assert!(one.puts <= 30 && one.gets <= 120, "{one:?}");
    assert!(thousand.puts <= 30 && thousand.gets <= 120, "{thousand:?}");

    // Restoring the 1,024 tiny files reads their contents block by block
    // (many small files share a block), not one request per file.
    drop(folder);
    let before = store.requests();
    let restored = lifeboat::restore_at(location, tmp.path().join("restored"))
        .await
        .unwrap();
    let used = store.requests() - before;
    eprintln!("restore of {} small files: {used:?}", restored.files);
    assert_eq!(restored.files, 1024);
    assert!(used.gets <= 300, "{used:?}");
}
