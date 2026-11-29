//! How many object-store requests a commit makes (the numbers in the
//! README's "Costs" section). See them with
//! `cargo test --test requests -- --nocapture`.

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
    let (mut folder, _) = Folder::init_at(&work, location).await.unwrap();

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

    // One commit with 1,000 small files.
    for i in 0..1000 {
        write(&work, &format!("notes/{i:04}.md"), format!("note {i}\n"));
    }
    let before = store.requests();
    folder.commit("1000 notes", &[]).await.unwrap();
    let thousand = store.requests() - before;
    eprintln!("1,000 small files: {thousand:?}");

    // Generous limits: a commit's requests must not grow with the number
    // of small files, and must stay in the tens.
    assert!(one.puts <= 30 && one.gets <= 120, "{one:?}");
    assert!(thousand.puts <= 30 && thousand.gets <= 120, "{thousand:?}");
}
