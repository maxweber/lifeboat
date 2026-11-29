//! Model check (from the second review): random histories (add, rewrite,
//! delete, re-add, chmod, symlinks, big files, file<->folder, prefix and
//! unicode paths) against `restore --commit N`, `cat --commit N` and
//! `log <path>`, on the source and on a clone (before and after the clone
//! point). More seeds: `PROBE_SEEDS=1,2,3 cargo test --test model`.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use common::*;
use lifeboat::{
    cat, clone_store, file_log, restore, restore_copy, Change, Error, Folder, StoreLocation,
};

const PATHS: &[&str] = &[
    "a",
    "a/b",
    "a/b/c",
    "a.b",
    "a-b",
    "a b",
    "a\u{1}x",
    "ab",
    "b",
    "\u{e4}",
    "\u{65e5}\u{672c}/\u{8a9e}.txt",
    "z/deep/er/file",
    "events/0000001.edn",
    "events/0000010.edn",
    "big",
    "l",
];

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn clear_conflicts(root: &Path, rel: &str) {
    // A file at an ancestor blocks us: remove it.
    let parts: Vec<&str> = rel.split('/').collect();
    for i in 1..parts.len() {
        let anc = root.join(parts[..i].join("/"));
        if let Ok(m) = std::fs::symlink_metadata(&anc) {
            if !m.is_dir() {
                std::fs::remove_file(&anc).unwrap();
            }
        }
    }
    let p = root.join(rel);
    if let Ok(m) = std::fs::symlink_metadata(&p) {
        if m.is_dir() {
            std::fs::remove_dir_all(&p).unwrap();
        } else {
            std::fs::remove_file(&p).unwrap();
        }
    }
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
}

fn step(root: &Path, rng: &mut Rng, counter: &mut u64, old_contents: &mut Vec<Vec<u8>>) {
    let rel = PATHS[rng.below(PATHS.len())];
    let p = root.join(rel);
    let exists = std::fs::symlink_metadata(&p).is_ok();
    match rng.below(10) {
        0..=3 => {
            // write new content (sometimes an old content again)
            *counter += 1;
            let bytes = if rel == "big" || rng.below(8) == 0 {
                // big file: 1 chunk or 2 chunks
                let len = if rng.below(4) == 0 {
                    8 * 1024 * 1024 + 1000
                } else {
                    300 * 1024
                };
                noise(len, *counter)
            } else if !old_contents.is_empty() && rng.below(4) == 0 && !exists {
                old_contents[rng.below(old_contents.len())].clone()
            } else {
                format!("content {counter} of {rel}\n").into_bytes()
            };
            clear_conflicts(root, rel);
            std::fs::write(&p, &bytes).unwrap();
            let mode = [0o644, 0o600, 0o755, 0o640][rng.below(4)];
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
            old_contents.push(bytes);
        }
        4..=5 => {
            if exists {
                let m = std::fs::symlink_metadata(&p).unwrap();
                if m.is_dir() {
                    std::fs::remove_dir_all(&p).unwrap();
                } else {
                    std::fs::remove_file(&p).unwrap();
                }
            }
        }
        6 => {
            if let Ok(m) = std::fs::symlink_metadata(&p) {
                if m.is_file() {
                    let cur = m.permissions().mode() & 0o777;
                    let mode = if cur == 0o755 { 0o644 } else { 0o755 };
                    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
                }
            }
        }
        _ => {
            *counter += 1;
            clear_conflicts(root, rel);
            let target = ["a.b", "../outside", "nowhere", "\u{e4}"][rng.below(4)];
            let target = format!(
                "{target}{}",
                if rng.below(2) == 0 {
                    String::new()
                } else {
                    format!("-{counter}")
                }
            );
            std::os::unix::fs::symlink(target, &p).unwrap();
        }
    }
}

/// Only commits that really change content/mode/presence; compare what changed per path.
fn changed_paths(
    a: &BTreeMap<String, FullItem>,
    b: &BTreeMap<String, FullItem>,
) -> BTreeMap<String, Change> {
    let mut out = BTreeMap::new();
    let keys: BTreeSet<&String> = a.keys().chain(b.keys()).collect();
    for k in keys {
        let strip = |i: &FullItem| match i {
            FullItem::File { bytes, mode, .. } => (Some(bytes.clone()), *mode, None),
            FullItem::Link(t) => (None, 0, Some(t.clone())),
        };
        match (a.get(k), b.get(k)) {
            (None, Some(_)) => {
                out.insert(k.clone(), Change::Added);
            }
            (Some(_), None) => {
                out.insert(k.clone(), Change::Deleted);
            }
            (Some(x), Some(y)) if strip(x) != strip(y) => {
                out.insert(k.clone(), Change::Modified);
            }
            _ => {}
        }
    }
    out
}

async fn run_history(
    work: &Path,
    folder: &mut Folder,
    seed: u64,
    commits: usize,
    states: &mut BTreeMap<u64, BTreeMap<String, FullItem>>,
) {
    let mut rng = Rng(seed);
    let mut counter = seed * 1000;
    let mut olds = Vec::new();
    let mut made = 0;
    let mut tries = 0;
    while made < commits && tries < commits * 4 {
        tries += 1;
        for _ in 0..(1 + rng.below(3)) {
            step(work, &mut rng, &mut counter, &mut olds);
        }
        let report = folder
            .commit(&format!("s{seed} t{tries}"), &[])
            .await
            .unwrap();
        if let Some(c) = report.commit {
            states.insert(c.number, full_snapshot(work));
            made += 1;
        }
    }
}

async fn verify(
    tmp: &Path,
    url: &str,
    states: &BTreeMap<u64, BTreeMap<String, FullItem>>,
    tag: &str,
) -> usize {
    let location = StoreLocation::parse(url).unwrap();
    let mut problems = 0;
    let all_paths: BTreeSet<String> = states.values().flat_map(|s| s.keys().cloned()).collect();
    for (n, expected) in states {
        let dir = tmp.join(format!("{tag}-at-{n}"));
        restore_copy(url, &dir, *n).await.unwrap();
        let got = full_snapshot(&dir);
        if &got != expected {
            problems += 1;
            for k in expected.keys().chain(got.keys()).collect::<BTreeSet<_>>() {
                let (e, g) = (expected.get(k), got.get(k));
                if e != g {
                    let short = |i: Option<&FullItem>| match i {
                        None => "absent".to_string(),
                        Some(FullItem::Link(t)) => format!("link->{t}"),
                        Some(FullItem::File {
                            bytes,
                            mode,
                            mtime_ns,
                        }) => format!("file {}B mode {:o} mtime {}", bytes.len(), mode, mtime_ns),
                    };
                    eprintln!(
                        "[{tag}] restore --commit {n}: {k:?}: expected {} got {}",
                        short(e),
                        short(g)
                    );
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
        for p in &all_paths {
            let mut out = Vec::new();
            let res = cat(&location, p, Some(*n), &mut out).await;
            match (expected.get(p), res) {
                (Some(FullItem::File { bytes, .. }), Ok(_)) if *bytes == out => {}
                (Some(FullItem::Link(t)), Ok(r)) if t.as_bytes() == out.as_slice() && r.symlink => {
                }
                (None, Err(Error::FileNotFound { .. })) => {}
                (e, r) => {
                    problems += 1;
                    eprintln!(
                        "[{tag}] cat {p:?} --commit {n}: expected {:?} got {:?} ({} bytes)",
                        e.map(|_| "present"),
                        r.map(|_| "ok"),
                        out.len()
                    );
                }
            }
        }
    }
    // log <path>: numbers and kinds of changes.
    let mut prev = BTreeMap::new();
    let mut expected_log: BTreeMap<String, Vec<(u64, Change)>> = BTreeMap::new();
    for (n, s) in states {
        for (p, c) in changed_paths(&prev, s) {
            expected_log.entry(p).or_default().push((*n, c));
        }
        prev = s.clone();
    }
    for p in &all_paths {
        let mut exp = expected_log.get(p).cloned().unwrap_or_default();
        exp.reverse();
        let got: Vec<(u64, Change)> = file_log(&location, p, None)
            .await
            .unwrap()
            .versions
            .iter()
            .map(|v| (v.number, v.change))
            .collect();
        // Only compare commits we know about (a clone inherits earlier ones).
        let got: Vec<_> = got
            .into_iter()
            .filter(|(n, _)| states.contains_key(n))
            .collect();
        if got != exp {
            problems += 1;
            eprintln!("[{tag}] log {p:?}: expected {exp:?} got {got:?}");
        }
    }
    problems
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn random_histories_match_restore_cat_and_log() {
    let seeds: Vec<u64> = std::env::var("PROBE_SEEDS")
        .map(|s| s.split(',').map(|x| x.parse().unwrap()).collect())
        .unwrap_or_else(|_| vec![7]);
    let mut total = 0;
    for seed in seeds {
        let tmp = tempfile::tempdir().unwrap();
        let bucket = tmp.path().join("bucket");
        let url = file_url(&bucket, "src");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();
        let (mut folder, _) = Folder::init(&work, &url).await.unwrap();
        let mut states = BTreeMap::new();
        run_history(&work, &mut folder, seed, 18, &mut states).await;
        folder.checkpoint("cp").await.unwrap();
        let cp_head = folder.head();
        // clone, restore the clone, continue both
        let clone_url = file_url(&bucket, "clone");
        clone_store(
            &StoreLocation::parse(&url).unwrap(),
            &StoreLocation::parse(&clone_url).unwrap(),
            "cp",
        )
        .await
        .unwrap();
        let work2 = tmp.path().join("work2");
        restore(&clone_url, &work2).await.unwrap();
        let mut states2: BTreeMap<u64, _> = states.clone();
        // restored files get the restore's mtime? compare: the clone's latest state must equal the source's
        let got = full_snapshot(&work2);
        if got != states[&cp_head] {
            total += 1;
            eprintln!("seed {seed}: restored clone differs from checkpoint state");
        }
        let mut folder2 = Folder::open(&work2).await.unwrap();
        run_history(&work2, &mut folder2, seed + 1, 8, &mut states2).await;
        run_history(&work, &mut folder, seed + 2, 8, &mut states).await;
        drop(folder);
        drop(folder2);
        eprintln!(
            "seed {seed}: src {} commits, clone {} commits, cp at {cp_head}",
            states.len(),
            states2.len()
        );
        total += verify(tmp.path(), &url, &states, &format!("s{seed}-src")).await;
        total += verify(tmp.path(), &clone_url, &states2, &format!("s{seed}-clone")).await;
    }
    assert_eq!(total, 0, "problems found");
}
