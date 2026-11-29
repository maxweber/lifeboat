# How lifeboat stores a folder

*29 November 2026*

lifeboat keeps an AI agent's working folder safe in an object store (S3, Tigris), so a dead disk costs nothing but the time to download it again. It works like a tiny git: the agent commits when something must not be lost, and every version of every file stays. Inside the store nothing is ever overwritten except one 64-character pointer, `head`.

This post walks through how that works, with the actual keys and values lifeboat writes (store format 2). The [README](../README.md) is the full reference.

## The problem

An agent's folder holds two very different kinds of data:

- **Many small files:** events, notes, skills, scripts, config. Thousands of them, a few KB each.
- **A few huge files:** raw footage and rendered videos, often several GB each.

Object stores are cheap per gigabyte but charge per request. Uploading every small file as its own object costs a PUT each time, and downloading a folder of 10,000 files costs 10,000 GETs. Big files have the opposite problem: they must never be copied around or rewritten just because a small file next to them changed.

Some things don't need saving at all: `node_modules`, caches and build output can be downloaded or rebuilt. The agent decides when its state matters, for example right after it records a side effect as an event, and commits then. Between commits lifeboat does nothing and costs nothing.

## Three building blocks

lifeboat is one binary built from three parts.

1. **A bucket.** Every store has a URL like `s3://agents/lifeboat/agent-42`. The bucket holds the truth. The disk on the agent's machine is only a working copy.
2. **SlateDB.** An embedded key-value database, a Rust library compiled into lifeboat, so there is no database server. It keeps all its data as files in the bucket. New writes land in a write-ahead log object. Later SlateDB merges them into sorted table files (SSTs) and throws away values nobody can read anymore. That merging is called compaction. Two properties matter for us. Keys are sorted by their bytes, so "give me every key that starts with `version/notes.md`" is one cheap range scan. And a write batch is all or nothing: after a crash either the whole commit is there or none of it.
3. **Chunks.** Files over 256 KiB are cut into 8 MiB pieces. Each piece becomes its own object in the bucket, named by the SHA-256 of its bytes. Chunks live outside SlateDB on purpose. Compaction rewrites table files again and again, and rewriting gigabytes of video every few commits would be slow and expensive.

In the bucket it looks like this:

```text
agents/                      the bucket
└── lifeboat/                the root, shared by many agents
    ├── db/
    │   ├── agent-42/        SlateDB files of agent 42's store
    │   └── agent-43/        another agent's store
    └── chunks/
        ├── 4ec4cf2a…7c054   8 MiB of some video
        └── …
```

All stores under one root share `chunks/`. If two agents hold the same video, the bucket holds its chunks once.

## Content is named by its hash

Every piece of content gets the SHA-256 of its bytes as its name. A name says exactly what is inside, so the value behind a key never changes. That makes the store add-only. It also gives dedupe and verification for free.

A small file (up to 256 KiB) goes into SlateDB under `blob/<sha256>`. Say the agent writes `notes.md`:

```text
$ printf 'Customer prefers short videos.\n' > notes.md
$ sha256sum notes.md
3069ef6c46f260159caafdfd6ddc4d6397ffe2471bceda144f9ca3cbf2b45db0  notes.md
```

lifeboat stores it as:

| Key | Value |
| --- | --- |
| `blob/3069ef6c46f260159caafdfd6ddc4d6397ffe2471bceda144f9ca3cbf2b45db0` | `Customer prefers short videos.\n` (31 bytes) |

The key holds no path, no date, no owner. If the agent copies the file to `archive/notes.md`, the key already exists and lifeboat stores nothing new. If the same text comes back after no file in the folder held it anymore, lifeboat writes the key again with the same bytes. That is harmless: the value stays exactly the same. Anyone can check a value by hashing it and comparing with the key.

A big file is different. Its bytes go into chunks, and SlateDB only gets the list of chunks, under `chunklist/<sha256 of the whole file>`. Here is a 20 MiB `footage/raw.mp4`:

| Key | Value |
| --- | --- |
| `chunklist/5c2adf7298cc610af59ce1f3792eecff5126efc11ad092a66001f5793d58dde0` | the JSON below |

```json
{"chunks":[
  {"sha256":"4ec4cf2ad7d9031216a2c90838c25e858ff3d43a727206616f0f58ec25a7c054","size":8388608},
  {"sha256":"d9ee2b7cb9c8123c4800f6f1b73dca1a6257b43793da3b78cc484fa65fcc92ff","size":8388608},
  {"sha256":"0945598f113fdd5525f4bf84509f0ba4b42148c42dca35c20655700bafb141a5","size":4194304}]}
```

(Shown on several lines; stored as one.) The three chunks are bucket objects named `chunks/4ec4cf2a…`, `chunks/d9ee2b7c…` and `chunks/0945598f…`. Restoring the video means reading this list, downloading the three chunks, gluing them together and checking that the result hashes to `5c2adf72…`. Appending to a video changes only its last chunk, so only that chunk gets uploaded again.

Notice what is missing so far: file names. Blobs and chunk lists are anonymous content. Names, permissions and times belong to commits.

## The commit chain

A commit is a small JSON document listing what changed, and it is named by its own hash too. Here is commit 3 of our example agent. It edits `notes.md` and deletes `draft.txt`:

```json
{"number":3,
 "parent":"a9a87741fe8b1b0f6cd9af44f1e1c1c1632f1b0d7457e2006b7782daa7b58236",
 "time":"2026-11-29T10:05:00.000Z",
 "message":"notes: captions; drop draft",
 "writer":"vm-7-3f9a0c1e5b7d2a46",
 "token":"5d93c0e2b81a4f76",
 "added":[],
 "modified":[{"path":"notes.md","kind":"blob",
              "sha256":"96a84aab8f7c4d9c437574218225ecc3a6dcf0028658a0afc11b53c6d94d829b",
              "size":45,"mode":420,"mtime_ns":1795946690000000000}],
 "deleted":["draft.txt"]}
```

lifeboat stores it as one line, with the fields always in this order, no spaces and each list sorted by path. The SHA-256 of exactly those bytes is `a2ff4e84…f077ea`, so the key is `commit/a2ff4e8418e6dd187c1f1f03a35fe9082169c578a2b28cf7a0c6193e88f077ea`.

What the fields mean:

- `parent` is the hash of commit 2. Commit 2 names commit 1 the same way. That link is the chain.
- Each changed path says where its content is. `kind: blob` points at `blob/96a84aab…`, `kind: chunks` at a chunk list, and `kind: symlink` carries the link target inline. `mode` 420 is octal 644, `mtime_ns` the modification time in nanoseconds.
- `writer` names the folder that made the commit, and `token` is 16 random hex characters. Two copies of one folder making the identical change at the same moment still produce different commits. The section on writers explains why that matters.

The store also has exactly one key that gets overwritten:

| Key | Value |
| --- | --- |
| `head` | `a2ff4e8418e6dd187c1f1f03a35fe9082169c578a2b28cf7a0c6193e88f077ea` |

Those 64 characters pin the entire history. Commit 3's bytes contain commit 2's hash, which pins commit 2's bytes, which contain commit 1's hash. Every commit names the hash of every file content it introduced. Change one byte anywhere, in an old commit, a blob or a chunk, and some hash stops matching. lifeboat checks the hash of every commit, blob and chunk it reads. It does not walk the whole chain on every read, though, and the next section explains what that leaves open.

![head points at commit 3, each commit points at its parent and at the blobs and chunk lists it introduced; the chunk list points at three chunk objects outside SlateDB](commit-chain.png)

Each arrow runs from something that names a hash to the thing with that hash. Only the highlighted `head` ever changes. Everything to its right is fixed by the hashes.

One difference from git: a commit lists only the changes, not the whole folder. To know which files existed at commit 3, you would replay commits 1 to 3. lifeboat never does that at read time. It keeps two indexes instead.

## Two indexes, newest first

The indexes answer the two questions people ask most: "what is commit N?" and "what did this path look like?". Both are add-only and both can be rebuilt by walking the chain from `head`. But `head` does not pin them. Restore, `cat` and `log` read the indexes as stored and do not check them against the chain. So someone with write access to the bucket could change a `version/` entry and make a restore return an older file, without touching `head`. A future `verify` command could check the indexes against the chain. Until then, write access to the bucket is the line of trust, as the README describes.

`number/<n>` maps a commit number to the commit's hash. `version/<path>␀<n>` describes one path as one commit left it. `␀` stands for the byte zero, which no Unix file name can contain.

The twist is how `<n>` is written. SlateDB sorts keys by bytes, and we almost always want the newest entry first. So the number is stored inverted: the largest 64-bit number minus n, padded to 20 digits.

| Commit | Written in keys as |
| --- | --- |
| 1 | `18446744073709551614` |
| 2 | `18446744073709551613` |
| 3 | `18446744073709551612` |

A higher commit gets a smaller number and sorts first. The first key under `number/` is always the newest commit, and the first key under `version/notes.md␀` is always the newest version of `notes.md`.

The values are small JSON. A version entry is the same description the commit uses, plus the commit number, and never the file's bytes:

| Key | Value |
| --- | --- |
| `number/18446744073709551612` | `a2ff4e8418e6dd187c1f1f03a35fe9082169c578a2b28cf7a0c6193e88f077ea` |
| `version/notes.md␀18446744073709551612` | `{"kind":"blob","sha256":"96a84aab…","size":45,"mode":420,"mtime_ns":1795946690000000000,"commit":3}` |
| `version/draft.txt␀18446744073709551612` | `{"kind":"deleted","commit":3}` |

A delete is just another version, so it gets added like everything else. Nothing gets removed.

## Walkthrough: three commits

Here is everything the example agent writes, commit by commit. Hashes are cut to 8 characters, and `…614` stands for `18446744073709551614`. `lifeboat init` wrote only `meta` earlier. There is no `head` until the first commit.

**Commit 1, "first notes".** The agent created `notes.md`, `draft.txt` and its first event. One write batch:

```text
blob/3069ef6c             Customer prefers short videos.\n
blob/e8d99acf             Idea: weekly recap reel\n
blob/28d8c367             {:event :sent-email :to "ana@example.com"}\n
commit/6cd469bc           {"number":1,"parent":null,... "added":[3 paths]}
number/…614               6cd469bc…
version/draft.txt␀…614    {"kind":"blob","sha256":"e8d99acf…",...,"commit":1}
version/events/0000001.edn␀…614   {"kind":"blob",...,"commit":1}
version/notes.md␀…614     {"kind":"blob","sha256":"3069ef6c…",...,"commit":1}
head                      6cd469bc…
```

**Commit 2, "raw footage".** The agent downloaded a 20 MiB video and wrote a second event. First the three chunks go up as plain bucket objects. They are content-named, so uploading one twice is harmless. Then one write batch:

```text
bucket: chunks/4ec4cf2a, chunks/d9ee2b7c, chunks/0945598f      (uploaded first)

blob/7c4ecb1f             {:event :uploaded-footage :file "footage/raw.mp4"}\n
chunklist/5c2adf72        {"chunks":[3 chunks]}
commit/a9a87741           {"number":2,"parent":"6cd469bc…",... "added":[2 paths]}
number/…613               a9a87741…
version/events/0000002.edn␀…613   {"kind":"blob",...,"commit":2}
version/footage/raw.mp4␀…613      {"kind":"chunks","sha256":"5c2adf72…",...,"commit":2}
head                      a9a87741…      (overwritten)
```

The crash rule falls out of the order. If the machine dies after the chunk uploads but before the batch, the store still says commit 1. The orphaned chunks cost a little storage and nothing else.

**Commit 3, "notes: captions; drop draft".** The agent edited `notes.md` and deleted `draft.txt`:

```text
blob/96a84aab             Customer prefers short videos.\nUse captions.\n
commit/a2ff4e84           {"number":3,"parent":"a9a87741…",... "modified":[notes.md],"deleted":[draft.txt]}
number/…612               a2ff4e84…
version/draft.txt␀…612    {"kind":"deleted","commit":3}
version/notes.md␀…612     {"kind":"blob","sha256":"96a84aab…",...,"commit":3}
head                      a2ff4e84…      (overwritten)
```

Now the whole database, the way SlateDB keeps it, sorted by key. That makes 21 keys, and only `head` has ever changed:

```text
blob/28d8c367 … blob/3069ef6c … blob/7c4ecb1f … blob/96a84aab … blob/e8d99acf    5 small contents
chunklist/5c2adf72                                    1 big file
commit/6cd469bc  commit/a2ff4e84  commit/a9a87741     3 commits (order by hash, not by time)
head                                                  a2ff4e84…
meta                                                  {"format":2,"chunk_size":8388608,"inline_limit":262144}
number/…612  number/…613  number/…614                commit 3, 2, 1: newest first
version/draft.txt␀…612                    deleted     (commit 3)
version/draft.txt␀…614                    e8d99acf    (commit 1)
version/events/0000001.edn␀…614           28d8c367    (commit 1)
version/events/0000002.edn␀…613           7c4ecb1f    (commit 2)
version/footage/raw.mp4␀…613              5c2adf72    (commit 2)
version/notes.md␀…612                     96a84aab    (commit 3)
version/notes.md␀…614                     3069ef6c    (commit 1)
```

Read the `version/` block top to bottom. Every path sits together, newest version first. The old `notes.md` and the deleted `draft.txt` are still there.

## Reading it back

Every read is a walk over the sorted `version/` keys, plus fetching the content they point at.

**Restore the latest state** (`lifeboat restore s3://agents/lifeboat/agent-42 /agents/42`). lifeboat scans `version/` from the top. For each path it takes the first entry, which is the newest, then seeks past that path's older entries without reading them. Deleted paths are skipped. For our example that yields `events/0000001.edn`, `events/0000002.edn`, `footage/raw.mp4` and the new `notes.md`. Then it fetches the blobs from SlateDB and the chunks from the bucket, writes everything into a temp folder and renames it into place. A target that already exists and is empty, such as a mounted volume, cannot be swapped by a rename. There lifeboat writes in place and keeps a marker file until it is done, and the next restore clears a half-done one. Either way a folder only counts as restored once it is complete. Old versions are never fetched on purpose, but small ones sit in the same table blocks as current files, so a restore downloads more as the history grows. The cost section below has numbers.

**Restore an older commit** (`lifeboat restore … /tmp/at-1 --commit 1`). Same walk, but for each path lifeboat seeks to `version/<path>␀<inverted 1>`. Because of the inverted numbers, the first key at or after that spot is the newest version at or before commit 1. That gives `draft.txt` (still alive then), the first event and the old `notes.md`. No video, which came in commit 2. The result is a plain folder without `.lifeboat/`, a copy that is not connected to the store.

**History of one path** (`lifeboat log notes.md`). One prefix scan of `version/notes.md␀`, newest first, stopping after the requested number of entries. It prints:

```text
commit 3  2026-11-29T10:05:00.000Z  notes: captions; drop draft
  modified  notes.md  45 B  sha256 96a84aab8f7c4d9c437574218225ecc3a6dcf0028658a0afc11b53c6d94d829b

commit 1  2026-11-29T10:00:00.000Z  first notes
  added     notes.md  31 B  sha256 3069ef6c46f260159caafdfd6ddc4d6397ffe2471bceda144f9ca3cbf2b45db0
```

The entries hold no file bytes, so `log -n 1` costs about the same with 10 versions or 200. Measured: 20 to 40 reads either way, most of them for opening the reader.

**One file at one commit** (`lifeboat cat notes.md --commit 1`) prints `Customer prefers short videos.`. This is the undo button. To take back the agent's edit, write that output over `notes.md` and commit. That makes a new commit 4, and commit 3 stays in history.

Long reads hold a short-lived SlateDB checkpoint, a marker that stops SlateDB's cleanup from deleting table files the read still needs, even while the agent keeps committing.

## One writer at a time

A chain only stays a chain if one machine writes at a time. Two writers would both build a commit 4 on top of commit 3, and one would silently lose.

lifeboat uses two locks for this. The first is SlateDB's own. Each time a writer opens the database, a counter called the writer epoch goes up, and every older writer is fenced out: its writes fail. The second lives in the folder. `.lifeboat/config.json` remembers the epoch the folder last used and the hash of the newest commit it knows:

```json
{
  "store": "s3://agents/lifeboat/agent-42",
  "writer_id": "vm-7-3f9a0c1e5b7d2a46",
  "writer_epoch": 4,
  "last_commit": "a2ff4e8418e6dd187c1f1f03a35fe9082169c578a2b28cf7a0c6193e88f077ea",
  "store_format": 2
}
```

Before a commit, lifeboat writes the hash of the commit it is about to make into `pending_commit`, a field that only exists while a commit is in flight. Afterwards it moves the hash to `last_commit`. A commit may go ahead only if the store's `head` equals one of the two. If `head` equals `pending_commit`, the last commit landed but the machine died before noting it, so the folder catches up and carries on.

In practice:

- **Machine B restores agent 42 and commits.** `head` moves to B's commit. When old machine A wakes up, its `last_commit` no longer matches, and it gets exit code 3, `fenced`.
- **Someone copies a connected folder,** with `cp -a`, a VM fork or a disk snapshot rollback. Both copies think they own the store. The random token guarantees their next commits get different hashes, even for identical changes. The first copy to commit wins. The other sees a `head` it doesn't know and is refused with exit code 3, `fenced`. Nothing gets mixed.

The error `stale_folder` only shows up in a narrow race: a folder restored while another machine was in the middle of a commit knows the right writer epoch, but not that newest commit.

The rule for operators is short. Never copy a connected folder. To move an agent, stop it and restore into a fresh folder elsewhere. To hire from a golden agent, clone its store from a checkpoint and restore the clone.

## What it costs, and what is missing

A small commit costs about 65 requests, and one with a thousand small files not many more, because all small files travel in one write batch. Two of the reads are safety checks: the newest commit gives the new commit its number, and lifeboat makes sure that number is still free in the index. Measured with a counting test store, in memory, so speed against real Tigris is still unmeasured:

| What | Measured |
| --- | --- |
| One small-file commit | 10 PUT, 45 GET, 9 HEAD, 2 LIST (≈ $0.08 per 1,000 commits at S3 list prices) |
| 1,000-file commit | 9–22 PUT, 48–98 GET (higher when a compaction runs) |
| Upload per commit, 300 commits rewriting a 200 KiB file | 0.5 MB without history; 0.8 MB at first, then 1.0–1.9 MB with history |
| `log -n 1` on a path with 10 or 200 versions | 20 to 40 GET |
| Restore of 51 small files, one of them (20 KiB) with 10 or 400 earlier versions | 39 GET, 193 KiB with 10; 160 GET, 1.6 MiB with 400 |
| Storage for a 200 KiB file rewritten 10,000 times | about 2 GB, ≈ $0.04 per month on Tigris |

The third row is the price of keeping everything. Compaction keeps merging a growing pile of history, so each commit moves more bytes over time, even though the request count stays flat. Restores pay for history too. Old versions of small files share table blocks with the current files, so a restore downloads old bytes along with the ones it needs, at worst about one block (up to 256 KiB) per small file.

What is not built yet:

- **Prune.** No way to drop versions older than, say, 90 days.
- **Purge.** No way to really delete a file and its history. A customer's "delete my video" cannot be honored yet. This is the one place where the add-only rule will have to bend, like excision in Datomic.
- **Chunk garbage collection.** Chunks are never deleted, even when nothing refers to them anymore. Doing it safely means checking every store and checkpoint that shares the root.
- **Rebuild and verify commands.** The indexes can be rebuilt from the chain and checked against it, and the chain can be checked against `head`, but there is no command for any of that yet.

## Next to git and Datomic

lifeboat borrows the core of git and leaves out nearly everything else.

| | git | lifeboat |
| --- | --- | --- |
| Content named by hash | yes | yes: `blob/`, `chunklist/`, `chunks/` |
| Commits chained by parent hash | yes | yes: `commit/<sha>` |
| One mutable pointer | branch refs | `head` |
| Directory trees | yes, so equal folders get equal hashes | no, commits list only changes |
| Branches, merges, diff, staging area | yes | no, one folder and one line of commits |
| Big files | painful (LFS) | built in, as 8 MiB chunks |
| Packing many small objects | packfiles | SlateDB table files |
| Network protocol | yes | no, the bucket is the remote |

We skipped trees on purpose. With trees, a folder like `events/` with 50,000 files would get its listing rewritten, about 5 MB, on every event commit. Without them, the hash pins the history rather than the state. Two folders with identical files but different histories get different heads. We don't need that property.

If you know Datomic, the shape will feel familiar. Facts only accrete: a delete is a new fact, not an erasure. "The current state" is a view, served by sorted indexes, and those indexes can be rebuilt from the log. Purge, when it comes, plays the role of excision. The main difference is the unit. Datomic stores facts about entities, and lifeboat stores versions of files.
