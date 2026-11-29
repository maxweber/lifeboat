# lifeboat

**Git for AI agents with big files.** lifeboat keeps an agent's working
folder safe in object storage (S3, Tigris, or a plain local folder). When
a disk or a whole machine dies, a new machine gets the folder back, and the
agent carries on.

It is a small Rust library and one command-line tool, `lifeboat`. It is
built directly on [SlateDB](https://slatedb.io) 0.18.1, a database that
stores everything in object storage.

- [Why](#why)
- [Quick start](#quick-start)
- [The disk-failure walkthrough](#the-disk-failure-walkthrough)
- [Concepts](#concepts)
- [What happens on commit](#what-happens-on-commit)
- [What happens on restore](#what-happens-on-restore)
- [What is lost if the machine dies mid-commit](#what-is-lost-if-the-machine-dies-mid-commit)
- [Bucket layout](#bucket-layout)
- [Costs](#costs)
- [How nchat uses it](#how-nchat-uses-it)
- [Command reference](#command-reference)
- [Limits and non-goals](#limits-and-non-goals)
- [Building](#building)
- [How the code is organised](#how-the-code-is-organised)

## Why

Each agent (an nchat process on a virtual machine) has one working folder.
Everything the agent knows lives there as files: notes, skills, uploaded
videos, and its event log (numbered files like `events/0000123.edn`).

Disks fail and machines disappear. The agent itself knows when something
must survive that. A typical moment: it just sent an email and wrote that
fact down as an event file. Sending the email twice would be bad, so the
event file must not get lost.

At that moment the agent runs `lifeboat commit`. When the command returns,
the change is stored in object storage. If the machine dies one second
later, nothing is lost: a new machine runs `lifeboat restore` and the agent
continues where it stopped.

lifeboat fits exactly this job. It is not a replacement for git. There are
no branches, no merges and no diffs.

## Quick start

```sh
cd /agent/work
lifeboat init s3://my-bucket/lifeboat/agent-42   # connect this folder to a store
lifeboat status                                  # what changed since the last commit?
lifeboat commit -m "sent the welcome email"      # save it; returns when it is durable
lifeboat log                                     # list commits, newest first
```

Add `--json` to any command to get machine-readable output.

## The disk-failure walkthrough

```sh
# Machine A: the agent works and commits.
mkdir -p /agent/work && cd /agent/work
lifeboat init s3://my-bucket/lifeboat/agent-42
mkdir -p events media
echo '{:event :sent-email :to "ana@example.com"}' > events/0000001.edn
cp ~/Downloads/interview.mp4 media/              # a 2 GB video
lifeboat commit -m "sent email, stored interview"
# -> Commit 1: 2 added, 0 modified, 0 deleted. Uploaded 256 chunk(s) (2.0 GiB), reused 0.

# Machine A's disk dies. Everything on it is gone.

# Machine B: get the folder back.
lifeboat restore s3://my-bucket/lifeboat/agent-42 /agent/work
# -> Restored commit 1 of s3://my-bucket/lifeboat/agent-42 into /agent/work: 2 files, 2.0 GiB.
cd /agent/work
lifeboat status        # -> Nothing to commit.

# The agent continues on machine B.
echo '{:event :got-reply}' > events/0000002.edn
lifeboat commit -m "got reply"
# -> Commit 2: 1 added, 0 modified, 0 deleted. Uploaded 0 chunk(s) (0 B), reused 0.
```

If machine A comes back to life by surprise and tries to commit, it gets
an error and exit code 3: "another machine took over this store". It
cannot overwrite machine B's work.

## Concepts

### Store

A **store** is where one agent's folder is kept. It has a URL like
`s3://my-bucket/lifeboat/agent-42`. The last part (`agent-42`) is the
store's name; the part before it (`my-bucket/lifeboat`) is the **root**.

A store is one SlateDB database (for the file list, small files and the
commit history) plus a shared area for big-file pieces ("chunks"). All
stores with the same root share that chunk area.

Supported URLs:

| URL | Meaning |
|-----|---------|
| `s3://bucket/[prefix/]name` | Any S3-compatible service. Credentials and endpoint come from the usual `AWS_*` environment variables (see [below](#object-store-settings)). |
| `file:///absolute/path/[prefix/]name` | A local folder acts as the bucket. Good for trying things out and for tests. |
| `memory://[prefix/]name` | Lives in the memory of one process. Only for tests. |

### Commit

A **commit** saves the changes of the folder to the store, in one step:
either all of the commit becomes visible, or none of it. Every commit gets
the next number (1, 2, 3, ...), a time, a message, and the lists of added,
modified and deleted paths. When `lifeboat commit` returns successfully,
the commit is durable in object storage.

You can commit everything (`lifeboat commit`) or only some files or
folders (`lifeboat commit events/0000123.edn`).

### File entry

For every file, the store keeps a **file entry**:

- the path, relative to the folder (for example `events/0000123.edn`);
- the size in bytes;
- whether the file is executable (the "exec bit");
- the last modification time;
- the SHA-256 hash of the whole file (a fingerprint of its content);
- and then the content itself: either the bytes ("inline"), or a list of
  chunk hashes, or, for a symbolic link, the link's target.

Empty folders are not stored. Only the latest version of each file is
kept (see [Limits](#limits-and-non-goals)).

### Small files and big files

- **Small files** (up to 256 KiB) are stored *inline*: their bytes go into
  the SlateDB database next to their entry. SlateDB packs many such values
  into one table file (an "SST"), so 1,000 small files do not become 1,000
  objects or 1,000 requests.
- **Big files** (over 256 KiB) are cut into pieces of 8 MiB, called
  **chunks**. Each chunk is uploaded as its own object, named after the
  SHA-256 of its bytes, for example `chunks/3f2a...e9`. The file entry
  lists the chunk names in order.

Naming chunks by their content has two nice effects:

- **Dedupe:** the same bytes always get the same name, so a chunk is only
  stored once, no matter how many files, commits, clones or stores use it.
  Copying a video inside the folder costs no upload at all.
- **Appending is cheap:** chunks have a fixed size, so appending to a file
  only changes its last chunk. Only that chunk is uploaded again. Videos
  rarely change after they are written, so fixed chunks are good enough.

Big files never go into SlateDB itself, because SlateDB regularly rewrites
its table files ("compaction") and rewriting gigabytes of video would be
slow and expensive.

### Single writer and fencing

Only one machine may write to a store at a time. SlateDB enforces this
with a counter called the **writer epoch**: whenever a writer opens the
database, the counter goes up by one, and older writers are **fenced
out**. Their writes fail.

lifeboat adds one rule on top: the folder remembers the epoch it last used
or saw (in `.lifeboat/state.json`). A commit only goes ahead if nobody else
opened the store since then. If somebody did, the commit fails with:

> another machine took over this store; this folder can no longer commit to it

This is what protects the disk-failure story: after machine B restored and
committed, a confused machine A can no longer write. To re-attach a fenced
folder, run `lifeboat init <store-url>` in it; `lifeboat status` then shows
how the folder differs from the store.

### Checkpoint and clone

A **checkpoint** gives the current state of a store a name, for example
`golden-v1`. SlateDB keeps the data of a checkpoint even when the store
moves on.

A **clone** is a new, writable store made from a checkpoint of another
store. It starts with exactly the files of the checkpoint and then goes
its own way. A clone copies nothing up front: it shares the source's
database files and chunks. That is why the source and the clone must have
the same root (same bucket and prefix).

Two uses:

- **Hiring:** set up a "golden" agent once, checkpoint it, and clone it
  for every new agent.
- **Forking:** try something risky on a copy of an agent.

```sh
cd /agents/golden && lifeboat checkpoint golden-v1
lifeboat clone s3://b/lifeboat/golden s3://b/lifeboat/agent-43 --checkpoint golden-v1
lifeboat restore s3://b/lifeboat/agent-43 /agent/work
```

### Ignore list

Some folders can always be downloaded or rebuilt again, so storing them
would only cost money. lifeboat never stores:

- `node_modules/` and `.cache/` (anywhere in the folder), built in;
- anything matched by the patterns in the file `.lifeboatignore` at the top
  of the folder (same syntax as `.gitignore`, including `!` exceptions);
- the local state folder `.lifeboat/`, always.

The `.lifeboatignore` file itself is stored, so a restore brings the rules
back. A file that is already stored and later becomes ignored is removed
from the store by the next commit.

### Local state

Inside the folder, lifeboat keeps a small `.lifeboat/` folder:

- `config.json`: the store URL;
- `state.json`: a copy of the last known file entries, the latest commit
  number and the writer epoch.

The copy makes `status` and `commit` fast: a file whose size and
modification time did not change is not read again. (A file changed in the
same instant as the last check is re-read anyway, to be safe.)

`.lifeboat/` is never committed. It is only a cache: if `state.json` is
lost, lifeboat rebuilds it from the store and reads every file once.

## What happens on commit

```text
 working folder                                   object store
 ──────────────                                   ────────────
 1. Find changes
    compare size + mtime with .lifeboat/state.json
    read and hash only files that differ
    known files that are gone = deletions
    (nothing changed? stop here; no requests)
                    │
 2. Open the store for writing
    (fails if another machine took over)
                    │
 3. Upload big-file chunks ───── 8 MiB pieces ─────▶  chunks/<sha256>
    skip chunks that already exist                    (one object each)
    wait until every chunk is uploaded
                    │
 4. One SlateDB write batch ───────────────────────▶  db/<store>/wal/…
      file/<path> entries (changed files)             (one object)
      deletions
      commit/<number> record
      head = <number>
    wait until it is durable
                    │
 5. Update .lifeboat/state.json, close the store
                    │
    commit returns ✔
```

Step 4 is what makes a commit all-or-nothing. SlateDB applies a write
batch atomically. We checked this in the SlateDB 0.18.1 source code: the
whole batch is appended to the write-ahead log under one lock, with one
sequence number, and SlateDB guarantees that "WAL entries within a single
write batch are written atomically to the same WAL file". A WAL file is
uploaded as one object, so it is either completely there or not there.
The tests in `tests/atomicity.rs` check this, including crashes at
different moments.

The order matters too: chunks are uploaded *before* the batch that refers
to them. So a file entry never points to a chunk that is not there yet.

## What happens on restore

```text
 object store                                     new, empty folder
 ────────────                                     ─────────────────
 db/<store>  ── scan all file/ entries ──┬──▶  small files: written right away
                                         ├──▶  symlinks: created at the end
                                         └──▶  big files: remembered
 chunks/<sha256> ── 8 downloads at a time ───▶  big files written front to back
                                                every chunk and file hash checked
                                                exec bits and mtimes set
                                                .lifeboat/ written last
```

Restore only reads: it never changes the store and never fences anybody.
The first commit in the restored folder is the moment it takes over as the
writer.

## What is lost if the machine dies mid-commit

- **Everything committed before is safe.** A commit that returned
  successfully is in object storage.
- **The commit that was running is all or nothing.**
  - If the machine died while finding changes or uploading chunks, no part
    of the commit is visible. Chunks that were already uploaded stay in
    `chunks/`, unused; the next attempt finds them and does not upload
    them again.
  - If it died while writing the batch, the batch is either fully there or
    not there at all.
  - If it died right after the batch was written but before `commit`
    could report success, the commit *is* there. `lifeboat log` shows it.
    The next `lifeboat commit` notices this and continues normally.
- **Changes made after the last commit are lost**, because they only
  existed on the dead disk. That is why the agent commits right after
  every important step.

If `lifeboat commit` fails for any other reason (network, for example),
it is always safe to run it again.

## Bucket layout

For the store URL `s3://my-bucket/lifeboat/agent-42`:

```text
my-bucket/
└── lifeboat/                    the root: bucket + prefix
    ├── db/
    │   ├── agent-42/            SlateDB database of the store "agent-42"
    │   │   ├── manifest/        which files make up the database right now
    │   │   ├── wal/             write-ahead log: the newest writes
    │   │   ├── compacted/       sorted tables (SSTs) with older data
    │   │   └── compactions/     SlateDB's compaction bookkeeping
    │   └── agent-43/            another store with the same root
    └── chunks/
        ├── 3f2a…e9              one piece (up to 8 MiB) of a big file,
        └── …                    named by the SHA-256 of its bytes
```

Inside the database, lifeboat uses these keys:

| Key | Value |
|-----|-------|
| `meta` | format version, chunk size, inline limit (JSON) |
| `head` | number of the latest commit (JSON) |
| `commit/00000000000000000042` | the commit record: number, time, message, added, modified, deleted (JSON) |
| `file/<path>` | the file entry: `LB1`, one line of JSON, then the inline bytes |

## Costs

Object stores charge per request and per stored gigabyte. lifeboat keeps
the number of requests small:

- **Many small files do not mean many requests.** Small files travel
  inside the commit's single write batch. We measured (with a counting
  test store): a commit of one small file and a commit of 1,000 small
  files both took about 10 writes (PUT), 40 reads (GET) and 2 listings.
- **Big files cost one upload per new 8 MiB chunk**, plus one cheap
  existence check (HEAD) per chunk. Unchanged chunks are never uploaded
  again.
- **An idle agent costs nothing.** lifeboat opens the store at the start
  of each commit and closes it at the end. Nothing runs in between.
- **Housekeeping runs inside commits.** Every 4th to 8th commit, SlateDB
  merges its small table files (compaction); that commit takes a few
  hundred milliseconds longer and about twice the requests. Every 50th
  commit also deletes SlateDB files that no longer hold current data. To
  protect readers that are still busy, files are only deleted after a
  safety delay of 5 to 15 minutes, so a store always carries the leftovers
  of its last few minutes of commits.
- **Nothing to commit costs nothing:** the store is not even opened.

Speed: with a store on the local disk (`file://`), a commit of a small
file takes about 25 ms, and about 400 ms when a compaction runs. With S3 or
Tigris each request travels over the network, so expect a few hundred
milliseconds per commit (not measured yet).

## How nchat uses it

nchat writes every side effect as a numbered event file, then commits
before it moves on:

```sh
# nchat appends an event ...
echo '{:event :sent-email :id "m-123"}' > events/0000123.edn
# ... and makes it durable before doing anything else.
lifeboat commit --json -m "event 123" events/0000123.edn
```

- Exit code `0`: the event is in object storage. Continue.
- Exit code `3` (`"kind": "fenced"`): another machine took over this
  agent. Stop this agent process; it must not do more side effects.
- Exit code `1`: something else failed; the JSON `kind` says what. For
  network trouble (`object_store`, `db`) simply retry: running a commit
  again is always safe.

Giving the event file's path makes the commit look at that one file only,
which is the fastest. A plain `lifeboat commit` saves everything that
changed in the folder; it is also fast, because unchanged files are
recognised by size and time without reading them. A good pattern is a
path commit after each event plus a full commit now and then (for example
when a task finishes).

lifeboat knows nothing special about events. They are files like any
other; the numbering is nchat's convention.

On a new machine, nchat's start script runs `lifeboat restore <url>
<dir>` when the folder is missing, then starts the agent.

## Command reference

```text
lifeboat [--json] init <store-url>
lifeboat [--json] status
lifeboat [--json] commit [-m <message>] [paths...]
lifeboat [--json] log [--store <store-url>] [-n <limit>]
lifeboat [--json] restore <store-url> <dir>
lifeboat [--json] checkpoint <name>
lifeboat [--json] clone <src-url> <dst-url> --checkpoint <name>
```

`status`, `commit`, `checkpoint` and `log` work in the current folder or
any folder below it (like git, lifeboat looks upwards for `.lifeboat/`).
Paths given to `commit` are relative to the current directory.

`--json` output, one line each:

```json
init:       {"store":"…","folder":"/agent/work","created":true,"commit":0,"files":0}
status:     {"store":"…","commit":3,"added":["a.txt"],"modified":[],"deleted":[]}
commit:     {"committed":true,
             "commit":{"number":4,"time":"2026-11-29T10:00:00.123Z","message":"…",
                       "added":["a.txt"],"modified":[],"deleted":[]},
             "inline_files":1,"chunked_files":0,
             "chunks_uploaded":0,"chunks_reused":0,"bytes_uploaded":0}
            (nothing to commit: "committed":false, "commit":null)
log:        {"commits":[{"number":4,"time":"…","message":"…","added":[…],"modified":[…],"deleted":[…]}, …]}
restore:    {"store":"…","folder":"…","commit":4,"files":12,"bytes":2147483648,"chunks_downloaded":256}
checkpoint: {"name":"golden-v1","id":"<uuid>","commit":4}
clone:      {"source":"…","destination":"…","checkpoint":"golden-v1","commit":4}
error:      {"error":{"kind":"fenced","message":"another machine took over this store; …"}}
```

Exit codes: `0` success, `1` error, `2` wrong usage, `3` another machine
took over the store. Error kinds: `fenced`, `not_a_folder`,
`store_not_found`, `store_exists`, `bad_url`, `stale_folder`,
`target_not_empty`, `checkpoint_exists`, `checkpoint_not_found`,
`invalid`, `corrupt`, `io`, `db`, `object_store`.

### Object store settings

For `s3://` URLs, lifeboat reads the standard AWS environment variables:

| Variable | Example |
|----------|---------|
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | your keys |
| `AWS_REGION` | `auto` for Tigris, `eu-central-1` for AWS |
| `AWS_ENDPOINT_URL` | `https://t3.storage.dev` for Tigris; leave unset for AWS |

The service must support conditional writes ("put if absent"). AWS S3 and
Tigris do. SlateDB relies on them for fencing.

## Limits and non-goals

What lifeboat does not do in version 1, on purpose:

- **No branches, merges, diffs, staging area or network protocol.** One
  folder, one store, one line of commits.
- **No restoring of older commits.** A restore always gives the latest
  commit. To keep an older state, make a checkpoint and later clone it.
  `log` shows what changed in each commit, but old versions of a file's
  content are not kept (except inside checkpoints).
- **No garbage collection of chunks.** Chunks are never deleted, even when
  no file uses them anymore (for example the old last chunk of an appended
  video, or chunks of a failed commit). Deleting a chunk is only safe when
  no file entry in *any* store or checkpoint under the same root refers to
  it, and clones share chunks across stores. Finding that out needs a
  careful "mark and sweep" over all of them, which is planned for later.
  Until then, old chunks cost storage, but never correctness.
- **No deleting of checkpoints** from the CLI yet.
- **One writer at a time.** By design. A second machine that starts
  committing fences out the first.

Smaller limits:

- File names must be valid UTF-8.
- Only the exec bit is kept, not owners, other permissions, extended
  attributes or hard links (hard-linked files become separate copies).
  Sockets, pipes and device files are skipped. Symbolic links are stored
  as links; their targets are not followed.
- A commit keeps its changed small files in memory until they are
  written. A very first commit of a folder with gigabytes of small files
  needs that much memory.
- If a big file changes while it is being committed, the commit fails
  with a clear message. Run it again.
- `status` compares with what this folder last knew. It does not ask the
  store, so it works offline.

## Building

### With Nix

```sh
nix build            # builds ./result/bin/lifeboat
nix develop          # a shell with rustc, cargo, clippy and rustfmt
```

(If flakes are not enabled on your machine, add
`--extra-experimental-features 'nix-command flakes'`.)

In a NixOS configuration that uses flakes:

```nix
inputs.lifeboat.url = "github:<owner>/lifeboat";
# ...
environment.systemPackages = [ inputs.lifeboat.packages.${pkgs.system}.default ];
```

### With cargo

You need a recent stable Rust (tested with 1.99) and a C compiler (the TLS
library for S3 contains C code).

```sh
cargo build --release        # the binary is target/release/lifeboat
cargo test                   # runs all tests; no cloud account needed
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

The tests use temporary folders (`file://`) and in-memory stores
(`memory://`). They never talk to a real cloud.

## How the code is organised

You do not need to read Rust to follow this. A few words that appear in
the code: a *module* is one file; `async` means the code can wait for the
network without blocking; `Result` is either a success value or an error.

| File | What it does |
|------|--------------|
| `src/main.rs` | The `lifeboat` command: reads the arguments, calls the library, prints text or JSON. |
| `src/lib.rs` | The front door of the library: lists what other programs can use. |
| `src/folder.rs` | A working folder connected to a store: `init`, `status`, `commit`, `checkpoint`. The commit steps above live here. |
| `src/restore.rs` | Rebuilding a folder from a store. |
| `src/scan.rs` | Walking the folder and finding what changed (size, time, hashes). |
| `src/chunks.rs` | Uploading and downloading big-file chunks. |
| `src/store.rs` | Everything that talks to SlateDB: opening for writing or reading, the atomic write, log, checkpoints, clones, cleanup. |
| `src/format.rs` | How entries and commit records are stored: keys, values, sizes. |
| `src/location.rs` | Understanding store URLs and connecting to S3, local folders or memory. |
| `src/local.rs` | The `.lifeboat/` folder: config and cache. |
| `src/rules.rs` | The ignore list. |
| `src/error.rs` | All error messages. |
| `tests/lifeboat.rs` | The stories: disk failure, chunks and dedupe, ignore list, deletions, two writers, checkpoint and clone, crash before the batch, lost cache. |
| `tests/atomicity.rs` | Checks SlateDB's all-or-nothing write batches directly, including simulated crashes. |
| `tests/cli.rs` | Runs the real `lifeboat` binary and checks every `--json` output and exit code. |
| `flake.nix` | Nix build and dev shell. |

## License

MIT, see [LICENSE](LICENSE). Copyright (c) 2026 Max Weber.
