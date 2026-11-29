# lifeboat

**Git for AI agents with big files.** lifeboat keeps an agent's working
folder safe in object storage (S3, Tigris, or a plain local folder). When
a disk or a whole machine dies, a new machine gets the folder back, and the
agent carries on.

It is a small Rust library and one command-line tool, `lifeboat`. It is
built directly on [SlateDB](https://slatedb.io) 0.18.1, a database that
stores everything in object storage.

New here? [How lifeboat stores a folder](docs/how-lifeboat-stores-a-folder.md)
walks through three commits of an example agent and shows every key and
value lifeboat writes.

- [Why](#why)
- [Quick start](#quick-start)
- [The disk-failure walkthrough](#the-disk-failure-walkthrough)
- [Concepts](#concepts)
- [Every version is kept](#every-version-is-kept)
- [Undo an agent's bad commit](#undo-an-agents-bad-commit)
- [Who can change a store](#who-can-change-a-store)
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
lifeboat init s3://my-bucket/lifeboat/agent-42   # connect this folder to a new store
lifeboat status                                  # what changed since the last commit?
lifeboat commit -m "sent the welcome email"      # save it; returns when it is durable
lifeboat log                                     # list commits, newest first
lifeboat log notes.md                            # the commits that changed notes.md
lifeboat cat notes.md --commit 3                 # notes.md as it was at commit 3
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

A store is one SlateDB database (for the commits, the small files and an
index of every file version) plus a shared area for big-file pieces
("chunks"). All stores with the same root share that chunk area.

Supported URLs:

| URL | Meaning |
|-----|---------|
| `s3://bucket/[prefix/]name` | Any S3-compatible service. Credentials and endpoint come from the usual `AWS_*` environment variables (see [below](#object-store-settings)). |
| `file:///absolute/path/[prefix/]name` | A local folder acts as the bucket. Good for trying things out and for tests. |
| `memory://[prefix/]name` | Lives in the memory of one process. Only for tests. |

### Commit

A **commit** saves the changes of the folder to the store, in one step:
either all of the commit becomes visible, or none of it. Every commit gets
the next number (1, 2, 3, ...), a time, a message, the id of the folder
that made it, and the lists of added, modified and deleted paths. When
`lifeboat commit` returns successfully, the commit is durable in object
storage.

You can commit everything (`lifeboat commit`) or only some files or
folders (`lifeboat commit events/0000123.edn`).

The commits are also the folder's history: the store keeps every version
of every file, so any commit can be looked at again later (see
[Every version is kept](#every-version-is-kept)).

### Commit chain and head

Each commit is stored as a small **commit object**: its number, time,
message, the folder that made it, its changes, and the name of the
commit before it (its **parent**). A commit's name is the SHA-256 of its
stored bytes, a 64-character fingerprint like `747f77…d328`.

The commits form a **chain**: the newest one names its parent, which
names its parent, back to commit 1. The store's **head** holds the name
of the newest commit, and nothing else.

Because every name is a hash of the content, the head pins the whole
history. Each commit object holds the hashes of its files' contents and
the hash of its parent. If anyone changed one byte of an old file or an
old commit, its hash would no longer match, and neither would every
commit after it, up to the head. So if you note the head somewhere else
(for example in the agent's own log), the commits and contents can later
be checked against it by walking the chain (there is no command for
that yet). Everyday reads do not walk the chain: they go through two
indexes that are not covered by the head (see
[Who can change a store](#who-can-change-a-store)). This is the same idea
as git, without directory trees. A commit lists only what changed.

### File entry

For every file a commit adds or changes, it records a small **file
entry**:

- the path, relative to the folder (for example `events/0000123.edn`);
- the size in bytes;
- the permission bits (read, write, execute for user, group and others);
- the last modification time;
- the SHA-256 hash of the whole file (a fingerprint of its content);
- for a symbolic link, the link's target instead of a hash.

The entry holds no file bytes. The content is stored separately, under
its hash (see below), so the same content is stored only once, however
many files or versions have it. For a deleted file, the commit records
only its path. Empty folders are not stored.

### Small files and big files

- **Small files** (up to 256 KiB) go into the SlateDB database as a
  **blob**: the raw bytes under the key `blob/<sha256 of the bytes>`. That
  is the same hash `sha256sum` prints for the file. SlateDB packs many
  such values into one table file (an "SST"), so 1,000 small files do not
  become 1,000 objects or 1,000 requests. One commit carries at most
  64 MiB of small files; if it has more, lifeboat stores the rest like big
  files (one chunk each), so a single commit never turns into a huge
  object.
- **Big files** (over 256 KiB) are cut into pieces of 8 MiB, called
  **chunks**. Each chunk is uploaded as its own object, named after the
  SHA-256 of its bytes, for example `chunks/3f2a...e9`. The list of a
  file's chunks (their hashes and sizes, in order) is its **chunk list**,
  stored in the database under `chunklist/<sha256 of the whole file>`.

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

Each folder remembers the epoch it last used (in `.lifeboat/config.json`).
A commit goes ahead only if nobody else opened the store since this
folder last did. If somebody did, it fails with exit code 3:

> another machine took over this store; this folder can no longer commit to it

The folder also remembers the name (SHA-256) of the newest commit it
knows. Every commit object carries a new random **token**, so no two
commits ever have the same name, even when two copies of a folder commit
the same change. Two cases are recognised as "nobody else wrote", so the
folder carries on:

- The folder's own previous run claimed the next epoch but died before
  it could write that down. (It notes the epoch it is about to claim
  *before* opening the store.)
- The store's head is exactly the commit this folder knows (or the
  commit it was writing when it stopped; it notes that commit's name
  before writing). Then whoever opened the store since has not committed
  anything, and taking over loses nothing.

So after machine B restored and committed, a confused machine A can no
longer write. Until one of them commits, either may take over; the first
to commit wins, the other is then refused, and the store never mixes the
two. Stop the old machine before you restore elsewhere.

**Never copy a connected folder** (with `cp -a`, a VM or volume fork, or
by rolling a disk back to a snapshot). A copy shares the folder's
identity. Once one copy commits, the other is refused with exit code 3,
`fenced`: the head is a commit it does not know. Only one copy can
continue. (A copy taken in the middle of a commit also knows that
commit; then the first copy to commit after it wins.) After a fork or a
snapshot rollback, `restore` into a new folder instead.

The error kind `stale_folder` only shows up in a narrow race: a folder
that was restored while another machine was in the middle of a commit
knows the right writer epoch but not that newest commit.

A fenced folder cannot be re-attached in place. To continue from the
newest commit, restore the store into a new folder (and copy over any
local changes you still need by hand).

### Checkpoint and clone

A **checkpoint** gives the current state of a store a name, for example
`golden-v1`. SlateDB keeps the data of a checkpoint even when the store
moves on.

A **clone** is a new, writable store made from a checkpoint of another
store. It starts with exactly the files of the checkpoint, and with their
history up to the checkpoint, and then goes its own way. A clone copies
nothing up front: it shares the source's database files and chunks. That
is why the source and the clone must have the same root (same bucket and
prefix).

A clone keeps reading the source store's files **forever**. Never delete
a store that has clones, or its checkpoints.

Two uses:

- **Hiring:** set up a "golden" agent once, checkpoint it, and clone it
  for every new agent.
- **Forking:** try something risky on a copy of an agent.

Always copy agents this way: `clone` the store, then `restore` the clone
into a fresh folder. Never copy the golden agent's folder (or its VM
disk) itself; see [fencing](#single-writer-and-fencing).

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
- lifeboat's own hidden temporary files, `.*.lifeboat-cat-*` and
  `.*.lifeboat-restore-*` (anywhere), built in; normally they live in
  `.lifeboat/tmp/`, but a leftover must never be committed;
- every `.lifeboat/` folder, always, also a nested one (so a connected
  folder inside another one keeps its identity out of the outer store).

The `.lifeboatignore` file itself is stored, so a restore brings the rules
back. A file that is already stored and later becomes ignored is removed
from the store by the next commit.

### Skipped files

A file whose name is not valid UTF-8, or that lifeboat cannot read (no
permission, or inside a folder it cannot open), is **skipped**: it is left
out, listed under `skipped` in the output, and the commit of everything
else goes ahead (exit code 0). One odd file never stops the rest from
being saved. A file that was stored earlier and then became unreadable
keeps its stored version.

### Local state

Inside the folder, lifeboat keeps a small `.lifeboat/` folder:

- `config.json`: the store URL, the folder's writer id, its writer epoch,
  the name of the newest commit it knows, and the store's storage format
  once lifeboat has checked it. This is the folder's identity. It is
  written safely (flushed to disk) and never rebuilt.
- `state.json`: a copy of the last known file entries and the latest
  commit number. It makes `status` and `commit` fast: a file whose size,
  times, inode and permissions did not change is not read again. (A file
  changed in the same instant as the last check is re-read anyway.)
- `lock`: every command holds it while it works, so two lifeboat
  commands in one folder never run at the same time. A second command
  **waits** for the first to finish (up to 10 minutes, then it gives up
  with the error kind `busy`).
- `tmp/`: where `cat --output` and `restore` build a file or folder that
  ends up inside this folder, so a commit never stores a half-written
  one. Whatever an interrupted command left there is removed by the next.

`.lifeboat/` is never committed. `state.json` is only a cache. It names
the commit it reflects; if that is not the commit `config.json` knows
(for example an old `state.json` next to a newer `config.json` after a
live copy or a restored backup), or if the file is lost or damaged,
lifeboat rebuilds it from the store and reads every file once. Because lifeboat then cannot tell a deleted file from one that never
came to this folder, commits refuse to delete stored files until a full
`lifeboat commit --force` (or a full commit that deletes nothing).
Commits of single paths keep that protection on.

## Every version is kept

The store keeps every version of every file. The commits are the history:

- **Deletes and overwrites can be undone.** When the agent deletes or
  rewrites a file and commits, the old version stays in the store. A new
  commit only adds.
- `lifeboat log <path>` lists the commits that changed one file: when,
  with which message, and whether the file was added, modified or
  deleted.
- `lifeboat cat <path> --commit N` prints a file as it was at commit N.
- `lifeboat restore <store-url> <dir> --commit N` rebuilds the whole
  folder as it was at commit N, as a plain copy (see
  [restoring an older commit](#restoring-an-older-commit)).

**Nothing is ever really deleted yet.** There is no way to purge a file's
history or to prune old versions, and unused chunks are never removed
(see [Limits](#limits-and-non-goals)). So a customer's request "delete my
video for good" cannot be fulfilled yet: the video stays in the store's
history until purging comes in a later version.

Every version costs storage; see [Costs](#costs).

**The store only adds.** A commit writes new keys and never changes an
existing one, with one exception: `head`, which moves to the new commit.
Content is named by its hash, so writing it again (for example when a
deleted file comes back with the same bytes) writes exactly the same
bytes. To find files quickly, every commit also adds two kinds of small
index entries: `number/…` (which commit has which number) and
`version/<path>…` (how one path looked after that commit, newest first).
Both follow from the chain alone. Walking from the head through the
parents gives exactly the same entries, so they could always be rebuilt
(there is no rebuild command yet). Restore, `cat` and `log` read them as
stored and do not check them against the chain.

Checkpoints are still useful: a checkpoint can be cloned into a new store
at any time, and the clone carries the whole history from before the
checkpoint.

## Undo an agent's bad commit

Say the agent broke `notes.md` in commit 8, and commit 7 was still good.
`lifeboat log notes.md` shows which commits changed the file.

For one file, write the old version over the broken one and commit as
usual. The undo is a new commit. The history keeps the broken version
too.

```sh
cd /agent/work
lifeboat cat notes.md --commit 7 --output notes.md
lifeboat commit -m "undo the broken notes from commit 8"
```

For many files, restore the whole folder as it was at commit 7 into a
temporary folder, copy back what you need, then commit as usual.

```sh
lifeboat restore s3://my-bucket/lifeboat/agent-42 /tmp/agent-at-7 --commit 7
cp -a /tmp/agent-at-7/skills/. /agent/work/skills/
cd /agent/work && lifeboat commit -m "skills: files as of commit 7"
```

`cp` only adds and overwrites: a file created in `skills/` after
commit 7 stays. `diff -rq /tmp/agent-at-7/skills /agent/work/skills`
lists such files ("Only in /agent/work/skills"); delete the ones you do
not want by hand before you commit. Do not mirror the whole folder with
a tool that deletes everything missing from the copy: the copy has no
`.lifeboat/` and no ignored folders such as `node_modules/`.

Never turn the old copy itself into the agent's folder: it is not
connected to the store, and the store's history has moved on.

## Who can change a store

Anyone who has the bucket keys can read and change **every store under
that root**, including the shared chunks and the history. Agents run
model-written code and may hold those keys, so treat one root as one
**trust domain**: use a separate root (bucket or prefix with its own
keys) per customer organisation.

lifeboat checks what it can, without paying for a full check on every
read. A chunk that exists with the wrong size is replaced on commit.
Restore and `cat` check the SHA-256 of every chunk and small file they
read, and of each commit object they load, so damaged or swapped
content is refused. But they find files through the `version/` and
`number/` indexes and trust those as stored. Someone with write access
to the bucket can change an index entry so that a restore returns an
older or different file, without changing `head`. They can also delete
data, or write a new chain and point `head` at it. The head and the
commit hashes pin the chain itself: a head noted outside the bucket
shows any change to the commits. A future `verify` command could check
the indexes against the chain; there is none yet.

## What happens on commit

```text
 working folder                                   object store
 ──────────────                                   ────────────
 0. Take .lifeboat/lock (wait if another command holds it)
 1. Find changes
    compare size, times, inode, permissions with .lifeboat/state.json
    read and hash only files that differ
    known files that are gone = deletions
    (nothing changed? stop here; no requests)
                    │
 2. Open the store for writing
    (fails if another machine took over)
                    │
 3. Upload big-file chunks ───── 8 MiB pieces ─────▶  chunks/<sha256>
    skip chunks that are already committed            (one object each)
    or already in the store
    wait until every chunk is uploaded
                    │
 4. One SlateDB write batch ───────────────────────▶  db/<store>/wal/…
      blob/<sha256>: new small-file contents          (one object)
      chunklist/<sha256>: new big files' chunk lists
      commit/<sha256>: the commit object
      number/<number>: points to the commit
      version/<path>: one entry per changed path
      head = the new commit's sha256
    (the commit's sha256 is noted in config.json first)
    wait until it is durable
                    │
 5. Update .lifeboat/state.json, close the store
                    │
    commit returns ✔
```

The new commit's number is the number of the store's newest commit plus
one, read from `commit/<head>`, never from the local cache. If the index
already has an entry `number/<that number>`, the store is damaged, and
the commit stops with the error kind `corrupt` instead of writing over
it.

Step 4 is what makes a commit all-or-nothing. SlateDB applies a write
batch atomically, so the new contents, the commit object and the index
entries appear together with the new `head`, or not at all. We checked
this in the SlateDB 0.18.1 source code: the whole batch is appended to
the write-ahead log under one lock, with one sequence number, and SlateDB
guarantees that "WAL entries within a single write batch are written
atomically to the same WAL file". A WAL file is uploaded as one object,
so it is either completely there or not there. The tests in
`tests/atomicity.rs` check this, including crashes at different moments,
and that everything a commit writes lands in the same write-ahead-log
file.

The order matters too: chunks are uploaded *before* the batch that refers
to them. So a file entry never points to a chunk that is not there yet.

## What happens on restore

```text
 object store                            new folder (see below)
 ────────────                            ──────────────────────
 db/<store>  head → commit number N
             version/ entries: one pass,
             newest entry ≤ N per path ───┬──▶  list of files, links, big files
             blob/<sha256> ── 16 at once ─┼──▶  small files written
             chunklist/<sha256> ──────────┘     (hash of every blob checked)
 chunks/<sha256> ── 8 downloads at a time ───▶  big files written front to back
                                                every chunk and file hash checked
                                                symlinks created at the end
                                                permissions and mtimes set
                                                .lifeboat/config.json written last
```

Restore is all or nothing, and **a folder counts as restored only when
`.lifeboat/config.json` exists.**

- If the target folder does not exist, restore writes into a hidden
  folder next to it (`.<name>.lifeboat-restore-…`) and renames it into
  place at the end. Hidden folders left by a killed restore are removed
  by the next restore. (When the target lies inside another connected
  folder, the hidden folder goes into that folder's `.lifeboat/tmp/`
  instead, and restore holds that folder's lock while it works.)
- If the target exists and is empty (for example a volume mounted at the
  agent folder, which cannot be renamed), restore writes straight into
  it, with a marker `.lifeboat/restoring` while it works. If that restore
  is interrupted, the next restore recognises the marker, clears the
  half-written files and starts again. (A folder holding only
  `.lifeboat/lock` counts as empty.) A second restore into the same
  folder waits for the first (folder lock) and then refuses, because the
  folder is no longer empty.

Each chunk download is tried up to 5 times, with growing pauses, before
restore gives up. Version 1 cannot resume: a restore that fails starts
over from the beginning next time.

Restore refuses stored paths that could escape the folder (`..`, absolute
paths) or that would touch `.lifeboat/`. It creates every file fresh and
never writes through a symbolic link.

Restore never changes the store's data and never fences anybody. The
first commit in the restored folder is the moment it takes over as the
writer.

A long read needs protection from SlateDB's cleanup. Cleanup (run by the
store's writer on every 50th commit) deletes a table file once no
manifest and no checkpoint refers to it and the file is older than 5
minutes, however long a reader has been using it. So `restore`, `log` and
`cat` hold their own **reader checkpoint** while they read: a small
entry in the store's manifest that SlateDB refreshes while the reader
runs and removes when it is done (if the reader is killed, the entry
expires after 10 minutes). lifeboat does its one long scan, over the
`version/` entries, right after opening; file contents are then read key
by key, each read protected by the current checkpoint.

### Restoring an older commit

`lifeboat restore <store-url> <dir> --commit N` rebuilds the folder as it
was at commit N. The result is a **plain copy**: it has no `.lifeboat/`
folder and is not connected to the store. A connected copy of an old
state would be a rolled-back folder, which lifeboat refuses with
`fenced` as soon as the real folder has committed again. Use the copy to look at old files or to copy
them back into the real folder, as shown in
[undo](#undo-an-agents-bad-commit).

It works like the normal restore, with N instead of the newest commit:
one pass over the `version/` entries, which are sorted by path and, for
each path, newest first. lifeboat skips (with a jump, not by reading)
the entries newer than N, takes the first one at N or older, skips the
path if that one says "deleted", and jumps to the next path. The entries
are small (no file bytes), so this pass reads every version's entry but
no old contents. Then it downloads only the contents of commit N.

Everything is written into a hidden folder and renamed to `<dir>` at the
end, so a failed restore leaves nothing behind. The hidden folder sits
next to `<dir>`, or in `.lifeboat/tmp/` when `<dir>` lies inside a
connected folder. Because of the rename:

- `<dir>` must not exist yet, or be an empty folder that is not a mount
  point. An empty `<dir>` is replaced by a new folder.
- The folder above `<dir>` must be writable.
- If your shell is inside an empty `<dir>`, it still points to the old,
  now deleted folder afterwards; `cd` into `<dir>` again.

The same checks apply as for a normal restore: no paths that escape the
folder or touch `.lifeboat/`, files created fresh, links created last,
every hash checked, chunk downloads retried.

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
    The next `lifeboat commit` recognises it by the commit name (SHA-256)
    it noted before writing, and continues normally.
  - If it died right after claiming the store, the next commit recognises
    its own claim and continues (see [fencing](#single-writer-and-fencing)).
- **Changes made after the last commit are lost**, because they only
  existed on the dead disk. That is why the agent commits right after
  every important step.

Running a commit again is always safe. If the first attempt actually made
it, the retry exits with code 0 and `"committed": false`: that means "the
changes are already durable, nothing left to do".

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
| `meta` | format version (2), chunk size, inline limit (JSON); written once |
| `head` | the newest commit's SHA-256, as 64 hex characters; the **only key that is ever replaced** |
| `commit/<sha256>` | the commit object (JSON, see below); the key is the SHA-256 of exactly these bytes |
| `number/18446744073709551573` | the SHA-256 of commit 42 |
| `version/<path>␀18446744073709551573` | how `<path>` looked after commit 42 (JSON, see below) |
| `blob/<sha256>` | a small file's bytes; the key is their SHA-256 |
| `chunklist/<sha256>` | a big file's chunks: `{"chunks":[{"sha256":"…","size":8388608},…]}`; the key is the SHA-256 of the whole file |

The numbers in `number/` and `version/` keys are **inverted**: commit 42
is stored as 18446744073709551615 − 42 (the largest 64-bit number minus
42), with 20 digits. So the newest commit sorts first, and `log` and
`log <path>` read the newest entries without touching older ones. In the
`version/` keys, `␀` stands for the byte zero. Unix file names cannot
contain it, so it cleanly ends the path, and it sorts before every other
byte, so all versions of one path sit together.

A commit object is one line of JSON, fields in this order, no spaces:

```json
{"number":42,"parent":"<sha256 of commit 41, null for commit 1>","time":"2026-11-29T10:00:00.123Z",
 "message":"…","writer":"vm-7-3f9a0c1e5b7d2a46","token":"<16 random hex>",
 "added":[{"path":"a.txt","kind":"blob","sha256":"…","size":12,"mode":420,"mtime_ns":…}],
 "modified":[{"path":"video.mp4","kind":"chunks","sha256":"…","size":2147483648,"mode":420,"mtime_ns":…},
             {"path":"latest","kind":"symlink","target":"a.txt","mode":0,"mtime_ns":…}],
 "deleted":["old.txt"]}
```

(Shown on several lines here; stored as one.) Each list is sorted by
path. `kind` says where the content is: `blob` (small file, in
`blob/<sha256>`), `chunks` (big file, in `chunklist/<sha256>`) or
`symlink` (the target is right there). `mode` is the permission bits as
a number (420 is octal 644), `mtime_ns` the modification time in
nanoseconds since 1970. The bytes are hashed as stored, so a commit's
bytes never change; readers check the hash, then read the JSON.

A `version/` entry is the same description of the path plus the commit
number, for example
`{"kind":"blob","sha256":"…","size":12,"mode":420,"mtime_ns":…,"commit":42}`,
or `{"kind":"deleted","commit":42}` when commit 42 deleted the path.

lifeboat only opens stores with format 2. A store from an earlier version
(format 1, which kept only the latest version of each file) is refused
with the error kind `unsupported_format`; there is no upgrade.

## Costs

Object stores charge per request and per stored gigabyte. lifeboat keeps
the number of requests small:

- **Many small files do not mean many requests.** Small files travel
  inside the commit's single write batch. We measured with a counting
  test store (`tests/requests.rs`, in memory, so no network). A commit
  of one small file took (median of 24) 10 writes (PUT), 54 reads (45 GET
  and 9 HEAD) and 2 listings. Without history it was 10 PUT, 31 GET and
  9 HEAD. The difference is two safety reads: the newest commit (about
  2 GET), which gives the new commit its number, and a check that this
  number is still free in the index (from 0 up to about 16 GET, more the
  more table files have piled up since the last compaction). Six commits
  that each changed 1,000 small files took between 9 and 22 PUT and
  between 48 and 98 GET; the higher numbers are commits during which a
  compaction ran (see below). At S3 list prices a small commit costs
  roughly **$0.08 per 1,000 commits** (approximate; storage is extra).
- **Every version costs storage.** Each distinct file content is stored
  once, however many files or versions share it. But every new version
  adds its content, and nothing is removed: storage grows with every
  version. For example, a 200 KiB file rewritten 10,000 times keeps about
  2 GB of history, about $0.04 per month on Tigris at $0.02 per GB-month.
  A new version of a big file adds only its new chunks and a short chunk
  list. Each commit also adds a few hundred bytes of commit object and
  index entries per changed path.
- **History makes housekeeping copy more.** SlateDB's compaction (see
  below) merges table files, and with history the table files keep
  growing, so each merge copies more bytes. The number of requests stays
  flat, but the bytes per commit grow. We measured 300 commits that each
  rewrote a 200 KiB file plus one small event file: about 13 PUT and 50
  GET per commit both with and without history. Uploaded bytes per
  commit, averaged over 50 commits: without history about 0.5 MB
  throughout; with history 0.8 MB for commits 1 to 50, then between 1.0
  and 1.9 MB for commits 51 to 300 (by then 60 MB of history). Downloads
  grew the same way. A commit that triggers a large merge also takes
  longer.
- **Restores read more as the history grows.** The `version/` entries
  are small, so finding the files of a commit reads no old contents. But
  small files are read from table blocks, and old versions of small files
  sit in the same blocks as the current ones. So a restore downloads old
  contents along with the ones it needs; in the worst case about one
  table block (up to 256 KiB) per restored small file. Measured: a
  restore of 51 small files took 39 GET and 193 KiB when one of them
  (20 KiB) had 10 earlier versions, and 160 GET and 1.6 MiB when it had
  400. Without any history, many tiny files share a block: restoring
  1,024 tiny files took about 70 GET (the version without history: 263).
  These commands also add and remove their reader checkpoint (2 writes).
  `log -n 1 <path>` took 20 to 40 GET, whether the file had 10 or 200
  versions; most of that opens the reader.
- **Big files cost one upload per new 8 MiB chunk.** Chunks that a
  committed file already uses are known and not checked again; other
  chunks cost one cheap existence check (HEAD) first.
- **An idle agent costs nothing.** lifeboat opens the store at the start
  of each commit and closes it at the end. Nothing runs in between.
- **Nothing to commit costs nothing:** the store is not even opened.
- **Housekeeping runs inside commits.** Every 4th to 8th commit, SlateDB
  merges its small table files (compaction); that commit takes a few
  hundred milliseconds longer and about twice the requests. On commits
  number 50, 100, 150 and so on, lifeboat also runs SlateDB's cleanup,
  which deletes SlateDB files that no longer hold current data. Such
  files stay until the next cleanup run, and at least 5 minutes after
  they were created. Long reads protect the files they use with a reader
  checkpoint (see [restore](#what-happens-on-restore)).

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

- Exit code `0`: the event is in object storage. Continue. (Also with
  `"committed": false`: then there was nothing new to save, for example
  because an earlier attempt already saved it.)
- Exit code `3` (`"kind": "fenced"`): another machine took over this
  agent. Stop this agent process; it must not do more side effects.
- Exit code `1`: something else failed; the JSON `kind` says what. For
  `unavailable` or `object_store` (network trouble) simply retry: a
  commit gives up instead of hanging (see the timeouts
  [below](#object-store-settings)), and running it again is always safe.

Giving the event file's path makes the commit look at that one file only,
which is the fastest. A plain `lifeboat commit` saves everything that
changed in the folder; it is also fast, because unchanged files are
recognised without reading them. A good pattern is a path commit after
each event plus a full commit now and then (for example when a task
finishes). If both run at the same time, the second simply waits for the
first.

lifeboat knows nothing special about events. They are files like any
other; the numbering is nchat's convention.

On a new machine, nchat's start script runs `lifeboat restore <url>
<dir>` when `<dir>/.lifeboat/config.json` is missing, then starts the
agent.

## Command reference

```text
lifeboat [--json] init <store-url>
lifeboat [--json] status
lifeboat [--json] commit [-m <message>] [--force] [paths...]
lifeboat [--json] log [--store <store-url>] [-n <limit>] [<path>]
lifeboat [--json] cat [--store <store-url>] [--commit <N>] [--output <file>] <path>
lifeboat [--json] restore <store-url> <dir> [--commit <N>]
lifeboat [--json] checkpoint <name>
lifeboat [--json] clone <src-url> <dst-url> --checkpoint <name>
```

`init` creates a new store, or attaches the folder to an existing store
without files. It refuses a store that already holds files: use `restore`
for that.

`status`, `commit`, `checkpoint`, `log` and `cat` work in the current
folder or any folder below it (like git, lifeboat looks upwards for
`.lifeboat/`). Paths given to `commit`, `log` and `cat` are relative to
the current directory; with `--store` (no folder needed), paths count
from the top of the folder. `--force` allows deleting stored files right
after the local cache was rebuilt.

`log` lists commits, newest first, each with its name (SHA-256). `log
<path>` lists the commits that changed that file, newest first: added,
modified or deleted, with size and SHA-256. A folder path is refused
(only files are stored). `-n 0` prints nothing.

`cat <path>` prints the file as it was at commit N (default: the latest
commit) to standard output, or writes it to `--output <file>`. The output
file is replaced all at once when it is complete and checked, and gets
the stored permission bits. For a symbolic link, `cat` prints the link's
target; with `--output` it creates the link. When the output file lies
inside a connected folder, `cat` builds it in that folder's
`.lifeboat/tmp/` and holds the folder lock until it is in place, so a
commit never sees a half-written file. With `--json`, `--output` is
required (standard output carries the JSON); without it, `cat` stops
with exit code 2 and the kind `usage`. A path that was deleted or did
not exist yet at commit N fails with the kind `file_not_found`; a commit
the store does not have fails with `commit_not_found`.

`restore --commit N` writes a plain copy of commit N, without
`.lifeboat/` (see [restoring an older commit](#restoring-an-older-commit)).

`--json` output, one line each:

```json
init:       {"store":"…","folder":"/agent/work","created":true,"commit":0,"files":0}
status:     {"store":"…","commit":3,"added":["a.txt"],"modified":[],"deleted":[],
             "skipped":[{"path_lossy":"caf�.txt","reason":"the name is not valid UTF-8"}]}
commit:     {"committed":true,
             "commit":{"number":4,"sha":"747f77…d328","time":"2026-11-29T10:00:00.123Z",
                       "message":"…","writer":"vm-7-3f9a0c1e5b7d2a46",
                       "added":["a.txt"],"modified":[],"deleted":[]},
             "inline_files":1,"chunked_files":0,
             "chunks_uploaded":0,"chunks_reused":0,"bytes_uploaded":0,"skipped":[]}
            (nothing to commit: "committed":false, "commit":null)
log:        {"commits":[{"number":4,"sha":"…","time":"…","message":"…","writer":"…",
                         "added":[…],"modified":[…],"deleted":[…]}, …]}
log <path>: {"path":"notes.md","versions":[{"number":4,"time":"…","message":"…","change":"deleted","size":null,"sha256":null},
                                           {"number":2,"time":"…","message":"…","change":"modified","size":512,"sha256":"…"}, …]}
cat:        {"path":"notes.md","commit":3,"changed_in":2,"size":512,"sha256":"…","symlink":false,"output":"/agent/work/notes.md"}
restore:    {"store":"…","folder":"…","commit":4,"files":12,"bytes":2147483648,"chunks_downloaded":256}
            (restore --commit N: the same fields; "commit" is N)
checkpoint: {"name":"golden-v1","id":"<uuid>","commit":4}
clone:      {"source":"…","destination":"…","checkpoint":"golden-v1","commit":4}
error:      {"error":{"kind":"fenced","message":"another machine took over this store; …"}}
```

Exit codes: `0` success, `1` error, `2` wrong usage, `3` another machine
took over the store. (Unknown commands and options are reported as
plain text, not JSON.) Error kinds: `fenced`, `busy`, `unavailable`,
`object_store`, `not_a_folder`, `store_not_found`, `store_exists`,
`store_not_empty`, `already_connected`, `deletions_need_force`, `bad_url`,
`stale_folder`, `target_not_empty`, `checkpoint_exists`,
`checkpoint_not_found`, `unsupported_format`, `commit_not_found`,
`file_not_found`, `usage`, `invalid`, `corrupt`, `io`, `db`.

### Object store settings

For `s3://` URLs, lifeboat reads the standard AWS environment variables:

| Variable | Example |
|----------|---------|
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | your keys |
| `AWS_REGION` | `auto` for Tigris, `eu-central-1` for AWS |
| `AWS_ENDPOINT_URL` | `https://t3.storage.dev` for Tigris; leave unset for AWS |
| `AWS_TIMEOUT`, `AWS_CONNECT_TIMEOUT` | optional; defaults `120s` per request, `5s` to connect |

A failed request is retried 3 times within 30 seconds. After that the
command stops with the error kind `unavailable` (exit code 1) instead of
waiting forever. A refused or unanswered connection fails within about
30 seconds (measured: under a second for a refused one, about 20 seconds
for an address that never answers). A server that accepts the request but
then stalls can take up to the 120-second request timeout.

The service must support conditional writes: "put if absent"
(`If-None-Match`), which SlateDB needs for fencing, and "replace if
unchanged" (`If-Match`), which SlateDB's cleanup uses. AWS S3 and Tigris
support both.

## Limits and non-goals

What lifeboat does not do in version 1, on purpose:

- **No branches, merges, diffs, staging area or network protocol.** One
  folder, one store, one line of commits.
- **No prune and no purge.** Every version of every file stays forever.
  There is no way yet to drop old versions, called pruning, or to remove
  a file with its whole history, called purging. So nothing is ever
  really deleted. Both come later.
- **No rebuild or verify command.** The `number/` and `version/` indexes
  could be rebuilt from the commit chain, and the chain could be checked
  against a head noted elsewhere, but there is no command for either yet.
- **No garbage collection of chunks.** Chunks are never deleted, even when
  no file uses them anymore (for example the old last chunk of an appended
  video, or chunks of a failed commit). Deleting a chunk is only safe when
  no file entry in *any* store or checkpoint under the same root refers to
  it, and clones share chunks across stores. Finding that out needs a
  careful "mark and sweep" over all of them, which is planned for later.
  Until then, old chunks cost storage, but never correctness.
- **No deleting of checkpoints** from the CLI yet.
- **One writer at a time.** By design.

Smaller limits:

- Owners, extended attributes and hard links are not kept (hard-linked
  files become separate copies). Sockets, pipes and device files are
  skipped silently. Symbolic links are stored as links; their targets are
  not followed.
- Files with names that are not valid UTF-8 cannot be stored (they are
  skipped and listed).
- If a big file changes while it is being committed, the commit fails
  with a clear message. Run it again.
- `status` compares with what this folder last knew. It does not ask the
  store, so it works offline.
- Never copy a connected folder (see [fencing](#single-writer-and-fencing)).
  Use `clone` and `restore` to make another copy.
- Restore cannot resume an interrupted download; it starts over.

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
inputs.lifeboat.url = "github:maxweber/lifeboat";
# ...
environment.systemPackages = [ inputs.lifeboat.packages.${pkgs.system}.default ];
```

### With cargo

You need Rust 1.91 or newer (tested with 1.99) and a C compiler (the TLS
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

A *module* is one Rust file; `async` code can wait for the network
without blocking.

| File | What it does |
|------|--------------|
| `src/main.rs` | The `lifeboat` command: arguments in, text or JSON out. |
| `src/folder.rs` | `init`, `status`, `commit`, `checkpoint`; the commit steps and the writer claim live here. |
| `src/restore.rs` | Rebuilding a folder from a store (latest commit, or an older one as a plain copy). |
| `src/history.rs` | `log <path>` and `cat`: reading older versions of a file. |
| `src/scan.rs` | Finding what changed in the folder. |
| `src/chunks.rs` | Uploading and downloading big-file chunks. |
| `src/store.rs` | Everything that talks to SlateDB. |
| `src/cache.rs` | A small in-memory cache that saves requests while reading. |
| `src/format.rs` | Keys and values in the database. |
| `src/location.rs`, `src/failfast.rs` | Store URLs, S3 settings, giving up on unreachable stores. |
| `src/local.rs`, `src/rules.rs`, `src/error.rs` | `.lifeboat/` (config, cache, lock), the ignore list, error messages. |
| `tests/` | `lifeboat.rs`: the stories; `history.rs`: every version kept, `log <path>`, `cat`, `restore --commit`, clones, storage format; `chain.rs`: the commit chain, add-only writes, indexes, `log` cost; `temp_files.rs`: no half-written temporary files; `model.rs`: random histories checked against restore, `cat` and `log`; `regressions.rs`, `regressions_round2.rs`, `regressions_round3.rs`: one test per review finding; `atomicity.rs`: SlateDB's all-or-nothing batches; `cli.rs`: the real binary and its JSON; `requests.rs`: requests per commit and per restore. |

## License

MIT, see [LICENSE](LICENSE). Copyright (c) 2026 Max Weber.
