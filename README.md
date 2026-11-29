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
the next number (1, 2, 3, ...), a time, a message, the id of the folder
that made it, and the lists of added, modified and deleted paths. When
`lifeboat commit` returns successfully, the commit is durable in object
storage.

You can commit everything (`lifeboat commit`) or only some files or
folders (`lifeboat commit events/0000123.edn`).

The commits are also the folder's history: the store keeps every version
of every file, so any commit can be looked at again later (see
[Every version is kept](#every-version-is-kept)).

### File entry

For every file, the store keeps a **file entry**:

- the path, relative to the folder (for example `events/0000123.edn`);
- the size in bytes;
- the permission bits (read, write, execute for user, group and others);
- the last modification time;
- the SHA-256 hash of the whole file (a fingerprint of its content);
- and then the content itself: either the bytes ("inline"), or a list of
  chunk hashes, or, for a symbolic link, the link's target.

The store keeps each file's entry twice. The **latest entry** is
replaced by every commit that changes the file. The **history entry**
belongs to the commit that wrote it and is never replaced. When a commit
deletes a file, it writes a **tombstone** as the history entry, a tiny
marker that only says "deleted in this commit". Empty folders are not
stored.

### Small files and big files

- **Small files** (up to 256 KiB) are stored *inline*: their bytes go into
  the SlateDB database next to their entry. SlateDB packs many such values
  into one table file (an "SST"), so 1,000 small files do not become 1,000
  objects or 1,000 requests. One commit carries at most 32 MiB of small
  files inline. The history entries hold the same bytes again, so that
  makes 64 MiB. If a commit has more, lifeboat stores the rest like big
  files (one chunk each), so a single commit never turns into a huge
  object.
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

Each folder remembers the epoch it last used (in `.lifeboat/config.json`).
A commit goes ahead only if nobody else opened the store since this
folder last did. If somebody did, it fails with exit code 3:

> another machine took over this store; this folder can no longer commit to it

Every commit also carries a new random **commit token** (stored in the
store's `head`), and the folder remembers the token of the newest commit
it knows. Two cases are recognised as "nobody else wrote", so the folder
carries on:

- The folder's own previous run claimed the next epoch but died before
  it could write that down. (It notes the epoch it is about to claim
  *before* opening the store.)
- The store's newest commit is exactly the one this folder knows: same
  token at the same commit number (or the token of the commit it was
  writing when it stopped). Then whoever opened the store since has not
  committed anything, and taking over loses nothing.

So after machine B restored and committed, a confused machine A can no
longer write. Until one of them commits, either may take over; the first
to commit wins, the other is then refused, and the store never mixes the
two. Stop the old machine before you restore elsewhere.

**Never copy a connected folder** (with `cp -a`, a VM or volume fork, or
by rolling a disk back to a snapshot). A copy shares the folder's
identity. lifeboat notices as soon as one copy has committed (the token
no longer matches) and refuses the other one, but only one copy can
continue. After a fork or a snapshot rollback, `restore` into a new
folder instead.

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
- the local state folder `.lifeboat/`, always.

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
  the token of the newest commit it knows, and the store's storage format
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

`.lifeboat/` is never committed. `state.json` is only a cache: if it is
lost or damaged, lifeboat rebuilds it from the store and reads every file
once. Because lifeboat then cannot tell a deleted file from one that never
came to this folder, commits refuse to delete stored files until a full
`lifeboat commit --force` (or a full commit that deletes nothing).
Commits of single paths keep that protection on.

## Every version is kept

The store keeps every version of every file. The commits are the history:

- **Deletes and overwrites can be undone.** When the agent deletes or
  rewrites a file and commits, the old version stays in the store. Only
  the latest entry changes.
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
cd /agent/work && lifeboat commit -m "back to the skills of commit 7"
```

Never turn the old copy itself into the agent's folder: it is not
connected to the store, and the store's history has moved on.

## Who can change a store

Anyone who has the bucket keys can read and change **every store under
that root**, including the shared chunks and the history. Agents run
model-written code and may hold those keys, so treat one root as one
**trust domain**: use a separate root (bucket or prefix with its own
keys) per customer organisation.

lifeboat checks what it can: a chunk that exists with the wrong size is
replaced on commit, and restore verifies the SHA-256 of every chunk and
small file, so tampering is detected, not silently restored. But a writer
with the keys can always delete or overwrite data.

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
      file/<path> entries (changed files)             (one object)
      version/<path> entries (the same, for history)
      deletions + a tombstone per deleted path
      commit/<number> record
      head = <number> + writer id + new commit token
    (the token is noted in config.json first)
    wait until it is durable
                    │
 5. Update .lifeboat/state.json, close the store
                    │
    commit returns ✔
```

Step 4 is what makes a commit all-or-nothing. SlateDB applies a write
batch atomically, so the history entries appear together with the commit
and its `head`, or not at all. We checked this in the SlateDB 0.18.1
source code: the whole batch is appended to the write-ahead log under one
lock, with one sequence number, and SlateDB guarantees that "WAL entries
within a single write batch are written atomically to the same WAL file".
A WAL file is uploaded as one object, so it is either completely there or
not there.
The tests in `tests/atomicity.rs` check this, including crashes at
different moments, and that a commit's history entries and its `head`
land in the same write-ahead-log file.

The order matters too: chunks are uploaded *before* the batch that refers
to them. So a file entry never points to a chunk that is not there yet.

## What happens on restore

```text
 object store                            new folder (see below)
 ────────────                            ──────────────────────
 db/<store>  ── scan all file/ entries ──┬──▶  small files: written right away
                                         ├──▶  symlinks: created at the end
                                         └──▶  big files: remembered
 chunks/<sha256> ── 8 downloads at a time ───▶  big files written front to back
                                                every chunk and file hash checked
                                                permissions and mtimes set
                                                .lifeboat/config.json written last
```

Restore is all or nothing, and **a folder counts as restored only when
`.lifeboat/config.json` exists.**

- If the target folder does not exist, restore writes into a hidden
  folder next to it (`.<name>.lifeboat-restore-…`) and renames it into
  place at the end. Hidden folders left by a killed restore are removed
  by the next restore.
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

Restore only reads: it never changes the store and never fences anybody.
The first commit in the restored folder is the moment it takes over as the
writer.

### Restoring an older commit

`lifeboat restore <store-url> <dir> --commit N` rebuilds the folder as it
was at commit N. The result is a **plain copy**: it has no `.lifeboat/`
folder and is not connected to the store. A connected copy of an old
state would be a rolled-back folder, and lifeboat refuses those with the
error kind `stale_folder`. Use the copy to look at old files or to copy
them back into the real folder, as shown in
[undo](#undo-an-agents-bad-commit).

lifeboat reads all history entries in one pass. They are sorted by path,
and the versions of one path sit next to each other, oldest first. For each path it keeps the newest version from commit N or
before, and skips the path if that version is a tombstone. Small files
are written right away, big files are downloaded as above.

The rest is like a normal restore: everything is written into a hidden
folder next to `<dir>` and renamed into place at the end, so a failed
restore leaves nothing behind. `<dir>` must not exist yet, or be an
empty folder that is not a mount point. The same checks apply: no paths that escape
the folder or touch `.lifeboat/`, files created fresh, links created
last, every hash checked, chunk downloads retried.

This reads the whole history once, so it takes longer than a normal
restore when the history is large. Without `--commit`, restore works
exactly as described above.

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
    The next `lifeboat commit` recognises it by the token it noted before
    writing, and continues normally.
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
| `meta` | format version (now 2), chunk size, inline limit (JSON) |
| `head` | number of the latest commit, the writer id of the folder that made it, and that commit's random token (JSON) |
| `commit/00000000000000000042` | the commit record: number, time, message, writer, added, modified, deleted (JSON) |
| `file/<path>` | the latest file entry: `LB1`, one line of JSON, then the inline bytes |
| `version/<path>␀00000000000000000042` | the path as commit 42 left it: the same bytes as `file/<path>`, or the tombstone `LBD` plus a newline (4 bytes) if commit 42 deleted it |

In the `version/` keys, `␀` stands for the byte zero. Unix file names
cannot contain it, so it cleanly ends the path, and it sorts before every
other byte, so all versions of one path sit together, oldest first. The
commit number has 20 digits so that numbers sort correctly as text.

lifeboat only opens stores with format 2. A store from an earlier version
(format 1, which kept only the latest version of each file) is refused
with the error kind `unsupported_format`; there is no upgrade.

## Costs

Object stores charge per request and per stored gigabyte. lifeboat keeps
the number of requests small:

- **Many small files do not mean many requests.** Small files travel
  inside the commit's single write batch. We measured (with a counting
  test store, `tests/requests.rs`): a commit of one small file and a
  commit of 1,000 small files both took about 10 writes (PUT), 40 reads
  (about 31 GET and 9 HEAD) and 2 listings. Keeping the history did not
  change these numbers: the history entries travel in the same batch.
  At S3 list prices that is roughly **$0.07 per 1,000 commits**
  (approximate; storage is extra).
- **Every version costs storage.** Each commit writes the changed small
  files twice: as the latest entry and as the history entry. The latest
  entry is replaced, but history entries add up: storage grows with every
  version. For example, a 200 KiB file rewritten 10,000 times keeps about
  2 GB of history, about $0.04 per month on Tigris at $0.02 per GB-month.
  A new version of a big file adds only its new chunks and a short chunk
  list. As the history grows, SlateDB's housekeeping (see below) also
  copies more data now and then.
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
  files stay until the next cleanup run, and at least 5 to 15 minutes
  (SlateDB's safety delay for readers that are still busy).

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

`log <path>` lists the commits that changed that file, newest first:
added, modified or deleted, with size and SHA-256.

`cat <path>` prints the file as it was at commit N (default: the latest
commit) to standard output, or writes it to `--output <file>`. The output
file is replaced all at once when it is complete and checked, and gets
the stored permission bits. For a symbolic link, `cat` prints the link's
target; with `--output` it creates the link. With `--json`, `--output` is
required (standard output carries the JSON). A path that was deleted or
did not exist yet at commit N fails with the kind `file_not_found`; a
commit the store does not have fails with `commit_not_found`.

`restore --commit N` writes a plain copy of commit N, without
`.lifeboat/` (see [restoring an older commit](#restoring-an-older-commit)).

`--json` output, one line each:

```json
init:       {"store":"…","folder":"/agent/work","created":true,"commit":0,"files":0}
status:     {"store":"…","commit":3,"added":["a.txt"],"modified":[],"deleted":[],
             "skipped":[{"path_lossy":"caf�.txt","reason":"the name is not valid UTF-8"}]}
commit:     {"committed":true,
             "commit":{"number":4,"time":"2026-11-29T10:00:00.123Z","message":"…",
                       "writer":"vm-7-3f9a0c1e5b7d2a46",
                       "added":["a.txt"],"modified":[],"deleted":[]},
             "inline_files":1,"chunked_files":0,
             "chunks_uploaded":0,"chunks_reused":0,"bytes_uploaded":0,"skipped":[]}
            (nothing to commit: "committed":false, "commit":null)
log:        {"commits":[{"number":4,"time":"…","message":"…","writer":"…","added":[…],"modified":[…],"deleted":[…]}, …]}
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
took over the store. Error kinds: `fenced`, `busy`, `unavailable`,
`object_store`, `not_a_folder`, `store_not_found`, `store_exists`,
`store_not_empty`, `already_connected`, `deletions_need_force`, `bad_url`,
`stale_folder`, `target_not_empty`, `checkpoint_exists`,
`checkpoint_not_found`, `unsupported_format`, `commit_not_found`,
`file_not_found`, `invalid`, `corrupt`, `io`, `db`.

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
| `src/format.rs` | Keys and values in the database. |
| `src/location.rs`, `src/failfast.rs` | Store URLs, S3 settings, giving up on unreachable stores. |
| `src/local.rs`, `src/rules.rs`, `src/error.rs` | `.lifeboat/` (config, cache, lock), the ignore list, error messages. |
| `tests/` | `lifeboat.rs`: the stories; `history.rs`: every version kept, `log <path>`, `cat`, `restore --commit`, clones, storage format; `regressions.rs`, `regressions_round2.rs`: one test per review finding; `atomicity.rs`: SlateDB's all-or-nothing batches; `cli.rs`: the real binary and its JSON; `requests.rs`: requests per commit. |

## License

MIT, see [LICENSE](LICENSE). Copyright (c) 2026 Max Weber.
