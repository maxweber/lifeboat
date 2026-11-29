//! The `lifeboat` command-line tool: a thin layer over the library.
//!
//! Every command prints human-readable text, or JSON with `--json`.
//! Exit codes: 0 success, 1 error, 2 bad usage, 3 another machine took
//! over the store.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use lifeboat::{
    CatReport, Change, CheckpointInfo, CloneReport, CommitOptions, CommitRecord, CommitReport,
    Error, FileLog, Folder, InitReport, RestoreReport, Status, StoreLocation,
};
use serde_json::json;

#[derive(Parser)]
#[command(
    name = "lifeboat",
    version,
    about = "Keeps an agent's working folder safe in object storage"
)]
struct Cli {
    /// Print JSON instead of text (for programs).
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Connect the current folder to a store (the store is created if needed).
    Init {
        /// s3://bucket/[prefix/]name, file:///path/[prefix/]name or memory://name
        store_url: String,
    },
    /// Show what changed since the last commit.
    Status,
    /// Save the changes to the store. Returns once they are durable.
    Commit {
        /// Commit message.
        #[arg(short, long, default_value = "")]
        message: String,
        /// Allow deleting stored files right after the local cache was rebuilt.
        #[arg(long)]
        force: bool,
        /// Only commit these files or folders (default: everything).
        paths: Vec<PathBuf>,
    },
    /// List commits, newest first; with a path, the commits that changed it.
    Log {
        /// Read this store instead of the current folder's store.
        #[arg(long)]
        store: Option<String>,
        /// Show at most this many commits.
        #[arg(short = 'n', long)]
        limit: Option<usize>,
        /// Only the commits that changed this file (relative to the current
        /// directory; with --store, relative to the top of the folder).
        path: Option<PathBuf>,
    },
    /// Print a file as it was at a commit (default: the latest).
    Cat {
        /// The file (relative to the current directory; with --store,
        /// relative to the top of the folder).
        path: PathBuf,
        /// The commit to read the file from.
        #[arg(long)]
        commit: Option<u64>,
        /// Write the file here instead of to standard output (replaced
        /// all at once when complete).
        #[arg(short, long)]
        output: Option<PathBuf>,
        /// Read this store instead of the current folder's store.
        #[arg(long)]
        store: Option<String>,
    },
    /// Rebuild a folder from a store (the folder must be empty or missing).
    Restore {
        /// The store to restore from.
        store_url: String,
        /// The folder to restore into.
        dir: PathBuf,
        /// Restore the folder as it was at this commit, as a plain copy:
        /// no .lifeboat/ folder, not connected to the store.
        #[arg(long)]
        commit: Option<u64>,
    },
    /// Give the store's current state a name, so it can be cloned later.
    Checkpoint {
        /// Name of the checkpoint (unique per store).
        name: String,
    },
    /// Create a new store from a checkpoint of another store (same bucket and prefix).
    Clone {
        /// The store to clone from.
        src_url: String,
        /// The new store.
        dst_url: String,
        /// Name of the checkpoint in the source store.
        #[arg(long)]
        checkpoint: String,
    },
}

/// The result of a command, ready to print.
enum Output {
    Init(InitReport),
    Status(Status),
    Commit(CommitReport),
    /// The commits, and whether `-n 0` asked for none.
    Log(Vec<CommitRecord>, bool),
    FileLog(FileLog, bool),
    Cat(CatReport),
    Restore(RestoreReport),
    RestoreCopy(RestoreReport),
    Checkpoint(CheckpointInfo),
    Clone(CloneReport),
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let json = cli.json;
    match run(cli.command, json).await {
        Ok(output) => {
            if json {
                println!("{}", output.json());
            } else {
                print!("{}", output.text());
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            if json {
                println!(
                    "{}",
                    json!({ "error": { "kind": e.kind(), "message": e.to_string() } })
                );
            } else {
                eprintln!("error: {e}");
            }
            ExitCode::from(match e {
                Error::Fenced => 3,
                Error::Usage(_) => 2,
                _ => 1,
            })
        }
    }
}

async fn run(command: Command, json: bool) -> lifeboat::Result<Output> {
    let cwd = std::env::current_dir().map_err(|e| Error::Io {
        path: PathBuf::from("."),
        source: e,
    })?;
    match command {
        Command::Init { store_url } => {
            let (_, report) = Folder::init(&cwd, &store_url).await?;
            Ok(Output::Init(report))
        }
        Command::Status => {
            let mut folder = Folder::open(lifeboat::find_folder(&cwd)?).await?;
            Ok(Output::Status(folder.status().await?))
        }
        Command::Commit {
            message,
            force,
            paths,
        } => {
            let mut folder = Folder::open(lifeboat::find_folder(&cwd)?).await?;
            let paths = paths
                .iter()
                .map(|p| cwd.join(p).to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            let options = CommitOptions {
                message,
                paths,
                force,
                ..CommitOptions::default()
            };
            Ok(Output::Commit(folder.commit_with(options).await?))
        }
        Command::Log {
            store,
            limit,
            path: None,
        } => {
            let location = match store {
                Some(url) => StoreLocation::parse(&url)?,
                None => Folder::open(lifeboat::find_folder(&cwd)?)
                    .await?
                    .location()
                    .clone(),
            };
            Ok(Output::Log(
                lifeboat::log(&location, limit).await?,
                limit == Some(0),
            ))
        }
        Command::Log {
            store,
            limit,
            path: Some(path),
        } => {
            let (location, path) = locate(&cwd, store, &path).await?;
            Ok(Output::FileLog(
                lifeboat::file_log(&location, &path, limit).await?,
                limit == Some(0),
            ))
        }
        Command::Cat {
            path,
            commit,
            output,
            store,
        } => {
            let (location, path) = locate(&cwd, store, &path).await?;
            match output {
                Some(output) => Ok(Output::Cat(
                    lifeboat::cat_to_file(&location, &path, commit, cwd.join(output)).await?,
                )),
                None if json => Err(Error::Usage(
                    "cat --json needs --output <file>: standard output carries the JSON".into(),
                )),
                None => {
                    let mut stdout = tokio::io::stdout();
                    Ok(Output::Cat(
                        lifeboat::cat(&location, &path, commit, &mut stdout).await?,
                    ))
                }
            }
        }
        Command::Restore {
            store_url,
            dir,
            commit: None,
        } => Ok(Output::Restore(
            lifeboat::restore(&store_url, cwd.join(dir)).await?,
        )),
        Command::Restore {
            store_url,
            dir,
            commit: Some(commit),
        } => Ok(Output::RestoreCopy(
            lifeboat::restore_copy(&store_url, cwd.join(dir), commit).await?,
        )),
        Command::Checkpoint { name } => {
            let mut folder = Folder::open(lifeboat::find_folder(&cwd)?).await?;
            Ok(Output::Checkpoint(folder.checkpoint(&name).await?))
        }
        Command::Clone {
            src_url,
            dst_url,
            checkpoint,
        } => {
            let src = StoreLocation::parse(&src_url)?;
            let dst = StoreLocation::parse(&dst_url)?;
            Ok(Output::Clone(
                lifeboat::clone_store(&src, &dst, &checkpoint).await?,
            ))
        }
    }
}

/// The store and the stored path for `log <path>` and `cat`: with
/// `--store`, the path is taken from the top of the folder; otherwise it is
/// relative to the current directory, inside the current lifeboat folder.
async fn locate(
    cwd: &std::path::Path,
    store: Option<String>,
    path: &std::path::Path,
) -> lifeboat::Result<(StoreLocation, String)> {
    match store {
        Some(url) => Ok((
            StoreLocation::parse(&url)?,
            lifeboat::stored_path(&path.to_string_lossy())?,
        )),
        None => {
            let folder = Folder::open(lifeboat::find_folder(cwd)?).await?;
            let stored = folder.stored_path(&cwd.join(path))?;
            Ok((folder.location().clone(), stored))
        }
    }
}

impl Output {
    fn json(&self) -> serde_json::Value {
        let value = match self {
            Output::Init(r) => serde_json::to_value(r),
            Output::Status(r) => serde_json::to_value(r),
            Output::Commit(r) => serde_json::to_value(r),
            Output::Log(commits, _) => Ok(json!({ "commits": commits })),
            Output::FileLog(r, _) => serde_json::to_value(r),
            Output::Cat(r) => serde_json::to_value(r),
            Output::Restore(r) | Output::RestoreCopy(r) => serde_json::to_value(r),
            Output::Checkpoint(r) => serde_json::to_value(r),
            Output::Clone(r) => serde_json::to_value(r),
        };
        value.expect("reports always serialize")
    }

    fn text(&self) -> String {
        match self {
            Output::Init(r) if r.created => {
                format!("Created store {} for {}.\n", r.store, r.folder)
            }
            Output::Init(r) => format!(
                "Connected {} to the existing store {} (commit {}, {} files).\n\
                 Run `lifeboat status` to see how the folder differs from the store.\n",
                r.folder, r.store, r.commit, r.files
            ),
            Output::Status(s) => {
                let mut out = format!("Store {} at commit {}.\n", s.store, s.commit);
                if s.is_clean() {
                    out.push_str("Nothing to commit.\n");
                }
                push_paths(&mut out, "added", &s.added);
                push_paths(&mut out, "modified", &s.modified);
                push_paths(&mut out, "deleted", &s.deleted);
                push_skipped(&mut out, &s.skipped);
                out
            }
            Output::Commit(r) => {
                let mut out = match &r.commit {
                    None => "Nothing to commit.\n".to_string(),
                    Some(c) => format!(
                        "Commit {}: {} added, {} modified, {} deleted. \
                         Uploaded {} chunk(s) ({}), reused {}.\n",
                        c.number,
                        c.added.len(),
                        c.modified.len(),
                        c.deleted.len(),
                        r.chunks_uploaded,
                        human_bytes(r.bytes_uploaded),
                        r.chunks_reused
                    ),
                };
                push_skipped(&mut out, &r.skipped);
                out
            }
            Output::Log(_, true) | Output::FileLog(_, true) => String::new(),
            Output::Log(commits, _) => {
                if commits.is_empty() {
                    return "No commits yet.\n".to_string();
                }
                let mut out = String::new();
                for c in commits {
                    out.push_str(&format!(
                        "commit {}  {}  {}\n  sha256    {}\n",
                        c.number, c.time, c.message, c.sha
                    ));
                    push_paths(&mut out, "added", &c.added);
                    push_paths(&mut out, "modified", &c.modified);
                    push_paths(&mut out, "deleted", &c.deleted);
                    out.push('\n');
                }
                out
            }
            Output::FileLog(log, _) => {
                if log.versions.is_empty() {
                    return format!("No commit has stored {}.\n", log.path);
                }
                let mut out = String::new();
                for v in &log.versions {
                    out.push_str(&format!("commit {}  {}  {}\n", v.number, v.time, v.message));
                    let change = match v.change {
                        Change::Added => "added",
                        Change::Modified => "modified",
                        Change::Deleted => "deleted",
                    };
                    match (v.size, &v.sha256) {
                        (Some(size), Some(sha256)) => out.push_str(&format!(
                            "  {change:<9} {}  {}  sha256 {sha256}\n",
                            log.path,
                            human_bytes(size)
                        )),
                        _ => out.push_str(&format!("  {change:<9} {}\n", log.path)),
                    }
                    out.push('\n');
                }
                out
            }
            // The bytes went to standard output already.
            Output::Cat(r) if r.output.is_none() => String::new(),
            Output::Cat(r) => format!(
                "Wrote {} as of commit {} (changed in commit {}) to {}: {}.\n",
                r.path,
                r.commit,
                r.changed_in,
                r.output.as_deref().unwrap_or("standard output"),
                human_bytes(r.size)
            ),
            Output::Restore(r) => format!(
                "Restored commit {} of {} into {}: {} files, {}.\n",
                r.commit,
                r.store,
                r.folder,
                r.files,
                human_bytes(r.bytes)
            ),
            Output::RestoreCopy(r) => format!(
                "Restored commit {} of {} into {} as a plain copy (no .lifeboat/, not connected \
                 to the store): {} files, {}.\n",
                r.commit,
                r.store,
                r.folder,
                r.files,
                human_bytes(r.bytes)
            ),
            Output::Checkpoint(c) => format!(
                "Checkpoint {:?} saved at commit {} (id {}).\n",
                c.name, c.commit, c.id
            ),
            Output::Clone(r) => format!(
                "Created {} from checkpoint {:?} of {} (commit {}).\n",
                r.destination, r.checkpoint, r.source, r.commit
            ),
        }
    }
}

fn push_paths(out: &mut String, label: &str, paths: &[String]) {
    for path in paths {
        out.push_str(&format!("  {label:<9} {path}\n"));
    }
}

fn push_skipped(out: &mut String, skipped: &[lifeboat::Skipped]) {
    for s in skipped {
        out.push_str(&format!("  skipped   {} ({})\n", s.path_lossy, s.reason));
    }
}

fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}
