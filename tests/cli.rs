//! The `--json` output of every command, as programs like nchat see it.

mod common;

use std::path::Path;
use std::process::Command;

use common::*;
use serde_json::Value;

/// Runs `lifeboat --json <args>` in `dir`; returns exit code and parsed stdout.
fn lifeboat(dir: &Path, args: &[&str]) -> (i32, Value) {
    let out = Command::new(env!("CARGO_BIN_EXE_lifeboat"))
        .arg("--json")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let value: Value = serde_json::from_str(stdout.trim())
        .unwrap_or_else(|e| panic!("not JSON ({e}): {stdout:?}"));
    (out.status.code().unwrap(), value)
}

/// The sorted keys of a JSON object.
fn keys(value: &Value) -> Vec<&str> {
    let mut keys: Vec<&str> = value
        .as_object()
        .unwrap()
        .keys()
        .map(|k| k.as_str())
        .collect();
    keys.sort();
    keys
}

#[test]
fn json_output_shapes() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = tmp.path().join("bucket");
    let url = file_url(&bucket, "agent");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    let (code, init) = lifeboat(&work, &["init", &url]);
    assert_eq!(code, 0);
    assert_eq!(
        keys(&init),
        ["commit", "created", "files", "folder", "store"]
    );
    assert_eq!(init["created"], true);
    assert_eq!(init["commit"], 0);

    write(&work, "events/0000001.edn", "{:event 1}");
    write(&work, "video.mp4", noise(9 * 1024 * 1024, 1));
    let (code, status) = lifeboat(&work, &["status"]);
    assert_eq!(code, 0);
    assert_eq!(
        keys(&status),
        ["added", "commit", "deleted", "modified", "skipped", "store"]
    );
    assert_eq!(
        status["added"],
        serde_json::json!(["events/0000001.edn", "video.mp4"])
    );

    let (code, commit) = lifeboat(&work, &["commit", "-m", "first"]);
    assert_eq!(code, 0);
    assert_eq!(
        keys(&commit),
        [
            "bytes_uploaded",
            "chunked_files",
            "chunks_reused",
            "chunks_uploaded",
            "commit",
            "committed",
            "inline_files",
            "skipped"
        ]
    );
    assert_eq!(commit["committed"], true);
    assert_eq!(commit["chunks_uploaded"], 2);
    let record = &commit["commit"];
    assert_eq!(
        keys(record),
        ["added", "deleted", "message", "modified", "number", "sha", "time", "writer"]
    );
    assert_eq!(record["number"], 1);
    assert_eq!(record["message"], "first");

    // Commit a single path given relative to a subfolder.
    write(&work, "events/0000002.edn", "{:event 2}");
    let (code, commit) = lifeboat(
        &work.join("events"),
        &["commit", "-m", "event 2", "0000002.edn"],
    );
    assert_eq!(code, 0);
    assert_eq!(
        commit["commit"]["added"],
        serde_json::json!(["events/0000002.edn"])
    );

    let (code, nothing) = lifeboat(&work, &["commit"]);
    assert_eq!(code, 0);
    assert_eq!(nothing["committed"], false);
    assert_eq!(nothing["commit"], Value::Null);

    let (code, log) = lifeboat(&work, &["log"]);
    assert_eq!(code, 0);
    assert_eq!(keys(&log), ["commits"]);
    assert_eq!(log["commits"].as_array().unwrap().len(), 2);
    assert_eq!(log["commits"][0]["number"], 2);
    let (_, limited) = lifeboat(tmp.path(), &["log", "--store", &url, "-n", "1"]);
    assert_eq!(limited["commits"].as_array().unwrap().len(), 1);

    let (code, checkpoint) = lifeboat(&work, &["checkpoint", "golden"]);
    assert_eq!(code, 0);
    assert_eq!(keys(&checkpoint), ["commit", "id", "name"]);
    assert_eq!(checkpoint["commit"], 2);

    let clone_url = file_url(&bucket, "hire");
    let (code, clone) = lifeboat(
        tmp.path(),
        &["clone", &url, &clone_url, "--checkpoint", "golden"],
    );
    assert_eq!(code, 0);
    assert_eq!(
        keys(&clone),
        ["checkpoint", "commit", "destination", "source"]
    );
    assert_eq!(clone["commit"], 2);

    let (code, restore) = lifeboat(tmp.path(), &["restore", &clone_url, "restored"]);
    assert_eq!(code, 0);
    assert_eq!(
        keys(&restore),
        [
            "bytes",
            "chunks_downloaded",
            "commit",
            "files",
            "folder",
            "store"
        ]
    );
    assert_eq!(restore["files"], 3);
    assert_eq!(restore["chunks_downloaded"], 2);
    assert_eq!(snapshot(&tmp.path().join("restored")), snapshot(&work));
}

#[test]
fn json_errors_and_exit_codes() {
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");

    // Not a lifeboat folder: exit code 1.
    let (code, err) = lifeboat(tmp.path(), &["status"]);
    assert_eq!(code, 1);
    assert_eq!(keys(&err), ["error"]);
    assert_eq!(keys(&err["error"]), ["kind", "message"]);
    assert_eq!(err["error"]["kind"], "not_a_folder");

    // Another machine took over: exit code 3, kind "fenced".
    let old = tmp.path().join("old");
    std::fs::create_dir_all(&old).unwrap();
    lifeboat(&old, &["init", &url]);
    write(&old, "a.txt", "a");
    assert_eq!(lifeboat(&old, &["commit"]).0, 0);
    assert_eq!(lifeboat(tmp.path(), &["restore", &url, "new"]).0, 0);
    let new = tmp.path().join("new");
    write(&new, "b.txt", "b");
    assert_eq!(lifeboat(&new, &["commit"]).0, 0);
    write(&old, "c.txt", "c");
    let (code, err) = lifeboat(&old, &["commit"]);
    assert_eq!(code, 3);
    assert_eq!(err["error"]["kind"], "fenced");
}

/// HIGH 3: an unreachable object store makes the command fail with exit
/// code 1 and a clear error, instead of hanging.
#[test]
fn unreachable_object_store_fails_fast() {
    // A port nobody listens on.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let tmp = tempfile::tempdir().unwrap();
    let started = std::time::Instant::now();
    let out = Command::new(env!("CARGO_BIN_EXE_lifeboat"))
        .args(["--json", "init", "s3://bucket/lifeboat/agent"])
        .current_dir(tmp.path())
        // Only fake credentials and a local endpoint: never a real cloud.
        .env_clear()
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_ENDPOINT_URL", format!("http://127.0.0.1:{port}"))
        .env("AWS_ALLOW_HTTP", "true")
        .output()
        .unwrap();
    let elapsed = started.elapsed();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let err: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(out.status.code(), Some(1), "{stdout}");
    let kind = err["error"]["kind"].as_str().unwrap();
    assert!(["unavailable", "object_store"].contains(&kind), "{stdout}");
    assert!(
        elapsed < std::time::Duration::from_secs(90),
        "took {elapsed:?}"
    );
}

/// MEDIUM 7: a file with a non-UTF-8 name or without read permission is
/// skipped and listed; the commit of everything else succeeds (exit 0).
#[test]
fn odd_files_are_skipped_in_json() {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let url = file_url(&tmp.path().join("bucket"), "agent");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    assert_eq!(lifeboat(&work, &["init", &url]).0, 0);
    write(&work, "events/1.edn", "{:e 1}");
    std::fs::write(
        work.join(std::ffi::OsStr::from_bytes(b"caf\xe9.txt")),
        "latin-1",
    )
    .unwrap();
    write(&work, "secret", "s");
    std::fs::set_permissions(work.join("secret"), std::fs::Permissions::from_mode(0o000)).unwrap();

    let (code, commit) = lifeboat(&work, &["commit", "-m", "event"]);
    std::fs::set_permissions(work.join("secret"), std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(code, 0, "{commit}");
    assert_eq!(
        commit["commit"]["added"],
        serde_json::json!(["events/1.edn"])
    );
    let skipped = commit["skipped"].as_array().unwrap();
    assert_eq!(skipped.len(), 2, "{commit}");
    for item in skipped {
        assert_eq!(keys(item), ["path_lossy", "reason"]);
    }
    assert_eq!(skipped[0]["path_lossy"], "caf\u{fffd}.txt");
    assert_eq!(skipped[1]["path_lossy"], "secret");
}
