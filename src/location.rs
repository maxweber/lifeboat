//! Store URLs: where a store lives in object storage.
//!
//! A store URL names an object-store "root" (a bucket plus an optional
//! prefix) and the store's name, which is always the last path segment:
//!
//! ```text
//! s3://my-bucket/lifeboat/agent-42
//!      ^^^^^^^^^ ^^^^^^^^ ^^^^^^^^
//!      bucket    prefix   store name
//! ```
//!
//! Inside the root, the store's SlateDB database lives under `db/<name>/` and
//! the big-file chunks live under `chunks/`. All stores with the same root
//! share the same `chunks/` area, which is what lets clones share chunks.

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use slatedb::object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path as ObjectPath;
use slatedb::object_store::prefix::PrefixStore;
use slatedb::object_store::{BackoffConfig, ClientConfigKey, ObjectStore, RetryConfig};

use crate::error::{Error, IoContext, Result};
use crate::failfast::FailFast;

/// How often the S3 client retries one failed request, and for how long at most.
const S3_RETRIES: usize = 3;
const S3_RETRY_TIMEOUT: Duration = Duration::from_secs(30);
/// Upper limit for one request (an 8 MiB chunk upload must fit in it).
const S3_REQUEST_TIMEOUT: &str = "120s";
/// Upper limit for opening a connection.
const S3_CONNECT_TIMEOUT: &str = "5s";

/// Where a store lives: an object-store root plus the store's name.
#[derive(Clone, Debug)]
pub struct StoreLocation {
    url: String,
    root: Arc<dyn ObjectStore>,
    root_id: String,
    name: String,
}

impl StoreLocation {
    /// Parses a store URL.
    ///
    /// Supported forms:
    /// - `s3://bucket/[prefix/]name`: credentials, region and endpoint come
    ///   from the standard `AWS_*` environment variables (for Tigris, set
    ///   `AWS_ENDPOINT_URL`).
    /// - `file:///absolute/path/[prefix/]name`: a local folder acts as the
    ///   bucket. Good for tests and local use.
    /// - `memory://[prefix/]name`: kept in this process's memory only. For tests.
    pub fn parse(url: &str) -> Result<Self> {
        let bad = |reason: &str| Error::BadUrl {
            url: url.to_string(),
            reason: reason.to_string(),
        };
        let (scheme, rest) = url
            .split_once("://")
            .ok_or_else(|| bad("expected s3://, file:// or memory://"))?;
        match scheme {
            "s3" => {
                let (bucket, path) = rest
                    .split_once('/')
                    .ok_or_else(|| bad("expected s3://bucket/[prefix/]store-name"))?;
                if bucket.is_empty() {
                    return Err(bad("missing bucket name"));
                }
                let (prefix, name) = split_name(path).map_err(|r| bad(&r))?;
                let s3 = s3_builder().with_bucket_name(bucket).build()?;
                Ok(Self::new(
                    url,
                    with_prefix(Arc::new(s3), prefix),
                    format!("s3://{bucket}/{prefix}"),
                    name,
                ))
            }
            "file" => {
                if !rest.starts_with('/') {
                    return Err(bad(
                        "file URLs need an absolute path, like file:///srv/stores/agent-1",
                    ));
                }
                let (dir, name) = split_name(rest.trim_start_matches('/')).map_err(|r| bad(&r))?;
                let dir = PathBuf::from(format!("/{dir}"));
                std::fs::create_dir_all(&dir).at(&dir)?;
                let local = LocalFileSystem::new_with_prefix(&dir)?;
                Ok(Self::new(
                    url,
                    Arc::new(local),
                    format!("file://{}", dir.display()),
                    name,
                ))
            }
            "memory" => {
                let (prefix, name) =
                    split_name(rest.trim_start_matches('/')).map_err(|r| bad(&r))?;
                Ok(Self::new(
                    url,
                    with_prefix(shared_memory(), prefix),
                    format!("memory://{prefix}"),
                    name,
                ))
            }
            _ => Err(bad("expected s3://, file:// or memory://")),
        }
    }

    /// Builds a location from an object store you configured yourself.
    ///
    /// `root_id` identifies the root (two locations can share chunks only if
    /// their `root_id` is equal), and `name` is the store's name.
    pub fn from_object_store(
        root: Arc<dyn ObjectStore>,
        root_id: &str,
        name: &str,
    ) -> Result<Self> {
        validate_name(name).map_err(|reason| Error::BadUrl {
            url: format!("{root_id}/{name}"),
            reason,
        })?;
        let url = format!("{}/{name}", root_id.trim_end_matches('/'));
        Ok(Self::new(&url, root, root_id.to_string(), name))
    }

    fn new(url: &str, root: Arc<dyn ObjectStore>, root_id: String, name: &str) -> Self {
        Self {
            url: url.to_string(),
            root: FailFast::wrap(root),
            root_id,
            name: name.to_string(),
        }
    }

    /// The URL this location was created from.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The store's name (the last segment of the URL).
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Identifies the bucket and prefix. Stores with the same root share chunks.
    pub fn root_id(&self) -> &str {
        &self.root_id
    }

    /// The object store at the root (bucket plus prefix).
    pub(crate) fn root(&self) -> &Arc<dyn ObjectStore> {
        &self.root
    }

    /// Where SlateDB keeps this store's database, relative to the root.
    pub(crate) fn db_path(&self) -> ObjectPath {
        ObjectPath::from(format!("db/{}", self.name))
    }
}

/// An S3 client configured from the `AWS_*` environment variables, with
/// bounded retries and timeouts so an unreachable endpoint fails within
/// about half a minute instead of hanging. `AWS_TIMEOUT` and
/// `AWS_CONNECT_TIMEOUT` override the timeouts.
fn s3_builder() -> AmazonS3Builder {
    let mut builder = AmazonS3Builder::from_env().with_retry(RetryConfig {
        backoff: BackoffConfig::default(),
        max_retries: S3_RETRIES,
        retry_timeout: S3_RETRY_TIMEOUT,
    });
    if std::env::var_os("AWS_TIMEOUT").is_none() {
        builder = builder.with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::Timeout),
            S3_REQUEST_TIMEOUT,
        );
    }
    if std::env::var_os("AWS_CONNECT_TIMEOUT").is_none() {
        builder = builder.with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::ConnectTimeout),
            S3_CONNECT_TIMEOUT,
        );
    }
    builder
}

/// Splits `a/b/name` into (`a/b`, `name`) and checks the name.
fn split_name(path: &str) -> std::result::Result<(&str, &str), String> {
    let path = path.trim_end_matches('/');
    let (prefix, name) = path.rsplit_once('/').unwrap_or(("", path));
    validate_name(name)?;
    Ok((prefix, name))
}

fn validate_name(name: &str) -> std::result::Result<(), String> {
    let ok_chars = name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    if name.is_empty() || name == "." || name == ".." || !ok_chars {
        return Err(format!(
            "store name {name:?} must be non-empty and use only letters, digits, '-', '_' and '.'"
        ));
    }
    Ok(())
}

fn with_prefix(store: Arc<dyn ObjectStore>, prefix: &str) -> Arc<dyn ObjectStore> {
    if prefix.is_empty() {
        store
    } else {
        Arc::new(PrefixStore::new(store, prefix))
    }
}

/// All `memory://` URLs in one process share one in-memory object store.
fn shared_memory() -> Arc<dyn ObjectStore> {
    static MEMORY: OnceLock<Arc<InMemory>> = OnceLock::new();
    MEMORY.get_or_init(|| Arc::new(InMemory::new())).clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_names_and_prefixes() {
        let loc = StoreLocation::parse("memory://team/agents/agent-1").unwrap();
        assert_eq!(loc.name(), "agent-1");
        assert_eq!(loc.root_id(), "memory://team/agents");
        assert_eq!(loc.db_path().as_ref(), "db/agent-1");

        let loc = StoreLocation::parse("memory://solo").unwrap();
        assert_eq!(loc.name(), "solo");
        assert_eq!(loc.root_id(), "memory://");
    }

    #[test]
    fn rejects_bad_urls() {
        assert!(StoreLocation::parse("ftp://x/y").is_err());
        assert!(StoreLocation::parse("no-scheme").is_err());
        assert!(StoreLocation::parse("memory://a/b c").is_err());
        assert!(StoreLocation::parse("file://relative/path").is_err());
        assert!(StoreLocation::parse("s3://bucket-only").is_err());
    }
}
