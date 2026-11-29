//! Gives up on an unreachable object store instead of waiting forever.
//!
//! The S3 client already retries a failed request a few times (see
//! `location.rs`). On top of that, SlateDB would retry most errors without
//! limit, so a command against an unreachable endpoint would hang. This
//! wrapper marks every failure that reaches it as final ("non-retryable"),
//! except the few errors that carry meaning for SlateDB (an object is
//! missing, already exists, or a condition failed). The command then stops
//! with a clear error, and the caller can simply run it again.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use slatedb::bytes::Bytes;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};
use slatedb_common::retry::NonRetryable;

/// An object store whose failures SlateDB will not retry.
#[derive(Debug)]
pub(crate) struct FailFast {
    inner: Arc<dyn ObjectStore>,
}

impl FailFast {
    pub(crate) fn wrap(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(Self { inner })
    }
}

/// Keeps meaningful errors as they are and marks all others as final.
fn final_error(e: Error) -> Error {
    match e {
        Error::NotFound { .. }
        | Error::AlreadyExists { .. }
        | Error::Precondition { .. }
        | Error::NotModified { .. }
        | Error::NotImplemented { .. }
        | Error::NotSupported { .. } => e,
        other => Error::Generic {
            store: "lifeboat",
            source: Box::new(NonRetryable(Box::new(other))),
        },
    }
}

impl fmt::Display for FailFast {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FailFast({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for FailFast {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner
            .put_opts(location, payload, opts)
            .await
            .map_err(final_error)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let upload = self
            .inner
            .put_multipart_opts(location, opts)
            .await
            .map_err(final_error)?;
        Ok(Box::new(FailFastUpload { inner: upload }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        // Errors while streaming the body come from the inner store as they
        // are; the request itself (the part that can hang) is covered here.
        self.inner
            .get_opts(location, options)
            .await
            .map_err(final_error)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner
            .get_ranges(location, ranges)
            .await
            .map_err(final_error)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner
            .delete_stream(locations)
            .map(|r| r.map_err(final_error))
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner
            .list(prefix)
            .map(|r| r.map_err(final_error))
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner
            .list_with_offset(prefix, offset)
            .map(|r| r.map_err(final_error))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner
            .list_with_delimiter(prefix)
            .await
            .map_err(final_error)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner
            .copy_opts(from, to, options)
            .await
            .map_err(final_error)
    }
}

/// A multipart upload whose failures are final too.
#[derive(Debug)]
struct FailFastUpload {
    inner: Box<dyn MultipartUpload>,
}

#[async_trait]
impl MultipartUpload for FailFastUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner
            .put_part(data)
            .map(|r| r.map_err(final_error))
            .boxed()
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.inner.complete().await.map_err(final_error)
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await.map_err(final_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meaningful_errors_pass_and_others_become_final() {
        let missing = Error::NotFound {
            path: "x".into(),
            source: "gone".into(),
        };
        assert!(matches!(final_error(missing), Error::NotFound { .. }));
        let timeout = Error::Generic {
            store: "S3",
            source: "connection refused".into(),
        };
        let wrapped = final_error(timeout);
        assert!(!slatedb_common::retry::should_retry(&wrapped));
    }
}
