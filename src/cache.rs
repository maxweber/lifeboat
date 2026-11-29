//! A small in-memory cache for one store reader.
//!
//! SlateDB finds a key by reading, for each table file that may hold it, the
//! file's index and filter and then one data block. lifeboat builds SlateDB
//! without its cache libraries, so without this cache every single read
//! (for example of each small file during a restore) would fetch the index
//! and filter again: about three requests per read instead of one.
//!
//! Indexes, filters and statistics are small and kept while the reader is
//! open. Data blocks are kept up to [`BLOCK_BYTES`], the oldest dropped
//! first; restore reads small files in hash order, so neighbours in the
//! same block are found in the cache.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use async_trait::async_trait;
use slatedb::db_cache::{CacheFetch, CacheLoader, CachedEntry, CachedKey, DbCache};

/// How many bytes of data blocks one reader keeps.
const BLOCK_BYTES: usize = 64 * 1024 * 1024;

/// What a cached entry is. SlateDB keys indexes and filters by byte
/// offset and blocks by number, so they are kept apart.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Index,
    Filter,
    Stats,
}

#[derive(Default)]
pub(crate) struct ReadCache {
    meta: Mutex<HashMap<(Kind, CachedKey), CachedEntry>>,
    blocks: Mutex<Blocks>,
}

#[derive(Default)]
struct Blocks {
    map: HashMap<CachedKey, CachedEntry>,
    order: VecDeque<CachedKey>,
    bytes: usize,
}

impl Blocks {
    fn insert(&mut self, key: CachedKey, entry: CachedEntry) {
        self.bytes += entry.size();
        if let Some(old) = self.map.insert(key.clone(), entry) {
            self.bytes -= old.size();
        } else {
            self.order.push_back(key);
        }
        while self.bytes > BLOCK_BYTES {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(old) = self.map.remove(&oldest) {
                self.bytes -= old.size();
            }
        }
    }
}

impl ReadCache {
    fn get_meta(&self, kind: Kind, key: &CachedKey) -> Option<CachedEntry> {
        let meta = self.meta.lock().expect("cache lock");
        meta.get(&(kind, key.clone())).cloned()
    }

    async fn fetch_meta(
        &self,
        kind: Kind,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        if let Some(entry) = self.get_meta(kind, &key) {
            return Ok(CacheFetch::hit(entry));
        }
        let entry = loader().await?;
        let mut meta = self.meta.lock().expect("cache lock");
        meta.insert((kind, key), entry.clone());
        Ok(CacheFetch::miss(entry))
    }
}

#[async_trait]
impl DbCache for ReadCache {
    async fn get_block(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        let blocks = self.blocks.lock().expect("cache lock");
        Ok(blocks.map.get(key).cloned())
    }

    async fn get_index(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        Ok(self.get_meta(Kind::Index, key))
    }

    async fn get_filter(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        Ok(self.get_meta(Kind::Filter, key))
    }

    async fn get_stats(&self, key: &CachedKey) -> Result<Option<CachedEntry>, slatedb::Error> {
        Ok(self.get_meta(Kind::Stats, key))
    }

    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        self.blocks.lock().expect("cache lock").insert(key, value);
    }

    async fn remove(&self, key: &CachedKey) {
        let mut blocks = self.blocks.lock().expect("cache lock");
        if let Some(old) = blocks.map.remove(key) {
            blocks.bytes -= old.size();
            blocks.order.retain(|k| k != key);
        }
        let mut meta = self.meta.lock().expect("cache lock");
        meta.retain(|(_, k), _| k != key);
    }

    fn entry_count(&self) -> u64 {
        let blocks = self.blocks.lock().expect("cache lock").map.len();
        let meta = self.meta.lock().expect("cache lock").len();
        (blocks + meta) as u64
    }

    async fn fetch_block(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        if let Some(entry) = self.get_block(&key).await? {
            return Ok(CacheFetch::hit(entry));
        }
        let entry = loader().await?;
        self.insert(key, entry.clone()).await;
        Ok(CacheFetch::miss(entry))
    }

    async fn fetch_index(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.fetch_meta(Kind::Index, key, loader).await
    }

    async fn fetch_filter(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.fetch_meta(Kind::Filter, key, loader).await
    }

    async fn fetch_stats(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        self.fetch_meta(Kind::Stats, key, loader).await
    }
}
