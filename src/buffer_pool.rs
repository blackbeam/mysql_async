// Copyright (c) 2021 Anatoly Ikorsky
//
// Licensed under the Apache License, Version 2.0
// <LICENSE-APACHE or http://www.apache.org/licenses/LICENSE-2.0> or the MIT
// license <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. All files in the project carrying such notice may not be copied,
// modified, or distributed except according to those terms.

use crossbeam_queue::SegQueue;
use std::{
    mem::take,
    ops::Deref,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

/// Packet-buffer pool shared by all connections.
///
/// Tuning is read once from the environment:
/// - `MYSQL_ASYNC_BUFFER_SIZE_CAP` — maximum capacity of a retained buffer (default 4 MiB);
/// - `MYSQL_ASYNC_BUFFER_POOL_BYTES` — total capacity budget (default 64 MiB);
/// - `MYSQL_ASYNC_BUFFER_INIT_CAP` — initial capacity of a new buffer (default 4 KiB).
///
/// A zero byte budget disables retention.
#[derive(Debug)]
pub struct BufferPool {
    buffer_size_cap: usize,
    buffer_init_cap: usize,
    pool_bytes_cap: usize,
    retained_bytes: AtomicUsize,
    pool: Option<SegQueue<Vec<u8>>>,
}

impl BufferPool {
    pub fn new() -> Self {
        let buffer_size_cap = std::env::var("MYSQL_ASYNC_BUFFER_SIZE_CAP")
            .ok()
            .and_then(|x| x.parse().ok())
            .unwrap_or(4 * 1024 * 1024);

        let buffer_init_cap = std::env::var("MYSQL_ASYNC_BUFFER_INIT_CAP")
            .ok()
            .and_then(|x| x.parse().ok())
            .unwrap_or(4 * 1024);

        let pool_bytes_cap = std::env::var("MYSQL_ASYNC_BUFFER_POOL_BYTES")
            .ok()
            .and_then(|x| x.parse().ok())
            .unwrap_or(64 * 1024 * 1024);

        Self {
            pool: if pool_bytes_cap == 0 {
                None
            } else {
                Some(SegQueue::new())
            },
            buffer_size_cap,
            buffer_init_cap,
            pool_bytes_cap,
            retained_bytes: AtomicUsize::new(0),
        }
    }

    pub fn get(self: &Arc<Self>) -> PooledBuf {
        let buf = self
            .pool
            .as_ref()
            .and_then(|pool| {
                pool.pop().inspect(|buf| {
                    self.retained_bytes
                        .fetch_sub(buf.capacity(), Ordering::Relaxed);
                })
            })
            .unwrap_or_else(|| Vec::with_capacity(self.buffer_init_cap));
        debug_assert_eq!(buf.len(), 0);
        PooledBuf(buf, self.clone())
    }

    pub fn get_with<T: AsRef<[u8]>>(self: &Arc<Self>, content: T) -> PooledBuf {
        let mut buf = self.get();
        buf.as_mut().extend_from_slice(content.as_ref());
        buf
    }

    fn put(self: &Arc<Self>, mut buf: Vec<u8>) {
        let Some(pool) = &self.pool else {
            return;
        };

        let capacity = buf.capacity();
        if capacity == 0
            || capacity > self.buffer_size_cap
            || capacity > self.pool_bytes_cap
            || !self.reserve_bytes(capacity)
        {
            return;
        }

        buf.clear();
        pool.push(buf);
    }

    fn reserve_bytes(&self, bytes: usize) -> bool {
        let mut current = self.retained_bytes.load(Ordering::Relaxed);
        loop {
            let Some(next) = current.checked_add(bytes) else {
                return false;
            };
            if next > self.pool_bytes_cap {
                return false;
            }
            match self.retained_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }
}

impl Default for BufferPool {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
pub struct PooledBuf(Vec<u8>, Arc<BufferPool>);

impl PooledBuf {
    pub(crate) fn from_vec(buf: Vec<u8>) -> Self {
        Self(buf, crate::buffer_pool().clone())
    }
}

impl AsMut<Vec<u8>> for PooledBuf {
    fn as_mut(&mut self) -> &mut Vec<u8> {
        &mut self.0
    }
}

impl Deref for PooledBuf {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.0.deref()
    }
}

impl Drop for PooledBuf {
    fn drop(&mut self) {
        self.1.put(take(&mut self.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(
        buffer_size_cap: usize,
        buffer_init_cap: usize,
        pool_bytes_cap: usize,
    ) -> Arc<BufferPool> {
        Arc::new(BufferPool {
            buffer_size_cap,
            buffer_init_cap,
            pool_bytes_cap,
            retained_bytes: AtomicUsize::new(0),
            pool: if pool_bytes_cap == 0 {
                None
            } else {
                Some(SegQueue::new())
            },
        })
    }

    #[test]
    fn reuses_small_buffer() {
        let pool = pool(128, 16, 1024);
        let mut buf = pool.get();
        buf.as_mut().extend_from_slice(b"hello");
        let ptr = buf.as_ptr();
        let capacity = buf.as_mut().capacity();
        drop(buf);

        assert_eq!(pool.retained_bytes.load(Ordering::Relaxed), capacity);
        let buf = pool.get();
        assert_eq!(buf.as_ptr(), ptr);
        assert_eq!(pool.retained_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn drops_oversized_buffer_without_shrinking() {
        let pool = pool(32, 0, 1024);
        let mut buf = pool.get();
        buf.as_mut().resize(64, 0);
        let ptr = buf.as_ptr();
        drop(buf);

        assert_eq!(pool.retained_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(pool.pool.as_ref().unwrap().len(), 0);

        // The oversized allocation was dropped rather than copied into a new small buffer.
        let buf = pool.get();
        assert_ne!(buf.as_ptr(), ptr);
    }

    #[test]
    fn respects_byte_budget() {
        let pool = pool(128, 0, 64);
        pool.put(Vec::with_capacity(32));
        pool.put(Vec::with_capacity(32));
        assert_eq!(pool.retained_bytes.load(Ordering::Relaxed), 64);
        assert_eq!(pool.pool.as_ref().unwrap().len(), 2);

        // No room for a third buffer.
        pool.put(Vec::with_capacity(32));
        assert_eq!(pool.retained_bytes.load(Ordering::Relaxed), 64);
        assert_eq!(pool.pool.as_ref().unwrap().len(), 2);
    }

    #[test]
    fn drops_empty_buffers() {
        let pool = pool(128, 0, 1024);
        pool.put(Vec::new());

        assert_eq!(pool.retained_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(pool.pool.as_ref().unwrap().len(), 0);
    }

    #[test]
    fn zero_byte_budget_disables_pooling() {
        let pool = pool(128, 16, 0);
        let buf = pool.get();
        assert!(buf.0.capacity() >= 16);
        drop(buf);

        assert_eq!(pool.retained_bytes.load(Ordering::Relaxed), 0);
        assert!(pool.pool.is_none());
    }
}
