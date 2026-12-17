//! Allocation counts for connection cache operations.

use drpc::{Client, ConnectionOptions};
use drpc_pool::{Options, Pool};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, time::Duration};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn main() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            for expiration in [None, Some(Duration::from_secs(60))] {
                let pool = Pool::new({ let mut options = Options::default(); options.expiration = expiration; options.capacity =  Some(1); options }).unwrap();
                let (io, _peer) = tokio::io::duplex(256);
                let client = Client::attach(io, ConnectionOptions::default()).unwrap();
                pool.put(1, client);
                tokio::task::yield_now().await;
                let region = Region::new(GLOBAL);
                for _ in 0..10_000 {
                    let client = pool.take(&1).unwrap();
                    pool.put(1, client);
                }
                let stats = region.change();
                assert_eq!(stats.allocations, 0);
                assert_eq!(stats.reallocations, 0);
                println!("pool: 10,000 warmed take/put cycles, expiration={expiration:?}, zero allocations/reallocations");
                let region = Region::new(GLOBAL);
                for _ in 0..10_000 {
                    let lease = pool.acquire(1, |_| async { panic!("warm cache missed") }).await.unwrap();
                    drop(lease);
                }
                let stats = region.change();
                assert_eq!(stats.allocations, 0);
                assert_eq!(stats.reallocations, 0);
                println!("pool: 10,000 warmed acquire/drop cycles, expiration={expiration:?}, zero allocations/reallocations");
                let next = pool.take(&1).unwrap();
                let (io, _stale_peer) = tokio::io::duplex(256);
                let stale = Client::attach(io, ConnectionOptions::default()).unwrap();
                pool.put(1, stale.clone());
                stale.abort();
                let region = Region::new(GLOBAL);
                assert!(pool.take(&1).is_none());
                assert_eq!(region.change().allocations, 0, "discarding stale clients");
                pool.close();
                let region = Region::new(GLOBAL);
                pool.put(1, next.clone());
                assert_eq!(region.change().allocations, 0, "refilling a closed pool");
                // Schedule the driver abort outside the cache measurement.
                next.abort();
                let (io, _peer) = tokio::io::duplex(256);
                let replacement = Client::attach(io, ConnectionOptions::default()).unwrap();
                assert!(!replacement.is_closed());
                let region = Region::new(GLOBAL);
                pool.close();
                let close_stats = region.change();
                let region = Region::new(GLOBAL);
                pool.put(1, replacement);
                assert_eq!(close_stats.allocations, 0, "closing a populated pool");
                assert_eq!(region.change().allocations, 0, "refilling after a populated close");
                pool.close();
            }
        });
}
