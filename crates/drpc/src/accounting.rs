//! Synchronous pending-call accounting. Tokio wakeups live in connection.rs.
#[cfg(all(test, drpc_loom))]
pub(crate) use loom::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::atomic::Ordering;
#[cfg(not(all(test, drpc_loom)))]
pub(crate) use std::sync::atomic::{AtomicBool, AtomicUsize};

pub(crate) fn acquire(pending: &AtomicUsize) {
    pending.fetch_add(1, Ordering::AcqRel);
}

/// Return true only for the transition to zero. Finishing and dropping the same
/// call may both release it, but only the first release changes the count.
pub(crate) fn release(pending: &AtomicUsize, released: &AtomicBool) -> bool {
    !released.swap(true, Ordering::AcqRel) && pending.fetch_sub(1, Ordering::AcqRel) == 1
}

#[cfg(all(test, drpc_loom))]
mod tests {
    use super::*;
    use loom::{sync::Arc, thread};

    #[test]
    fn completion_and_drop_release_each_call_once() {
        loom::model(|| {
            let pending = Arc::new(AtomicUsize::new(0));
            let first = Arc::new(AtomicBool::new(false));
            let second = Arc::new(AtomicBool::new(false));
            let idle = Arc::new(AtomicUsize::new(0));
            acquire(&pending);
            acquire(&pending);
            let tasks: Vec<_> = [first.clone(), first, second]
                .into_iter()
                .map(|ticket| {
                    let pending = pending.clone();
                    let idle = idle.clone();
                    thread::spawn(move || {
                        if release(&pending, &ticket) {
                            idle.fetch_add(1, Ordering::SeqCst);
                        }
                    })
                })
                .collect();
            for task in tasks {
                task.join().unwrap();
            }
            assert_eq!(pending.load(Ordering::SeqCst), 0);
            assert_eq!(idle.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn acquisition_racing_last_release_preserves_the_count() {
        loom::model(|| {
            let pending = Arc::new(AtomicUsize::new(0));
            acquire(&pending);
            let closing = {
                let pending = pending.clone();
                thread::spawn(move || {
                    let released = AtomicBool::new(false);
                    release(&pending, &released);
                    assert!(!release(&pending, &released));
                })
            };
            let opening = {
                let pending = pending.clone();
                thread::spawn(move || {
                    let released = AtomicBool::new(false);
                    acquire(&pending);
                    assert!(pending.load(Ordering::Acquire) <= 2);
                    release(&pending, &released);
                })
            };
            closing.join().unwrap();
            opening.join().unwrap();
            assert_eq!(pending.load(Ordering::SeqCst), 0);
        });
    }
}
