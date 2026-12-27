//! Places that everyone with the same key shares, such as the connections of a user.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::Semaphore;

use crate::work::lock;

/// Keys that nobody uses anymore are forgotten when another one comes, so there are
/// never more than the ones in use at the same time.
pub(crate) struct Pools<K> {
    pools: Mutex<HashMap<K, Weak<Semaphore>>>,
    /// Places of each key.
    places: usize,
}

impl<K: Eq + Hash> Pools<K> {
    pub(crate) fn new(places: usize) -> Self {
        Pools {
            pools: Mutex::default(),
            places,
        }
    }

    /// The places of a key. They stay the same while anyone has them or holds one, so
    /// leaving and coming back does not give more.
    pub(crate) fn of<Q>(&self, key: &Q) -> Arc<Semaphore>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ToOwned<Owned = K> + ?Sized,
    {
        let mut pools = lock(&self.pools);
        if let Some(pool) = pools.get(key).and_then(Weak::upgrade) {
            return pool;
        }
        pools.retain(|_, pool| pool.strong_count() > 0);
        let pool = Arc::new(Semaphore::new(self.places));
        pools.insert(key.to_owned(), Arc::downgrade(&pool));
        pool
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        lock(&self.pools).len()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::thread;

    use super::*;

    #[test]
    fn a_held_place_keeps_its_pool() {
        let pools = Pools::<String>::new(2);
        let place = pools.of("ana").try_acquire_owned().unwrap();
        // Nobody has the pool itself now.
        assert_eq!(pools.of("ana").available_permits(), 1);
        assert_eq!(pools.of("bob").available_permits(), 2);
        assert_eq!(pools.of("ana").available_permits(), 1);
        drop(place);
        assert_eq!(pools.of("ana").available_permits(), 2);
    }

    #[test]
    fn unused_keys_are_forgotten() {
        let pools = Pools::<String>::new(1);
        let kept: Vec<_> = (0..10)
            .map(|n| pools.of(&format!("kept {n}")[..]))
            .collect();
        for n in 0..1000 {
            pools.of(&n.to_string()[..]);
            assert!(pools.len() <= kept.len() + 1);
        }
    }

    /// Threads that come and go all the time never get more than the places together.
    #[test]
    fn threads_never_get_more_than_the_places() {
        const PLACES: usize = 3;
        let pools = Pools::<String>::new(PLACES);
        let used = [const { AtomicUsize::new(0) }; 2];
        thread::scope(|scope| {
            for t in 0..8 {
                let (pools, used) = (&pools, &used[t % 2]);
                scope.spawn(move || {
                    let mut entered = 0;
                    while entered < 5000 {
                        let place = pools.of(["ana", "bob"][t % 2]).try_acquire_owned();
                        let Ok(place) = place else {
                            thread::yield_now();
                            continue;
                        };
                        assert!(used.fetch_add(1, SeqCst) < PLACES);
                        used.fetch_sub(1, SeqCst);
                        drop(place);
                        entered += 1;
                    }
                });
            }
        });
        for user in ["ana", "bob"] {
            assert_eq!(pools.of(user).available_permits(), PLACES);
        }
    }
}
