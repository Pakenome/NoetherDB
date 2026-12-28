//! What the database takes from outside, besides the disk: time and random bytes.
//!
//! With the `simulation` feature, a database can also take both from a seed, and do on
//! the calling thread what otherwise has threads of its own. Then the same calls on the
//! same disk always do the same. Without the feature, there is only the real one.

use std::time::{Duration, Instant};

use crate::error::Result;

#[derive(Clone, Default)]
pub(crate) struct Env {
    #[cfg(feature = "simulation")]
    simulation: Option<std::sync::Arc<std::sync::Mutex<Simulation>>>,
}

#[cfg(feature = "simulation")]
struct Simulation {
    random: u64,
    now: Instant,
}

#[cfg(feature = "simulation")]
impl Simulation {
    /// SplitMix64.
    fn next(&mut self) -> u64 {
        self.random = self.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.random;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

#[cfg(feature = "simulation")]
impl Env {
    /// Longest time between two looks at the clock.
    const TICK: u64 = 20_000_000;

    pub fn simulated(seed: u64) -> Self {
        let simulation = Simulation {
            random: seed,
            // Only the time since then is ever used.
            now: Instant::now(),
        };
        Env {
            simulation: Some(std::sync::Arc::new(simulation.into())),
        }
    }

    fn simulation(&self) -> Option<std::sync::MutexGuard<'_, Simulation>> {
        self.simulation.as_deref().map(crate::pager::lock)
    }

    pub fn is_simulated(&self) -> bool {
        self.simulation.is_some()
    }

    /// Whether something that can happen at any time happens now: once in `n` times.
    pub fn happens(&self, n: u64) -> bool {
        self.simulation()
            .is_some_and(|mut simulation| simulation.next().is_multiple_of(n))
    }

    pub fn now(&self) -> Instant {
        let Some(mut simulation) = self.simulation() else {
            return Instant::now();
        };
        let passed = simulation.next() % Env::TICK;
        simulation.now += Duration::from_nanos(passed);
        simulation.now
    }

    pub fn sleep(&self, time: Duration) {
        match self.simulation() {
            Some(mut simulation) => simulation.now += time,
            None => std::thread::sleep(time),
        }
    }

    pub fn random<const N: usize>(&self) -> Result<[u8; N]> {
        let Some(mut simulation) = self.simulation() else {
            return system_random();
        };
        Ok(std::array::from_fn(|_| simulation.next() as u8))
    }
}

#[cfg(not(feature = "simulation"))]
impl Env {
    pub fn is_simulated(&self) -> bool {
        false
    }

    pub fn happens(&self, _n: u64) -> bool {
        false
    }

    pub fn now(&self) -> Instant {
        Instant::now()
    }

    pub fn sleep(&self, time: Duration) {
        std::thread::sleep(time);
    }

    pub fn random<const N: usize>(&self) -> Result<[u8; N]> {
        system_random()
    }
}

fn system_random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(std::io::Error::other)?;
    Ok(bytes)
}
