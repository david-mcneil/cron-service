//! Where the service gets random numbers from. It uses them for IDs, and to
//! spread out what would otherwise happen at the same moment.
//!
//! There is one source for all of them. A test that gives it a fixed seed gets
//! the same numbers each time, so it can repeat a run that went wrong.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};

/// The service's only source of randomness. A test that seeds it gets the same
/// choices on every run.
pub struct Random {
    rng: Mutex<StdRng>,
    #[cfg(test)]
    picks_start: bool,
}

impl Random {
    #[cfg(feature = "server")]
    pub fn from_system() -> Self {
        Self::new(StdRng::from_os_rng())
    }

    #[cfg(any(test, feature = "try-it"))]
    pub fn from_seed(seed: u64) -> Self {
        Self::new(StdRng::seed_from_u64(seed))
    }

    /// Picks the first moment of every span. So a test knows when events fire, and can
    /// have many of them at one moment, as after an outage.
    #[cfg(test)]
    pub fn that_picks_the_start(seed: u64) -> Self {
        Self {
            picks_start: true,
            ..Self::from_seed(seed)
        }
    }

    fn new(rng: StdRng) -> Self {
        Self {
            rng: Mutex::new(rng),
            #[cfg(test)]
            picks_start: false,
        }
    }

    /// A number from 0 up to, but not including, 1.
    pub fn fraction(&self) -> f64 {
        #[cfg(test)]
        if self.picks_start {
            return 0.0;
        }
        self.rng().random()
    }

    /// 128 random bits as 32 hexadecimal digits, for any type of ID.
    pub fn id<T: From<String>>(&self) -> T {
        format!("{:032x}", self.rng().random::<u128>()).into()
    }

    /// Up to 10% more or less than `interval`, so that processes started
    /// together do not keep acting at the same moment.
    pub fn around(&self, interval: Duration) -> Duration {
        interval.mul_f64(0.9 + 0.2 * self.fraction())
    }

    /// Mixes the order of things to choose from, such as shards, so that
    /// several servers do not all begin with the same one.
    pub fn shuffle<T>(&self, items: &mut [T]) {
        items.shuffle(&mut *self.rng());
    }

    fn rng(&self) -> MutexGuard<'_, StdRng> {
        self.rng.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seed_repeats_its_choices() {
        let (a, b) = (Random::from_seed(7), Random::from_seed(7));
        assert_eq!(a.id::<String>(), b.id::<String>());
        assert_eq!(a.fraction(), b.fraction());
    }

    #[test]
    fn around_stays_within_ten_percent() {
        let random = Random::from_seed(1);
        for _ in 0..1000 {
            let pause = random.around(Duration::from_millis(1000));
            assert!((900..=1100).contains(&pause.as_millis()), "{pause:?}");
        }
    }

    #[test]
    fn ids_have_a_fixed_length() {
        assert_eq!(Random::from_seed(1).id::<String>().len(), 32);
    }
}
