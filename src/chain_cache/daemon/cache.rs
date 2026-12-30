//! Caching policies for the chain cache.

// TODO: consider chain length and total bytes as caching dimensions.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

pub trait CachePolicy: Send + Sync + 'static {
    fn should_admit(&self, chain_id: &str, free_slabs: usize, total_slabs: usize) -> bool;

    fn record_access(&self, chain_id: &str);

    fn record_evict(&self, chain_id: &str);

    fn select_evictions(&self, needed_slabs: usize, unleased: &[(String, usize)]) -> Vec<String>;
}

impl<C: CachePolicy> CachePolicy for Arc<C> {
    fn should_admit(&self, chain_id: &str, free_slabs: usize, total_slabs: usize) -> bool {
        (**self).should_admit(chain_id, free_slabs, total_slabs)
    }

    fn record_access(&self, chain_id: &str) {
        (**self).record_access(chain_id);
    }

    fn record_evict(&self, chain_id: &str) {
        (**self).record_evict(chain_id);
    }

    fn select_evictions(&self, needed_slabs: usize, unleased: &[(String, usize)]) -> Vec<String> {
        (**self).select_evictions(needed_slabs, unleased)
    }
}

struct LruState {
    last_used: HashMap<String, u64>,
    tick: u64,
}

pub struct LruCache {
    state: Mutex<LruState>,
}

impl LruCache {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(LruState {
                last_used: HashMap::new(),
                tick: 0,
            }),
        }
    }
}

impl Default for LruCache {
    fn default() -> Self {
        Self::new()
    }
}

impl CachePolicy for LruCache {
    fn should_admit(&self, _chain_id: &str, _free_slabs: usize, _total_slabs: usize) -> bool {
        true
    }

    fn record_access(&self, chain_id: &str) {
        let mut state = self.state.lock().unwrap();
        state.tick += 1;
        let tick = state.tick;
        state.last_used.insert(chain_id.to_owned(), tick);
    }

    fn record_evict(&self, chain_id: &str) {
        self.state.lock().unwrap().last_used.remove(chain_id);
    }

    fn select_evictions(&self, needed_slabs: usize, unleased: &[(String, usize)]) -> Vec<String> {
        let state = self.state.lock().unwrap();
        let mut candidates: Vec<(&str, usize, u64)> = unleased
            .iter()
            .map(|(id, slabs)| {
                let ts = state.last_used.get(id).copied().unwrap_or(0);

                (id.as_str(), *slabs, ts)
            })
            .collect();

        candidates.sort_by_key(|&(_, _, ts)| ts);

        let mut victims = Vec::new();
        let mut freed = 0usize;
        for (id, slabs, _) in candidates {
            if freed >= needed_slabs {
                break;
            }

            victims.push(id.to_owned());
            freed += slabs;
        }

        if freed < needed_slabs {
            return Vec::new();
        }

        victims
    }
}

const DEFAULT_FREE_WATERMARK: f64 = 0.30;

pub struct SecondTouchLru {
    free_watermark: f64,
    /// Chains that have been seen, but have not yet been admitted into the cache.
    seen: Mutex<HashSet<String>>,
    lru: LruCache,
}

impl SecondTouchLru {
    pub fn new(free_watermark: f64) -> Self {
        Self {
            free_watermark: free_watermark.clamp(0.0, 1.0),
            seen: Mutex::new(HashSet::new()),
            lru: LruCache::new(),
        }
    }
}

impl Default for SecondTouchLru {
    fn default() -> Self {
        Self::new(DEFAULT_FREE_WATERMARK)
    }
}

impl CachePolicy for SecondTouchLru {
    fn should_admit(&self, chain_id: &str, free_slabs: usize, total_slabs: usize) -> bool {
        let mut seen = self.seen.lock().unwrap();
        let free_ratio = if total_slabs == 0 {
            0.0
        } else {
            free_slabs as f64 / total_slabs as f64
        };

        if free_ratio >= self.free_watermark {
            seen.remove(chain_id);

            return true;
        }

        if seen.remove(chain_id) {
            return true;
        }

        seen.insert(chain_id.to_owned());

        false
    }

    fn record_access(&self, chain_id: &str) {
        self.lru.record_access(chain_id);
        self.seen.lock().unwrap().remove(chain_id);
    }

    fn record_evict(&self, chain_id: &str) {
        self.lru.record_evict(chain_id);
    }

    fn select_evictions(&self, needed_slabs: usize, unleased: &[(String, usize)]) -> Vec<String> {
        self.lru.select_evictions(needed_slabs, unleased)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_lru_always_admits_and_evicts_oldest_first() {
        let policy = LruCache::new();

        assert!(policy.should_admit("c1", 0, 10));
        assert!(policy.should_admit("c2", 0, 0));

        policy.record_access("c1");
        policy.record_access("c2");
        policy.record_access("c3");
        policy.record_access("c1");

        let unleased = vec![("c1".into(), 1), ("c2".into(), 1), ("c3".into(), 1)];
        assert_eq!(policy.select_evictions(2, &unleased), vec!["c2", "c3"]);

        policy.record_evict("c2");
        let remaining = vec![("c1".into(), 1), ("c3".into(), 1)];
        assert_eq!(policy.select_evictions(1, &remaining), vec!["c3"]);
    }

    #[test]
    fn admits_immediately_above_watermark_and_requires_second_touch_below() {
        let policy = SecondTouchLru::new(0.5);

        assert!(policy.should_admit("c-high", 5, 10));

        assert!(!policy.should_admit("c-low", 2, 10));
        assert!(policy.should_admit("c-low", 2, 10));
    }

    #[test]
    fn clamps_watermarks_and_handles_zero_total_slabs() {
        let always_admit = SecondTouchLru::new(-0.5);
        assert!(always_admit.should_admit("c1", 0, 10));

        let always_second_touch = SecondTouchLru::new(1.5);
        assert!(!always_second_touch.should_admit("c2", 9, 10));
        assert!(always_second_touch.should_admit("c2", 9, 10));
        assert!(always_second_touch.should_admit("c3", 10, 10));

        let zero_pool = SecondTouchLru::new(0.3);
        assert!(!zero_pool.should_admit("c4", 0, 0));
        assert!(zero_pool.should_admit("c4", 0, 0));
    }

    #[test]
    fn requires_second_touch_again_after_admission_and_eviction() {
        let policy = SecondTouchLru::new(0.5);

        assert!(!policy.should_admit("c1", 1, 10));
        assert!(policy.should_admit("c1", 1, 10));
        policy.record_access("c1");
        policy.record_evict("c1");

        assert!(!policy.should_admit("c1", 1, 10));
        assert!(policy.should_admit("c1", 1, 10));
    }

    #[test]
    fn clears_seen_entry_when_admitted_above_watermark() {
        let policy = SecondTouchLru::new(0.5);

        assert!(!policy.should_admit("c1", 1, 10));
        assert!(policy.should_admit("c1", 8, 10));

        assert!(!policy.should_admit("c1", 1, 10));
    }

    #[test]
    fn selects_least_recently_used_unleased_chains() {
        let policy = SecondTouchLru::new(0.3);
        policy.record_access("c1");
        policy.record_access("c2");
        policy.record_access("c3");
        policy.record_access("c1");

        let unleased = vec![("c1".into(), 2), ("c2".into(), 1), ("c3".into(), 2)];

        assert_eq!(policy.select_evictions(2, &unleased), vec!["c2", "c3"]);
        assert_eq!(policy.select_evictions(1, &unleased), vec!["c2"]);
        assert!(policy.select_evictions(0, &unleased).is_empty());
        assert!(policy.select_evictions(10, &unleased).is_empty());
    }
}
