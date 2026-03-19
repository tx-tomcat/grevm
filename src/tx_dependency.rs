use crate::TxId;
use ahash::AHashSet as HashSet;
use crossbeam::queue::SegQueue;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const TIER_HIGH_THRESHOLD: usize = 4;
const NO_DEP: usize = usize::MAX;

pub(crate) struct TxDependency {
    num_txs: usize,
    static_dependents: Vec<Vec<TxId>>,
    static_in_degree: Vec<AtomicUsize>,
    dynamic_dep: Vec<AtomicUsize>,
    dynamic_reverse: Vec<Mutex<Vec<TxId>>>,
    static_resolved: Vec<AtomicBool>,
    dynamic_resolved: Vec<AtomicBool>,
    onboard: Vec<AtomicBool>,
    tier_high: SegQueue<TxId>,
    tier_medium: SegQueue<TxId>,
    tier_low: SegQueue<TxId>,
    index: AtomicUsize,
}

impl TxDependency {
    pub(crate) fn new(num_txs: usize) -> Self {
        Self {
            num_txs,
            static_dependents: vec![Vec::new(); num_txs],
            static_in_degree: (0..num_txs).map(|_| AtomicUsize::new(0)).collect(),
            dynamic_dep: (0..num_txs).map(|_| AtomicUsize::new(NO_DEP)).collect(),
            dynamic_reverse: (0..num_txs).map(|_| Mutex::new(Vec::new())).collect(),
            static_resolved: (0..num_txs).map(|_| AtomicBool::new(false)).collect(),
            dynamic_resolved: (0..num_txs).map(|_| AtomicBool::new(false)).collect(),
            onboard: (0..num_txs).map(|_| AtomicBool::new(true)).collect(),
            tier_high: SegQueue::new(),
            tier_medium: SegQueue::new(),
            tier_low: SegQueue::new(),
            index: AtomicUsize::new(0),
        }
    }

    pub(crate) fn create(dependent_tx: Vec<Option<TxId>>, affect_txs: Vec<HashSet<TxId>>) -> Self {
        assert_eq!(dependent_tx.len(), affect_txs.len());
        let num_txs = dependent_tx.len();

        let static_dependents: Vec<Vec<TxId>> =
            affect_txs.iter().map(|set| set.iter().copied().collect()).collect();

        // Count how many predecessors each tx has.
        // affect_txs[j] contains txs that depend on j. Count appearances.
        let mut in_degrees = vec![0usize; num_txs];
        for set in &affect_txs {
            for &dep in set {
                in_degrees[dep] += 1;
            }
        }

        Self {
            num_txs,
            static_dependents,
            static_in_degree: in_degrees.into_iter().map(AtomicUsize::new).collect(),
            dynamic_dep: (0..num_txs).map(|_| AtomicUsize::new(NO_DEP)).collect(),
            dynamic_reverse: (0..num_txs).map(|_| Mutex::new(Vec::new())).collect(),
            static_resolved: (0..num_txs).map(|_| AtomicBool::new(false)).collect(),
            dynamic_resolved: (0..num_txs).map(|_| AtomicBool::new(false)).collect(),
            onboard: (0..num_txs).map(|_| AtomicBool::new(true)).collect(),
            tier_high: SegQueue::new(),
            tier_medium: SegQueue::new(),
            tier_low: SegQueue::new(),
            index: AtomicUsize::new(0),
        }
    }

    fn try_enqueue(&self, txid: TxId) {
        if self.static_in_degree[txid].load(Ordering::Acquire) == 0
            && self.dynamic_dep[txid].load(Ordering::Acquire) == NO_DEP
        {
            self.enqueue_to_tier(txid);
        }
    }

    fn enqueue_to_tier(&self, txid: TxId) {
        self.onboard[txid].store(true, Ordering::Release);
        let count = self.static_dependents[txid].len();
        if count >= TIER_HIGH_THRESHOLD {
            self.tier_high.push(txid);
        } else if count >= 1 {
            self.tier_medium.push(txid);
        } else {
            self.tier_low.push(txid);
        }
    }

    pub(crate) fn index(&self) -> usize {
        self.index.load(Ordering::Relaxed)
    }

    pub(crate) fn next(&self) -> Option<TxId> {
        // 1. Drain tiered queues in priority order
        for tier in [&self.tier_high, &self.tier_medium, &self.tier_low] {
            while let Some(txid) = tier.pop() {
                if self.onboard[txid]
                    .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Some(txid);
                }
            }
        }

        // 2. Fallback: sequential cursor for initial dispatch
        if self.index.load(Ordering::Relaxed) < self.num_txs {
            let idx = self.index.fetch_add(1, Ordering::AcqRel);
            if idx < self.num_txs
                && self.onboard[idx]
                    .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                if self.static_in_degree[idx].load(Ordering::Acquire) == 0
                    && self.dynamic_dep[idx].load(Ordering::Acquire) == NO_DEP
                {
                    return Some(idx);
                }
                self.onboard[idx].store(true, Ordering::Release);
            }
        }

        None
    }

    pub(crate) fn remove(&self, txid: TxId, pop_next: bool) -> Option<TxId> {
        let mut next = None;

        // Static edges — guarded by static_resolved (set once, NEVER reset)
        if self.static_resolved[txid]
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            for &dep in &self.static_dependents[txid] {
                let prev = self.static_in_degree[dep].fetch_sub(1, Ordering::AcqRel);
                if prev == 1 {
                    if pop_next
                        && dep == txid + 1
                        && self.index.load(Ordering::Relaxed) > dep
                        && self.dynamic_dep[dep].load(Ordering::Acquire) == NO_DEP
                        && self.onboard[dep]
                            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                    {
                        next = Some(dep);
                        continue;
                    }
                    self.try_enqueue(dep);
                }
            }
        }

        // Dynamic reverse edges — guarded by dynamic_resolved (reset on re-schedule)
        if self.dynamic_resolved[txid]
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let mut reverse = self.dynamic_reverse[txid].lock();
            for &dep in reverse.iter() {
                if self.dynamic_dep[dep]
                    .compare_exchange(txid, NO_DEP, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    self.try_enqueue(dep);
                }
            }
            reverse.clear();
        }

        next
    }

    pub(crate) fn add(&self, txid: TxId, dep_id: Option<TxId>) {
        self.dynamic_resolved[txid].store(false, Ordering::Release);

        if let Some(dep_id) = dep_id {
            self.dynamic_dep[txid].store(dep_id, Ordering::Release);
            self.onboard[txid].store(true, Ordering::Release);
            self.dynamic_reverse[dep_id].lock().push(txid);
            self.dynamic_resolved[dep_id].store(false, Ordering::Release);
            self.onboard[dep_id].store(true, Ordering::Release);
            self.try_enqueue(dep_id);
            self.try_enqueue(txid);
        } else {
            self.dynamic_dep[txid].store(NO_DEP, Ordering::Release);
            self.onboard[txid].store(true, Ordering::Release);
            self.try_enqueue(txid);
        }
    }

    pub(crate) fn key_tx(&self, txid: TxId, commit_idx: &AtomicUsize) {
        self.dynamic_resolved[txid].store(false, Ordering::Release);

        if txid > commit_idx.load(Ordering::Acquire) {
            self.dynamic_dep[txid].store(txid, Ordering::Release);
        }
        self.onboard[txid].store(true, Ordering::Release);
        self.try_enqueue(txid);
    }

    pub(crate) fn commit(&self, txid: TxId) {
        let next = txid + 1;
        if next < self.num_txs {
            // Clear sequential dependency
            let _ = self.dynamic_dep[next].compare_exchange(
                txid,
                NO_DEP,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            // Clear self-referential dep (from key_tx)
            let _ = self.dynamic_dep[next].compare_exchange(
                next,
                NO_DEP,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            self.try_enqueue(next);
        }
    }

    #[allow(dead_code)]
    pub(crate) fn print(&self) {
        let deps: Vec<(TxId, usize, usize)> = (0..self.num_txs)
            .map(|i| {
                (
                    i,
                    self.static_in_degree[i].load(Ordering::Relaxed),
                    self.dynamic_dep[i].load(Ordering::Relaxed),
                )
            })
            .collect();
        let static_deps: Vec<(TxId, &Vec<TxId>)> =
            self.static_dependents.iter().enumerate().filter(|(_, v)| !v.is_empty()).collect();
        tracing::debug!(
            target: "grevm::tx_dependency",
            ?deps,
            ?static_deps,
            "dependency state dump",
        );
    }
}
