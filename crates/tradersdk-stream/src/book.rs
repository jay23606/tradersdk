//! Which book messages of one symbol the reader may see. Pure, so it is tested without
//! a broker.
//!
//! A book is either live or waits for a snapshot. While it waits, deltas are held, not
//! shown: when a snapshot arrives that joins them, the reader gets the snapshot and then
//! the deltas after it. A snapshot that is too old to join the held deltas is refused, so
//! a delta is never applied to a book that misses updates.

use std::collections::VecDeque;
use tradersdk_core::models::MarketDataEvent;

/// Deltas held for one symbol while it waits for a snapshot. Past this the oldest go, and
/// the snapshot has to be newer.
const MAX_HELD: usize = 4096;

#[derive(Debug)]
pub(crate) enum Step {
    /// Show these events, in this order.
    Show(Vec<MarketDataEvent>),
    /// Nothing to show: a duplicate, or a delta held for the snapshot.
    Quiet,
    /// Messages were lost before this one. The book now waits for a snapshot.
    /// `expected` is `None` when the edge restarted (new epoch).
    Lost { expected: Option<u64> },
}

#[derive(Default)]
pub(crate) struct Book {
    live: bool,
    /// Epoch and number of the newest message seen, held ones included.
    last: Option<(String, u64)>,
    /// A run of deltas without a hole, all of the epoch in `last`. Empty while live.
    held: VecDeque<(u64, MarketDataEvent)>,
}

impl Book {
    /// The reader's book cannot be continued: wait for a snapshot. Returns whether the
    /// book was live.
    pub fn stop(&mut self) -> bool {
        std::mem::replace(&mut self.live, false)
    }

    /// A delta from the book channel.
    pub fn delta(&mut self, epoch: &str, seq: u64, event: MarketDataEvent) -> Step {
        let expected = match &self.last {
            Some((e, last)) if e == epoch => {
                if seq <= *last {
                    return Step::Quiet;
                }
                Some(last + 1)
            }
            _ => None,
        };
        // The first message of a book that has seen none is not a loss.
        let in_order = expected == Some(seq) || self.last.is_none();
        self.last = Some((epoch.to_string(), seq));
        if self.live && in_order {
            return Step::Show(vec![event]);
        }
        if !in_order {
            self.held.clear();
        }
        self.held.push_back((seq, event));
        if self.held.len() > MAX_HELD {
            self.held.pop_front();
        }
        if self.stop() {
            Step::Lost { expected }
        } else {
            Step::Quiet
        }
    }

    /// A snapshot that covers the book up to `seq`, requested or sent by the edge in the
    /// book channel. `None` when it is too old to continue from.
    pub fn snapshot(
        &mut self,
        epoch: &str,
        seq: u64,
        event: MarketDataEvent,
    ) -> Option<Vec<MarketDataEvent>> {
        if let Some((e, last)) = &self.last {
            let joins = match self.held.front() {
                Some((first, _)) => e == epoch && seq + 1 >= *first,
                None => e != epoch || seq >= *last,
            };
            if !joins {
                return None;
            }
        }
        let mut out = vec![event];
        let mut newest = seq;
        for (n, delta) in self.held.drain(..) {
            if n > seq {
                newest = n;
                out.push(delta);
            }
        }
        self.last = Some((epoch.to_string(), newest));
        self.live = true;
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An event that carries a number, to see what was shown and in which order.
    fn ev(n: i64) -> MarketDataEvent {
        MarketDataEvent::Reconnected {
            exchange: String::new(),
            ts_local_ns: n,
        }
    }

    fn ids(events: &[MarketDataEvent]) -> Vec<i64> {
        events
            .iter()
            .map(|e| match e {
                MarketDataEvent::Reconnected { ts_local_ns, .. } => *ts_local_ns,
                e => panic!("{e:?}"),
            })
            .collect()
    }

    /// Delta `n` of `epoch`, as text: what the reader sees or why not.
    fn delta(b: &mut Book, epoch: &str, n: u64) -> String {
        match b.delta(epoch, n, ev(n as i64)) {
            Step::Show(e) => format!("show {:?}", ids(&e)),
            Step::Quiet => "quiet".into(),
            Step::Lost { expected } => format!("lost {expected:?}"),
        }
    }

    /// Snapshot up to `n`, shown as `-n`.
    fn snapshot(b: &mut Book, epoch: &str, n: u64) -> Option<Vec<i64>> {
        b.snapshot(epoch, n, ev(-(n as i64))).map(|e| ids(&e))
    }

    #[test]
    fn deltas_wait_for_the_snapshot_and_follow_it() {
        let mut b = Book::default();
        assert_eq!(delta(&mut b, "e1", 5), "quiet");
        assert_eq!(delta(&mut b, "e1", 6), "quiet");
        assert_eq!(snapshot(&mut b, "e1", 5), Some(vec![-5, 6]));
        assert_eq!(delta(&mut b, "e1", 7), "show [7]");
        assert_eq!(delta(&mut b, "e1", 7), "quiet");
    }

    #[test]
    fn a_snapshot_that_misses_updates_is_refused_until_one_joins() {
        let mut b = Book::default();
        assert_eq!(snapshot(&mut b, "e1", 3), Some(vec![-3]));
        assert_eq!(delta(&mut b, "e1", 9), "lost Some(4)");
        // The service lags: 4 to 8 would be missing from the book.
        for n in 4..8 {
            assert_eq!(snapshot(&mut b, "e1", n), None);
            assert_eq!(delta(&mut b, "e1", n + 6), "quiet");
        }
        assert_eq!(snapshot(&mut b, "e1", 8), Some(vec![-8, 9, 10, 11, 12, 13]));
        assert_eq!(delta(&mut b, "e1", 14), "show [14]");
    }

    #[test]
    fn a_hole_among_held_deltas_needs_a_newer_snapshot() {
        let mut b = Book::default();
        delta(&mut b, "e1", 5);
        assert_eq!(delta(&mut b, "e1", 8), "quiet", "already waiting");
        assert_eq!(snapshot(&mut b, "e1", 5), None);
        assert_eq!(snapshot(&mut b, "e1", 7), Some(vec![-7, 8]));
    }

    #[test]
    fn a_restarted_edge_makes_old_snapshots_useless() {
        let mut b = Book::default();
        assert_eq!(snapshot(&mut b, "e1", 40), Some(vec![-40]));
        assert_eq!(delta(&mut b, "e2", 1), "lost None");
        assert_eq!(snapshot(&mut b, "e1", 41), None);
        assert_eq!(snapshot(&mut b, "e2", 1), Some(vec![-1]));
        assert_eq!(delta(&mut b, "e2", 2), "show [2]");
    }

    #[test]
    fn after_a_stop_the_book_never_goes_back_in_time() {
        let mut b = Book::default();
        snapshot(&mut b, "e1", 10);
        delta(&mut b, "e1", 11);
        assert!(b.stop());
        assert!(!b.stop(), "it was not live any more");
        assert_eq!(snapshot(&mut b, "e1", 10), None);
        assert_eq!(delta(&mut b, "e1", 12), "quiet");
        assert_eq!(snapshot(&mut b, "e1", 11), Some(vec![-11, 12]));
    }

    #[test]
    fn a_long_wait_keeps_the_newest_deltas() {
        let mut b = Book::default();
        let n = MAX_HELD as u64 + 10;
        for i in 1..=n {
            delta(&mut b, "e1", i);
        }
        assert_eq!(snapshot(&mut b, "e1", 9), None, "10 is gone");
        assert_eq!(snapshot(&mut b, "e1", 10).unwrap().len(), MAX_HELD + 1);
    }
}
