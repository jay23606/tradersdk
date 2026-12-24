//! A locally maintained L2 order book.
//!
//! [`LocalBook`] deliberately stores price levels in ordered maps rather than a
//! `Vec`: a delta can update or remove an arbitrary level without relying on
//! the order in which a venue sent it.  It is intended to be fed directly with
//! [`BookUpdate`] values from a [`MarketDataStream`](crate::traits::MarketDataStream).

use std::{cmp::Ordering, collections::BTreeMap};

use thiserror::Error;

use super::{BookUpdate, BookUpdateKind, OrderbookLevel};

/// An error while applying an incremental order-book update.
#[derive(Debug, Error)]
pub enum BookError {
    /// Prices must be finite so that their ordering is stable.
    #[error("book level has a non-finite price: {0}")]
    InvalidPrice(f64),

    /// Quantities must be finite and non-negative.  Zero removes a level.
    #[error("book level has an invalid quantity: {0}")]
    InvalidQuantity(f64),

    /// A delta cannot be applied before the initial snapshot.
    #[error("received a book delta before an initial snapshot")]
    MissingSnapshot,

    /// The update's explicit previous sequence does not match the local one.
    #[error("book sequence gap: expected previous sequence {expected}, got {got:?}")]
    PreviousSequenceGap { expected: u64, got: Option<u64> },

    /// The update's sequence range does not cover the next expected sequence.
    #[error("book sequence gap: expected sequence {expected}, got range {first:?}..={last:?}")]
    SequenceGap {
        expected: u64,
        first: Option<u64>,
        last: Option<u64>,
    },

    /// There is no representable next sequence after `u64::MAX`.
    #[error("book sequence overflow after {0}")]
    SequenceOverflow(u64),
}

/// A total-order key for a finite `f64` price.
///
/// `f64` does not implement [`Ord`] because NaN is unordered.  Levels are
/// validated before they become keys, and `total_cmp` gives the map a stable
/// ordering (including the otherwise distinct `-0.0` and `0.0` bit patterns).
#[derive(Debug, Clone, Copy)]
struct Price(f64);

impl Price {
    fn new(value: f64) -> Result<Self, BookError> {
        if value.is_finite() {
            Ok(Self(value))
        } else {
            Err(BookError::InvalidPrice(value))
        }
    }

    fn value(self) -> f64 {
        self.0
    }
}

impl PartialEq for Price {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for Price {}

impl PartialOrd for Price {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Price {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// A BTreeMap-backed local L2 book for one symbol.
///
/// Bids are sorted ascending internally (so their best level is `next_back`),
/// while asks are sorted ascending (so their best level is `next`).  A
/// snapshot replaces both maps.  Deltas patch individual absolute quantities;
/// a zero quantity removes the corresponding price level.
#[derive(Debug, Default, Clone)]
pub struct LocalBook {
    bids: BTreeMap<Price, f64>,
    asks: BTreeMap<Price, f64>,
    last_seq: Option<u64>,
    initialized: bool,
}

impl LocalBook {
    /// Construct an empty, not-yet-synchronised book.
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply one snapshot or delta atomically.
    ///
    /// Validation and sequence checking happen before either side of the book
    /// is changed.  Callers that receive [`BookError::SequenceGap`] should
    /// discard the book and wait for the adapter's next snapshot.
    pub fn apply(&mut self, update: &BookUpdate) -> Result<(), BookError> {
        Self::validate_levels(&update.bids)?;
        Self::validate_levels(&update.asks)?;
        self.check_sequence(update)?;

        match update.kind {
            BookUpdateKind::Snapshot => {
                let mut bids = BTreeMap::new();
                let mut asks = BTreeMap::new();
                Self::patch_levels(&mut bids, &update.bids)?;
                Self::patch_levels(&mut asks, &update.asks)?;
                self.bids = bids;
                self.asks = asks;
                self.initialized = true;
            }
            BookUpdateKind::Delta => {
                Self::patch_levels(&mut self.bids, &update.bids)?;
                Self::patch_levels(&mut self.asks, &update.asks)?;
            }
        }

        if update.kind == BookUpdateKind::Snapshot || update.last_seq.is_some() {
            self.last_seq = update.last_seq;
        }

        Ok(())
    }

    /// Validate whether an update is contiguous with the current book.
    ///
    /// A snapshot always establishes a new sequence baseline.  A delta with a
    /// `prev_seq` is checked by it alone: such venues leave holes between
    /// their numbers.  Otherwise, if both a local last sequence and an incoming
    /// range are available, the next expected sequence must lie within
    /// `[first_seq, last_seq]`.  This also handles venues which coalesce
    /// several changes into one message.
    pub fn check_sequence(&self, update: &BookUpdate) -> Result<(), BookError> {
        if update.kind == BookUpdateKind::Snapshot {
            return Ok(());
        }

        if !self.initialized {
            return Err(BookError::MissingSnapshot);
        }

        let Some(previous) = self.last_seq else {
            return Ok(());
        };
        if let Some(prev_seq) = update.prev_seq {
            if prev_seq != previous {
                return Err(BookError::PreviousSequenceGap {
                    expected: previous,
                    got: Some(prev_seq),
                });
            }
            return Ok(());
        }

        let expected = previous
            .checked_add(1)
            .ok_or(BookError::SequenceOverflow(previous))?;

        let first = update.first_seq.or(update.last_seq);
        let last = update.last_seq.or(update.first_seq);
        if let (Some(first), Some(last)) = (first, last) {
            if first > expected || last < expected {
                return Err(BookError::SequenceGap {
                    expected,
                    first: Some(first),
                    last: Some(last),
                });
            }
        }

        Ok(())
    }

    /// Whether a snapshot has been applied since construction or the last
    /// caller-initiated reset.
    pub fn is_initialized(&self) -> bool {
        self.initialized
    }

    /// Clear the book and forget its sequence baseline.
    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_seq = None;
        self.initialized = false;
    }

    /// The last exchange sequence successfully applied, if the venue supplies
    /// one.
    pub fn last_sequence(&self) -> Option<u64> {
        self.last_seq
    }

    /// Best bid price.
    pub fn best_bid(&self) -> Option<f64> {
        self.bids.last_key_value().map(|(price, _)| price.value())
    }

    /// Best ask price.
    pub fn best_ask(&self) -> Option<f64> {
        self.asks.first_key_value().map(|(price, _)| price.value())
    }

    /// Mid price when both sides have a best level.
    pub fn mid(&self) -> Option<f64> {
        match (self.best_bid(), self.best_ask()) {
            (Some(bid), Some(ask)) => Some((bid + ask) / 2.0),
            _ => None,
        }
    }

    /// The `n` best bid and ask levels, in market order.
    ///
    /// Bids are returned descending by price and asks ascending by price.
    pub fn top(&self, n: usize) -> (Vec<OrderbookLevel>, Vec<OrderbookLevel>) {
        (self.top_bids(n), self.top_asks(n))
    }

    /// The `n` best bids, descending by price.
    pub fn top_bids(&self, n: usize) -> Vec<OrderbookLevel> {
        self.bids
            .iter()
            .rev()
            .take(n)
            .map(|(price, quantity)| OrderbookLevel::new(price.value(), *quantity))
            .collect()
    }

    /// The `n` best asks, ascending by price.
    pub fn top_asks(&self, n: usize) -> Vec<OrderbookLevel> {
        self.asks
            .iter()
            .take(n)
            .map(|(price, quantity)| OrderbookLevel::new(price.value(), *quantity))
            .collect()
    }

    /// Number of price levels on each side.
    pub fn len(&self) -> (usize, usize) {
        (self.bids.len(), self.asks.len())
    }

    /// Whether both sides are empty.
    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    fn validate_levels(levels: &[OrderbookLevel]) -> Result<(), BookError> {
        for level in levels {
            Price::new(level.price)?;
            if !level.quantity.is_finite() || level.quantity < 0.0 {
                return Err(BookError::InvalidQuantity(level.quantity));
            }
        }
        Ok(())
    }

    fn patch_levels(
        side: &mut BTreeMap<Price, f64>,
        levels: &[OrderbookLevel],
    ) -> Result<(), BookError> {
        for level in levels {
            let price = Price::new(level.price)?;
            if level.quantity == 0.0 {
                side.remove(&price);
            } else {
                side.insert(price, level.quantity);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn update(
        kind: BookUpdateKind,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
        first_seq: Option<u64>,
        last_seq: Option<u64>,
        prev_seq: Option<u64>,
    ) -> BookUpdate {
        BookUpdate {
            exchange: "test".to_string(),
            symbol: "BTCUSDT".to_string(),
            kind,
            bids: bids
                .iter()
                .map(|(price, quantity)| OrderbookLevel::new(*price, *quantity))
                .collect(),
            asks: asks
                .iter()
                .map(|(price, quantity)| OrderbookLevel::new(*price, *quantity))
                .collect(),
            first_seq,
            last_seq,
            prev_seq,
            ts_exchange_ms: 0,
            ts_local_ns: 0,
        }
    }

    #[test]
    fn snapshot_replaces_and_delta_patches_levels() {
        let mut book = LocalBook::new();
        book.apply(&update(
            BookUpdateKind::Snapshot,
            &[(100.0, 2.0), (99.0, 3.0)],
            &[(101.0, 4.0), (102.0, 5.0)],
            Some(10),
            Some(10),
            None,
        ))
        .unwrap();

        book.apply(&update(
            BookUpdateKind::Delta,
            &[(100.0, 0.0), (98.0, 1.5)],
            &[(101.0, 6.0), (102.0, 0.0)],
            Some(11),
            Some(11),
            None,
        ))
        .unwrap();

        assert_eq!(book.best_bid(), Some(99.0));
        assert_eq!(book.best_ask(), Some(101.0));
        assert_eq!(book.mid(), Some(100.0));
        assert_eq!(book.last_sequence(), Some(11));
        assert_eq!(book.top_bids(2)[0].price, 99.0);
        assert_eq!(book.top_bids(2)[1].price, 98.0);
        assert_eq!(book.top_asks(2)[0].quantity, 6.0);
    }

    #[test]
    fn snapshot_replaces_all_existing_levels() {
        let mut book = LocalBook::new();
        book.apply(&update(
            BookUpdateKind::Snapshot,
            &[(100.0, 1.0)],
            &[(101.0, 1.0)],
            Some(1),
            Some(1),
            None,
        ))
        .unwrap();
        book.apply(&update(
            BookUpdateKind::Snapshot,
            &[(98.0, 2.0)],
            &[(103.0, 2.0)],
            Some(20),
            Some(20),
            None,
        ))
        .unwrap();

        let (bids, asks) = book.top(5);
        assert_eq!(bids.len(), 1);
        assert_eq!(bids[0].price, 98.0);
        assert_eq!(bids[0].quantity, 2.0);
        assert_eq!(asks.len(), 1);
        assert_eq!(asks[0].price, 103.0);
        assert_eq!(asks[0].quantity, 2.0);
        assert_eq!(book.last_sequence(), Some(20));
    }

    #[test]
    fn detects_sequence_gaps_before_mutating_the_book() {
        let mut book = LocalBook::new();
        book.apply(&update(
            BookUpdateKind::Snapshot,
            &[(100.0, 1.0)],
            &[(101.0, 1.0)],
            Some(10),
            Some(10),
            None,
        ))
        .unwrap();

        let result = book.apply(&update(
            BookUpdateKind::Delta,
            &[(100.0, 9.0)],
            &[],
            Some(12),
            Some(12),
            None,
        ));

        assert!(matches!(
            result,
            Err(BookError::SequenceGap {
                expected: 11,
                first: Some(12),
                last: Some(12)
            })
        ));
        assert_eq!(book.top_bids(1)[0].quantity, 1.0);
        assert_eq!(book.last_sequence(), Some(10));
    }

    #[test]
    fn accepts_coalesced_range_and_checks_explicit_previous_sequence() {
        let mut book = LocalBook::new();
        book.apply(&update(
            BookUpdateKind::Snapshot,
            &[(100.0, 1.0)],
            &[(101.0, 1.0)],
            Some(10),
            Some(10),
            None,
        ))
        .unwrap();

        book.apply(&update(
            BookUpdateKind::Delta,
            &[(100.0, 2.0)],
            &[],
            Some(9),
            Some(12),
            Some(10),
        ))
        .unwrap();
        assert_eq!(book.last_sequence(), Some(12));

        let result = book.check_sequence(&update(
            BookUpdateKind::Delta,
            &[],
            &[],
            Some(13),
            Some(13),
            Some(11),
        ));
        assert!(matches!(
            result,
            Err(BookError::PreviousSequenceGap {
                expected: 12,
                got: Some(11)
            })
        ));
    }

    #[test]
    fn an_update_that_names_the_one_before_it_may_skip_numbers() {
        let mut book = LocalBook::new();
        let step = |last: u64, previous: u64, quantity: f64| {
            update(
                BookUpdateKind::Delta,
                &[(100.0, quantity)],
                &[],
                Some(last),
                Some(last),
                Some(previous),
            )
        };
        book.apply(&update(
            BookUpdateKind::Snapshot,
            &[(100.0, 1.0)],
            &[(101.0, 1.0)],
            Some(10),
            Some(10),
            None,
        ))
        .unwrap();

        book.apply(&step(5_000, 10, 2.0)).unwrap();
        // The numbers of OKX start again after maintenance.
        book.apply(&step(3, 5_000, 3.0)).unwrap();
        assert_eq!(book.top_bids(1)[0].quantity, 3.0);
        assert_eq!(book.last_sequence(), Some(3));

        // The next number, but the update before it is missing.
        assert!(matches!(
            book.apply(&step(4, 2, 4.0)),
            Err(BookError::PreviousSequenceGap {
                expected: 3,
                got: Some(2)
            })
        ));
        assert_eq!(book.top_bids(1)[0].quantity, 3.0);
        assert_eq!(book.last_sequence(), Some(3));
    }

    #[test]
    fn validates_levels_and_requires_initial_snapshot() {
        let mut book = LocalBook::new();
        assert!(matches!(
            book.apply(&update(
                BookUpdateKind::Delta,
                &[(100.0, 1.0)],
                &[],
                None,
                None,
                None,
            )),
            Err(BookError::MissingSnapshot)
        ));
        assert!(matches!(
            book.apply(&update(
                BookUpdateKind::Snapshot,
                &[(f64::NAN, 1.0)],
                &[],
                None,
                None,
                None,
            )),
            Err(BookError::InvalidPrice(_))
        ));
        assert!(matches!(
            book.apply(&update(
                BookUpdateKind::Snapshot,
                &[(100.0, -1.0)],
                &[],
                None,
                None,
                None,
            )),
            Err(BookError::InvalidQuantity(_))
        ));
        assert!(book.is_empty());
    }
}
