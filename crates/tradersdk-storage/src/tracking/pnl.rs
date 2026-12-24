//! PnL (Profit and Loss) tracking.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tradersdk_core::models::PositionSide;

/// A single trade record.
///
/// The profit is counted for spot and for perpetuals that settle in their quote
/// currency.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradeRecord {
    /// Trade ID.
    pub id: String,
    /// Trading symbol.
    pub symbol: String,
    /// Side of the position. `"BUY".parse()` gives a long one.
    pub side: PositionSide,
    /// Trade quantity.
    pub quantity: Decimal,
    /// Entry price.
    pub entry_price: Decimal,
    /// Exit price (if closed).
    pub exit_price: Option<Decimal>,
    /// Entry timestamp in microseconds.
    pub entry_time_us: i64,
    /// Exit timestamp in microseconds (if closed).
    pub exit_time_us: Option<i64>,
    /// Realized PnL before fees (if closed).
    pub realized_pnl: Option<Decimal>,
    /// Fees paid.
    pub fees: Decimal,
    /// Exchange name.
    pub exchange: String,
}

impl TradeRecord {
    /// Create a new trade record.
    pub fn new(
        id: &str,
        symbol: &str,
        side: PositionSide,
        quantity: Decimal,
        entry_price: Decimal,
        exchange: &str,
    ) -> Self {
        Self {
            id: id.to_string(),
            symbol: symbol.to_string(),
            side,
            quantity,
            entry_price,
            exit_price: None,
            entry_time_us: chrono::Utc::now().timestamp_micros(),
            exit_time_us: None,
            realized_pnl: None,
            fees: Decimal::ZERO,
            exchange: exchange.to_string(),
        }
    }

    /// Close the trade and calculate PnL.
    pub fn close(&mut self, exit_price: Decimal) {
        self.exit_price = Some(exit_price);
        self.exit_time_us = Some(chrono::Utc::now().timestamp_micros());
        let gain = match self.side {
            PositionSide::Long => exit_price - self.entry_price,
            PositionSide::Short => self.entry_price - exit_price,
        };
        self.realized_pnl = Some(gain * self.quantity);
    }

    /// Check if trade is closed.
    pub fn is_closed(&self) -> bool {
        self.exit_price.is_some()
    }

    /// Realized PnL after fees (if closed).
    pub fn net_pnl(&self) -> Option<Decimal> {
        self.realized_pnl.map(|pnl| pnl - self.fees)
    }

    /// Get trade duration in microseconds.
    pub fn duration_us(&self) -> Option<i64> {
        self.exit_time_us.map(|exit| exit - self.entry_time_us)
    }
}

/// PnL summary of closed trades.
///
/// Whether a trade won, and how much, is counted after its fees.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PnLSummary {
    /// Total number of trades.
    pub total_trades: u32,
    /// Number of winning trades.
    pub winning_trades: u32,
    /// Number of losing trades.
    pub losing_trades: u32,
    /// Total realized PnL before fees.
    pub total_pnl: Decimal,
    /// Total fees paid.
    pub total_fees: Decimal,
    /// Net PnL (after fees).
    pub net_pnl: Decimal,
    /// Win rate percentage.
    pub win_rate: f64,
    /// Average win amount.
    pub avg_win: Decimal,
    /// Average loss amount, below zero.
    pub avg_loss: Decimal,
    /// Largest win.
    pub largest_win: Decimal,
    /// Largest loss, below zero.
    pub largest_loss: Decimal,
    /// Profit factor (gross profit / gross loss). `None` without a losing trade.
    pub profit_factor: Option<f64>,
}

impl PnLSummary {
    /// Count the closed trades among `trades`.
    pub fn of<'a>(trades: impl IntoIterator<Item = &'a TradeRecord>) -> Self {
        let mut summary = Self::default();
        let (mut wins, mut losses) = (Decimal::ZERO, Decimal::ZERO);
        for trade in trades {
            let (Some(gross), Some(net)) = (trade.realized_pnl, trade.net_pnl()) else {
                continue;
            };
            summary.total_trades += 1;
            summary.total_pnl += gross;
            summary.total_fees += trade.fees;
            summary.net_pnl += net;
            if net > Decimal::ZERO {
                summary.winning_trades += 1;
                summary.largest_win = summary.largest_win.max(net);
                wins += net;
            } else if net < Decimal::ZERO {
                summary.losing_trades += 1;
                summary.largest_loss = summary.largest_loss.min(net);
                losses += net;
            }
        }
        if summary.total_trades > 0 {
            summary.win_rate =
                f64::from(summary.winning_trades) / f64::from(summary.total_trades) * 100.0;
        }
        if summary.winning_trades > 0 {
            summary.avg_win = wins / Decimal::from(summary.winning_trades);
        }
        if summary.losing_trades > 0 {
            summary.avg_loss = losses / Decimal::from(summary.losing_trades);
            summary.profit_factor = wins
                .to_f64()
                .zip(losses.abs().to_f64())
                .map(|(wins, losses)| wins / losses);
        }
        summary
    }
}

/// PnL tracker for trading performance analysis.
#[derive(Debug, Clone, Default)]
pub struct PnLTracker {
    trades: Vec<TradeRecord>,
}

impl PnLTracker {
    /// Create a new PnL tracker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a trade record.
    pub fn add_trade(&mut self, trade: TradeRecord) {
        self.trades.push(trade);
    }

    /// Get all trades.
    pub fn trades(&self) -> &[TradeRecord] {
        &self.trades
    }

    /// Get trades for a specific symbol.
    pub fn trades_for_symbol(&self, symbol: &str) -> Vec<&TradeRecord> {
        self.trades.iter().filter(|t| t.symbol == symbol).collect()
    }

    /// Get PnL summary for a symbol. `None` when it has no trades.
    pub fn get_summary(&self, symbol: &str) -> Option<PnLSummary> {
        let trades = self.trades_for_symbol(symbol);
        (!trades.is_empty()).then(|| PnLSummary::of(trades))
    }

    /// Get overall PnL summary.
    pub fn get_total_summary(&self) -> PnLSummary {
        PnLSummary::of(&self.trades)
    }

    /// Clear all trades.
    pub fn clear(&mut self) {
        self.trades.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tradersdk_core::models::OrderSide;

    fn trade(side: PositionSide, entry: i64, exit: i64, fees: i64) -> TradeRecord {
        let mut trade = TradeRecord::new(
            "1",
            "BTCUSDT",
            side,
            Decimal::ONE,
            Decimal::from(entry),
            "binance",
        );
        trade.fees = Decimal::from(fees);
        trade.close(Decimal::from(exit));
        trade
    }

    #[test]
    fn the_side_decides_the_sign() {
        let long = trade(PositionSide::Long, 50_000, 51_000, 0);
        assert_eq!(long.realized_pnl, Some(Decimal::from(1000)));
        let short = trade(PositionSide::Short, 50_000, 51_000, 0);
        assert_eq!(short.realized_pnl, Some(Decimal::from(-1000)));

        // An order side in capitals was counted as a short position before.
        let bought = OrderSide::Buy.to_string().parse().unwrap();
        let trade = trade(bought, 50_000, 51_000, 0);
        assert_eq!(trade.realized_pnl, Some(Decimal::from(1000)));
        assert!(trade.duration_us().unwrap() >= 0);
    }

    #[test]
    fn fees_are_taken_once() {
        let mut tracker = PnLTracker::new();
        tracker.add_trade(trade(PositionSide::Long, 50_000, 51_000, 10));
        let summary = tracker.get_total_summary();
        assert_eq!(summary.total_pnl, Decimal::from(1000));
        assert_eq!(summary.total_fees, Decimal::from(10));
        assert_eq!(summary.net_pnl, Decimal::from(990));
        assert_eq!(summary.profit_factor, None);
    }

    #[test]
    fn a_symbol_and_the_total_are_counted_the_same_way() {
        let mut tracker = PnLTracker::new();
        tracker.add_trade(trade(PositionSide::Long, 50_000, 51_000, 0));
        tracker.add_trade(trade(PositionSide::Long, 51_000, 50_500, 0));
        // Won 5 before fees, lost 5 after them.
        tracker.add_trade(trade(PositionSide::Long, 50_000, 50_005, 10));

        let summary = tracker.get_total_summary();
        assert_eq!(tracker.get_summary("BTCUSDT"), Some(summary.clone()));
        assert_eq!(tracker.get_summary("ETHUSDT"), None);
        assert_eq!((summary.winning_trades, summary.losing_trades), (1, 2));
        assert_eq!(summary.total_pnl, Decimal::from(505));
        assert_eq!(summary.net_pnl, Decimal::from(495));
        assert_eq!(summary.avg_win, Decimal::from(1000));
        assert_eq!(summary.avg_loss, "-252.5".parse().unwrap());
        assert_eq!(summary.largest_loss, Decimal::from(-500));
        assert_eq!(summary.profit_factor, Some(1000.0 / 505.0));
    }

    #[test]
    fn an_open_trade_is_not_counted() {
        let mut tracker = PnLTracker::new();
        let (side, one) = (PositionSide::Long, Decimal::ONE);
        tracker.add_trade(TradeRecord::new("1", "BTCUSDT", side, one, one, "okx"));
        assert_eq!(tracker.get_summary("BTCUSDT"), Some(PnLSummary::default()));
        assert_eq!(tracker.trades()[0].net_pnl(), None);
    }
}
