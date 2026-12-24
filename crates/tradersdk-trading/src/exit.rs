//! Limit order grid calculation for position exits.
//!
//! Pure computation: no exchange API calls.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tradersdk_core::exchange::Instrument;
use tradersdk_core::models::{OrderSide, PositionSide};

/// Configuration for the limit order grid.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GridRule {
    /// Smallest value of one order at the entry price, in the quote currency
    /// (default 30).
    pub min_order_value: Decimal,
    /// Maximum number of orders in the grid (default 10).
    pub max_orders: u32,
    /// Distance of the first order from the entry price, in percent (default 10).
    pub percent_start: Decimal,
    /// Distance of the last order from the entry price, in percent (default 50).
    pub percent_end: Decimal,
}

impl Default for GridRule {
    fn default() -> Self {
        Self {
            min_order_value: Decimal::from(30),
            max_orders: 10,
            percent_start: Decimal::from(10),
            percent_end: Decimal::from(50),
        }
    }
}

/// A single calculated grid order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GridOrder {
    /// Side that closes the position.
    pub side: OrderSide,
    /// Limit price, on the tick of the instrument.
    pub price: Decimal,
    /// Size, in the unit of the instrument: base coins, or USD for an inverse
    /// perpetual.
    pub quantity: Decimal,
    /// Distance from the entry price in percent, before the price was rounded.
    pub percent: Decimal,
}

/// Why no grid can be made.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GridError {
    /// The entry price or the size of the position is not positive.
    #[error("{name} must be greater than zero, got {value}")]
    NotPositive {
        /// Which number.
        name: &'static str,
        /// Its value.
        value: Decimal,
    },
    /// The rule asks for no orders.
    #[error("max_orders must be at least 1")]
    NoOrders,
    /// The rule has a negative number.
    #[error("{name} must not be negative, got {value}")]
    Negative {
        /// Which number.
        name: &'static str,
        /// Its value.
        value: Decimal,
    },
    /// An order would have a price of zero or less.
    #[error("{percent}% away from the entry the price is not above zero")]
    NoPrice {
        /// Distance from the entry price in percent.
        percent: Decimal,
    },
}

/// Split the exit from a position into limit orders at growing distances.
///
/// The prices go evenly from `percent_start` to `percent_end`: above the entry
/// for a long position, below it for a short one. A single order stands in the
/// middle. The sizes are equal, on the step of the instrument, and add up to
/// `quantity` exactly: the last order takes the rest.
///
/// There are as many orders as `min_order_value` allows, at most `max_orders`, and
/// fewer when one would be below the smallest size or value the instrument
/// accepts. A position that is too small to split gives one order.
///
/// ```
/// use rust_decimal::Decimal;
/// use tradersdk_core::{exchange::Instrument, models::PositionSide};
/// use tradersdk_trading::{calculate_limit_orders_grid, GridRule};
///
/// let btc = Instrument::perp("BTCUSDT", "BTC", "USDT", "USDT")
///     .with_tick("0.1".parse().unwrap())
///     .with_sizes("0.001".parse().unwrap(), None, None);
/// let quantity: Decimal = "0.01".parse().unwrap();
/// let rule = GridRule { max_orders: 3, ..GridRule::default() };
///
/// let orders =
///     calculate_limit_orders_grid(Decimal::from(50_000), quantity, PositionSide::Long, &btc, &rule)
///         .unwrap();
/// let sizes: Vec<String> = orders.iter().map(|o| o.quantity.to_string()).collect();
/// assert_eq!(sizes, ["0.003", "0.003", "0.004"]);
/// assert_eq!(orders[0].price, Decimal::from(55_000));
/// ```
pub fn calculate_limit_orders_grid(
    entry_price: Decimal,
    quantity: Decimal,
    side: PositionSide,
    instrument: &Instrument,
    rule: &GridRule,
) -> Result<Vec<GridOrder>, GridError> {
    for (name, value) in [("entry_price", entry_price), ("quantity", quantity)] {
        if value <= Decimal::ZERO {
            return Err(GridError::NotPositive { name, value });
        }
    }
    for (name, value) in [
        ("min_order_value", rule.min_order_value),
        ("percent_start", rule.percent_start),
        ("percent_end", rule.percent_end),
    ] {
        if value < Decimal::ZERO {
            return Err(GridError::Negative { name, value });
        }
    }
    if rule.max_orders == 0 {
        return Err(GridError::NoOrders);
    }

    let hundred = Decimal::ONE_HUNDRED;
    let (closing, direction) = match side {
        PositionSide::Long => (OrderSide::Sell, Decimal::ONE),
        PositionSide::Short => (OrderSide::Buy, Decimal::NEGATIVE_ONE),
    };
    let price_at = |percent: Decimal| {
        let exact = entry_price * (hundred + direction * percent) / hundred;
        let price = instrument.round_price(exact, closing);
        if price > Decimal::ZERO {
            Ok(price)
        } else {
            Err(GridError::NoPrice { percent })
        }
    };
    let lowest = price_at(rule.percent_start)?.min(price_at(rule.percent_end)?);

    // The smallest order that keeps every limit, on the step of the instrument.
    let step = instrument.qty_step;
    let mut smallest = step
        .max(instrument.min_qty.unwrap_or_default())
        .max(instrument.qty_for_quote(rule.min_order_value, entry_price))
        .max(instrument.qty_for_quote(instrument.min_notional.unwrap_or_default(), lowest));
    if step > Decimal::ZERO {
        smallest = (smallest / step).ceil() * step;
    }
    let most = Decimal::from(rule.max_orders);
    let count = match quantity.checked_div(smallest) {
        Some(parts) => parts.floor().clamp(Decimal::ONE, most),
        None => most,
    };

    let each = instrument.round_qty(quantity / count);
    let mut orders = Vec::new();
    let (mut left, mut index) = (quantity, Decimal::ZERO);
    while index < count {
        let percent = if count == Decimal::ONE {
            (rule.percent_start + rule.percent_end) / Decimal::TWO
        } else {
            rule.percent_start
                + (rule.percent_end - rule.percent_start) * index / (count - Decimal::ONE)
        };
        index += Decimal::ONE;
        let size = if index == count { left } else { each };
        left -= size;
        orders.push(GridOrder {
            side: closing,
            price: price_at(percent)?,
            quantity: size.normalize(),
            percent: percent.normalize(),
        });
    }
    Ok(orders)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(text: &str) -> Decimal {
        text.parse().unwrap()
    }

    fn btc() -> Instrument {
        Instrument::perp("BTCUSDT", "BTC", "USDT", "USDT")
            .with_tick(dec("0.1"))
            .with_sizes(dec("0.001"), Some(dec("0.001")), None)
    }

    fn grid(entry: &str, quantity: &str, side: PositionSide, on: &Instrument) -> Vec<GridOrder> {
        calculate_limit_orders_grid(dec(entry), dec(quantity), side, on, &GridRule::default())
            .unwrap()
    }

    fn prices(orders: &[GridOrder]) -> Vec<String> {
        orders
            .iter()
            .map(|order| order.price.normalize().to_string())
            .collect()
    }

    #[test]
    fn a_long_position_is_sold_above_the_entry() {
        let rule = GridRule {
            max_orders: 5,
            ..GridRule::default()
        };
        let orders = calculate_limit_orders_grid(
            dec("50000"),
            dec("0.1"),
            PositionSide::Long,
            &btc(),
            &rule,
        )
        .unwrap();
        assert_eq!(
            prices(&orders),
            ["55000", "60000", "65000", "70000", "75000"]
        );
        assert!(orders.iter().all(|order| order.side == OrderSide::Sell));
        assert!(orders.iter().all(|order| order.quantity == dec("0.02")));
    }

    #[test]
    fn a_short_position_is_bought_below_the_entry() {
        let rule = GridRule {
            max_orders: 3,
            ..GridRule::default()
        };
        let orders = calculate_limit_orders_grid(
            dec("50000"),
            dec("0.1"),
            PositionSide::Short,
            &btc(),
            &rule,
        )
        .unwrap();
        assert_eq!(prices(&orders), ["45000", "35000", "25000"]);
        assert!(orders.iter().all(|order| order.side == OrderSide::Buy));
    }

    #[test]
    fn the_sizes_add_up_to_the_position() {
        for side in [PositionSide::Long, PositionSide::Short] {
            for quantity in ["0.001", "0.007", "0.0137", "0.1", "1.2345", "33.333"] {
                let orders = grid("61234.5", quantity, side, &btc());
                let sum: Decimal = orders.iter().map(|order| order.quantity).sum();
                assert_eq!(sum, dec(quantity), "{side} {quantity}");
                let (_, rest) = orders.split_last().unwrap();
                for order in rest {
                    assert_eq!(order.quantity % dec("0.001"), Decimal::ZERO);
                }
            }
        }
    }

    #[test]
    fn prices_are_on_the_tick() {
        for order in grid("61234.5", "0.1", PositionSide::Long, &btc()) {
            assert_eq!(order.price % dec("0.1"), Decimal::ZERO);
        }
    }

    #[test]
    fn no_order_is_below_a_limit() {
        // 90 USDT of a coin at 3 USDT: three orders of 30.
        let coin = Instrument::spot("X", "X", "USDT").with_sizes(dec("0.01"), None, None);
        assert_eq!(grid("3", "30", PositionSide::Long, &coin).len(), 3);
        assert_eq!(grid("3", "29.99", PositionSide::Long, &coin).len(), 2);

        // The smallest size of the instrument, which is not on its step.
        let coarse = Instrument::spot("X", "X", "USDT").with_sizes(dec("2"), Some(dec("3")), None);
        let sizes: Vec<_> = grid("100", "10", PositionSide::Long, &coarse)
            .iter()
            .map(|order| order.quantity)
            .collect();
        assert_eq!(sizes, [dec("4"), dec("6")]);

        // The smallest value has to hold at the lowest price too.
        let mut valued = Instrument::spot("X", "X", "USDT").with_sizes(dec("0.01"), None, None);
        valued.min_notional = Some(dec("50"));
        let orders = grid("10", "30", PositionSide::Short, &valued);
        assert_eq!(orders.len(), 3);
        assert!(orders
            .iter()
            .all(|order| order.price * order.quantity >= dec("50")));
    }

    #[test]
    fn a_small_position_gives_one_order_in_the_middle() {
        let orders = grid("50000", "0.0001", PositionSide::Long, &btc());
        assert_eq!(orders.len(), 1);
        assert_eq!(
            (orders[0].percent, orders[0].quantity),
            (dec("30"), dec("0.0001"))
        );
        assert_eq!(orders[0].price, dec("65000"));
    }

    #[test]
    fn an_inverse_perpetual_is_counted_in_usd() {
        let inverse = Instrument::perp("BTCUSD", "BTC", "USD", "BTC")
            .with_tick(dec("0.5"))
            .with_sizes(dec("1"), None, None);
        let orders = grid("50000", "100", PositionSide::Long, &inverse);
        let sizes: Vec<_> = orders.iter().map(|order| order.quantity).collect();
        assert_eq!(sizes, [dec("33"), dec("33"), dec("34")]);
    }

    #[test]
    fn without_a_smallest_value_the_grid_is_full() {
        let rule = GridRule {
            min_order_value: Decimal::ZERO,
            ..GridRule::default()
        };
        let mut coin = Instrument::spot("X", "X", "USDT");
        coin.qty_step = Decimal::ZERO;
        let orders =
            calculate_limit_orders_grid(dec("1"), dec("10"), PositionSide::Long, &coin, &rule)
                .unwrap();
        assert_eq!(orders.len(), 10);
        // A huge size with a tiny step has more parts than a number can hold.
        coin.qty_step = dec("0.000000000000000001");
        let orders =
            calculate_limit_orders_grid(dec("1"), dec("1e15"), PositionSide::Long, &coin, &rule);
        assert_eq!(orders.unwrap().len(), 10);
    }

    #[test]
    fn numbers_that_make_no_grid_are_errors() {
        let make = |entry: &str, quantity: &str, side, rule: &GridRule| {
            calculate_limit_orders_grid(dec(entry), dec(quantity), side, &btc(), rule)
        };
        let rule = GridRule::default();
        assert!(matches!(
            make("0", "1", PositionSide::Long, &rule),
            Err(GridError::NotPositive {
                name: "entry_price",
                ..
            })
        ));
        assert!(matches!(
            make("50000", "-1", PositionSide::Long, &rule),
            Err(GridError::NotPositive {
                name: "quantity",
                ..
            })
        ));
        let none = GridRule {
            max_orders: 0,
            ..GridRule::default()
        };
        assert_eq!(
            make("50000", "1", PositionSide::Long, &none),
            Err(GridError::NoOrders)
        );
        let negative = GridRule {
            percent_start: dec("-5"),
            ..GridRule::default()
        };
        assert!(matches!(
            make("50000", "1", PositionSide::Long, &negative),
            Err(GridError::Negative {
                name: "percent_start",
                ..
            })
        ));
        // A price cannot fall by more than 100%.
        let far = GridRule {
            percent_end: dec("120"),
            ..GridRule::default()
        };
        assert!(matches!(
            make("50000", "1", PositionSide::Short, &far),
            Err(GridError::NoPrice { .. })
        ));
        assert!(make("50000", "1", PositionSide::Long, &far).is_ok());
    }

    #[test]
    fn a_rule_is_read_from_numbers_and_strings() {
        let rule: GridRule = serde_json::from_str(
            r#"{"min_order_value": 30, "max_orders": 10, "percent_start": "10", "percent_end": 50}"#,
        )
        .unwrap();
        assert_eq!(rule, GridRule::default());
    }
}
