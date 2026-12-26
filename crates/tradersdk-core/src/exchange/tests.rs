//! The provided calls and the older trait, on an exchange that only records.

use super::*;
use crate::models::{CapabilityStatus, OrderUpdateEvent};
use crate::traits::ExchangeTrader;
use std::sync::Mutex;
use tokio::sync::{broadcast, mpsc};

fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

/// What the fake does with the next order.
enum Answer {
    Filled(&'static str),
    Rejected,
    Fails(ErrorKind),
}

struct Fake {
    market: MarketType,
    rules: OrderRules,
    cache: InstrumentCache,
    /// Whether the instrument trades normally.
    active: bool,
    positions: Vec<Position>,
    leverage: ExchangeResult<()>,
    balances: ExchangeResult<Balances>,
    /// `None`: this exchange does not tell its mode.
    mode: Option<PositionMode>,
    /// Whether the exchange has a setting of leverage.
    sets_leverage: bool,
    /// Whether the exchange tells its time.
    clock: bool,
    answers: Mutex<Vec<Answer>>,
    sent: Mutex<Vec<PreparedOrder>>,
    calls: Mutex<Vec<String>>,
    /// How often the list of instruments was read.
    loads: Mutex<usize>,
}

impl Fake {
    fn swap() -> Self {
        Self {
            market: MarketType::Swap,
            rules: OrderRules {
                order_types: &[
                    OrderType::Market,
                    OrderType::Limit,
                    OrderType::StopMarket,
                    OrderType::TakeProfitMarket,
                ],
                trigger_by: &[TriggerBy::Last],
                reduce_only: true,
                position_side: true,
                attached_exits: true,
                ..OrderRules::BASIC
            },
            cache: InstrumentCache::new(),
            active: true,
            positions: Vec::new(),
            leverage: Ok(()),
            balances: Ok(Balances::default()),
            mode: None,
            sets_leverage: true,
            clock: true,
            answers: Mutex::default(),
            sent: Mutex::default(),
            calls: Mutex::default(),
            loads: Mutex::default(),
        }
    }

    fn spot() -> Self {
        Self {
            market: MarketType::Spot,
            rules: OrderRules::BASIC,
            ..Self::swap()
        }
    }

    /// Exits cannot be a part of the entry here.
    fn without_attached_exits() -> Self {
        let mut fake = Self::swap();
        fake.rules.attached_exits = false;
        fake
    }

    /// The answers come from the end of the list.
    fn answering(self, mut answers: Vec<Answer>) -> Self {
        answers.reverse();
        *self.answers.lock().unwrap() = answers;
        self
    }

    fn sent(&self) -> Vec<PreparedOrder> {
        self.sent.lock().unwrap().clone()
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn position(mut self, side: PositionSide, quantity: &str, hedged: bool) -> Self {
        self.positions.push(Position {
            symbol: "BTC/USDT:USDT".into(),
            side,
            quantity: d(quantity),
            entry_price: Some(d("100")),
            mark_price: None,
            liquidation_price: None,
            leverage: None,
            margin_mode: None,
            margin: None,
            unrealized_pnl: None,
            hedged,
            updated_us: None,
        });
        self
    }
}

#[async_trait]
impl Exchange for Fake {
    fn name(&self) -> &'static str {
        "fake"
    }

    fn market_type(&self) -> MarketType {
        self.market
    }

    fn capabilities(&self) -> Capabilities {
        const TIMELESS: Capabilities = Capabilities::of(&[
            Capability::Ticker,
            Capability::Balances,
            Capability::PlaceOrder,
            Capability::CancelOrder,
            Capability::AccountEvents,
        ]);
        const SPOT: Capabilities = TIMELESS.with(&[Capability::ServerTime]);
        const FIXED: Capabilities = SPOT.with(&[Capability::Positions, Capability::FundingRate]);
        const SWAP: Capabilities = FIXED.with(&[Capability::SetLeverage]);
        match self.market {
            MarketType::Spot if !self.clock => TIMELESS,
            MarketType::Spot => SPOT,
            MarketType::Swap if !self.sets_leverage => FIXED,
            MarketType::Swap if self.mode.is_some() => SWAP.with(&[Capability::PositionMode]),
            MarketType::Swap => SWAP,
        }
    }

    fn order_rules(&self) -> OrderRules {
        self.rules
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        *self.loads.lock().unwrap() += 1;
        let mut instrument = match self.market {
            MarketType::Spot => Instrument::spot("BTCUSDT", "BTC", "USDT")
                .with_sizes(d("0.1"), Some(d("0.1")), None)
                .with_tick(d("0.5")),
            MarketType::Swap => Instrument::perp("BTC_USDT", "BTC", "USDT", "USDT")
                .with_contract_size(d("0.01"))
                .with_lots(d("1"), Some(d("1")), Some(d("1000")))
                .with_tick(d("0.5")),
        };
        instrument.active = self.active;
        Ok(vec![instrument])
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        match self.clock {
            true => Ok(1_700_000_000_123_456),
            false => Err(self.unsupported("server_time_us")),
        }
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        self.calls.lock().unwrap().push(format!("ticker {symbol}"));
        Ok(Ticker {
            symbol: symbol.into(),
            last: Some(d("100")),
            bid: Some(d("99.5")),
            ask: Some(d("100")),
            open_24h: Some(d("80")),
            ts_us: Some(1_700_000_000_123_456),
            ..Ticker::default()
        })
    }

    async fn best_prices(&self, symbol: &str) -> ExchangeResult<Ticker> {
        self.calls.lock().unwrap().push(format!("best {symbol}"));
        Ok(Ticker {
            symbol: symbol.into(),
            bid: Some(d("99.5")),
            ask: Some(d("100")),
            ..Ticker::default()
        })
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        Ok(FundingRate {
            symbol: symbol.into(),
            rate: d("0.0001"),
            funding_us: 1_700_006_400_000_000,
            interval_us: None,
        })
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        self.balances.clone()
    }

    async fn positions(&self, _symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        Ok(self.positions.clone())
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        let call = format!("leverage {symbol} {leverage}");
        self.calls.lock().unwrap().push(call);
        self.leverage.clone()
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.calls.lock().unwrap().push(format!("mode {symbol}"));
        self.mode.ok_or_else(|| self.unsupported("position_mode"))
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let number = {
            let mut sent = self.sent.lock().unwrap();
            sent.push(order.clone());
            sent.len()
        };
        self.calls.lock().unwrap().push("order".into());
        let mut ack = OrderAck::new(order, number.to_string());
        match self.answers.lock().unwrap().pop() {
            None => {}
            Some(Answer::Filled(price)) => {
                ack.status = OrderStatus::Filled;
                ack.filled = order.quantity();
                ack.avg_price = Some(d(price));
            }
            Some(Answer::Rejected) => ack.status = OrderStatus::Rejected,
            Some(Answer::Fails(kind)) => return Err(ExchangeError::new(kind, "fake", "no")),
        }
        Ok(ack)
    }

    async fn cancel_order(&self, _symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        match id.as_str() {
            "gone" => Err(ExchangeError::new(ErrorKind::OrderNotFound, "fake", "gone")),
            "down" => Err(ExchangeError::new(ErrorKind::OutcomeUnknown, "fake", "")),
            _ => Ok(()),
        }
    }

    async fn account_events(&self, _buffer: usize) -> ExchangeResult<AccountStream> {
        let (sender, receiver) = mpsc::channel(4);
        let mut order = Order::new(
            "7",
            "BTC/USDT",
            OrderSide::Sell,
            OrderStatus::Unknown,
            "odd",
        );
        order.price = Some(d("101.5"));
        order.quantity = Some(d("0.3"));
        order.updated_us = Some(1_700_000_000_123_456);
        sender.try_send(AccountEvent::Order(order)).unwrap();
        Ok(AccountStream::new(receiver))
    }
}

fn entry(side: PositionSide) -> EntryRequest {
    let mut entry = EntryRequest::new("BTCUSDT", side, d("20"), 5);
    entry.take_profit_percent = Some(d("10"));
    entry.stop_loss_percent = Some(d("5"));
    entry
}

#[tokio::test]
async fn a_size_is_rounded_down_in_decimals_and_known_in_contracts() {
    let spot = Fake::spot();
    let size = Amount::Base(decimal_sum());
    let ack = spot
        .place_order(&OrderRequest::market("BTC/USDT", OrderSide::Sell, size))
        .await
        .unwrap();
    // 0.1 + 0.2 in floats is 0.30000000000000004, and 0.29999999999999998 in others.
    assert_eq!(ack.quantity, Some(d("0.3")));
    assert_eq!(crate::num::plain(spot.sent()[0].quantity().unwrap()), "0.3");

    let swap = Fake::swap();
    let order = OrderRequest::market("BTCUSDT", OrderSide::Buy, Amount::Base(d("0.057")));
    swap.place_order(&order).await.unwrap();
    assert_eq!(swap.sent()[0].quantity(), Some(d("0.05")));
    assert_eq!(swap.sent()[0].contracts(), Some(d("5")));
}

fn decimal_sum() -> Decimal {
    crate::num::decimal_from_f64(0.1).unwrap() + crate::num::decimal_from_f64(0.2).unwrap()
}

#[tokio::test]
async fn an_order_below_the_step_is_not_sent() {
    let fake = Fake::swap();
    let order = OrderRequest::market("BTCUSDT", OrderSide::Buy, Amount::Base(d("0.009")));
    let error = fake.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert!(fake.sent().is_empty());

    let unknown = OrderRequest::market("ETHUSDT", OrderSide::Buy, Amount::Base(d("1")));
    let error = fake.place_order(&unknown).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
}

#[tokio::test]
async fn an_order_with_an_unknown_outcome_names_its_client_id() {
    let fake = Fake::swap().answering(vec![Answer::Fails(ErrorKind::OutcomeUnknown)]);
    let order = OrderRequest::market("BTCUSDT", OrderSide::Buy, Amount::Base(d("1")));
    let error = fake.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(
        error.client_order_id(),
        fake.sent()[0].client_order_id.as_deref()
    );
}

#[tokio::test]
async fn an_exchange_without_client_ids_gets_none() {
    let nameless = || {
        let mut fake = Fake::swap();
        fake.rules.client_id = None;
        fake
    };
    let order = OrderRequest::market("BTCUSDT", OrderSide::Buy, Amount::Base(d("1")));

    let fake = nameless();
    let ack = fake.place_order(&order).await.unwrap();
    assert_eq!(ack.client_order_id, None);
    assert_eq!(fake.sent()[0].client_order_id, None);

    // An id that cannot be sent is an error, it is not left out.
    let fake = nameless();
    let named = order.clone().client_order_id("mine1");
    let error = fake.place_order(&named).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(fake.sent().is_empty());

    let fake = nameless().answering(vec![Answer::Fails(ErrorKind::OutcomeUnknown)]);
    let error = fake.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(error.client_order_id(), None);
    assert_eq!(fake.sent().len(), 1);
}

#[tokio::test]
async fn an_entry_sets_the_leverage_first_and_carries_its_exits() {
    let fake = Fake::swap();
    let ack = fake
        .open_position(&entry(PositionSide::Short))
        .await
        .unwrap();
    assert_eq!(
        fake.calls(),
        ["best BTC/USDT:USDT", "leverage BTC/USDT:USDT 5", "order"]
    );
    let sent = fake.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].side, OrderSide::Sell);
    // 20 × 5 / 99.5 = 1.005..., in steps of 0.01.
    assert_eq!(sent[0].quantity(), Some(d("1")));
    let price = |exit: &Option<PreparedExit>| exit.as_ref().unwrap().trigger_price;
    assert!(price(&sent[0].take_profit) < d("90"));
    assert!(price(&sent[0].stop_loss) > d("104"));
    assert_eq!(ack.take_profit, ExitLeg::Attached);
    assert_eq!(ack.stop_loss, ExitLeg::Attached);
}

/// Some exchanges watch the mark price and nothing else.
#[tokio::test]
async fn an_exit_without_a_named_price_watches_the_one_the_exchange_has() {
    let mut fake = Fake::swap();
    fake.rules.trigger_by = &[TriggerBy::Mark];
    fake.open_position(&entry(PositionSide::Long))
        .await
        .unwrap();
    let sent = fake.sent();
    for exit in [sent[0].take_profit, sent[0].stop_loss] {
        assert_eq!(exit.unwrap().trigger_by, TriggerBy::Mark);
    }

    let mut separate = Fake::without_attached_exits().answering(vec![
        Answer::Filled("100"),
        Answer::Filled("0"),
        Answer::Filled("0"),
    ]);
    separate.rules.trigger_by = &[TriggerBy::Mark];
    separate
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap();
    let sent = separate.sent();
    assert_eq!(sent.len(), 3);
    for exit in &sent[1..] {
        assert_eq!(exit.trigger_by, TriggerBy::Mark);
    }
}

#[tokio::test]
async fn a_named_trigger_price_the_exchange_lacks_is_refused() {
    let size = || Amount::Base(d("1"));
    let market = || OrderRequest::market("BTCUSDT", OrderSide::Buy, size());
    let stop = || OrderRequest::stop_market("BTCUSDT", OrderSide::Sell, size(), d("90"));
    let mut fake = Fake::swap();
    fake.rules.trigger_by = &[TriggerBy::Mark];

    let exit = ExitTrigger::market(d("90"));
    let order = market().stop_loss(exit.trigger_by(TriggerBy::Last));
    let error = fake.prepare_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    let error = fake
        .prepare_order(&stop().trigger_by(TriggerBy::Last))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);

    // The checked order names the price that was chosen.
    let order = fake.prepare_order(&stop()).await.unwrap();
    assert_eq!(order.trigger_by, TriggerBy::Mark);
    let order = fake.prepare_order(&market().stop_loss(exit)).await.unwrap();
    assert_eq!(order.stop_loss.unwrap().trigger_by, TriggerBy::Mark);

    fake.rules.trigger_by = &[];
    let error = fake.prepare_order(&stop()).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
}

#[tokio::test]
async fn an_order_carries_a_leverage_only_where_the_exchange_takes_one() {
    let market = |leverage| {
        let order = OrderRequest::market("BTCUSDT", OrderSide::Buy, Amount::Base(d("1")));
        order.leverage(leverage)
    };
    let error = Fake::swap().prepare_order(&market(5)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(error.message().contains("set_leverage"), "{error}");
    let error = Fake::spot().prepare_order(&market(5)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);

    // The kind of the contract decides.
    let mut fake = Fake::swap();
    fake.rules.leverage = &[InstrumentKind::Inverse];
    let error = fake.prepare_order(&market(5)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    fake.rules.leverage = &[InstrumentKind::Linear];
    let order = fake.prepare_order(&market(5)).await.unwrap();
    assert_eq!(order.leverage, Some(5));
    let error = fake.prepare_order(&market(0)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    let size = Amount::Base(d("1"));
    let silent = OrderRequest::market("BTCUSDT", OrderSide::Buy, size);
    assert_eq!(fake.prepare_order(&silent).await.unwrap().leverage, None);

    let mut instrument = Instrument::clone(&*fake.instrument("BTCUSDT").await.unwrap());
    instrument.max_leverage = Some(20);
    let check = |leverage| {
        let instrument = Arc::new(instrument.clone());
        order::prepare("fake", &market(leverage), instrument, &fake.rules, None)
    };
    assert_eq!(check(20).unwrap().leverage, Some(20));
    let error = check(21).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert!(error.message().contains("1 to 20"), "{error}");
}

#[tokio::test]
async fn separate_exits_have_the_leverage_of_their_entry() {
    let mut fake = Fake::without_attached_exits().answering(vec![
        Answer::Filled("1"),
        Answer::Filled("0"),
        Answer::Filled("0"),
    ]);
    fake.rules.leverage = &[InstrumentKind::Linear];
    let order = OrderRequest::market("BTCUSDT", OrderSide::Buy, Amount::Base(d("1")))
        .take_profit(ExitTrigger::market(d("110")))
        .stop_loss(ExitTrigger::market(d("90")))
        .leverage(5);
    fake.place_order(&order).await.unwrap();
    let sent = fake.sent();
    assert_eq!(sent.len(), 3);
    assert!(sent.iter().all(|order| order.leverage == Some(5)));
}

#[tokio::test]
async fn an_entry_on_a_hedged_account_names_its_side() {
    for (mode, side) in [
        (PositionMode::Hedge, Some(PositionSide::Short)),
        (PositionMode::OneWay, None),
    ] {
        let mut fake = Fake::swap();
        fake.rules.attached_exits = false;
        fake.mode = Some(mode);
        fake.open_position(&entry(PositionSide::Short))
            .await
            .unwrap();
        assert!(fake.calls().contains(&"mode BTC/USDT:USDT".to_string()));
        let sent = fake.sent();
        assert_eq!(sent.len(), 3, "the entry and its two exits");
        assert!(sent.iter().all(|order| order.position_side == side));
    }
}

#[tokio::test]
async fn a_refused_leverage_stops_the_entry() {
    let mut fake = Fake::swap();
    fake.leverage = Err(ExchangeError::new(ErrorKind::Exchange, "fake", "too high"));
    let error = fake
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap_err();
    assert_eq!(error.message(), "too high");
    assert!(fake.sent().is_empty());
}

/// Some exchanges have no setting of leverage: it is only in the size there.
#[tokio::test]
async fn an_entry_works_without_a_setting_of_leverage() {
    let mut fake = Fake::swap();
    fake.sets_leverage = false;
    fake.open_position(&entry(PositionSide::Short))
        .await
        .unwrap();
    assert_eq!(fake.calls(), ["best BTC/USDT:USDT", "order"]);
    assert_eq!(fake.sent()[0].quantity(), Some(d("1")));
    let old = old(fake).capabilities();
    assert_eq!(old.execute_fast_entry, CapabilityStatus::Supported);
    assert_eq!(old.set_leverage, CapabilityStatus::NotSupported);
}

#[tokio::test]
async fn a_bad_entry_does_not_change_the_leverage() {
    let fake = Fake::swap();
    for (margin, stop_loss) in [("0.0001", "5"), ("20", "100"), ("20", "-5"), ("-20", "5")] {
        let mut entry = entry(PositionSide::Long);
        entry.margin = d(margin);
        entry.stop_loss_percent = Some(d(stop_loss));
        let error = fake.open_position(&entry).await.unwrap_err();
        assert_eq!(
            error.kind(),
            ErrorKind::InvalidOrder,
            "{margin} {stop_loss}"
        );
    }
    let calls = fake.calls();
    assert!(
        calls.iter().all(|call| call.starts_with("best")),
        "{calls:?}"
    );
}

#[tokio::test]
async fn exits_that_cannot_be_attached_follow_the_entry() {
    let fake = Fake::without_attached_exits().answering(vec![
        Answer::Filled("100"),
        Answer::Filled("0"),
        Answer::Fails(ErrorKind::OrderRejected),
    ]);
    let ack = fake
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap();
    let sent = fake.sent();
    assert_eq!(sent.len(), 3);
    assert!(sent[0].take_profit.is_none() && sent[0].stop_loss.is_none());
    for exit in &sent[1..] {
        assert_eq!(exit.side, OrderSide::Sell);
        assert!(exit.reduce_only);
        assert_eq!(exit.quantity(), sent[0].quantity());
    }
    assert_eq!(sent[1].trigger_rises(), Some(true));
    assert_eq!(sent[2].trigger_rises(), Some(false));
    assert_eq!(
        ack.take_profit,
        ExitLeg::Placed {
            order_id: "2".into()
        }
    );
    assert!(matches!(ack.stop_loss, ExitLeg::Failed { .. }));
}

#[tokio::test]
async fn an_entry_that_did_not_fill_gets_no_exits() {
    let fake = Fake::without_attached_exits().answering(vec![Answer::Rejected]);
    let ack = fake
        .open_position(&entry(PositionSide::Long))
        .await
        .unwrap();
    assert!(ack.died());
    assert_eq!(fake.sent().len(), 1);
    assert!(matches!(ack.take_profit, ExitLeg::Failed { .. }));
}

#[tokio::test]
async fn a_waiting_order_cannot_have_separate_exits() {
    let fake = Fake::without_attached_exits();
    let order = OrderRequest::limit("BTCUSDT", OrderSide::Buy, Amount::Base(d("1")), d("90"))
        .stop_loss(ExitTrigger::market(d("80")));
    let error = fake.prepare_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
}

#[tokio::test]
async fn closing_covers_both_sides_and_the_largest_order() {
    let fake = Fake::swap()
        .position(PositionSide::Long, "25", true)
        .position(PositionSide::Short, "3", true);
    let closed = Exchange::close_position(&fake, "BTCUSDT", None)
        .await
        .unwrap();
    assert!(closed.iter().all(|order| order.result.is_ok()));
    let sent = fake.sent();
    let orders: Vec<_> = sent
        .iter()
        .map(|order| (order.side, order.quantity().unwrap(), order.position_side))
        .collect();
    let long = Some(PositionSide::Long);
    assert_eq!(
        orders,
        [
            (OrderSide::Sell, d("10"), long),
            (OrderSide::Sell, d("10"), long),
            (OrderSide::Sell, d("5"), long),
            (OrderSide::Buy, d("3"), Some(PositionSide::Short)),
        ]
    );
    assert!(sent.iter().all(|order| order.reduce_only));

    let error = Exchange::close_position(&Fake::swap(), "BTCUSDT", None).await;
    assert_eq!(error.unwrap_err().kind(), ErrorKind::PositionNotFound);
}

#[tokio::test]
async fn without_reduce_only_orders_nothing_is_sent_to_close_or_protect_a_position() {
    let mut fake = Fake::without_attached_exits().position(PositionSide::Long, "2", false);
    fake.rules.reduce_only = false;
    let error = Exchange::close_position(&fake, "BTCUSDT", None).await;
    assert_eq!(error.unwrap_err().kind(), ErrorKind::Unsupported);
    // The entry has exits, which would be reduce-only orders after it.
    let error = fake.open_position(&entry(PositionSide::Long)).await;
    assert_eq!(error.unwrap_err().kind(), ErrorKind::Unsupported);
    assert!(fake.sent().is_empty());
    let capabilities = old(fake).capabilities();
    assert_eq!(capabilities.close_position, CapabilityStatus::NotSupported);
}

#[tokio::test]
async fn a_contract_before_its_delisting_can_only_be_closed() {
    for hedged in [false, true] {
        let mut fake = Fake::swap().position(PositionSide::Long, "2", hedged);
        fake.active = false;
        let closed = Exchange::close_position(&fake, "BTCUSDT", None)
            .await
            .unwrap();
        assert!(closed.iter().all(|order| order.result.is_ok()));
        assert_eq!(fake.sent().len(), 1, "hedged: {hedged}");
    }

    let mut fake = Fake::swap();
    fake.active = false;
    let order = |side| OrderRequest::market("BTCUSDT", side, Amount::Base(d("1")));
    let long = |side| order(side).position_side(PositionSide::Long);
    // The side of the position already says that this order closes.
    fake.place_order(&long(OrderSide::Sell)).await.unwrap();
    assert_eq!(fake.sent().len(), 1);

    for opens in [
        order(OrderSide::Buy),
        order(OrderSide::Sell),
        long(OrderSide::Buy),
    ] {
        let error = fake.place_order(&opens).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    }
    assert_eq!(fake.sent().len(), 1, "nothing else is sent");
}

#[tokio::test]
async fn a_call_the_adapter_lacks_is_unsupported() {
    let error = Fake::swap().open_orders(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert_eq!(
        error.to_string(),
        "fake: not supported: open_orders on Swap"
    );
}

// The older trait.

fn old(fake: Fake) -> Box<dyn ExchangeTrader> {
    Box::new(fake)
}

#[tokio::test]
async fn the_older_entry_reads_the_direction_strictly() {
    let fake = std::sync::Arc::new(Fake::swap().answering(vec![Answer::Filled("99.5")]));
    let trader: &Fake = &fake;
    let enter = |direction| {
        ExchangeTrader::execute_fast_entry(
            trader,
            "BTCUSDT",
            direction,
            20.0,
            5,
            Some(10.0),
            None,
            Some(100.0),
        )
    };
    for wrong in ["", "up", "lnog"] {
        assert!(enter(wrong).await.is_err(), "{wrong:?}");
    }
    assert!(fake.calls().is_empty());

    let result = enter("short").await.unwrap();
    assert!(result.success);
    assert_eq!(result.side, OrderSide::Sell);
    assert_eq!(result.entry_price, Some(99.5));
    assert_eq!(result.position_size, Some(1.0));
    assert_eq!(result.position_usdt, Some(99.5));
    assert!(fake.sent()[0].take_profit.is_some());
}

#[tokio::test]
async fn the_older_result_tells_about_a_missing_stop() {
    let trader = old(Fake::without_attached_exits().answering(vec![
        Answer::Filled("100"),
        Answer::Fails(ErrorKind::OrderRejected),
    ]));
    let result = trader
        .execute_fast_entry("BTCUSDT", "long", 20.0, 5, None, Some(5.0), None)
        .await
        .unwrap();
    assert!(result.success);
    assert!(result.error.unwrap().starts_with("no stop loss: "));

    let trader = old(Fake::swap().answering(vec![Answer::Rejected]));
    let result = trader
        .place_market_order("BTCUSDT", OrderSide::Buy, 1.0)
        .await;
    assert!(!result.unwrap().success);
}

#[tokio::test]
async fn the_older_calls_keep_errors() {
    let trader = old(Fake::swap());
    assert!(trader.cancel_order("BTCUSDT", "1").await.unwrap());
    assert!(!trader.cancel_order("BTCUSDT", "gone").await.unwrap());
    let error = trader.cancel_order("BTCUSDT", "down").await.unwrap_err();
    let error = error.downcast_ref::<ExchangeError>().unwrap();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);

    assert!(trader.set_leverage(None, 5).await.is_err());
    assert!(trader.close_position("BTCUSDT").await.is_err());
    for wrong in [f64::NAN, f64::INFINITY, -1.0, 0.0] {
        let order = trader.place_market_order("BTCUSDT", OrderSide::Buy, wrong);
        assert!(order.await.is_err(), "{wrong}");
    }
}

#[tokio::test]
async fn a_dry_run_says_what_is_wrong_with_an_order() {
    let trader = old(Fake::swap());
    let good = trader
        .test_market_order("BTCUSDT", OrderSide::Buy, 150.0)
        .await
        .unwrap();
    assert!(good.valid);
    assert_eq!(good.quantity, 1.5);
    let small = trader
        .test_limit_order("BTCUSDT", OrderSide::Buy, 0.5, 100.0)
        .await
        .unwrap();
    assert!(!small.valid);
    assert!(small.error.is_some());
}

#[tokio::test]
async fn the_older_connection_test_tries_the_key() {
    let refused = ExchangeError::new(ErrorKind::Authentication, "fake", "no such key");
    for (balances, works) in [
        (Ok(Balances::default()), true),
        // Public data only: there is no key to try.
        (Err(ExchangeError::no_credentials("fake")), true),
        (Err(refused), false),
    ] {
        let mut fake = Fake::swap();
        fake.balances = balances;
        assert_eq!(old(fake).test_connection().await.is_ok(), works);
    }
}

#[tokio::test]
async fn an_exchange_without_a_clock_is_reached_all_the_same() {
    let mut fake = Fake::spot();
    assert_eq!(fake.ping().await.unwrap(), Some(1_700_000_000_123_456));
    assert_eq!(*fake.loads.lock().unwrap(), 0);

    fake.clock = false;
    for _ in 0..2 {
        assert_eq!(fake.ping().await.unwrap(), None);
    }
    // A list from memory would say nothing about the connection.
    assert_eq!(*fake.loads.lock().unwrap(), 2);

    let refused = ExchangeError::new(ErrorKind::Authentication, "fake", "no such key");
    for (balances, works) in [(Ok(Balances::default()), true), (Err(refused), false)] {
        let mut fake = Fake::spot();
        (fake.clock, fake.balances) = (false, balances);
        let trader = old(fake);
        assert_eq!(trader.test_connection().await.is_ok(), works);
        assert!(trader.get_server_time().await.is_err());
        let calls = trader.capabilities();
        assert_eq!(calls.get_server_time, CapabilityStatus::NotSupported);
        assert_eq!(calls.test_connection, CapabilityStatus::Supported);
    }
}

#[tokio::test]
async fn the_older_ticker_and_time_are_in_milliseconds() {
    let trader = old(Fake::swap());
    assert_eq!(trader.get_server_time().await.unwrap(), 1_700_000_000_123);
    let ticker = trader.get_ticker("BTCUSDT").await.unwrap();
    assert_eq!(ticker.last_price, 100.0);
    assert_eq!(ticker.change_24h, Some(25.0));
    assert_eq!(ticker.funding_rate, Some(0.0001));
    assert_eq!(ticker.next_funding_time, Some(1_700_006_400_000));
    assert_eq!(ticker.timestamp, 1_700_000_000_123);
    assert_eq!(ticker.open_interest, None);
}

#[test]
fn the_older_capabilities_say_what_the_adapter_does() {
    let swap = old(Fake::swap()).capabilities();
    assert_eq!(swap.create_market_order, CapabilityStatus::Supported);
    assert_eq!(swap.create_stop_market_order, CapabilityStatus::Supported);
    assert_eq!(
        swap.create_trailing_stop_order,
        CapabilityStatus::NotSupported
    );
    assert_eq!(swap.close_position, CapabilityStatus::Supported);
    assert_eq!(swap.get_open_orders, CapabilityStatus::NotSupported);
    assert_eq!(swap.ws_orders, CapabilityStatus::Supported);
    let spot = old(Fake::spot()).capabilities();
    assert_eq!(spot.set_leverage, CapabilityStatus::NotSupported);
    assert_eq!(
        spot.create_reduce_only_order,
        CapabilityStatus::NotSupported
    );
}

#[tokio::test]
async fn the_older_order_updates_carry_an_unknown_status() {
    let trader = old(Fake::spot());
    let (sender, mut receiver) = broadcast::channel::<OrderUpdateEvent>(4);
    trader.subscribe_order_updates(sender).await.unwrap();
    let event = receiver.recv().await.unwrap();
    assert_eq!(event.exchange, "fake");
    assert_eq!(event.status, OrderStatus::Unknown);
    assert!(!event.status.is_final());
    assert_eq!(event.order_type, OrderType::Limit);
    assert_eq!(event.price, 101.5);
    assert_eq!(event.exchange_timestamp, 1_700_000_000_123);
}

#[test]
fn an_error_is_readable_as_json() {
    let error = ExchangeError::rate_limited("fake", Some(std::time::Duration::from_millis(1500)));
    let json = serde_json::to_value(error.with_code(429)).unwrap();
    assert_eq!(
        json,
        serde_json::json!({
            "kind": "rate_limited",
            "exchange": "fake",
            "code": "429",
            "message": "too many requests",
            "client_order_id": null,
            "retry_after_us": 1_500_000,
        })
    );
}

#[test]
fn a_changed_order_that_stays_has_the_id_it_was_asked_for_by() {
    let named = |id: &str| Some(id.to_owned());
    let ids = |ack: EditAck| (ack.order_id, ack.client_order_id);
    let (by_id, by_client) = (OrderId::Exchange("7".into()), OrderId::Client("c".into()));

    let silent = EditAck::kept("fake", &by_id, None, named("")).unwrap();
    assert_eq!(ids(silent), ("7".into(), None));
    let answered = EditAck::kept("fake", &by_client, named("7"), None).unwrap();
    assert_eq!(ids(answered), ("7".into(), named("c")));
    // Nothing names the order at the exchange.
    let error = EditAck::kept("fake", &by_client, named(""), None).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
}

#[test]
fn a_replaced_order_without_a_new_id_is_unknown() {
    let named = |id: &str| Some(id.to_owned());
    let ack = EditAck::replaced("fake", named("8"), named("d")).unwrap();
    let ack = ack.at(Some(1_700_000_000_123_456));
    assert_eq!(
        (ack.order_id.as_str(), ack.client_order_id),
        ("8", named("d"))
    );
    assert_eq!(ack.ts_us, Some(1_700_000_000_123_456));
    for missing in [None, named("")] {
        let error = EditAck::replaced("fake", missing, named("d")).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    }
}
