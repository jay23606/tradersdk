//! The checks every adapter must pass.

use crate::subject::{Signature, Subject, WireAmount, WireOrder};
use crate::{Answer, Logs, MockHttp, Request};
use rust_decimal::Decimal;
use std::future::Future;
use std::sync::Arc;
use tradersdk_core::exchange::{
    Amount, Capability, ErrorKind, Exchange, ExchangeConfig, ExchangeError, ExchangeResult,
    Instrument, Interval, MarginMode, MarketType, MarketUnit, OrderAck, OrderId, OrderRequest,
    OrderSide, OrderStatus, PositionMode, PositionSide,
};

type Outcome = Result<(), String>;

/// Run all checks against one market of an adapter.
///
/// # Panics
///
/// With the list of failed checks.
pub async fn check(subject: &Subject) {
    let failures = failures(subject).await;
    assert!(
        failures.is_empty(),
        "{} checks failed for {} on {:?}:\n{}",
        failures.len(),
        subject.symbol,
        subject.market,
        failures.join("\n")
    );
}

/// The failed checks, one line each.
pub async fn failures(subject: &Subject) -> Vec<String> {
    let mut failed = Vec::new();
    let mut note = |name: &str, outcome: Outcome| {
        if let Err(why) = outcome {
            failed.push(format!("{name}: {why}"));
        }
    };
    macro_rules! run {
        ($($name:ident)*) => { $(note(stringify!($name), $name(subject).await);)* };
    }
    run! {
        capabilities_are_honest
        market_orders_arrive_as_asked
        limit_orders_arrive_as_asked
        sizes_and_prices_are_rounded
        too_small_an_order_is_not_sent
        reducing_orders_say_so
        both_sides_of_a_hedged_account_are_named
        a_spot_buy_can_be_sized_in_quote
        a_refusal_is_reported
        a_lost_order_is_unknown_and_not_repeated
        a_rate_limit_is_reported
        cancels_name_the_order
        statuses_are_understood
        reads_survive_a_bad_moment
        requests_are_signed
        a_private_call_needs_a_key
        the_test_environment_is_not_the_real_market
        nothing_secret_is_logged
    }
    failed
}

/// A fresh server with an adapter connected to it.
struct Stand<'a> {
    subject: &'a Subject,
    server: MockHttp,
    exchange: Arc<dyn Exchange>,
    instrument: Arc<Instrument>,
}

impl<'a> Stand<'a> {
    async fn new(subject: &'a Subject) -> Result<Stand<'a>, String> {
        Self::with(subject, |config| {
            config.credentials((subject.credentials)())
        })
        .await
    }

    async fn with(
        subject: &'a Subject,
        change: impl FnOnce(ExchangeConfig) -> ExchangeConfig,
    ) -> Result<Stand<'a>, String> {
        let server = MockHttp::start().await;
        (subject.mount)(&server);
        let (method, path) = subject.order;
        server.on_fn(method, path, subject.accepted);
        let config = ExchangeConfig::new(subject.market)
            .http_host(server.url())
            .ws_host(server.ws_url());
        let exchange =
            (subject.build)(change(config)).map_err(|error| format!("not built: {error}"))?;
        let instrument = exchange
            .instrument(subject.symbol)
            .await
            .map_err(|error| format!("no instrument {}: {error}", subject.symbol))?;
        Ok(Stand {
            subject,
            server,
            exchange,
            instrument,
        })
    }

    fn orders(&self) -> Vec<Request> {
        let (method, path) = self.subject.order;
        self.server.requests_to(method, path)
    }

    fn answer_orders(&self, answer: Answer) {
        let (method, path) = self.subject.order;
        self.server.on(method, path, answer);
    }

    /// The one order that was sent.
    fn wire(&self) -> Result<WireOrder, String> {
        let orders = self.orders();
        let [request] = orders.as_slice() else {
            return Err(format!("{} order requests instead of one", orders.len()));
        };
        let wire = (self.subject.read_order)(request)
            .map_err(|why| format!("unreadable order: {why} in {request:?}"))?;
        if wire.symbol != self.subject.native {
            return Err(format!("sent for {}", wire.symbol));
        }
        Ok(wire)
    }

    /// Place an order and read what was sent.
    async fn place(&self, request: &OrderRequest) -> Result<(WireOrder, OrderAck), String> {
        let ack = self
            .exchange
            .place_order(request)
            .await
            .map_err(|error| format!("{request:?} failed: {error}"))?;
        Ok((self.wire()?, ack))
    }

    /// Size of a sent order in base coins.
    fn base(&self, wire: &WireOrder) -> Option<Decimal> {
        match wire.amount {
            WireAmount::Base(size) => Some(size),
            WireAmount::Contracts(size) => Some(self.instrument.from_contracts(size)),
            WireAmount::Quote(_) => None,
        }
    }

    /// Place an order that must fail.
    async fn refusal(&self, request: &OrderRequest) -> Result<ExchangeError, String> {
        match self.exchange.place_order(request).await {
            Ok(ack) => Err(format!("reported as placed: {ack:?}")),
            Err(error) => Ok(error),
        }
    }
}

impl Subject {
    fn quantity(&self) -> Decimal {
        number(self.quantity)
    }

    fn price(&self) -> Decimal {
        number(self.price)
    }

    fn market_order(&self, side: OrderSide) -> OrderRequest {
        OrderRequest::market(self.symbol, side, Amount::Base(self.quantity()))
    }

    fn limit_order(&self, side: OrderSide) -> OrderRequest {
        OrderRequest::limit(
            self.symbol,
            side,
            Amount::Base(self.quantity()),
            self.price(),
        )
    }
}

fn number(text: &str) -> Decimal {
    text.parse()
        .unwrap_or_else(|_| panic!("{text} in the subject is not a number"))
}

fn same<T: PartialEq + std::fmt::Debug>(what: &str, got: T, want: T) -> Outcome {
    if got == want {
        Ok(())
    } else {
        Err(format!("{what} is {got:?}, not {want:?}"))
    }
}

fn ensure(true_: bool, why: impl FnOnce() -> String) -> Outcome {
    if true_ {
        Ok(())
    } else {
        Err(why())
    }
}

const SIDES: [OrderSide; 2] = [OrderSide::Buy, OrderSide::Sell];

/// Call what a capability stands for.
async fn call(exchange: &dyn Exchange, subject: &Subject, what: Capability) -> ExchangeResult<()> {
    let symbol = subject.symbol;
    let id = OrderId::Exchange("1".into());
    async fn done<T>(call: impl Future<Output = ExchangeResult<T>>) -> ExchangeResult<()> {
        call.await.map(|_| ())
    }
    match what {
        Capability::Ticker => done(exchange.ticker(symbol)).await,
        Capability::OrderBook => done(exchange.order_book(symbol, 5)).await,
        Capability::Candles => done(exchange.candles(symbol, Interval::H1, None, 10)).await,
        Capability::PublicTrades => done(exchange.public_trades(symbol, 10)).await,
        Capability::FundingRate => done(exchange.funding_rate(symbol)).await,
        Capability::FundingHistory => done(exchange.funding_history(symbol, None, 10)).await,
        Capability::OpenInterest => done(exchange.open_interest(symbol)).await,
        Capability::OpenInterestHistory => {
            done(exchange.open_interest_history(symbol, Interval::H1, None, 10)).await
        }
        Capability::Balances => done(exchange.balances()).await,
        Capability::Positions => done(exchange.positions(None)).await,
        Capability::SetLeverage => exchange.set_leverage(symbol, 2).await,
        Capability::SetMarginMode => exchange.set_margin_mode(symbol, MarginMode::Isolated).await,
        Capability::PositionMode => {
            let read = done(exchange.position_mode(symbol)).await;
            let written = exchange
                .set_position_mode(symbol, PositionMode::OneWay)
                .await;
            match read {
                Err(error) if error.kind() == ErrorKind::Unsupported => Err(error),
                _ => written,
            }
        }
        Capability::PlaceOrder => {
            done(exchange.place_order(&subject.market_order(OrderSide::Buy))).await
        }
        Capability::EditOrder => {
            exchange
                .edit_order(symbol, &id, Some(subject.quantity()), Some(subject.price()))
                .await
        }
        Capability::CancelOrder => exchange.cancel_order(symbol, &id).await,
        Capability::CancelAllOrders => exchange.cancel_all_orders(Some(symbol)).await,
        Capability::GetOrder => done(exchange.order(symbol, &id)).await,
        Capability::OpenOrders => done(exchange.open_orders(Some(symbol))).await,
        Capability::OrderHistory => done(exchange.order_history(Some(symbol), None, 10)).await,
        Capability::Fills => done(exchange.fills(Some(symbol), None, 10)).await,
        Capability::AccountEvents => done(exchange.account_events(8)).await,
    }
}

/// A listed call is there, a call that is not listed says so and sends nothing.
async fn capabilities_are_honest(subject: &Subject) -> Outcome {
    let stand = Stand::new(subject).await?;
    let exchange = &*stand.exchange;
    same("the market", exchange.market_type(), subject.market)?;
    let mut wrong = Vec::new();
    for what in Capability::ALL {
        let before = stand.server.requests().len();
        let missing = matches!(
            call(exchange, subject, what).await,
            Err(error) if error.kind() == ErrorKind::Unsupported
        );
        let listed = exchange.capabilities().has(what);
        if listed == missing {
            let state = if listed {
                "listed, not there"
            } else {
                "there, not listed"
            };
            wrong.push(format!("{what:?} is {state}"));
        } else if missing && stand.server.requests().len() != before {
            wrong.push(format!("{what:?} is not supported, yet a request was sent"));
        }
    }
    ensure(wrong.is_empty(), || wrong.join(", "))
}

async fn market_orders_arrive_as_asked(subject: &Subject) -> Outcome {
    for side in SIDES {
        let stand = Stand::new(subject).await?;
        let (wire, ack) = stand.place(&subject.market_order(side)).await?;
        same("the side", wire.side, side)?;
        same("a market order", wire.market, true)?;
        same("reduce only", wire.reduce_only, false)?;
        match stand.base(&wire) {
            Some(size) => same("the size in base coins", size, subject.quantity())?,
            None => {
                let rules = stand.exchange.order_rules();
                let unit = match side {
                    OrderSide::Buy => rules.spot_market_buy,
                    OrderSide::Sell => rules.spot_market_sell,
                };
                ensure(
                    subject.market == MarketType::Spot && unit == MarketUnit::Quote,
                    || format!("a size in base coins was sent as {:?}", wire.amount),
                )?;
            }
        }
        ensure(!ack.order_id.is_empty(), || {
            "no order id in the answer".into()
        })?;
        same(
            "the client order id",
            wire.client_order_id.as_deref(),
            Some(ack.client_order_id.as_str()),
        )?;
    }
    Ok(())
}

async fn limit_orders_arrive_as_asked(subject: &Subject) -> Outcome {
    for side in SIDES {
        let stand = Stand::new(subject).await?;
        let (wire, _) = stand.place(&subject.limit_order(side)).await?;
        same("the side", wire.side, side)?;
        same("a market order", wire.market, false)?;
        same("the price", wire.price, Some(subject.price()))?;
        same(
            "the size in base coins",
            stand.base(&wire),
            Some(subject.quantity()),
        )?;
    }
    Ok(())
}

/// A size goes down to the step, a price to the passive side.
async fn sizes_and_prices_are_rounded(subject: &Subject) -> Outcome {
    let part = Decimal::new(6, 1);
    for side in SIDES {
        let stand = Stand::new(subject).await?;
        let step = stand.instrument.qty_step;
        let tick = stand.instrument.price_rule.tick_at(subject.price());
        let request = OrderRequest::limit(
            subject.symbol,
            side,
            Amount::Base(subject.quantity() + step * part),
            subject.price() + tick * part,
        );
        let (wire, _) = stand.place(&request).await?;
        same(
            "the rounded size",
            stand.base(&wire),
            Some(subject.quantity()),
        )?;
        let price = match side {
            OrderSide::Buy => subject.price(),
            OrderSide::Sell => subject.price() + tick,
        };
        same("the rounded price", wire.price, Some(price))?;
    }
    Ok(())
}

async fn too_small_an_order_is_not_sent(subject: &Subject) -> Outcome {
    let stand = Stand::new(subject).await?;
    let half = stand.instrument.qty_step / Decimal::TWO;
    let request = OrderRequest::limit(
        subject.symbol,
        OrderSide::Buy,
        Amount::Base(half),
        subject.price(),
    );
    let error = stand.refusal(&request).await?;
    same("the error", error.kind(), ErrorKind::InvalidOrder)?;
    same("the number of requests", stand.orders().len(), 0)
}

async fn reducing_orders_say_so(subject: &Subject) -> Outcome {
    let stand = Stand::new(subject).await?;
    if !stand.exchange.order_rules().reduce_only {
        return ensure(subject.market == MarketType::Spot, || {
            "a swap market without reduce-only orders cannot close a position safely".into()
        });
    }
    let request = subject.market_order(OrderSide::Sell).reduce_only(true);
    let (wire, _) = stand.place(&request).await?;
    same("the side", wire.side, OrderSide::Sell)?;
    same("the position", wire.position, None)?;
    same("reduce only", wire.reduce_only, true)
}

async fn both_sides_of_a_hedged_account_are_named(subject: &Subject) -> Outcome {
    for position in [PositionSide::Long, PositionSide::Short] {
        for closing in [false, true] {
            let stand = Stand::new(subject).await?;
            if !stand.exchange.order_rules().position_side {
                return Ok(());
            }
            let side = match (position, closing) {
                (PositionSide::Long, false) | (PositionSide::Short, true) => OrderSide::Buy,
                _ => OrderSide::Sell,
            };
            let request = subject
                .market_order(side)
                .position_side(position)
                .reduce_only(closing);
            let (wire, _) = stand.place(&request).await?;
            let what = format!("{position} with closing={closing}: ");
            same(&format!("{what}the side"), wire.side, side)?;
            same(
                &format!("{what}the position"),
                wire.position,
                Some(position),
            )?;
        }
    }
    Ok(())
}

async fn a_spot_buy_can_be_sized_in_quote(subject: &Subject) -> Outcome {
    if subject.market != MarketType::Spot {
        return Ok(());
    }
    let stand = Stand::new(subject).await?;
    let spend = (subject.quantity() * subject.price()).round_dp(2);
    let request = OrderRequest::market(subject.symbol, OrderSide::Buy, Amount::Quote(spend));
    let (wire, _) = stand.place(&request).await?;
    same("a market order", wire.market, true)?;
    match wire.amount {
        WireAmount::Quote(sent) => ensure(sent <= spend && sent * Decimal::TWO > spend, || {
            format!("{sent} is spent instead of {spend}")
        }),
        _ => {
            let ticker = stand
                .exchange
                .ticker(subject.symbol)
                .await
                .map_err(|error| format!("no ticker to compare with: {error}"))?;
            let price = ticker
                .price_for(OrderSide::Buy)
                .ok_or("the mounted ticker has no price")?;
            same(
                "the size in base coins",
                stand.base(&wire),
                Some(stand.instrument.round_qty(spend / price)),
            )
        }
    }
}

async fn a_refusal_is_reported(subject: &Subject) -> Outcome {
    let stand = Stand::new(subject).await?;
    let (answer, kind, code) = subject.refused;
    stand.answer_orders(answer());
    let error = stand.refusal(&subject.market_order(OrderSide::Buy)).await?;
    same("the error", error.kind(), kind)?;
    same("the code", error.code(), Some(code))?;
    ensure(!error.message().is_empty(), || "no message".into())?;
    same("the number of requests", stand.orders().len(), 1)
}

/// The exchange may have taken the order: the caller learns the id to ask for.
async fn a_lost_order_is_unknown_and_not_repeated(subject: &Subject) -> Outcome {
    let answers = [
        ("a closed connection", Answer::Drop),
        ("HTTP 502", Answer::text(502, "<html>Bad gateway</html>")),
        ("an HTML page", Answer::text(200, "<html>Hello</html>")),
        ("an empty body", Answer::text(200, "")),
    ];
    for (what, answer) in answers {
        let stand = Stand::new(subject).await?;
        stand.answer_orders(answer);
        let error = stand.refusal(&subject.market_order(OrderSide::Buy)).await?;
        let sent = stand
            .wire()
            .map_err(|why| format!("after {what}: {why}"))?
            .client_order_id;
        let label = format!("after {what} the error");
        same(&label, error.kind(), ErrorKind::OutcomeUnknown)?;
        ensure(sent.is_some(), || "no client order id was sent".into())?;
        same(
            &format!("after {what} the id"),
            error.client_order_id(),
            sent.as_deref(),
        )?;
    }
    Ok(())
}

async fn a_rate_limit_is_reported(subject: &Subject) -> Outcome {
    let stand = Stand::new(subject).await?;
    stand.answer_orders(Answer::text(429, "slow down").with_header("retry-after", "7"));
    let error = stand.refusal(&subject.market_order(OrderSide::Buy)).await?;
    same("the error", error.kind(), ErrorKind::RateLimited)?;
    ensure(error.retry_after().is_some(), || {
        "no time to wait in the error".into()
    })?;
    same("the number of requests", stand.orders().len(), 1)
}

async fn cancels_name_the_order(subject: &Subject) -> Outcome {
    let (method, path) = subject.cancel;
    for id in [
        OrderId::Exchange("7310042".into()),
        OrderId::Client("7310043".into()),
    ] {
        let stand = Stand::new(subject).await?;
        stand.server.on(method, path, (subject.cancel_unknown)());
        let error = match stand.exchange.cancel_order(subject.symbol, &id).await {
            Ok(()) => return Err("the cancel of an unknown order succeeded".into()),
            Err(error) => error,
        };
        same("the error", error.kind(), ErrorKind::OrderNotFound)?;
        let requests = stand.server.requests_to(method, path);
        same(
            "the cancel requests",
            requests.len(),
            subject.cancel_requests,
        )?;
        for request in requests {
            let sent = [&request.query, &request.body].map(|part| part.contains(id.as_str()));
            ensure(sent.contains(&true), || {
                format!("{id:?} is not in the request {request:?}")
            })?;
        }
    }
    Ok(())
}

async fn statuses_are_understood(subject: &Subject) -> Outcome {
    let unknown = |(_, status): &(&str, OrderStatus)| *status == OrderStatus::Unknown;
    ensure(subject.statuses.iter().any(unknown), || {
        "the subject has no status the exchange does not know".into()
    })?;
    let mut wrong = Vec::new();
    for (text, status) in subject.statuses {
        let stand = Stand::new(subject).await?;
        (subject.mount_order)(&stand.server, text);
        let id = OrderId::Exchange("7310042".into());
        match stand.exchange.order(subject.symbol, &id).await {
            Err(error) => wrong.push(format!("{text} fails: {error}")),
            Ok(order) if order.status != *status => {
                wrong.push(format!("{text} is read as {:?}", order.status));
            }
            Ok(order) if order.raw_status != *text => {
                wrong.push(format!("{text} is kept as {}", order.raw_status));
            }
            Ok(_) => {}
        }
    }
    ensure(wrong.is_empty(), || wrong.join(", "))
}

async fn reads_survive_a_bad_moment(subject: &Subject) -> Outcome {
    let build = |server: &MockHttp| {
        (subject.mount)(server);
        let config = ExchangeConfig::new(subject.market).http_host(server.url());
        (subject.build)(config).map_err(|error| format!("not built without a key: {error}"))
    };
    for answer in [Answer::text(503, "busy"), Answer::Drop] {
        let server = MockHttp::start().await;
        let exchange = build(&server)?;
        server.fail_next(answer.clone());
        exchange
            .instruments()
            .await
            .map_err(|error| format!("one {answer:?} is enough to fail a read: {error}"))?;
    }
    let server = MockHttp::start().await;
    let exchange = build(&server)?;
    let page = format!("<html>{}</html>", "maintenance ".repeat(500));
    server.fail_next(Answer::text(200, page));
    let Err(error) = exchange.instruments().await else {
        return Err("an HTML page was read as a list of instruments".into());
    };
    same("the error", error.kind(), ErrorKind::InvalidResponse)?;
    ensure(error.to_string().len() < 600, || {
        "the error carries the whole page".into()
    })
}

async fn requests_are_signed(subject: &Subject) -> Outcome {
    let stand = Stand::new(subject).await?;
    let credentials = (subject.credentials)();
    let verdicts = |requests: Vec<Request>| -> Result<usize, String> {
        let mut valid = 0;
        for request in requests {
            match (subject.signature)(&request, &credentials) {
                Signature::Valid => valid += 1,
                Signature::Missing => {}
                Signature::Wrong(why) => {
                    return Err(format!("{} {}: {why}", request.method, request.path))
                }
            }
        }
        Ok(valid)
    };
    stand.place(&subject.limit_order(OrderSide::Buy)).await?;
    same("the number of signed orders", verdicts(stand.orders())?, 1)?;

    let listed = stand.exchange.capabilities();
    for what in [
        Capability::Balances,
        Capability::OpenOrders,
        Capability::CancelOrder,
    ] {
        if !listed.has(what) {
            continue;
        }
        let before = stand.server.requests().len();
        // The answer is 404: only the request matters here.
        let _ = call(&*stand.exchange, subject, what).await;
        let sent = stand.server.requests().split_off(before);
        ensure(verdicts(sent)? > 0, || format!("{what:?} is not signed"))?;
    }
    Ok(())
}

async fn a_private_call_needs_a_key(subject: &Subject) -> Outcome {
    let stand = Stand::with(subject, |config| config).await?;
    let listed = stand.exchange.capabilities();
    for what in [
        Capability::Balances,
        Capability::Positions,
        Capability::PlaceOrder,
        Capability::CancelOrder,
        Capability::OpenOrders,
        Capability::AccountEvents,
    ] {
        if !listed.has(what) {
            continue;
        }
        match call(&*stand.exchange, subject, what).await {
            Err(error) => same(
                &format!("the error of {what:?}"),
                error.kind(),
                ErrorKind::Authentication,
            )?,
            Ok(()) => return Err(format!("{what:?} works without a key")),
        }
    }
    same("the number of orders", stand.orders().len(), 0)
}

async fn the_test_environment_is_not_the_real_market(subject: &Subject) -> Outcome {
    let config = ExchangeConfig::new(subject.market).testnet(true);
    match ((subject.build)(config), subject.testnet) {
        (Ok(_), true) => Ok(()),
        (Err(error), false) => same("the error", error.kind(), ErrorKind::Unsupported),
        (Ok(_), false) => Err("a test config is accepted, there is no test environment".into()),
        (Err(error), true) => Err(format!("a test config is refused: {error}")),
    }
}

/// Neither the log nor an error shows a part of the credentials, also when the
/// exchange repeats them.
async fn nothing_secret_is_logged(subject: &Subject) -> Outcome {
    let logs = Logs::capture();
    let credentials = (subject.credentials)();
    let mut secrets = vec![
        credentials.api_key.expose(),
        credentials.api_secret.expose(),
    ];
    secrets.extend(
        credentials
            .passphrase
            .as_ref()
            .map(|secret| secret.expose()),
    );

    let stand = Stand::new(subject).await?;
    let mut texts = vec![format!("{:?}", stand.exchange.capabilities())];
    stand.place(&subject.market_order(OrderSide::Buy)).await?;
    for answer in [
        Answer::text(400, format!("bad request of {}", secrets.join(" and "))),
        (subject.refused.0)(),
        Answer::Drop,
    ] {
        stand.answer_orders(answer);
        let error = stand.refusal(&subject.market_order(OrderSide::Buy)).await?;
        texts.push(format!("{error} {error:?}"));
    }
    for what in stand.exchange.capabilities().iter() {
        if let Err(error) = call(&*stand.exchange, subject, what).await {
            texts.push(format!("{error} {error:?}"));
        }
    }
    texts.push(logs.text());
    for (name, secret) in ["key", "secret", "passphrase"].iter().zip(secrets) {
        for text in &texts {
            if let Some(line) = text.lines().find(|line| line.contains(secret)) {
                let line = line.replace(secret, "<HERE>");
                return Err(format!("the API {name} is in: {line}"));
            }
        }
    }
    Ok(())
}
