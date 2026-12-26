//! The checks every adapter must pass.

use crate::bridge::Bridge;
use crate::subject::{HedgeSubject, Signature, SocketSubject, Subject, WireAmount, WireOrder};
use crate::{Answer, Logs, MockHttp, MockWs, Request};
use rust_decimal::Decimal;
use std::future::Future;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;
use tradersdk_core::exchange::{
    Amount, Capability, ErrorKind, Exchange, ExchangeConfig, ExchangeError, ExchangeResult,
    Instrument, Interval, MarginMode, MarketType, MarketUnit, OrderAck, OrderId, OrderRequest,
    OrderSide, OrderStatus, PositionMode, PositionSide,
};

type Outcome = Result<(), String>;

/// A market and the way its orders go.
#[derive(Clone, Copy)]
struct Case<'a> {
    subject: &'a Subject,
    /// The order WebSocket. Without it the adapter cannot open one, and orders
    /// go over HTTP.
    socket: Option<&'a SocketSubject>,
    /// The order WebSocket refuses every sign-in.
    refusing: bool,
    /// The account holds a long and a short at once.
    hedged: Option<&'a HedgeSubject>,
}

impl Case<'_> {
    fn refusing(self) -> Self {
        Self {
            refusing: true,
            ..self
        }
    }

    fn hedged(self) -> Self {
        Self {
            hedged: self.subject.hedged.as_ref(),
            ..self
        }
    }
}

impl Deref for Case<'_> {
    type Target = Subject;

    fn deref(&self) -> &Subject {
        self.subject
    }
}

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
    macro_rules! run {
        ($case:ident $way:literal: $($name:ident)*) => { $(
            if let Err(why) = $name($case).await {
                failed.push(format!("{}{}: {why}", stringify!($name), $way));
            }
        )* };
    }
    let http = Case {
        subject,
        socket: None,
        refusing: false,
        hedged: None,
    };
    run! { http "":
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
        a_given_client_id_is_sent_or_refused
        a_leverage_that_cannot_be_is_refused
        a_rate_limit_is_reported
        cancels_name_the_order
        an_edited_order_can_be_cancelled
        statuses_are_understood
        reads_survive_a_bad_moment
        the_best_prices_take_one_request
        clones_of_a_config_share_the_instruments
        requests_are_signed
        a_private_call_needs_a_key
        the_test_environment_is_not_the_real_market
        nothing_secret_is_logged
    }
    let Some(socket) = &subject.socket else {
        return failed;
    };
    let socket = Case {
        subject,
        socket: Some(socket),
        refusing: false,
        hedged: None,
    };
    run! { socket " over WebSocket":
        market_orders_arrive_as_asked
        limit_orders_arrive_as_asked
        sizes_and_prices_are_rounded
        reducing_orders_say_so
        both_sides_of_a_hedged_account_are_named
        a_spot_buy_can_be_sized_in_quote
        a_refusal_is_reported
        a_lost_order_is_unknown_and_not_repeated
        a_given_client_id_is_sent_or_refused
        a_rate_limit_is_reported
        cancels_name_the_order
        an_edited_order_can_be_cancelled
        nothing_secret_is_logged
        answers_find_their_orders
        a_lost_connection_comes_back
        a_refused_sign_in_stops_no_order
        reads_open_no_order_socket
    }
    failed
}

/// A fresh server with an adapter connected to it.
struct Stand<'a> {
    subject: Case<'a>,
    server: MockHttp,
    /// The order WebSocket in front of the server.
    bridge: Option<Bridge>,
    config: ExchangeConfig,
    exchange: Arc<dyn Exchange>,
    instrument: Arc<Instrument>,
}

impl<'a> Stand<'a> {
    /// With a key, and with an open order WebSocket where the case has one.
    async fn new(subject: Case<'a>) -> Result<Stand<'a>, String> {
        let stand = Self::unopened(subject).await?;
        if subject.socket.is_some() {
            stand.open().await?;
        }
        Ok(stand)
    }

    /// With a key. Nobody has asked for the order WebSocket yet.
    async fn unopened(subject: Case<'a>) -> Result<Stand<'a>, String> {
        Self::with(subject, |config| {
            config.credentials((subject.credentials)())
        })
        .await
    }

    async fn with(
        subject: Case<'a>,
        change: impl FnOnce(ExchangeConfig) -> ExchangeConfig,
    ) -> Result<Stand<'a>, String> {
        let server = MockHttp::start().await;
        (subject.mount)(&server);
        if let Some(hedged) = subject.hedged {
            (hedged.mount)(&server);
        }
        let (method, path) = subject.order;
        server.on_fn(method, path, subject.accepted);
        let bridge = match subject.socket {
            Some(socket) => {
                let credentials = (subject.credentials)();
                Some(Bridge::start(&server, *socket, credentials, subject.refusing).await)
            }
            None => None,
        };
        let ws_host = match &bridge {
            Some(bridge) => bridge.url().to_string(),
            None => server.ws_url(),
        };
        let config = ExchangeConfig::new(subject.market)
            .http_host(server.url())
            .ws_host(ws_host);
        let config = change(config);
        let exchange =
            (subject.build)(config.clone()).map_err(|error| format!("not built: {error}"))?;
        let instrument = exchange
            .instrument(subject.symbol)
            .await
            .map_err(|error| format!("no instrument {}: {error}", subject.symbol))?;
        Ok(Stand {
            subject,
            server,
            bridge,
            config,
            exchange,
            instrument,
        })
    }

    async fn open(&self) -> Outcome {
        let opened = self.exchange.connect_orders().await;
        opened.map_err(|error| self.explain("the order WebSocket did not open", &error))
    }

    fn bridge(&self) -> &Bridge {
        self.bridge
            .as_ref()
            .expect("a case with an order WebSocket")
    }

    /// An error of the adapter with the reason, when the exchange would have
    /// refused a frame.
    fn explain(&self, what: &str, error: &ExchangeError) -> String {
        let problems = self.bridge.as_ref().map(Bridge::problems);
        match problems.unwrap_or_default().as_slice() {
            [] => format!("{what}: {error}"),
            problems => format!("{what}: {}", problems.join(", ")),
        }
    }

    /// While the order WebSocket is open, orders, changes and cancellations go
    /// over it and nowhere else.
    fn came_the_right_way(&self, requests: &[Request]) -> Outcome {
        let astray = |request: &&Request| request.method != "GET" && !request.socket;
        match requests.iter().find(astray) {
            Some(request) if self.bridge.is_some() => Err(format!(
                "{} {} went over HTTP although the order WebSocket is open",
                request.method, request.path
            )),
            _ => Ok(()),
        }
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
        self.came_the_right_way(&orders)?;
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
            .map_err(|error| self.explain(&format!("{request:?} failed"), &error))?;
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

    /// Whether this is a client id on an exchange whose orders have none.
    fn cannot_name(&self, id: &OrderId) -> bool {
        matches!(id, OrderId::Client(_)) && self.exchange.order_rules().client_id.is_none()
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

/// The request says which order it is about.
fn names(request: &Request, id: &str) -> bool {
    [&request.path, &request.query, &request.body]
        .iter()
        .any(|part| part.contains(id))
}

/// Call what a capability stands for.
async fn call(exchange: &dyn Exchange, subject: &Subject, what: Capability) -> ExchangeResult<()> {
    let symbol = subject.symbol;
    let id = OrderId::Exchange("1".into());
    async fn done<T>(call: impl Future<Output = ExchangeResult<T>>) -> ExchangeResult<()> {
        call.await.map(|_| ())
    }
    match what {
        Capability::ServerTime => done(exchange.server_time_us()).await,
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
        Capability::ConnectOrders => exchange.connect_orders().await,
        Capability::PlaceOrder => {
            done(exchange.place_order(&subject.market_order(OrderSide::Buy))).await
        }
        Capability::EditOrder => {
            // Some exchanges change one thing at a time.
            let price = Some(subject.price());
            done(exchange.edit_order(symbol, &id, None, price)).await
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
async fn capabilities_are_honest(subject: Case<'_>) -> Outcome {
    let stand = Stand::new(subject).await?;
    let exchange = &*stand.exchange;
    same("the market", exchange.market_type(), subject.market)?;
    let mut wrong = Vec::new();
    for what in Capability::ALL {
        let before = stand.server.requests().len();
        let missing = matches!(
            call(exchange, &subject, what).await,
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
    let listed = |what| exchange.capabilities().has(what);
    for (what, described) in [
        (Capability::EditOrder, subject.edit.is_some()),
        (Capability::ConnectOrders, subject.subject.socket.is_some()),
    ] {
        if listed(what) != described {
            wrong.push(format!(
                "{what:?}: listed={}, in the subject={described}",
                listed(what)
            ));
        }
    }
    ensure(wrong.is_empty(), || wrong.join(", "))
}

async fn market_orders_arrive_as_asked(subject: Case<'_>) -> Outcome {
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
            &wire.client_order_id,
            &ack.client_order_id,
        )?;
        same(
            "whether there is a client order id",
            wire.client_order_id.is_some(),
            stand.exchange.order_rules().client_id.is_some(),
        )?;
    }
    Ok(())
}

async fn limit_orders_arrive_as_asked(subject: Case<'_>) -> Outcome {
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
async fn sizes_and_prices_are_rounded(subject: Case<'_>) -> Outcome {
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

async fn too_small_an_order_is_not_sent(subject: Case<'_>) -> Outcome {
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

async fn reducing_orders_say_so(subject: Case<'_>) -> Outcome {
    let stand = Stand::new(subject).await?;
    let request = subject.market_order(OrderSide::Sell).reduce_only(true);
    if !stand.exchange.order_rules().reduce_only {
        if subject.market == MarketType::Spot {
            return Ok(());
        }
        // A plain order in its place could open the opposite position.
        let error = stand.refusal(&request).await?;
        same("the error", error.kind(), ErrorKind::Unsupported)?;
        let closed = stand.exchange.close_position(subject.symbol, None).await;
        let kind = closed.err().map(|error| error.kind());
        same("close_position", kind, Some(ErrorKind::Unsupported))?;
        return same("the number of requests", stand.orders().len(), 0);
    }
    let (wire, _) = stand.place(&request).await?;
    same("the side", wire.side, OrderSide::Sell)?;
    same("the position", wire.position, None)?;
    same("reduce only", wire.reduce_only, true)
}

async fn both_sides_of_a_hedged_account_are_named(subject: Case<'_>) -> Outcome {
    let case = subject.hedged();
    let stand = Stand::unopened(case).await?;
    let sides = stand.exchange.order_rules().position_side;
    ensure(sides == case.hedged.is_some(), || {
        format!("position_side is {sides} in the order rules, Subject::hedged says otherwise")
    })?;
    let Some(hedged) = case.hedged else {
        return Ok(());
    };
    for position in [PositionSide::Long, PositionSide::Short] {
        for closing in [false, true] {
            let stand = Stand::new(case).await?;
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
            let named = hedged.named.then_some(position);
            same(&format!("{what}the position"), wire.position, named)?;
            if !hedged.named {
                same(&format!("{what}reduce only"), wire.reduce_only, closing)?;
            }
        }
    }
    Ok(())
}

async fn a_spot_buy_can_be_sized_in_quote(subject: Case<'_>) -> Outcome {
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

async fn a_refusal_is_reported(subject: Case<'_>) -> Outcome {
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
async fn a_lost_order_is_unknown_and_not_repeated(subject: Case<'_>) -> Outcome {
    let answers = [
        ("a closed connection", Answer::Drop),
        ("HTTP 502", Answer::text(502, "<html>Bad gateway</html>")),
        ("an HTML page", Answer::text(200, "<html>Hello</html>")),
        ("an empty body", Answer::text(200, "")),
        ("an answer without an id", Answer::text(200, "{}")),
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
        same(
            "whether a client order id was sent",
            sent.is_some(),
            stand.exchange.order_rules().client_id.is_some(),
        )?;
        same(
            &format!("after {what} the id"),
            error.client_order_id(),
            sent.as_deref(),
        )?;
    }
    Ok(())
}

/// An id of the caller goes to the exchange as it is. Where orders have no field
/// for one, the order is refused before it is sent.
async fn a_given_client_id_is_sent_or_refused(subject: Case<'_>) -> Outcome {
    let stand = Stand::new(subject).await?;
    let order = subject.market_order(OrderSide::Buy);
    let Some(rule) = stand.exchange.order_rules().client_id else {
        let error = stand.refusal(&order.client_order_id("7310044")).await?;
        same("the error", error.kind(), ErrorKind::Unsupported)?;
        return same("the number of requests", stand.orders().len(), 0);
    };
    let id = rule.generate();
    let (wire, _) = stand.place(&order.client_order_id(&id)).await?;
    same("the client order id", wire.client_order_id, Some(id))
}

/// An order that names a leverage is refused before it is sent where orders have
/// no field for one. Where they have it, so is a leverage that nobody takes.
async fn a_leverage_that_cannot_be_is_refused(subject: Case<'_>) -> Outcome {
    let stand = Stand::new(subject).await?;
    let instrument = stand.exchange.instrument(subject.symbol).await;
    let instrument = instrument.map_err(|error| format!("no instrument: {error}"))?;
    let taken = stand.exchange.order_rules().leverage;
    let (leverage, kind) = match subject.market {
        MarketType::Spot => (2, ErrorKind::InvalidOrder),
        MarketType::Swap if taken.contains(&instrument.kind) => (0, ErrorKind::InvalidOrder),
        MarketType::Swap => (2, ErrorKind::Unsupported),
    };
    let order = subject.market_order(OrderSide::Buy).leverage(leverage);
    let error = stand.refusal(&order).await?;
    same("the error", error.kind(), kind)?;
    same("the number of requests", stand.orders().len(), 0)
}

/// The ids the kit asks for: that of the exchange, and that of the client.
fn order_ids() -> [OrderId; 2] {
    [
        OrderId::Exchange("7310042".into()),
        OrderId::Client("7310043".into()),
    ]
}

async fn a_rate_limit_is_reported(subject: Case<'_>) -> Outcome {
    let stand = Stand::new(subject).await?;
    stand.answer_orders(Answer::text(429, "slow down").with_header("retry-after", "7"));
    let error = stand.refusal(&subject.market_order(OrderSide::Buy)).await?;
    same("the error", error.kind(), ErrorKind::RateLimited)?;
    ensure(error.retry_after().is_some(), || {
        "no time to wait in the error".into()
    })?;
    same("the number of requests", stand.orders().len(), 1)
}

async fn cancels_name_the_order(subject: Case<'_>) -> Outcome {
    let (method, path) = subject.cancel;
    for id in order_ids() {
        let stand = Stand::new(subject).await?;
        stand.server.on(method, path, (subject.cancel_unknown)());
        let error = match stand.exchange.cancel_order(subject.symbol, &id).await {
            Ok(()) => return Err("the cancel of an unknown order succeeded".into()),
            Err(error) => error,
        };
        let requests = stand.server.requests_to(method, path);
        if stand.cannot_name(&id) {
            same("the error", error.kind(), ErrorKind::Unsupported)?;
            same("the cancel requests", requests.len(), 0)?;
            continue;
        }
        same("the error", error.kind(), ErrorKind::OrderNotFound)?;
        // An order that the WebSocket does not find may be looked for over HTTP
        // as well, where trigger orders are out of reach of the WebSocket.
        let first = requests.len().min(1);
        stand.came_the_right_way(&requests[..first])?;
        let over_http = requests.iter().filter(|request| !request.socket).count();
        let expected = match stand.bridge {
            Some(_) => subject.cancel_requests + over_http.min(1),
            None => subject.cancel_requests,
        };
        same("the cancel requests", requests.len(), expected)?;
        for request in requests {
            ensure(names(&request, id.as_str()), || {
                format!("{id:?} is not in the request {request:?}")
            })?;
        }
    }
    Ok(())
}

/// A change may give the order another id. The caller learns the ids that name
/// it from now on.
async fn an_edited_order_can_be_cancelled(subject: Case<'_>) -> Outcome {
    let Some(edit) = &subject.edit else {
        return Ok(());
    };
    if subject.socket.is_some_and(|socket| !socket.edits) {
        return Ok(());
    }
    let symbol = subject.symbol;
    for id in order_ids() {
        let stand = Stand::new(subject).await?;
        if stand.cannot_name(&id) {
            continue;
        }
        (subject.mount_order)(&stand.server, subject.statuses[0].0);
        (edit.mount)(&stand.server);
        let before = stand.server.requests().len();
        // A new price only: some exchanges change one thing at a time.
        let price = subject.price() + stand.instrument.price_rule.tick_at(subject.price());
        let edited = stand
            .exchange
            .edit_order(symbol, &id, None, Some(price))
            .await
            .map_err(|error| stand.explain(&format!("the change of {id:?} failed"), &error))?;
        let sent = stand.server.requests().split_off(before);
        stand.came_the_right_way(&sent)?;
        let named = |request: &Request| names(request, id.as_str());
        ensure(sent.iter().any(named), || {
            format!("{id:?} is in no request of {sent:?}")
        })?;
        same(
            &format!("after a change of {id:?} the order id"),
            edited.order_id.as_str(),
            edit.id,
        )?;
        let client = edited.client_order_id.map(OrderId::Client);
        ensure(
            client.is_some() || matches!(id, OrderId::Exchange(_)),
            || format!("after a change of {id:?} there is no client order id"),
        )?;
        for id in [Some(OrderId::Exchange(edited.order_id)), client] {
            let Some(id) = id else { continue };
            let before = stand.server.requests().len();
            // Nothing is mounted for it: only the request matters here.
            let _ = stand.exchange.cancel_order(symbol, &id).await;
            let sent = stand.server.requests().split_off(before);
            let named = |request: &Request| names(request, id.as_str());
            ensure(sent.iter().any(named), || {
                format!("the changed order cannot be cancelled by {id:?}: {sent:?}")
            })?;
        }
    }
    Ok(())
}

async fn statuses_are_understood(subject: Case<'_>) -> Outcome {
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

async fn reads_survive_a_bad_moment(subject: Case<'_>) -> Outcome {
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

/// A market order that needs a price waits for them.
async fn the_best_prices_take_one_request(subject: Case<'_>) -> Outcome {
    let stand = Stand::new(subject).await?;
    if !stand.exchange.capabilities().has(Capability::Ticker) {
        return Ok(());
    }
    let before = stand.server.requests().len();
    let prices = stand
        .exchange
        .best_prices(subject.symbol)
        .await
        .map_err(|error| format!("no best prices: {error}"))?;
    let requests = stand.server.requests();
    let paths: Vec<&str> = requests[before..]
        .iter()
        .map(|request| request.path.as_str())
        .collect();
    ensure(paths.len() == 1, || {
        format!("the best prices took {} requests: {paths:?}", paths.len())
    })?;
    for side in [OrderSide::Buy, OrderSide::Sell] {
        ensure(prices.price_for(side).is_some(), || {
            format!("the best prices have none to {side:?} at: {prices:?}")
        })?;
    }
    Ok(())
}

/// A trader and a market stream of one config ask for the list once.
async fn clones_of_a_config_share_the_instruments(subject: Case<'_>) -> Outcome {
    let stand = Stand::new(subject).await?;
    let list = |exchange: Arc<dyn Exchange>| async move {
        let list = exchange.instruments().await;
        list.map_err(|error| format!("no instruments: {error}"))
    };
    let first = list(stand.exchange.clone()).await?;
    let before = stand.server.requests().len();
    let second = (subject.build)(stand.config.clone())
        .map_err(|error| format!("not built a second time: {error}"))?;
    let shared = Arc::ptr_eq(&first, &list(second).await?);
    let asked = stand.server.requests().len() - before;
    ensure(shared && asked == 0, || {
        format!(
            "a second adapter of the same config read a list of its own ({asked} requests): \
             take the cache from `ExchangeConfig::instrument_cache`"
        )
    })
}

async fn requests_are_signed(subject: Case<'_>) -> Outcome {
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
        let _ = call(&*stand.exchange, &subject, what).await;
        let sent = stand.server.requests().split_off(before);
        ensure(verdicts(sent)? > 0, || format!("{what:?} is not signed"))?;
    }
    Ok(())
}

async fn a_private_call_needs_a_key(subject: Case<'_>) -> Outcome {
    let stand = Stand::with(subject, |config| config).await?;
    let listed = stand.exchange.capabilities();
    for what in [
        Capability::Balances,
        Capability::Positions,
        Capability::ConnectOrders,
        Capability::PlaceOrder,
        Capability::EditOrder,
        Capability::CancelOrder,
        Capability::OpenOrders,
        Capability::AccountEvents,
    ] {
        if !listed.has(what) {
            continue;
        }
        match call(&*stand.exchange, &subject, what).await {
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

async fn the_test_environment_is_not_the_real_market(subject: Case<'_>) -> Outcome {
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
async fn nothing_secret_is_logged(subject: Case<'_>) -> Outcome {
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
    if subject.socket.is_some() {
        let stand = Stand::unopened(subject.refusing()).await?;
        if let Err(error) = stand.exchange.connect_orders().await {
            texts.push(format!("{error} {error:?}"));
        }
    } else {
        for what in stand.exchange.capabilities().iter() {
            if let Err(error) = call(&*stand.exchange, &subject, what).await {
                texts.push(format!("{error} {error:?}"));
            }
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

/// Orders do not wait for each other, and an answer goes to its order also when
/// it overtakes another one.
async fn answers_find_their_orders(subject: Case<'_>) -> Outcome {
    let stand = Stand::new(subject).await?;
    let (method, path) = subject.order;
    let (accepted, (refused, kind, _)) = (subject.accepted, subject.refused);
    let mut first = true;
    stand.server.on_fn(method, path, move |request| {
        if std::mem::take(&mut first) {
            accepted(request)
        } else {
            refused()
        }
    });
    stand.bridge().reverse(2);
    let (buy, sell) = SIDES.map(|side| subject.limit_order(side)).into();
    let (buy, sell) = tokio::join!(
        stand.exchange.place_order(&buy),
        stand.exchange.place_order(&sell)
    );
    let orders = stand.orders();
    stand.came_the_right_way(&orders)?;
    same("the number of requests", orders.len(), 2)?;
    let taken = (subject.read_order)(&orders[0])?;
    match (buy, sell) {
        (Ok(ack), Err(error)) | (Err(error), Ok(ack)) => {
            same("the accepted order", ack.side, taken.side)?;
            same("its client id", ack.client_order_id, taken.client_order_id)?;
            same("the error of the other one", error.kind(), kind)
        }
        other => Err(format!(
            "one order is accepted and one refused, the adapter says {other:?}"
        )),
    }
}

/// The adapter opens the order WebSocket again by itself.
async fn a_lost_connection_comes_back(subject: Case<'_>) -> Outcome {
    let stand = Stand::new(subject).await?;
    let bridge = stand.bridge();
    let before = bridge.connections();
    bridge.disconnect();
    let started = tokio::time::Instant::now();
    while bridge.connections() == before {
        ensure(started.elapsed() < MockWs::PATIENCE, || {
            "the order WebSocket stays closed".into()
        })?;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    stand.open().await?;
    stand.place(&subject.market_order(OrderSide::Buy)).await?;
    Ok(())
}

async fn a_refused_sign_in_stops_no_order(subject: Case<'_>) -> Outcome {
    let stand = Stand::unopened(subject.refusing()).await?;
    let opened = stand.exchange.connect_orders().await;
    if stand.bridge().sign_ins() == 0 {
        // The exchange has no sign-in: every order is signed.
        return Ok(());
    }
    match opened {
        Ok(()) => return Err("the order WebSocket is ready after a refused sign-in".into()),
        Err(error) => same("the error", error.kind(), ErrorKind::Authentication)?,
    }
    let order = subject.market_order(OrderSide::Buy);
    let placed = stand.exchange.place_order(&order).await;
    placed.map_err(|error| stand.explain("the order failed", &error))?;
    let over_socket: Vec<_> = stand.orders().iter().map(|order| order.socket).collect();
    same("the order over the WebSocket", over_socket, vec![false])
}

/// A program that only reads has no use for the order WebSocket.
async fn reads_open_no_order_socket(subject: Case<'_>) -> Outcome {
    let stand = Stand::unopened(subject).await?;
    for what in stand.exchange.capabilities().iter() {
        // Gemini tells the time over a WebSocket of its own.
        let opens = matches!(
            what,
            Capability::ServerTime
                | Capability::ConnectOrders
                | Capability::PlaceOrder
                | Capability::EditOrder
                | Capability::CancelOrder
                | Capability::CancelAllOrders
                | Capability::AccountEvents
        );
        if !opens {
            let _ = call(&*stand.exchange, &subject, what).await;
        }
    }
    // A connection opens in the background.
    tokio::time::sleep(Duration::from_millis(50)).await;
    same("the number of connections", stand.bridge().connections(), 0)
}
