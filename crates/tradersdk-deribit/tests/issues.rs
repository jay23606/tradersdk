//! One test for each "Done when" of the issues 53 and 54. Those of issue 55 are
//! in `streams.rs`.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp};

const POSITIONS: &str = "/api/v2/private/get_positions";

fn accepted(state: &str) -> Answer {
    ok(json!({"order": order("9", "BTC-PERPETUAL", state), "trades": []}))
}

fn position(instrument: &str, size: f64, size_currency: f64, leverage: Option<f64>) -> Value {
    let mut row = json!({
        "instrument_name": instrument, "kind": "future", "direction": "buy",
        "size": size, "size_currency": size_currency, "average_price": 46000.0,
        "mark_price": 47000.0,
    });
    if let Some(leverage) = leverage {
        row["leverage"] = leverage.into();
    }
    row
}

fn market(symbol: &str, size: &str) -> OrderRequest {
    OrderRequest::market(symbol, OrderSide::Buy, Amount::Base(d(size)))
}

fn orders_sent(server: &MockHttp) -> Vec<Value> {
    let requests = server.requests_to("POST", "/api/v2/private/*");
    requests.iter().map(sent).collect()
}

/// The exchange gives the change of the day in percent: 2.9902 and 3.0434.
#[tokio::test]
async fn the_open_of_the_day_comes_from_its_change() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let ticker = deribit.ticker(INVERSE).await.unwrap();
    assert_eq!(ticker.last, Some(d("48415")));
    assert_eq!(ticker.open_24h, Some(d("47009.5")));
    mount(&server, "ticker_linear");
    let ticker = deribit.ticker(LINEAR).await.unwrap();
    assert_eq!(ticker.last, Some(d("48437.5")));
    assert_eq!(ticker.open_24h, Some(d("47006.9")));
}

#[tokio::test]
async fn sizes_are_dollars_on_inverse_and_coins_on_linear_contracts() {
    let (_server, deribit) = deribit(MarketType::Swap).await;
    let inverse = deribit
        .prepare_order(&market(INVERSE, "1000"))
        .await
        .unwrap();
    assert_eq!(inverse.quantity(), Some(d("1000")));
    // 100 USDC at 10x and 47000, rounded down to the step of the contract.
    let coins = (d("1000") / d("47000")).to_string();
    let linear = deribit
        .prepare_order(&market(LINEAR, &coins))
        .await
        .unwrap();
    assert_eq!(linear.quantity(), Some(d("0.0212")));
    // Options are not traded, so none can be given a size in dollars.
    let option = recorded("instruments")["result"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["kind"] == "option")
        .unwrap()["instrument_name"]
        .as_str()
        .unwrap()
        .to_string();
    let error = deribit.instrument(&option).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
}

#[tokio::test]
async fn the_leverage_of_an_entry_is_in_its_size() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    server.on("POST", "/api/v2/private/buy", accepted("filled"));
    let mut entry = EntryRequest::new(INVERSE, PositionSide::Long, d("0.002"), 10);
    entry.reference_price = Some(d("50000"));
    entry.stop_loss_percent = Some(d("1"));
    deribit.open_position(&entry).await.unwrap();
    // 0.002 × 10 = 0.02 BTC, 1000 dollars at 50000. Nothing else is sent:
    // Deribit has no setting of leverage.
    let orders = orders_sent(&server);
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0]["amount"].to_string().trim_matches('"'), "1000");
    assert_eq!(orders[0]["otoco_config"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn an_unknown_direction_sends_nothing() {
    use tradersdk_core::traits::ExchangeTrader;
    let (server, deribit) = deribit(MarketType::Swap).await;
    let error = deribit
        .execute_fast_entry(INVERSE, "foo", 100.0, 1, None, None, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("foo"), "{error}");
    assert!(orders_sent(&server).is_empty());
}

#[tokio::test]
async fn positions_with_and_without_leverage_are_read_and_closed() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let perpetual = position("BTC-PERPETUAL", 1000.0, 0.0213, Some(35.639422));
    let dated = position("BTC-25JUN27", 500.0, 0.0106, None);
    server.on("GET", POSITIONS, ok(json!([perpetual, dated])));
    server.on("POST", "/api/v2/private/sell", accepted("filled"));
    let positions = deribit.positions(None).await.unwrap();
    assert_eq!(positions[0].leverage, Some(d("35.639422")));
    assert_eq!(positions[1].leverage, None);
    // Options are not a part of this adapter.
    let read = &server.requests_to("GET", POSITIONS)[0];
    assert_eq!(text(read, "kind"), "future");
    let closed = deribit.close_position(INVERSE, None).await.unwrap();
    closed[0].result.as_ref().unwrap();
    let order = &orders_sent(&server)[0];
    assert_eq!(order["amount"].to_string().trim_matches('"'), "1000");
    assert_eq!(order["reduce_only"], true);
}

#[tokio::test]
async fn a_linear_position_is_closed_by_its_coins() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let row = position("BTC_USDC-PERPETUAL", 1001.1, 0.0213, Some(10.0));
    server.on("GET", POSITIONS, ok(json!([row])));
    server.on("POST", "/api/v2/private/sell", accepted("filled"));
    let closed = deribit.close_position(LINEAR, None).await.unwrap();
    assert_eq!(closed[0].quantity, d("0.0213"));
    let order = &orders_sent(&server)[0];
    assert_eq!(order["instrument_name"], "BTC_USDC-PERPETUAL");
    assert_eq!(order["amount"].to_string().trim_matches('"'), "0.0213");
}

#[tokio::test]
async fn a_refused_position_read_is_not_taken_for_no_position() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    server.on("GET", POSITIONS, refused(10028, "too_many_requests"));
    let error = deribit.close_position(INVERSE, None).await.unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::RateLimited, Some("10028"))
    );
    assert!(orders_sent(&server).is_empty());
}

#[tokio::test]
async fn symbols_resolve_to_listed_names_or_fail() {
    // "-" is an input that names nothing on the market.
    let cases = [
        (
            MarketType::Swap,
            [
                ("BTC/USD", "BTC-PERPETUAL"),
                ("BTC/USDC", "BTC_USDC-PERPETUAL"),
                ("BTCUSDC", "BTC_USDC-PERPETUAL"),
                ("BTC_USDC", "BTC_USDC-PERPETUAL"),
                ("ETH/BTC", "-"),
                ("SOL", "-"),
            ],
        ),
        (
            MarketType::Spot,
            [
                ("BTC/USDC", "BTC_USDC"),
                ("BTCUSDC", "BTC_USDC"),
                ("ETH/BTC", "ETH_BTC"),
                ("BTC/USD", "-"),
                ("BTC-PERPETUAL", "-"),
                ("SOL", "-"),
            ],
        ),
    ];
    for (market, rows) in cases {
        let (_server, deribit) = deribit(market).await;
        for (input, expected) in rows {
            let found = match deribit.instrument(input).await {
                Ok(instrument) => instrument.native.clone(),
                Err(error) => {
                    assert_eq!(error.kind(), ErrorKind::SymbolNotFound, "{input}");
                    "-".to_string()
                }
            };
            assert_eq!(found, expected, "{market:?} {input}");
        }
    }
}

#[tokio::test]
async fn a_partly_filled_inverse_order_keeps_its_units_and_a_rejected_one_says_so() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let mut row = order("5", "BTC-PERPETUAL", "open");
    row["filled_amount"] = 40.0.into();
    row["average_price"] = 50000.0.into();
    server.on("GET", "/api/v2/private/get_order_state", ok(row));
    let found = deribit
        .order(INVERSE, &OrderId::Exchange("5".into()))
        .await
        .unwrap();
    assert_eq!(
        (found.quantity, found.filled, found.avg_price, found.status),
        (
            Some(d("100")),
            d("40"),
            Some(d("50000")),
            OrderStatus::PartiallyFilled
        )
    );
    server.on("POST", "/api/v2/private/buy", accepted("rejected"));
    let ack = deribit.place_order(&market(INVERSE, "100")).await.unwrap();
    assert_eq!(ack.status, OrderStatus::Rejected);
}

#[tokio::test]
async fn size_and_price_are_rounded_to_the_steps() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    server.on("POST", "/api/v2/private/buy", accepted("open"));
    let request = OrderRequest::limit(
        INVERSE,
        OrderSide::Buy,
        Amount::Base(d("1005")),
        d("46932.3"),
    );
    deribit.place_order(&request).await.unwrap();
    let order = &orders_sent(&server)[0];
    for (field, expected) in [("amount", "1000"), ("price", "46932")] {
        assert_eq!(
            order[field].to_string().trim_matches('"'),
            expected,
            "{field}"
        );
    }
}

#[tokio::test]
async fn an_order_without_an_answer_is_reported_as_unknown_with_its_label() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    server.on("POST", "/api/v2/private/buy", Answer::Drop);
    let request = market(INVERSE, "100").client_order_id("entry-1");
    let error = deribit.place_order(&request).await.unwrap_err();
    assert_eq!(error.client_order_id(), Some("entry-1"));
    assert!(error.kind() == ErrorKind::OutcomeUnknown, "{error:?}");
    assert_eq!(orders_sent(&server).len(), 1);
}

#[tokio::test]
async fn calls_that_are_not_offered_say_so() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let calls = deribit.capabilities();
    assert!(!calls.has(Capability::SetLeverage));
    assert!(!calls.has(Capability::OpenInterestHistory));
    let leverage = deribit.set_leverage(INVERSE, 5).await.unwrap_err();
    let history = deribit
        .open_interest_history(INVERSE, Interval::H1, None, 10)
        .await
        .unwrap_err();
    assert_eq!(leverage.kind(), ErrorKind::Unsupported);
    assert_eq!(history.kind(), ErrorKind::Unsupported);
    assert!(server.requests_to("POST", "/api/v2/private/*").is_empty());
}

fn summaries(rows: Value) -> Answer {
    ok(json!({"summaries": rows}))
}

#[tokio::test]
async fn balances_list_every_currency_with_equity_as_total() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let rows = json!([
        {"currency": "BTC", "equity": 10.0, "available_funds": 4.0},
        {"currency": "USDC", "equity": 250.5, "available_funds": 200.25},
    ]);
    server.on(
        "GET",
        "/api/v2/private/get_account_summaries",
        summaries(rows),
    );
    let assets = deribit.balances().await.unwrap().assets;
    let found: Vec<_> = assets
        .iter()
        .map(|asset| (asset.asset.as_str(), asset.total, asset.available))
        .collect();
    assert_eq!(
        found,
        [("BTC", d("10"), d("4")), ("USDC", d("250.5"), d("200.25"))]
    );
}

#[tokio::test]
async fn a_stop_market_order_with_no_price_is_read_and_cancelled() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let mut row = order("7", "BTC-PERPETUAL", "untriggered");
    row["order_type"] = "stop_market".into();
    row["price"] = "market_price".into();
    row["trigger_price"] = 45000.0.into();
    server.on("GET", "/api/v2/private/get_order_state", ok(row.clone()));
    server.on("POST", "/api/v2/private/cancel", ok(row));
    let id = OrderId::Exchange("7".into());
    let found = deribit.order(INVERSE, &id).await.unwrap();
    assert_eq!((found.price, found.trigger_price), (None, Some(d("45000"))));
    deribit.cancel_order(INVERSE, &id).await.unwrap();
}

#[tokio::test]
async fn a_partial_fill_and_an_unknown_state_are_not_new() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let mut partly = order("1", "BTC-PERPETUAL", "open");
    partly["amount"] = 20.0.into();
    partly["filled_amount"] = 10.0.into();
    let strange = order("2", "BTC-PERPETUAL", "teleported");
    let path = "/api/v2/private/get_open_orders_by_instrument";
    server.on("GET", path, ok(json!([partly, strange])));
    let orders = deribit.open_orders(Some(INVERSE)).await.unwrap();
    let states: Vec<_> = orders.iter().map(|order| order.status).collect();
    assert_eq!(states, [OrderStatus::PartiallyFilled, OrderStatus::Unknown]);
}

#[tokio::test]
async fn an_error_answer_is_an_error_with_its_code() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    server.on(
        "GET",
        "/api/v2/private/get_account_summaries",
        refused(13009, "unauthorized"),
    );
    let error = deribit.balances().await.unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Authentication, Some("13009"))
    );
}

/// 720 hourly rows, of which a request gets those of its period.
fn hourly_funding(server: &MockHttp, now_ms: i64) {
    server.on_fn(
        "GET",
        "/api/v2/public/get_funding_rate_history",
        move |request| {
            let number = |name: &str| text(request, name).parse::<i64>().unwrap();
            let (start, end) = (number("start_timestamp"), number("end_timestamp"));
            let rows: Vec<Value> = (0..720_i64)
            .rev()
            .map(|n| (n, now_ms - n * 3_600_000))
            .filter(|(_, time)| (start..=end).contains(time))
            .map(|(n, time)| json!({"timestamp": time, "interest_1h": 0.000001 * (n + 1) as f64}))
            .collect();
            ok(rows.into())
        },
    );
}

#[tokio::test]
async fn funding_history_returns_the_newest_rows() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    let now_ms = tradersdk_core::utils::timestamp_ms() - 1_000;
    hourly_funding(&server, now_ms);
    let rates = deribit.funding_history(INVERSE, None, 10).await.unwrap();
    assert_eq!(rates.len(), 10);
    assert_eq!(rates[9].funding_us, now_ms * 1_000);
    assert_eq!(rates[0].funding_us, (now_ms - 9 * 3_600_000) * 1_000);
}

#[tokio::test]
async fn the_funding_rate_is_the_one_of_eight_hours() {
    let server = MockHttp::start().await;
    let mut ticker = recorded("ticker_inverse");
    ticker["result"]["funding_8h"] = 2.755e-05.into();
    ticker["result"]["current_funding"] = 0.5.into();
    let path = "/api/v2/public/get_instruments";
    server.on("GET", path, Answer::json(recorded("instruments")));
    server.on("GET", "/api/v2/public/ticker", Answer::json(ticker));
    let deribit =
        tradersdk_deribit::DeribitTrader::with_config(config(&server, MarketType::Swap)).unwrap();
    let rate = deribit.funding_rate(INVERSE).await.unwrap();
    assert_eq!(rate.rate, d("0.00002755"));
}
