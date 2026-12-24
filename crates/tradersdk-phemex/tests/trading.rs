//! Orders and positions: what goes to Phemex and what a failure looks like.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp};

fn position(side: &str, size: &str, pos_side: &str, mode: &str) -> Value {
    json!({
        "symbol": "BTCUSDT", "side": side, "sizeRq": size, "posSide": pos_side,
        "posMode": mode, "leverageRr": "-10", "avgEntryPriceRp": "47000",
        "markPriceRp": "47100", "liquidationPriceRp": "0", "positionMarginRv": "12.5",
    })
}

/// The USDT account with these positions.
fn account(server: &MockHttp, positions: Value) {
    let account = json!({"accountBalanceRv": "1000", "totalUsedBalanceRv": "25"});
    let data = json!({"account": account, "positions": positions});
    server.on("GET", "/g-accounts/accountPositions", ok(data));
}

fn taken(server: &MockHttp, method: &str, path: &str) {
    let data = json!({"bizError": 0, "orderID": "7310042", "ordStatus": "Created"});
    server.on(method, path, ok(data));
}

/// A code in an answer is a failure, also with HTTP 200.
#[tokio::test]
async fn an_error_code_fails_closing_and_balances() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    server.on(
        "GET",
        "/g-accounts/accountPositions",
        refused(401, "401 Request unauthorized"),
    );
    for error in [
        phemex.close_position(SWAP, None).await.unwrap_err(),
        phemex.balances().await.unwrap_err(),
    ] {
        assert_eq!(
            (error.kind(), error.code()),
            (ErrorKind::Authentication, Some("401"))
        );
    }
    assert!(server
        .requests()
        .iter()
        .all(|request| request.method == "GET"));
}

/// Both positions of a hedged account are closed, each by its exact size and
/// with its own side.
#[tokio::test]
async fn both_positions_are_closed_by_their_size_and_side() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    account(
        &server,
        json!([
            position("Buy", "0.123", "Long", "Hedged"),
            position("Sell", "0.004", "Short", "Hedged"),
        ]),
    );
    taken(&server, "POST", "/g-orders");

    let closed = phemex.close_position(SWAP, None).await.unwrap();
    assert!(
        closed.iter().all(|order| order.result.is_ok()),
        "{closed:?}"
    );

    let read = server.requests_to("GET", "/g-accounts/accountPositions");
    assert_eq!(read[0].query, "currency=USDT&symbol=BTCUSDT");
    let sent: Vec<_> = server
        .requests_to("POST", "/g-orders")
        .iter()
        .map(|request| {
            let body = request.json();
            (
                body["side"].clone(),
                body["orderQtyRq"].clone(),
                body["posSide"].clone(),
                body["reduceOnly"].clone(),
            )
        })
        .collect();
    assert_eq!(
        sent,
        [
            (json!("Sell"), json!("0.123"), json!("Long"), json!(true)),
            (json!("Buy"), json!("0.004"), json!("Short"), json!(true)),
        ]
    );
}

/// Phemex needs posSide to cancel or change an order of a USDT contract.
#[tokio::test]
async fn a_cancel_names_the_position_of_the_order() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let open = json!([{
        "orderID": "a1", "clOrdID": "mine", "symbol": "BTCUSDT", "side": "Sell",
        "ordType": "Limit", "ordStatus": "New", "posSide": "Short",
        "priceRp": "50000", "orderQtyRq": "0.01",
    }]);
    server.on("GET", "/g-orders/activeList", rows(open));
    taken(&server, "DELETE", "/g-orders/cancel");

    // An order of another program: its side is read from the open orders.
    let id = OrderId::Exchange("a1".into());
    phemex.cancel_order(SWAP, &id).await.unwrap();
    let cancel = &server.requests_to("DELETE", "/g-orders/cancel")[0];
    assert_eq!(cancel.query, "symbol=BTCUSDT&orderID=a1&posSide=Short");
}

/// An exit travels with its order, so a refused stop leaves no position
/// without one.
#[tokio::test]
async fn a_refused_stop_loss_fails_the_entry() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    server.on("POST", "/g-orders", refused(11058, "TE_SO_PRICE_INVALID"));
    let request = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.01")))
        .stop_loss(ExitTrigger::market(d("47000")));
    let error = phemex.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);

    let sent = server.requests_to("POST", "/g-orders");
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].json()["stopLossRp"], "47000");
    assert_eq!(sent[0].json()["slTrigger"], "ByLastPrice");
}

#[tokio::test]
async fn spot_takes_no_exits() {
    let (server, phemex) = phemex(MarketType::Spot).await;
    let amount = Amount::Base(d("0.01"));
    let request = OrderRequest::market(SPOT, OrderSide::Buy, amount)
        .take_profit(ExitTrigger::market(d("60000")));
    let error = phemex.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(server.requests_to("POST", "/spot/orders").is_empty());
}

/// The older interface takes the direction as text.
#[tokio::test]
async fn an_unknown_direction_sends_nothing() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let trader: &dyn tradersdk_core::ExchangeTrader = &phemex;
    let entry = trader.execute_fast_entry(SWAP, "sideways", 100.0, 5, None, None, None);
    assert!(entry.await.is_err());
    assert!(server.requests().is_empty(), "{:?}", server.requests());
}

#[tokio::test]
async fn no_order_without_the_leverage() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    account(&server, json!([position("None", "0", "Merged", "OneWay")]));
    server.on(
        "PUT",
        "/g-positions/leverage",
        refused(20004, "TE_ERR_INVALID_LEVERAGE"),
    );
    let entry = EntryRequest::new(SWAP, PositionSide::Long, d("100"), 100);
    let error = phemex.open_position(&entry).await.unwrap_err();
    assert_eq!(error.code(), Some("20004"));
    assert!(server.requests_to("POST", "/g-orders").is_empty());
}

/// 1000 USDT with 10x at 46943.8 buy 0.213 BTC, in steps of 0.001.
#[tokio::test]
async fn the_size_of_an_entry_is_rounded_to_the_step() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    account(&server, json!([position("None", "0", "Merged", "OneWay")]));
    server.on("PUT", "/g-positions/leverage", ok(json!("ok")));
    taken(&server, "POST", "/g-orders");

    let mut entry = EntryRequest::new(SWAP, PositionSide::Long, d("1000"), 10);
    entry.reference_price = Some(d("46943.8"));
    phemex.open_position(&entry).await.unwrap();

    let leverage = &server.requests_to("PUT", "/g-positions/leverage")[0];
    // The sign is the margin mode: the account had cross margin.
    assert_eq!(leverage.query, "symbol=BTCUSDT&leverageRr=-10");
    let order = server.requests_to("POST", "/g-orders")[0].json();
    assert_eq!(order["orderQtyRq"], "0.213");
    assert_eq!(order["posSide"], "Merged");
}

/// Each coin counts in its own number of places: SHIB in two, not in eight.
#[tokio::test]
async fn a_spot_size_has_the_places_of_its_coin() {
    let (server, phemex) = phemex(MarketType::Spot).await;
    taken(&server, "POST", "/spot/orders");
    for (symbol, size, sent) in [
        ("SHIB/USDT", "1000000", 100_000_000_i64),
        ("PEPE/USDT", "1000000", 100_000_000),
        ("JASMY/USDT", "1000", 10_000_000),
    ] {
        let request = OrderRequest::market(symbol, OrderSide::Sell, Amount::Base(d(size)));
        phemex.place_order(&request).await.expect(symbol);
        let last = server.requests_to("POST", "/spot/orders");
        assert_eq!(last.last().unwrap().json()["baseQtyEv"], sent, "{symbol}");
    }
}

/// A send that fails leaves an order that may exist: the error names it.
#[tokio::test]
async fn a_lost_answer_is_an_unknown_outcome_with_your_id() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    server.on("POST", "/g-orders", Answer::Drop);
    let request = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.01")))
        .client_order_id("entry-42");
    let error = phemex.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(error.client_order_id(), Some("entry-42"));
    assert_eq!(server.requests_to("POST", "/g-orders").len(), 1);
}

/// Phemex names the wait in a header of its own, one for each group of limits.
#[tokio::test]
async fn a_rate_limit_says_how_long_to_wait() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let limited = Answer::text(429, "").with_header("x-ratelimit-retry-after-contract", "7");
    server.on("POST", "/g-orders", limited);
    let request = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.01")));
    let error = phemex.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);
    assert_eq!(error.retry_after(), Some(std::time::Duration::from_secs(7)));
    assert_eq!(server.requests_to("POST", "/g-orders").len(), 1);
}

/// An order without an answer in ten seconds may have reached the exchange.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_without_an_answer_is_not_sent_again() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    server.on_fn("POST", "/g-orders", |_| {
        std::thread::sleep(std::time::Duration::from_secs(11));
        ok(json!({}))
    });
    let request = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.01")))
        .client_order_id("entry-43");
    let error = phemex.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(error.client_order_id(), Some("entry-43"));
    assert_eq!(server.requests_to("POST", "/g-orders").len(), 1);
}

#[tokio::test]
async fn every_order_gets_its_own_id() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    taken(&server, "POST", "/g-orders");
    let request = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.01")));
    let first = phemex.place_order(&request).await.unwrap();
    let second = phemex.place_order(&request).await.unwrap();
    assert_ne!(first.client_order_id, second.client_order_id);
}

/// A code inside the data refuses an order too.
#[tokio::test]
async fn a_business_error_fails_the_order() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let request = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.01")));
    for (code, kind) in [
        (11003, ErrorKind::InsufficientFunds),
        // A code that no list names.
        (11999, ErrorKind::OrderRejected),
    ] {
        let data = json!({"bizError": code, "orderID": "0", "ordStatus": "Rejected"});
        server.on("POST", "/g-orders", ok(data));
        let error = phemex.place_order(&request).await.unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(error.code(), Some(code.to_string().as_str()));
    }
}

/// Inverse contracts are sized in the quote currency here, and sent as a count
/// of contracts with scaled prices.
#[tokio::test]
async fn an_inverse_order_counts_contracts() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    taken(&server, "POST", "/orders");
    let request = OrderRequest::limit(
        INVERSE,
        OrderSide::Buy,
        Amount::Base(d("100")),
        d("47000.1"),
    )
    .stop_loss(ExitTrigger::market(d("45000")));
    phemex.place_order(&request).await.unwrap();
    let body = server.requests_to("POST", "/orders")[0].json();
    assert_eq!(body["symbol"], "BTCUSD");
    assert_eq!(body["orderQty"], 100);
    assert_eq!(body["priceEp"], 470_001_000);
    assert_eq!(body["stopLossEp"], 450_000_000);
    assert_eq!(body.get("posSide"), None);
}

/// Waiting orders with a trigger are cancelled by a request of their own, and
/// there being none is no failure.
#[tokio::test]
async fn cancelling_all_orders_takes_both_kinds() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    server.on_fn("DELETE", "/g-orders/all", |request| {
        match request.query.contains("untriggered=true") {
            true => refused(10002, "OM_ORDER_NOT_FOUND"),
            false => ok(json!(1)),
        }
    });
    phemex.cancel_all_orders(Some(SWAP)).await.unwrap();
    let sent: Vec<_> = server
        .requests_to("DELETE", "/g-orders/all")
        .iter()
        .map(|request| request.query.clone())
        .collect();
    assert_eq!(
        sent,
        [
            "symbol=BTCUSDT&untriggered=false",
            "symbol=BTCUSDT&untriggered=true"
        ]
    );
    let error = phemex.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
}
