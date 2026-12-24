//! Orders, positions and settings: what is sent for them and what is believed
//! about the answers.

mod common;

use std::sync::{Arc, Mutex};

use common::{
    answer, credentials, denial, kraken, kraken_ws, ok, refused, signature, subscribed, PERP,
};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_kraken::KrakenTrader;
use tradersdk_testkit::{Answer, MockHttp, MockWs, Signature};

const ADD: &str = "/0/private/AddOrder";

fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

fn limit(symbol: &str, side: OrderSide, quantity: &str, price: &str) -> OrderRequest {
    OrderRequest::limit(symbol, side, Amount::Base(d(quantity)), d(price))
}

/// The requests of one method sent over the connection.
fn sent(socket: &MockWs, method: &str) -> Vec<Value> {
    let frames = socket.frames().into_iter();
    frames.filter(|frame| frame["method"] == method).collect()
}

/// A contract account whose `executions` snapshot is `rows`.
async fn contracts(rows: Value) -> (MockHttp, MockWs, KrakenTrader) {
    kraken_ws(MarketType::Swap, move |frame| {
        match frame["method"].as_str() {
            Some("subscribe") => subscribed(frame, rows.clone()),
            Some("add_order") => vec![answer(frame, json!({"order_id": "O-1"}))],
            Some("cancel_order") => vec![denial(frame, "EOrder:Unknown order")],
            Some("set_preference") => vec![answer(frame, json!({}))],
            _ => Vec::new(),
        }
    })
    .await
}

#[test]
fn a_test_network_is_refused() {
    for market in [MarketType::Spot, MarketType::Swap] {
        let config = ExchangeConfig::new(market)
            .credentials(credentials())
            .testnet(true);
        let error = KrakenTrader::with_config(config).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }
}

#[tokio::test]
async fn an_unknown_direction_places_nothing() {
    use tradersdk_core::ExchangeTrader;
    let (server, kraken) = kraken(MarketType::Swap).await;
    let entry = kraken.execute_fast_entry("BTC/USD", "up", 100.0, 2, None, None, None);
    assert!(entry.await.is_err());
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn an_entry_places_its_exits_as_reducing_orders() {
    let (_server, socket, kraken) = contracts(json!([])).await;
    let mut entry = EntryRequest::new("BTC/USD", PositionSide::Long, d("1000"), 5);
    entry.take_profit_percent = Some(d("10"));
    entry.stop_loss_percent = Some(d("5"));
    entry.reference_price = Some(d("50000"));
    let ack = kraken.open_position(&entry).await.unwrap();
    let placed = ExitLeg::Placed {
        order_id: "O-1".into(),
    };
    assert_eq!((ack.take_profit, ack.stop_loss), (placed.clone(), placed));

    let leverage = &sent(&socket, "set_preference")[0]["params"]["leverage_mode"];
    assert_eq!(leverage, &json!({"symbol": PERP, "max_leverage": 5}));
    let orders = sent(&socket, "add_order");
    assert_eq!(orders.len(), 3);
    assert_eq!(orders[0]["params"]["order_type"], "market");
    assert_eq!(orders[0]["params"]["order_qty"], json!(0.1));
    let mut exits: Vec<_> = orders[1..]
        .iter()
        .map(|order| {
            let params = &order["params"];
            assert_eq!(params["side"], "sell");
            assert_eq!(params["reduce_only"], true);
            (
                params["order_type"].as_str().unwrap().to_string(),
                params["triggers"]["price"].to_string(),
                params["triggers"]["price_type"].to_string(),
            )
        })
        .collect();
    exits.sort();
    let fixed = "\"static\"".to_string();
    assert_eq!(
        exits,
        [
            ("stop-loss".into(), "47500".into(), fixed.clone()),
            ("take-profit".into(), "55000".into(), fixed),
        ]
    );
}

#[tokio::test]
async fn a_refused_leverage_stops_the_entry() {
    let (_server, socket, kraken) = kraken_ws(MarketType::Swap, |frame| {
        vec![denial(frame, "EGeneral:Permission denied")]
    })
    .await;
    let error = kraken.set_leverage("BTC/USD", 3).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);

    let mut entry = EntryRequest::new("BTC/USD", PositionSide::Short, d("1000"), 3);
    entry.reference_price = Some(d("50000"));
    assert!(kraken.open_position(&entry).await.is_err());
    assert!(sent(&socket, "add_order").is_empty());
}

#[tokio::test]
async fn spot_has_no_reducing_orders() {
    let (server, kraken) = kraken(MarketType::Spot).await;
    let mut order = limit("BTC/USD", OrderSide::Sell, "0.001", "90000");
    order.reduce_only = true;
    let error = kraken.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert!(server.requests_to("POST", ADD).is_empty());
}

#[tokio::test]
async fn a_size_below_the_minimum_is_not_sent() {
    let (server, kraken) = kraken(MarketType::Spot).await;
    let order = limit("BTC/USD", OrderSide::Buy, "0.000000001", "40000");
    let error = kraken.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert!(server.requests_to("POST", ADD).is_empty());
}

#[tokio::test]
async fn a_rejection_says_why_and_limits_are_named() {
    for (message, kind) in [
        ("EOrder:Insufficient funds", ErrorKind::InsufficientFunds),
        ("EAPI:Rate limit exceeded", ErrorKind::RateLimited),
        ("EOrder:Rate limit exceeded", ErrorKind::RateLimited),
        ("EGeneral:Unheard of", ErrorKind::Exchange),
    ] {
        let (server, kraken) = kraken(MarketType::Spot).await;
        server.on("POST", ADD, refused(message));
        let order = limit("BTC/USD", OrderSide::Buy, "0.001", "40000");
        let error = kraken.place_order(&order).await.unwrap_err();
        assert_eq!((error.kind(), error.code()), (kind, Some(message)));
    }
    let (server, kraken) = kraken(MarketType::Spot).await;
    server.on("POST", ADD, Answer::text(429, "slow down"));
    let order = limit("BTC/USD", OrderSide::Buy, "0.001", "40000");
    let error = kraken.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);
}

fn row(id: &str, status: &str, filled: &str) -> Value {
    json!({
        "order_id": id, "cl_ord_id": "", "symbol": PERP, "side": "sell",
        "order_type": "limit", "order_qty": 0.5, "cum_qty": d(filled),
        "limit_price": 60000, "order_status": status, "exec_type": status,
        "timestamp": "2026-12-24T19:00:00.000001Z",
    })
}

#[tokio::test]
async fn contract_statuses_are_read_as_told() {
    let rows = json!([
        row("A", "filled", "0.5"),
        row("B", "new", "0"),
        row("C", "partially_filled", "0.2"),
        row("D", "something_new", "0"),
    ]);
    let (_server, _socket, kraken) = contracts(rows).await;
    for (id, status, filled) in [
        ("A", OrderStatus::Filled, "0.5"),
        ("B", OrderStatus::New, "0"),
        ("C", OrderStatus::PartiallyFilled, "0.2"),
        ("D", OrderStatus::Unknown, "0"),
    ] {
        let id = OrderId::Exchange(id.into());
        let order = kraken.order("BTC/USD", &id).await.unwrap();
        assert_eq!(
            (order.status, order.side, order.filled, order.quantity),
            (status, OrderSide::Sell, d(filled), Some(d("0.5")))
        );
    }
}

#[tokio::test]
async fn cancelling_a_filled_contract_order_is_not_a_success() {
    let (_server, socket, kraken) = contracts(json!([row("A", "filled", "0.5")])).await;
    for id in ["A", "gone"] {
        let id = OrderId::Exchange(id.into());
        let error = kraken.cancel_order("BTC/USD", &id).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OrderNotFound);
    }
    assert_eq!(sent(&socket, "cancel_order").len(), 2);
}

fn closed_order(status: &str) -> Value {
    json!({
        "status": status, "vol": "0.001", "vol_exec": "0.001", "opentm": 1798000000.5,
        "closetm": 1798000001.5, "price": "50000.0", "cl_ord_id": "",
        "descr": {"pair": "XBTUSD", "type": "sell", "ordertype": "limit",
                  "price": "50000.0", "price2": "0"},
    })
}

#[tokio::test]
async fn cancelling_a_filled_spot_order_is_not_a_success() {
    let (server, kraken) = kraken(MarketType::Spot).await;
    server.on("POST", "/0/private/CancelOrder", ok(json!({"count": 0})));
    let found = ok(json!({"OABC": closed_order("closed")}));
    server.on("POST", "/0/private/QueryOrders", found);
    let id = OrderId::Exchange("OABC".into());
    let error = kraken.cancel_order("BTC/USD", &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);

    // A filled order is found long after it left the open ones.
    let order = kraken.order("BTC/USD", &id).await.unwrap();
    assert_eq!(
        (order.status, order.filled),
        (OrderStatus::Filled, d("0.001"))
    );
}

#[tokio::test]
async fn signed_requests_carry_growing_nonces() {
    let (server, kraken) = kraken(MarketType::Spot).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let nonces = seen.clone();
    server.on_fn("POST", "/0/private/BalanceEx", move |request| {
        assert_eq!(signature(request, &credentials()), Signature::Valid);
        let nonce: u64 = request.field("nonce").unwrap().parse().unwrap();
        nonces.lock().unwrap().push(nonce);
        ok(json!({"XXBT": {"balance": "1.5", "hold_trade": "0.5"}}))
    });
    let calls = (0..8).map(|_| {
        let kraken = kraken.clone();
        tokio::spawn(async move { kraken.balances().await.unwrap() })
    });
    for call in calls.collect::<Vec<_>>() {
        let balances = call.await.unwrap();
        let coin = &balances.assets[0];
        assert_eq!(
            (coin.asset.as_str(), coin.total, coin.available),
            ("BTC", d("1.5"), d("1"))
        );
    }
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 8);
    assert!(seen.windows(2).all(|w| w[0] < w[1]), "{seen:?}");
}

#[tokio::test]
async fn a_limit_on_public_data_does_not_hold_back_a_cancellation() {
    let (server, kraken) = kraken(MarketType::Spot).await;
    kraken.instrument("BTC/USD").await.unwrap();
    let limit = refused("EGeneral:Too many requests");
    server.on("GET", "/0/public/Depth", limit);
    let error = kraken.order_book("BTC/USD", 5).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);

    server.on("POST", "/0/private/CancelOrder", ok(json!({"count": 1})));
    let id = OrderId::Exchange("OABC".into());
    kraken.cancel_order("BTC/USD", &id).await.unwrap();
}

#[tokio::test]
async fn a_call_the_market_lacks_is_unsupported() {
    let (server, spot) = kraken(MarketType::Spot).await;
    for error in [
        spot.set_leverage("BTC/USD", 2).await.unwrap_err(),
        spot.positions(None).await.unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }
    let (_server, swap) = kraken(MarketType::Swap).await;
    let history = swap.order_history(None, None, 10).await.unwrap_err();
    assert_eq!(history.kind(), ErrorKind::Unsupported);
    assert!(!swap.capabilities().has(Capability::OrderHistory));
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn an_order_sent_over_the_socket_is_not_sent_again() {
    // The first order is refused, the second gets no answer.
    let (server, socket, kraken) = kraken_ws(MarketType::Spot, |frame| {
        let price = frame["params"]["limit_price"].to_string();
        match price.as_str() {
            "40000" => vec![denial(frame, "EOrder:Insufficient funds")],
            _ => Vec::new(),
        }
    })
    .await;
    kraken.connect_orders().await.unwrap();

    let refused = limit("BTC/USD", OrderSide::Buy, "0.001", "40000");
    let error = kraken.place_order(&refused).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InsufficientFunds);

    let silent = limit("BTC/USD", OrderSide::Buy, "0.001", "41000");
    assert!(kraken.place_order(&silent).await.is_err());
    assert_eq!(sent(&socket, "add_order").len(), 2);
    assert!(server.requests_to("POST", ADD).is_empty());
}
