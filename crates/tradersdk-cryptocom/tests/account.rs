//! The account: balances, positions, lists of the past and events.

mod common;

use common::{cryptocom, d, fill, list, mount, ok, order, private, refused, signature, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_cryptocom::CryptocomTrader;
use tradersdk_testkit::{credentials, MockHttp, MockWs, Request, Say, Signature};

const HOUR_MS: i64 = 3_600_000;

#[tokio::test]
async fn balances_leave_out_what_orders_hold() {
    let (server, cryptocom) = cryptocom(MarketType::Spot).await;
    let wallet = json!([{
        "total_margin_balance": "24556.5", "total_available_balance": "24000.25",
        "instrument_name": "USD",
        "position_balances": [
            {"instrument_name": "BTC", "quantity": "0.5", "reserved_qty": "0.1"},
            {"instrument_name": "USDT", "quantity": "1000", "reserved_qty": "0"},
        ],
    }]);
    private(&server, "private/user-balance", list(wallet));
    let balances = cryptocom.balances().await.unwrap();
    assert_eq!(
        (
            balances.equity,
            balances.available,
            balances.currency.as_deref()
        ),
        (Some(d("24556.5")), Some(d("24000.25")), Some("USD"))
    );
    let coins: Vec<_> = balances
        .assets
        .iter()
        .map(|coin| (coin.asset.as_str(), coin.total, coin.available))
        .collect();
    assert_eq!(
        coins,
        [("BTC", d("0.5"), d("0.4")), ("USDT", d("1000"), d("1000"))]
    );

    private(&server, "private/user-balance", list(json!([])));
    let error = cryptocom.balances().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse);
}

#[tokio::test]
async fn a_negative_position_is_a_short_one() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    let row = |name: &str, quantity: &str| {
        json!({
            "instrument_name": name, "quantity": quantity, "open_position_pnl": "-1.5",
            "update_timestamp_ms": 1_798_085_000_000_i64,
        })
    };
    let rows = json!([
        row("BTCUSD-PERP", "-0.05"),
        row("ETHUSD-PERP", "0"),
        row("BTC_USDT", "1"),
    ]);
    private(&server, "private/get-positions", list(rows));
    let positions = cryptocom.positions(None).await.unwrap();
    assert_eq!(positions.len(), 1);
    let position = &positions[0];
    assert_eq!(position.symbol, SWAP);
    assert_eq!(
        (position.side, position.quantity, position.unrealized_pnl),
        (PositionSide::Short, d("0.05"), Some(d("-1.5")))
    );
    assert_eq!(position.entry_price, None);
    assert_eq!(position.updated_us, Some(1_798_085_000_000_000));
}

fn nanos(request: &Request, name: &str) -> i64 {
    common::params(request)[name]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

/// 250 trades a minute apart, then five of one moment, given out as the
/// documentation says: newest first, at most `limit`, before the end.
fn serve_fills(server: &MockHttp, now: i64) {
    server.on_fn(
        "POST",
        &common::path("private/get-trades"),
        move |request| {
            assert_eq!(signature(request, &credentials()), Signature::Valid);
            let (start, end) = (nanos(request, "start_time"), nanos(request, "end_time"));
            let limit = common::params(request)["limit"].as_u64().unwrap() as usize;
            let rows: Vec<Value> = (0..250)
                .map(|n| (n, now - n * 60_000))
                .filter(|(_, time)| (start..end).contains(&(time * 1_000_000)))
                .take(limit)
                .map(|(n, time)| fill(&n.to_string(), time))
                .collect();
            list(json!(rows))
        },
    );
}

#[tokio::test]
async fn fills_are_read_over_more_than_one_page() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    let now = timestamp_ms();
    serve_fills(&server, now);
    let since = (now - 6 * HOUR_MS) * 1_000;
    let found = cryptocom
        .fills(Some(SWAP), Some(since), 1_000)
        .await
        .unwrap();
    let ids: Vec<String> = found.iter().map(|fill| fill.fill_id.clone()).collect();
    let all: Vec<String> = (0..250).rev().map(|n| n.to_string()).collect();
    assert_eq!(ids, all);
    let last = found.last().unwrap();
    assert_eq!((last.price, last.quantity), (d("47110.5"), d("0.001")));
    assert_eq!(
        last.fee,
        Some(Fee {
            amount: d("0.0259"),
            asset: "USD".into()
        })
    );
    assert_eq!((last.side, last.is_maker), (OrderSide::Sell, Some(false)));
    assert_eq!(last.ts_us, now * 1_000);

    // The first ones since the moment, when fewer are asked for.
    let found = cryptocom.fills(Some(SWAP), Some(since), 3).await.unwrap();
    let ids: Vec<&str> = found.iter().map(|fill| fill.fill_id.as_str()).collect();
    assert_eq!(ids, ["249", "248", "247"]);
}

#[tokio::test]
async fn the_history_has_both_kinds_of_orders() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    let now = timestamp_ms();
    let made = |id: &str, kind: &str, age: i64| {
        let mut row = order(id, "CANCELED");
        row["order_type"] = json!(kind);
        row["create_time"] = json!(now - age);
        row["create_time_ns"] = json!(format!("{}000000", now - age));
        row
    };
    private(
        &server,
        "private/get-order-history",
        list(json!([made("o-1", "LIMIT", 1_000)])),
    );
    private(
        &server,
        "private/advanced/get-order-history",
        list(json!([made("t-1", "STOP_LOSS", 2_000)])),
    );
    let since = (now - HOUR_MS) * 1_000;
    let found = cryptocom
        .order_history(Some(SWAP), Some(since), 10)
        .await
        .unwrap();
    let ids: Vec<&str> = found.iter().map(|order| order.order_id.as_str()).collect();
    assert_eq!(ids, ["t-1", "o-1"]);
    assert_eq!(found[0].order_type, Some(OrderType::StopMarket));
    assert_eq!(found[0].status, OrderStatus::Cancelled);
    let asked = common::sent(&server, "private/advanced/get-order-history").remove(0);
    assert_eq!(asked["limit"], "100");
    assert_eq!(asked["instrument_name"], "BTCUSD-PERP");
}

#[tokio::test]
async fn a_partly_filled_order_is_told_apart() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    let mut row = order("o-1", "ACTIVE");
    row["cumulative_quantity"] = json!("0.01");
    row["avg_price"] = json!("47000.1");
    private(&server, "private/get-order-detail", ok(row));
    let order = cryptocom
        .order(SWAP, &OrderId::Exchange("o-1".into()))
        .await
        .unwrap();
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(
        (order.filled, order.avg_price),
        (d("0.01"), Some(d("47000.1")))
    );
    assert_eq!(order.created_us, Some(1_798_085_000_000_123));
    assert_eq!(order.fee, None);
}

fn push(channel: &str, rows: Value) -> Value {
    json!({
        "id": -1, "method": "subscribe", "code": 0,
        "result": {"channel": channel, "subscription": channel, "data": rows},
    })
}

/// An account stream that refuses the method `refuse`.
async fn stream(refuse: &'static str) -> (MockHttp, MockWs, CryptocomTrader) {
    let socket = MockWs::saying(None, move |frame| {
        let method = frame["method"].as_str().unwrap_or_default();
        if method == "public/respond-heartbeat" {
            return Vec::new();
        }
        let code = if method == refuse { 40_101 } else { 0 };
        let answer = json!({"id": frame["id"], "method": method, "code": code});
        vec![Say::Frame(answer)]
    })
    .await;
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let config = ExchangeConfig::new(MarketType::Swap)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    let cryptocom = CryptocomTrader::with_config(config).unwrap();
    (server, socket, cryptocom)
}

#[tokio::test]
async fn orders_and_fills_arrive_once() {
    let (_server, socket, cryptocom) = stream("").await;
    let mut events = cryptocom.account_events(16).await.unwrap();
    let frames = socket.frames();
    assert_eq!(frames[0]["method"], "public/auth");
    assert_eq!(
        frames[1]["params"]["channels"],
        json!(["user.order", "user.trade", "user.advance.order"])
    );

    let mut spot = order("o-2", "ACTIVE");
    spot["instrument_name"] = json!("BTC_USDT");
    socket.push(push("user.order", json!([spot, order("o-1", "FILLED")])));
    let trade = fill("7", 1_798_085_000_000);
    socket.push(push("user.trade", json!([trade.clone()])));
    socket.push(push(
        "user.trade",
        json!([trade, fill("8", 1_798_085_000_001)]),
    ));
    socket.push(json!({"id": 55, "method": "public/heartbeat", "code": 0}));

    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order");
    };
    assert_eq!(
        (order.order_id.as_str(), order.symbol.as_str()),
        ("o-1", SWAP)
    );
    for expected in ["7", "8"] {
        let Some(AccountEvent::Fill(fill)) = events.recv().await else {
            panic!("no fill");
        };
        assert_eq!(fill.fill_id, expected);
    }
    socket
        .until("the answer to the heartbeat", |socket| {
            socket
                .frames()
                .iter()
                .any(|frame| frame["method"] == "public/respond-heartbeat" && frame["id"] == 55)
        })
        .await;
}

#[tokio::test]
async fn a_refused_sign_in_or_subscription_is_an_error() {
    for (method, kind) in [
        ("public/auth", ErrorKind::Authentication),
        ("subscribe", ErrorKind::Authentication),
    ] {
        let (_server, _socket, cryptocom) = stream(method).await;
        let error = cryptocom.account_events(16).await.err().unwrap();
        assert_eq!(error.kind(), kind, "{method}");
    }
}

#[tokio::test]
async fn refusals_of_the_exchange_keep_their_code() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    for (code, kind) in [
        (40_101, ErrorKind::Authentication),
        (40_103, ErrorKind::PermissionDenied),
        (42_901, ErrorKind::RateLimited),
        (123_456, ErrorKind::Exchange),
    ] {
        private(&server, "private/user-balance", refused(code, "NO"));
        let error = cryptocom.balances().await.unwrap_err();
        assert_eq!(error.kind(), kind, "{code}");
        assert_eq!(error.code(), Some(code.to_string().as_str()));
    }
}
