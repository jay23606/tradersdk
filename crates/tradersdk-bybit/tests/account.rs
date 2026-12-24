//! The account: balances, orders and fills of the past, and events.

mod common;

use common::{bybit, d, fill, list, mount, number, ok, order, refused, signature, SWAP};
use serde_json::{json, Value};
use tradersdk_bybit::BybitTrader;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_testkit::{credentials, MockHttp, MockWs, Signature};

const HOUR_MS: i64 = 3_600_000;
const WEEK_MS: i64 = 7 * 24 * HOUR_MS;

/// The account as `/v5/account/wallet-balance` shows it.
fn wallet(available: &str) -> Value {
    json!([{
        "accountType": "UNIFIED", "totalEquity": "24556.5",
        "totalAvailableBalance": available,
        "coin": [
            {
                "coin": "USDT", "equity": "990", "walletBalance": "1000", "locked": "0",
                "totalOrderIM": "50", "totalPositionIM": "150", "bonus": "0",
                "unrealisedPnl": "-10", "availableToWithdraw": "",
            },
            {
                "coin": "BTC", "equity": "0.5", "walletBalance": "0.5", "locked": "0.1",
                "totalOrderIM": "0", "totalPositionIM": "0", "bonus": "",
                "unrealisedPnl": "0", "availableToWithdraw": "",
            },
        ],
    }])
}

#[tokio::test]
async fn balances_are_read_for_both_margin_modes() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    // With isolated margin Bybit leaves the fields of the whole account empty.
    for (available, expected) in [("24000.25", Some(d("24000.25"))), ("", None)] {
        server.on("GET", "/v5/account/wallet-balance", list(wallet(available)));
        let balances = bybit.balances().await.unwrap();
        assert_eq!(
            (balances.equity, balances.available),
            (Some(d("24556.5")), expected)
        );
        let coins: Vec<_> = balances
            .assets
            .iter()
            .map(|coin| (coin.asset.as_str(), coin.total, coin.available))
            .collect();
        assert_eq!(
            coins,
            [("USDT", d("1000"), d("800")), ("BTC", d("0.5"), d("0.4"))]
        );
    }
}

#[tokio::test]
async fn an_unreadable_balance_is_not_zero() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    for rows in [json!([]), json!([{"coin": [{"coin": "USDT"}]}])] {
        server.on("GET", "/v5/account/wallet-balance", list(rows));
        let error = bybit.balances().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse);
    }
}

/// A fill every hour for 20 days, given out as Bybit does it: for a week at most,
/// newest first, in pages.
fn serve_fills(server: &MockHttp, now: i64) {
    server.on_fn("GET", "/v5/execution/list", move |request| {
        assert_eq!(signature(request, &credentials()), Signature::Valid);
        let (start, end) = (number(request, "startTime"), number(request, "endTime"));
        if end - start > WEEK_MS {
            return refused(
                10001,
                "The time range between startTime and endTime cannot exceed 7 days",
            );
        }
        let limit = number(request, "limit") as usize;
        let skip = request.field("cursor").map_or(0, |cursor| {
            assert!(request.query.contains("page%3A"), "{}", request.query);
            cursor.strip_prefix("page:").unwrap().parse().unwrap()
        });
        let rows: Vec<Value> = (0..480)
            .map(|n| (n, now - n * HOUR_MS))
            .filter(|(_, time)| (start..=end).contains(time))
            .skip(skip)
            .take(limit)
            // Every tenth one is a payment of funding.
            .map(|(n, time)| match n % 10 {
                0 => fill(&format!("funding-{n}"), "Funding", time),
                _ => fill(&n.to_string(), "Trade", time),
            })
            .collect();
        let cursor = match rows.len() == limit {
            true => format!("page%3A{}", skip + limit),
            false => String::new(),
        };
        ok(json!({"list": rows, "nextPageCursor": cursor}))
    });
}

#[tokio::test]
async fn fills_are_read_in_weeks_and_pages() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    let now = timestamp_ms();
    serve_fills(&server, now);
    let trades = |hours: std::ops::RangeInclusive<i64>| -> Vec<String> {
        let trades = hours.rev().filter(|n| n % 10 != 0);
        trades.map(|n| n.to_string()).collect()
    };
    let ids =
        |fills: &[Fill]| -> Vec<String> { fills.iter().map(|fill| fill.fill_id.clone()).collect() };
    // Without a moment the newest of the last week, 151 hours for 136 trades.
    let found = bybit.fills(Some(SWAP), None, 136).await.unwrap();
    assert_eq!(ids(&found), trades(1..=151));
    let last = found.last().unwrap();
    assert_eq!((last.price, last.quantity), (d("47110.5"), d("0.001")));
    assert_eq!(
        last.fee,
        Some(Fee {
            amount: d("0.0259"),
            asset: "USDT".into()
        })
    );
    assert_eq!((last.side, last.is_maker), (OrderSide::Sell, Some(false)));
    assert_eq!(last.client_order_id, None);

    let since = (now - 400 * HOUR_MS) * 1_000;
    let found = bybit.fills(None, Some(since), 270).await.unwrap();
    assert_eq!(ids(&found), trades(101..=400));
    let found = bybit.fills(None, Some(since), 9_999).await.unwrap();
    assert_eq!(ids(&found), trades(1..=400));
}

#[tokio::test]
async fn the_history_has_the_cancelled_orders_too() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    let now = timestamp_ms();
    let row = |id: &str, status: &str, hours: i64| {
        let mut row = order(id, status);
        row["createdTime"] = json!((now - hours * HOUR_MS).to_string());
        row
    };
    let filled = json!([
        row("1", "Filled", 1),
        row("3", "PartiallyFilledCanceled", 3)
    ]);
    let cancelled = json!([
        row("2", "Cancelled", 2),
        row("3", "PartiallyFilledCanceled", 3)
    ]);
    server.on_fn("GET", "/v5/order/history", move |request| {
        assert_eq!(signature(request, &credentials()), Signature::Valid);
        assert!(number(request, "endTime") - number(request, "startTime") <= WEEK_MS);
        // Without the filter Bybit leaves out the orders that ended empty.
        list(match request.field("orderStatus") {
            None => filled.clone(),
            Some(_) => cancelled.clone(),
        })
    });
    let ids = |orders: Vec<Order>| -> Vec<String> {
        orders.into_iter().map(|order| order.order_id).collect()
    };
    let found = bybit.order_history(Some(SWAP), None, 10).await.unwrap();
    assert_eq!(ids(found), ["3", "2", "1"]);
    let found = bybit.order_history(None, None, 2).await.unwrap();
    assert_eq!(ids(found), ["2", "1"]);
    let since = (now - 4 * HOUR_MS) * 1_000;
    let found = bybit.order_history(None, Some(since), 2).await.unwrap();
    assert_eq!(ids(found), ["3", "2"]);
}

#[tokio::test]
async fn open_orders_are_read_for_both_coins() {
    let (server, bybit) = bybit(MarketType::Swap).await;
    server.on_fn("GET", "/v5/order/realtime", |request| {
        // The list keeps the last orders that ended for a while.
        list(match request.field("settleCoin").as_deref() {
            Some("USDT") => json!([order("1", "New"), order("2", "Filled")]),
            Some("USDC") => {
                let mut row = order("3", "Untriggered");
                row["symbol"] = json!("BTCPERP");
                json!([row])
            }
            _ => json!([order("4", "PartiallyFilled")]),
        })
    });
    let ids = |orders: &[Order]| -> Vec<String> {
        let id = |order: &Order| format!("{} {}", order.order_id, order.symbol);
        orders.iter().map(id).collect()
    };
    let found = bybit.open_orders(None).await.unwrap();
    assert_eq!(ids(&found), ["1 BTC/USDT:USDT", "3 BTC/USDC:USDC"]);
    let found = bybit.open_orders(Some(SWAP)).await.unwrap();
    assert_eq!(ids(&found), ["4 BTC/USDT:USDT"]);
}

/// The private stream of Bybit. `refused` is the request it says no to.
async fn stream(refused: &'static str) -> (MockHttp, MockWs, BybitTrader) {
    let socket = MockWs::start(move |frame| {
        let op = frame["op"].as_str().unwrap_or_default().to_owned();
        let message = if op == refused { "Params Error" } else { "" };
        vec![json!({"success": op != refused, "ret_msg": message, "op": op, "conn_id": "c-1"})]
    })
    .await;
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let config = ExchangeConfig::new(MarketType::Swap)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, socket, BybitTrader::with_config(config).unwrap())
}

#[tokio::test]
async fn orders_and_fills_arrive_as_events() {
    let (_server, socket, bybit) = stream("").await;
    let mut events = bybit.account_events(16).await.unwrap();
    let frames = socket.frames();
    assert_eq!(socket.connections(), ["/v5/private"]);
    assert_eq!(
        (&frames[0]["op"], &frames[1]["op"]),
        (&json!("auth"), &json!("subscribe"))
    );
    let keys = credentials();
    let expires = frames[0]["args"][1].as_i64().unwrap();
    assert!(expires > timestamp_ms());
    let expected = hmac_sign(keys.api_secret.expose(), &format!("GET/realtime{expires}"));
    assert_eq!(
        frames[0]["args"],
        json!([keys.api_key.expose(), expires, expected])
    );
    assert_eq!(
        frames[1]["args"],
        json!(["order.linear", "execution.linear"])
    );

    let push = |topic: &str, rows: Value| {
        socket.push(json!({"id": "1", "topic": topic, "creationTime": 1, "data": rows}));
    };
    push("order.linear", json!([order("7", "PartiallyFilled")]));
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(
        (order.order_id.as_str(), order.symbol.as_str()),
        ("7", SWAP)
    );
    assert_eq!(order.status, OrderStatus::PartiallyFilled);

    // A payment of funding is not a fill, and a row in a new shape is not lost
    // without a word.
    let rows = json!([fill("f-0", "Funding", 1), {"symbol": "BTCUSDT"}, fill("f-1", "Trade", 2)]);
    push("execution.linear", rows);
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Unreadable(_))
    ));
    let Some(AccountEvent::Fill(fill)) = events.recv().await else {
        panic!("no fill")
    };
    assert_eq!((fill.fill_id.as_str(), fill.ts_us), ("f-1", 2_000));

    socket.disconnect();
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Reconnected)
    ));
    assert_eq!(socket.connections().len(), 2);
    assert_eq!(socket.frames().len(), 4, "signed in and subscribed again");
}

#[tokio::test]
async fn a_refused_stream_is_an_error() {
    for (request, kind) in [
        ("auth", ErrorKind::Authentication),
        ("subscribe", ErrorKind::PermissionDenied),
    ] {
        let (_server, _socket, bybit) = stream(request).await;
        let error = bybit.account_events(16).await.err().unwrap();
        assert_eq!(error.kind(), kind, "{error}");
    }
}
