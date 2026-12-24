//! The account: balances, the private stream and the signed requests.

mod common;

use common::{bitfinex, config, d, mount, signed_in, Row, NOW_MS, SPOT, SWAP, SWAP_NATIVE};
use serde_json::{json, Value};
use std::time::Duration;
use tradersdk_bitfinex::BitfinexTrader;
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, MockHttp, MockWs};

const INFO: i64 = 20_051;

async fn stream(market: MarketType, ws: &MockWs) -> (MockHttp, BitfinexTrader) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = config(market, &server).ws_host(ws.url());
    let trader = BitfinexTrader::with_config(config).unwrap();
    (server, trader)
}

async fn signing_in() -> MockWs {
    MockWs::start(|message| match message["event"] == "auth" {
        true => vec![signed_in()],
        false => Vec::new(),
    })
    .await
}

async fn next(events: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
        .expect("the stream is open")
}

/// Let the time pass at once, without waiting for it.
async fn skip(time: Duration) {
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

/// Each currency has a row per wallet, and each market has its own wallet.
#[tokio::test]
async fn balances_are_those_of_the_wallet_of_the_market() {
    let wallets = json!([
        ["exchange", "UST", 100, 0, 80],
        ["exchange", "BTC", 0.5, 0, null],
        ["margin", "USTF0", 50, 0, 40],
        ["funding", "UST", 1000, 0, 1000],
    ]);
    for (market, coins) in [
        (
            MarketType::Spot,
            vec![("BTC", "0.5", "0"), ("USDT", "100", "80")],
        ),
        (MarketType::Swap, vec![("USDT", "50", "40")]),
    ] {
        let (server, trader) = bitfinex(market).await;
        server.on("POST", "/v2/auth/r/wallets", Answer::json(wallets.clone()));
        let balances = trader.balances().await.unwrap();
        let mut found: Vec<_> = balances
            .assets
            .iter()
            .map(|a| (a.asset.clone(), a.total, a.available))
            .collect();
        found.sort();
        let wanted: Vec<_> = coins
            .into_iter()
            .map(|(asset, total, free)| (asset.to_owned(), d(total), d(free)))
            .collect();
        assert_eq!(found, wanted);
    }
}

#[tokio::test]
async fn orders_and_fills_of_the_stream_arrive() {
    let ws = signing_in().await;
    let (_server, trader) = stream(MarketType::Swap, &ws).await;
    let mut events = trader.account_events(32).await.unwrap();
    assert_eq!(ws.frames()[0]["filter"], json!(["trading"]));

    // The orders that are open at the start come first.
    ws.push(json!([0, "os", [Row::default().json()]]));
    let AccountEvent::Order(order) = next(&mut events).await else {
        panic!("an order")
    };
    assert_eq!(order.status, OrderStatus::New);
    assert_eq!(order.symbol, SWAP);
    let done = Row {
        amount: "0",
        status: "EXECUTED @ 47001.0(0.05)".into(),
        ..Row::default()
    };
    ws.push(json!([0, "oc", done.json()]));
    let AccountEvent::Order(order) = next(&mut events).await else {
        panic!("an order")
    };
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(order.filled, d("0.05"));

    let fill = json!([
        9,
        SWAP_NATIVE,
        NOW_MS,
        7310042,
        0.05,
        47001,
        "LIMIT",
        47001,
        1,
        -0.47,
        "USTF0",
        7310043
    ]);
    ws.push(json!([0, "te", fill]));
    ws.push(json!([0, "tu", fill]));
    let AccountEvent::Fill(fill) = next(&mut events).await else {
        panic!("a fill")
    };
    assert_eq!(fill.order_id, "7310042");
    assert_eq!(fill.quantity, d("0.05"));
    assert_eq!(fill.price, d("47001"));
    let fee = fill.fee.expect("a fee");
    assert_eq!((fee.amount, fee.asset.as_str()), (d("0.47"), "USDT"));

    ws.push(json!([0, "on", ["broken"]]));
    assert!(matches!(
        next(&mut events).await,
        AccountEvent::Unreadable(_)
    ));
}

#[tokio::test]
async fn the_stream_connects_again_when_asked_or_silent() {
    for code in [Some(INFO), Some(20_060), None] {
        let ws = signing_in().await;
        let (_server, trader) = stream(MarketType::Spot, &ws).await;
        let mut events = trader.account_events(32).await.unwrap();
        match code {
            Some(code) => ws.push(json!({"event": "info", "code": code})),
            None => skip(Duration::from_secs(31)).await,
        }
        assert!(matches!(next(&mut events).await, AccountEvent::Reconnected));
        assert_eq!(ws.connections().len(), 2, "after {code:?}");
    }
}

#[tokio::test]
async fn a_sign_in_without_an_answer_times_out() {
    let ws = MockWs::start(|_| Vec::new()).await;
    let (_server, trader) = stream(MarketType::Spot, &ws).await;
    let (result, ()) = tokio::join!(trader.account_events(32), async {
        ws.until("the sign-in", |ws| !ws.frames().is_empty()).await;
        skip(Duration::from_secs(11)).await;
    });
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Timeout);
}

#[tokio::test]
async fn a_platform_in_maintenance_is_unavailable() {
    let greeting = json!({"event": "info", "version": 2, "platform": {"status": 0}});
    let ws = MockWs::greeting(greeting, |_| Vec::new()).await;
    let (_server, trader) = stream(MarketType::Spot, &ws).await;
    let error = trader.account_events(32).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unavailable, "{error}");
}

/// Bitfinex refuses a nonce that is not above the last one of the key.
#[tokio::test]
async fn nonces_grow_across_requests_and_sign_ins() {
    let ws = signing_in().await;
    let (server, trader) = stream(MarketType::Spot, &ws).await;
    server.on("POST", "/v2/auth/r/wallets", Answer::json(json!([])));
    trader.balances().await.unwrap();
    trader.connect_orders().await.unwrap();
    trader.balances().await.unwrap();
    let sent: Vec<i64> = server
        .requests_to("POST", "/v2/auth/r/wallets")
        .iter()
        .map(|request| request.header("bfx-nonce").unwrap().parse().unwrap())
        .collect();
    let signed = ws.frames()[0]["authNonce"].as_i64().unwrap();
    assert!(sent[0] < signed && signed < sent[1], "{sent:?} {signed}");
}

#[tokio::test]
async fn a_stalled_server_is_an_error_and_not_a_hang() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            open.push(stream);
        }
    });
    let config = ExchangeConfig::new(MarketType::Spot).http_host(url);
    let trader = BitfinexTrader::with_config(config).unwrap();
    tokio::time::pause();
    let error = trader.ticker(SPOT).await.unwrap_err();
    assert!(
        matches!(error.kind(), ErrorKind::Timeout | ErrorKind::Network),
        "{error}"
    );
}

/// Fills come a thousand at a time, and the border of a page is in the next one.
#[tokio::test]
async fn fills_over_one_page_are_read_whole_and_once() {
    let (server, trader) = bitfinex(MarketType::Spot).await;
    let row = |id: i64| {
        json!([
            id,
            common::SPOT_NATIVE,
            NOW_MS + id,
            1,
            0.1,
            47000,
            "EXCHANGE LIMIT",
            47000,
            1,
            -0.01,
            "UST",
            2
        ])
    };
    server.on_fn("POST", "/v2/auth/r/trades/hist", move |request| {
        let body = request.json();
        let first = body["start"]
            .as_i64()
            .map_or(1, |start| (start - NOW_MS).max(1));
        let rows: Vec<Value> = (first..=1_500).take(1_000).map(row).collect();
        Answer::json(json!(rows))
    });
    let since = Some(NOW_MS * 1_000);
    let fills = trader.fills(None, since, 5_000).await.unwrap();
    let ids: Vec<i64> = fills.iter().map(|f| f.fill_id.parse().unwrap()).collect();
    assert_eq!(ids, (1..=1_500).collect::<Vec<_>>());
    assert_eq!(
        server.requests_to("POST", "/v2/auth/r/trades/hist").len(),
        2
    );
}
