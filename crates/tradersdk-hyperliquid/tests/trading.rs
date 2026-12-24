//! Orders: what is sent, and what is made of the answers.

mod common;

use common::{actions, config, d, done, found, mount, mount_with, row, statuses, success, trader};
use common::{SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_hyperliquid::HyperliquidTrader;
use tradersdk_testkit::{Answer, MockHttp, MockWs};

fn limit(symbol: &str, size: &str, price: &str) -> OrderRequest {
    OrderRequest::limit(symbol, OrderSide::Buy, Amount::Base(d(size)), d(price))
}

/// Triggers watch the mark price here.
fn exit(price: &str) -> ExitTrigger {
    let mut exit = ExitTrigger::market(d(price));
    exit.trigger_by = TriggerBy::Mark;
    exit
}

#[tokio::test]
async fn a_spot_order_never_reaches_a_perpetual() {
    let (server, hyperliquid) = trader(MarketType::Spot).await;
    server.on("POST", "/exchange", common::resting(1));
    for symbol in [SPOT, "HYPE/USDC", "BTC/USDC"] {
        let _ = hyperliquid.place_order(&limit(symbol, "100", "1")).await;
    }
    let assets: Vec<u64> = actions(&server)
        .iter()
        .map(|action| action["orders"][0]["a"].as_u64().unwrap())
        .collect();
    assert_eq!(assets, [10_000, 10_107], "BTC is not a spot pair here");
    // A perpetual is no spot instrument.
    let error = hyperliquid.place_order(&limit(SWAP, "1", "1")).await;
    assert_eq!(error.unwrap_err().kind(), ErrorKind::SymbolNotFound);
}

#[tokio::test]
async fn an_order_is_read_with_its_state_its_fills_and_its_fee() {
    // status, left of 0.05 -> status, filled
    let cases = [
        ("open", "0.05", OrderStatus::New, "0"),
        ("open", "0.03", OrderStatus::PartiallyFilled, "0.02"),
        ("filled", "0.0", OrderStatus::Filled, "0.05"),
        ("canceled", "0.04", OrderStatus::Cancelled, "0.01"),
    ];
    let fill = |size: &str, price: &str, fee: &str, tid: u64| {
        json!({
            "coin": "BTC", "px": price, "sz": size, "side": "B", "time": 1_798_085_000_500_i64,
            "oid": 77, "tid": tid, "fee": fee, "feeToken": "USDC", "crossed": true,
        })
    };
    for (raw, left, status, filled) in cases {
        let server = MockHttp::start().await;
        let half = (d(filled) / d("2")).to_string();
        let fills = json!([
            fill(&half, "47000", "0.2", 1),
            fill(&half, "46000", "0.1", 2),
        ]);
        mount_with(
            &server,
            vec![
                ("orderStatus", found(row(77, "BTC", left, "0.05"), raw)),
                ("userFills", Answer::json(fills)),
            ],
        );
        let hyperliquid =
            HyperliquidTrader::with_config(config(&server, MarketType::Swap)).unwrap();
        let id = OrderId::Exchange("77".into());
        let order = hyperliquid.order(SWAP, &id).await.unwrap();
        assert_eq!((order.status, order.filled), (status, d(filled)), "{raw}");
        assert_eq!(order.order_type, Some(OrderType::Limit));
        assert_eq!(order.time_in_force, Some(TimeInForce::GTC));
        assert_eq!(order.quantity, Some(d("0.05")));
        if status != OrderStatus::New {
            assert_eq!(order.avg_price, Some(d("46500")), "{raw}");
            let fee = order.fee.unwrap();
            assert_eq!((fee.amount, fee.asset.as_str()), (d("0.3"), "USDC"));
        }
    }
}

#[tokio::test]
async fn an_unknown_order_is_an_error() {
    let (_server, hyperliquid) = trader(MarketType::Swap).await;
    let error = hyperliquid
        .order(SWAP, &OrderId::Exchange("5".into()))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
}

#[tokio::test]
async fn a_cancel_succeeds_only_on_success_and_keeps_the_reason() {
    let (server, hyperliquid) = trader(MarketType::Swap).await;
    let id = OrderId::Exchange("5".into());
    server.on("POST", "/exchange", success());
    hyperliquid.cancel_order(SWAP, &id).await.unwrap();

    let why = "Order was never placed, already canceled, or filled. asset=0";
    let refused = statuses("cancel", json!([{ "error": why }]));
    server.on("POST", "/exchange", refused.clone());
    let error = hyperliquid.cancel_order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
    assert_eq!(error.message(), why);

    let why = "User or API Wallet 0x1234567890123456789012345678901234567890 does not exist.";
    let envelope = json!({ "status": "err", "response": why });
    server.on("POST", "/exchange", Answer::json(envelope));
    let error = hyperliquid.cancel_order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
    assert!(error.message().contains("does not exist"), "{error}");

    // An order that is open is not reported as gone.
    mount_with(
        &server,
        vec![("orderStatus", found(row(5, "BTC", "0.05", "0.05"), "open"))],
    );
    server.on("POST", "/exchange", refused);
    let error = hyperliquid.cancel_order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exchange);
}

#[tokio::test]
async fn a_refused_leverage_is_an_error_and_the_margin_mode_is_kept() {
    let server = MockHttp::start().await;
    let isolated = json!({ "leverage": { "type": "isolated", "value": 5, "rawUsd": "1" } });
    mount_with(&server, vec![("activeAssetData", Answer::json(isolated))]);
    let hyperliquid = HyperliquidTrader::with_config(config(&server, MarketType::Swap)).unwrap();

    server.on("POST", "/exchange", done());
    hyperliquid.set_leverage(SWAP, 10).await.unwrap();
    let sent = &actions(&server)[0];
    assert_eq!(
        *sent,
        json!({ "type": "updateLeverage", "asset": 0, "isCross": false, "leverage": 10 })
    );
    // The mode it has is not set again.
    hyperliquid
        .set_margin_mode(SWAP, MarginMode::Isolated)
        .await
        .unwrap();
    assert_eq!(actions(&server).len(), 1);

    let refusal = json!({ "status": "err", "response": "Invalid leverage value" });
    server.on("POST", "/exchange", Answer::json(refusal));
    assert!(hyperliquid.set_leverage(SWAP, 3).await.is_err());
    assert!(hyperliquid.set_leverage(SWAP, 1_000).await.is_err());
    assert_eq!(actions(&server).len(), 2, "too much is not sent");
}

#[tokio::test]
async fn exits_are_sent_with_the_order_and_each_is_reported() {
    let (server, hyperliquid) = trader(MarketType::Swap).await;
    server.on(
        "POST",
        "/exchange",
        statuses(
            "order",
            json!([
                { "resting": { "oid": 1 } },
                { "resting": { "oid": 2 } },
                { "error": "Invalid TP/SL price. asset=0" },
            ]),
        ),
    );
    let request = limit(SWAP, "0.05", "47000")
        .take_profit(exit("52000"))
        .stop_loss(exit("44000"));
    let ack = hyperliquid.place_order(&request).await.unwrap();
    assert_eq!(ack.order_id, "1");
    assert_eq!(
        ack.take_profit,
        ExitLeg::Placed {
            order_id: "2".into()
        }
    );
    assert!(matches!(ack.stop_loss, ExitLeg::Failed { .. }), "{ack:?}");

    let sent = &actions(&server)[0];
    assert_eq!(sent["grouping"], "normalTpsl");
    for (at, kind, trigger) in [(1, "tp", "52000"), (2, "sl", "44000")] {
        let exit = &sent["orders"][at];
        assert_eq!((&exit["b"], &exit["r"]), (&json!(false), &json!(true)));
        assert_eq!(exit["t"]["trigger"]["tpsl"], kind);
        assert_eq!(exit["t"]["trigger"]["triggerPx"], trigger);
    }
}

#[tokio::test]
async fn sizes_are_cut_to_the_step_and_small_orders_are_not_sent() {
    let (server, hyperliquid) = trader(MarketType::Swap).await;
    server.on("POST", "/exchange", common::resting(1));
    let atom = "ATOM/USDC:USDC";
    hyperliquid
        .place_order(&limit(atom, "11.239", "1"))
        .await
        .unwrap();
    assert_eq!(actions(&server)[0]["orders"][0]["s"], "11.23");
    // Under the step, and under the least value of 10 USDC.
    for size in ["0.000001", "9.99"] {
        let error = hyperliquid
            .place_order(&limit(atom, size, "1"))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{size}");
    }
    assert_eq!(actions(&server).len(), 1);
}

#[tokio::test]
async fn prices_have_five_figures_and_the_decimals_the_coin_leaves() {
    let (server, hyperliquid) = trader(MarketType::Swap).await;
    server.on("POST", "/exchange", common::resting(1));
    // BTC has 5 size decimals: 1 price decimal. DOGE has 0: 6 price decimals.
    // A whole price keeps all its figures.
    let cases = [
        (SWAP, "1", "47123.45", "47123"),
        (SWAP, "1", "123456", "123456"),
        (SWAP, "1", "1234.56", "1234.5"),
        ("ATOM/USDC:USDC", "100", "0.123456", "0.1234"),
        ("DOGE/USDC:USDC", "1000", "0.0123456", "0.012345"),
    ];
    for (symbol, size, price, sent) in cases {
        hyperliquid
            .place_order(&limit(symbol, size, price))
            .await
            .unwrap();
        let actions = actions(&server);
        assert_eq!(actions.last().unwrap()["orders"][0]["p"], sent, "{price}");
    }
}

#[tokio::test]
async fn a_coin_is_found_by_any_of_its_spellings() {
    let (_server, hyperliquid) = trader(MarketType::Swap).await;
    let book = hyperliquid.instruments().await.unwrap();
    for name in ["kPEPE", "KPEPE", "kPEPE/USDC:USDC"] {
        let found = book.find("hyperliquid", name).unwrap();
        assert_eq!(found.native, "kPEPE", "{name}");
    }
    assert_eq!(book.find("hyperliquid", "BTCUSDC").unwrap().native, "BTC");
    // A delisted coin stays in the list.
    assert!(!book.find("hyperliquid", "MATIC").unwrap().active);
}

#[tokio::test]
async fn an_order_the_socket_never_answers_is_unknown_and_not_sent_again() {
    let server = MockHttp::start().await;
    mount(&server);
    let socket = MockWs::start(|_| Vec::new()).await;
    let config = config(&server, MarketType::Swap).ws_host(socket.url());
    let hyperliquid = HyperliquidTrader::with_config(config).unwrap();
    hyperliquid.connect_orders().await.unwrap();

    let request =
        limit(SWAP, "0.05", "47000").client_order_id("0x000000000000000000000000000000bb");
    let error = hyperliquid.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(
        error.client_order_id(),
        Some("0x000000000000000000000000000000bb")
    );
    let posted: Vec<Value> = socket
        .frames()
        .into_iter()
        .filter(|frame| frame["request"]["type"] == "action")
        .collect();
    assert_eq!(posted.len(), 1);
    assert!(actions(&server).is_empty());
}

#[tokio::test]
async fn an_error_of_the_socket_is_reported_without_the_request() {
    let server = MockHttp::start().await;
    mount(&server);
    let socket = MockWs::start(|frame| {
        let echo = format!("Error parsing JSON into valid websocket request: {frame}");
        vec![json!({ "channel": "error", "data": echo })]
    })
    .await;
    let config = config(&server, MarketType::Swap).ws_host(socket.url());
    let hyperliquid = HyperliquidTrader::with_config(config).unwrap();
    hyperliquid.connect_orders().await.unwrap();

    let error = hyperliquid
        .place_order(&limit(SWAP, "0.05", "47000"))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exchange);
    assert!(!format!("{error:?}").contains("signature"), "{error:?}");
}

#[tokio::test]
async fn cancel_all_names_every_open_order_in_one_action() {
    let (server, hyperliquid) = trader(MarketType::Swap).await;
    let open = json!([
        row(1, "BTC", "0.05", "0.05"),
        row(2, "ATOM", "20.0", "20.0")
    ]);
    mount_with(&server, vec![("frontendOpenOrders", Answer::json(open))]);
    server.on(
        "POST",
        "/exchange",
        statuses("cancel", json!(["success", "success"])),
    );
    hyperliquid.cancel_all_orders(None).await.unwrap();
    assert_eq!(
        actions(&server),
        [json!({ "type": "cancel", "cancels": [{ "a": 0, "o": 1 }, { "a": 2, "o": 2 }] })]
    );
}
