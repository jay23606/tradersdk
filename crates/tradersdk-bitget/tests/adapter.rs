//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::{mount, ok, order, refused, settings, signature, spot_order};
use serde_json::json;
use tradersdk_bitget::BitgetTrader;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, HedgeSubject, Request, Subject, WireAmount, WireOrder,
};

/// Every status of the documentation, and one that Bitget does not have yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("live", OrderStatus::New),
    ("partially_filled", OrderStatus::PartiallyFilled),
    ("filled", OrderStatus::Filled),
    ("canceled", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];
const SPOT_STATUSES: &[(&str, OrderStatus)] = &[
    ("live", OrderStatus::New),
    ("partially_filled", OrderStatus::PartiallyFilled),
    ("filled", OrderStatus::Filled),
    ("cancelled", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];

/// An order as the documentation of the two `place-order` calls reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let text = |name: &str| body[name].as_str();
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let spot = request.path.contains("/spot/");
    let written = match text("side") {
        Some("buy") => OrderSide::Buy,
        Some("sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    // With a long and a short, `side` names the position and `tradeSide` says
    // whether it is opened or closed. With one position, which takes reduce
    // only, `side` is that of the order.
    let one_way = !body["reduceOnly"].is_null();
    let of = |side: OrderSide| match side {
        OrderSide::Buy => PositionSide::Long,
        OrderSide::Sell => PositionSide::Short,
    };
    let opposite = |side: OrderSide| match side {
        OrderSide::Buy => OrderSide::Sell,
        OrderSide::Sell => OrderSide::Buy,
    };
    let (side, position) = match text("tradeSide") {
        None => (written, None),
        Some("open") => (written, Some(of(written))),
        Some("close") if one_way => (written, Some(of(opposite(written)))),
        Some("close") => (opposite(written), Some(of(written))),
        other => return Err(format!("the trade side is {other:?}")),
    };
    let market = match text("orderType") {
        Some("market") => true,
        Some("limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    if !spot {
        let product = text("productType");
        if product != Some("USDT-FUTURES") || text("marginCoin") != Some("USDT") {
            return Err(format!("the product is {product:?}"));
        }
        if text("marginMode") != Some("crossed") {
            return Err("the margin mode is not that of the account".into());
        }
    }
    let size = number("size").ok_or("no size")?;
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?.into(),
        side,
        market,
        // The size of a market buy on spot is a value of the quote coin.
        amount: match spot && market && side == OrderSide::Buy {
            true => WireAmount::Quote(size),
            false => WireAmount::Base(size),
        },
        price: number("price"),
        reduce_only: text("reduceOnly") == Some("YES") || text("tradeSide") == Some("close"),
        position,
        client_order_id: request.field("clientOid"),
    })
}

/// Both markets make a new order out of a changed one.
fn changed() -> Answer {
    ok(json!({"orderId": "7310099", "clientOid": "mine-99", "success": "success", "msg": null}))
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(BitgetTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTCUSDT",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", common::PLACE),
        read_order,
        accepted: |request| {
            let id = request.field("clientOid");
            ok(json!({"orderId": "7310042", "clientOid": id}))
        },
        refused: (
            || refused("40762", "The order amount exceeds the balance"),
            ErrorKind::InsufficientFunds,
            "40762",
        ),
        cancel: ("POST", "/api/v2/mix/order/cancel-order"),
        cancel_unknown: || refused("43001", "The order does not exist"),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| server.on("POST", "/api/v2/mix/order/modify-order", changed()),
            id: "7310099",
        }),
        mount_order: |server, status| {
            let row = order("7310042", status);
            server.on("GET", common::ORDER_DETAIL, ok(row));
        },
        statuses: STATUSES,
        hedged: Some(HedgeSubject {
            mount: |server| server.on("GET", common::SETTINGS, settings("crossed", "hedge_mode")),
            named: true,
        }),
        signature,
        socket: None,
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| mount(server, MarketType::Spot),
        symbol: common::SPOT,
        order: ("POST", common::PLACE_SPOT),
        refused: (
            || refused("43012", "Insufficient balance"),
            ErrorKind::InsufficientFunds,
            "43012",
        ),
        cancel: ("POST", "/api/v2/spot/trade/cancel-order"),
        edit: Some(EditSubject {
            mount: |server| {
                let path = "/api/v2/spot/trade/cancel-replace-order";
                server.on("POST", path, changed());
            },
            id: "7310099",
        }),
        mount_order: |server, status| {
            let rows = json!([spot_order("7310042", status)]);
            server.on("GET", "/api/v2/spot/trade/orderInfo", ok(rows));
        },
        statuses: SPOT_STATUSES,
        hedged: None,
        ..swap()
    }
}

#[tokio::test]
async fn perpetuals_pass() {
    check(&swap()).await;
}

#[tokio::test]
async fn spot_passes() {
    check(&spot()).await;
}
