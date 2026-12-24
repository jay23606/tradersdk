//! The checks that every adapter has to pass.

mod common;

use common::{credentials, futures_order, mount, ok, refused, signature, spot_order};
use serde_json::json;
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_kucoin::KucoinTrader;
use tradersdk_testkit::{
    check, EditSubject, HedgeSubject, Request, Subject, WireAmount, WireOrder,
};

/// An order as the documentation of both order calls reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let text = |name: &str| request.field(name);
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let side = match text("side").as_deref() {
        Some("buy") => OrderSide::Buy,
        Some("sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("type").as_deref() {
        Some("market") => true,
        Some("limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    if market && text("price").is_some() {
        return Err("a market order has no price".into());
    }
    let futures = request.json().get("marginMode").is_some();
    let amount = match (number("size"), number("funds")) {
        (Some(size), None) if futures => WireAmount::Contracts(size),
        (Some(size), None) => WireAmount::Base(size),
        (None, Some(value)) if market && !futures => WireAmount::Quote(value),
        both => return Err(format!("the size is {both:?}")),
    };
    let position = match text("positionSide").as_deref() {
        None | Some("BOTH") => None,
        Some("LONG") => Some(PositionSide::Long),
        Some("SHORT") => Some(PositionSide::Short),
        other => return Err(format!("the position is {other:?}")),
    };
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?,
        side,
        market,
        amount,
        price: number("price"),
        reduce_only: text("reduceOnly").as_deref() == Some("true"),
        position,
        client_order_id: text("clientOid"),
    })
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(KucoinTrader::with_config(config)?)),
        testnet: false,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "XBTUSDTM",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", "/api/v1/orders"),
        read_order,
        accepted: |_| common::created(),
        refused: (
            || refused("200004", "Balance insufficient!"),
            ErrorKind::InsufficientFunds,
            "200004",
        ),
        cancel: ("DELETE", "/api/v1/orders/*"),
        cancel_unknown: || refused("100004", "The order cannot be canceled."),
        cancel_requests: 1,
        edit: None,
        mount_order: |server, status| {
            let filled = if status == "done" { 10 } else { 0 };
            let row = futures_order(status, 10, filled, "480", false);
            server.on("GET", "/api/v1/orders/7310042", ok(row));
        },
        statuses: &[
            ("open", OrderStatus::New),
            ("done", OrderStatus::Filled),
            ("teleported", OrderStatus::Unknown),
        ],
        hedged: Some(HedgeSubject {
            mount: |server| common::position_mode(server, 1),
            named: true,
        }),
        signature,
        socket: None,
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| {
            mount(server, MarketType::Spot);
            // A cancel that finds nothing goes on to the stop orders.
            for path in [
                "/api/v1/stop-order/7310042",
                "/api/v1/stop-order/cancelOrderByClientOid",
            ] {
                server.on(
                    "DELETE",
                    path,
                    refused("100004", "The order does not exist."),
                );
            }
        },
        symbol: common::SPOT,
        native: "BTC-USDT",
        order: ("POST", "/api/v1/hf/orders"),
        cancel: ("DELETE", "/api/v1/hf/orders/*"),
        edit: Some(EditSubject {
            // A change makes a new order with the same id of yours.
            mount: |server| {
                let changed = json!({"newOrderId": "7310099", "clientOid": "7310043"});
                server.on("POST", "/api/v1/hf/orders/alter", ok(changed));
            },
            id: "7310099",
        }),
        mount_order: |server, status| {
            let hf = "/api/v1/hf/orders/7310042";
            let row = match status {
                "active" => spot_order(true, false, "0", "0"),
                "cancelled" => spot_order(false, true, "0", "0"),
                "done" => spot_order(false, false, "0.01", "480"),
                // Not an order yet: a stop order.
                _ => {
                    server.on("GET", hf, ok(json!(null)));
                    let stop = json!({ "id": "7310042", "symbol": "BTC-USDT", "side": "buy",
                        "type": "limit", "status": status, "stop": "loss",
                        "stopPrice": "47000", "price": "46900", "size": "0.01" });
                    server.on("GET", "/api/v1/stop-order/7310042", ok(stop));
                    return;
                }
            };
            server.on("GET", hf, ok(row));
        },
        statuses: &[
            ("active", OrderStatus::New),
            ("cancelled", OrderStatus::Cancelled),
            ("done", OrderStatus::Filled),
            ("NEW", OrderStatus::New),
            ("TRIGGERED", OrderStatus::New),
            ("TELEPORTED", OrderStatus::Unknown),
        ],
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

#[tokio::test]
async fn cancels_name_the_order_in_the_path() {
    use tradersdk_core::exchange::{Exchange, OrderId};
    let unknown = || refused("100004", "The order cannot be canceled.");
    for (market, symbol, native, root) in [
        (MarketType::Swap, common::SWAP, "XBTUSDTM", "/api/v1/orders"),
        (
            MarketType::Spot,
            common::SPOT,
            "BTC-USDT",
            "/api/v1/hf/orders",
        ),
    ] {
        let (server, trader) = common::stand(market).await;
        let ids = [
            (
                OrderId::Exchange("7310042".into()),
                format!("{root}/7310042"),
            ),
            (
                OrderId::Client("mine-1".into()),
                format!("{root}/client-order/mine-1"),
            ),
        ];
        for (id, path) in ids {
            server.on(
                "DELETE",
                &path,
                ok(json!({ "cancelledOrderIds": ["7310042"] })),
            );
            trader.cancel_order(symbol, &id).await.unwrap();
            let sent = server.requests_to("DELETE", &path);
            assert_eq!(sent.len(), 1, "{path}");
            if path.contains("client-order") || market == MarketType::Spot {
                assert_eq!(sent[0].query, format!("symbol={native}"));
            }
            server.on("DELETE", &path, unknown());
            if market == MarketType::Spot {
                // Then it is looked for among the stop orders.
                let stop = match id {
                    OrderId::Exchange(_) => "/api/v1/stop-order/7310042",
                    OrderId::Client(_) => "/api/v1/stop-order/cancelOrderByClientOid",
                };
                server.on("DELETE", stop, unknown());
            }
            let error = trader.cancel_order(symbol, &id).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::OrderNotFound, "{path}: {error}");
        }
    }
}
