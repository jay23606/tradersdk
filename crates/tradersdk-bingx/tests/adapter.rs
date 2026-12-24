//! The conformance kit on every market.

mod common;

use std::sync::Arc;

use common::*;
use serde_json::json;
use tradersdk_bingx::BingxTrader;
use tradersdk_core::exchange::{
    ErrorKind, Exchange, ExchangeConfig, ExchangeResult, MarketType, OrderSide, OrderStatus,
    PositionSide,
};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, HedgeSubject, MockHttp, Request, Signature, Subject,
    WireAmount, WireOrder,
};

fn build(config: ExchangeConfig) -> ExchangeResult<Arc<dyn Exchange>> {
    Ok(Arc::new(BingxTrader::with_config(config)?))
}

fn read_order(request: &Request) -> Result<WireOrder, String> {
    let field = |name: &str| request.field(name).ok_or(format!("no {name}"));
    let number = |name: &str| field(name)?.parse().map_err(|_| format!("bad {name}"));
    let side = match field("side")?.as_str() {
        "BUY" => OrderSide::Buy,
        "SELL" => OrderSide::Sell,
        other => return Err(format!("side {other}")),
    };
    let amount = match request.field("quoteOrderQty") {
        Some(_) => WireAmount::Quote(number("quoteOrderQty")?),
        None => WireAmount::Base(number("quantity")?),
    };
    Ok(WireOrder {
        symbol: field("symbol")?,
        side,
        market: field("type")? == "MARKET",
        amount,
        price: request.field("price").and_then(|price| price.parse().ok()),
        reduce_only: request.field("reduceOnly").as_deref() == Some("true"),
        position: match request.field("positionSide").as_deref() {
            Some("LONG") => Some(PositionSide::Long),
            Some("SHORT") => Some(PositionSide::Short),
            _ => None,
        },
        client_order_id: request
            .field("clientOrderId")
            .or_else(|| request.field("newClientOrderId")),
    })
}

/// The signature is the HMAC of the query as sent, its values not encoded.
fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let mut params = request.params();
    let Some(at) = params.iter().position(|(name, _)| name == "signature") else {
        return Signature::Missing;
    };
    let (_, sent) = params.remove(at);
    if request.header("X-BX-APIKEY") != Some(credentials.api_key.expose()) {
        return Signature::Wrong("another key".into());
    }
    if !params.iter().any(|(name, _)| name == "timestamp") {
        return Signature::Wrong("no timestamp".into());
    }
    let payload: Vec<String> = params.iter().map(|(k, v)| format!("{k}={v}")).collect();
    match sent == hmac_sign(credentials.api_secret.expose(), &payload.join("&")) {
        true => Signature::Valid,
        false => Signature::Wrong("the signature does not match".into()),
    }
}

fn no_funds() -> Answer {
    refused(101204, "Insufficient margin")
}

fn unknown_swap() -> Answer {
    refused(80016, "order not exist")
}

fn unknown_spot() -> Answer {
    refused(100404, "order not exist")
}

fn swap_accepted(_: &Request) -> Answer {
    ok(json!({"order": {"symbol": "BTC-USDT", "orderId": 7_310_001}}))
}

fn spot_accepted(_: &Request) -> Answer {
    ok(json!({"symbol": "BTC-USDT", "orderId": 7_310_001, "status": "NEW"}))
}

fn swap_order(server: &MockHttp, status: &str) {
    server.on(
        "GET",
        SWAP_ORDER,
        ok(json!({"order": order("7310042", status)})),
    );
}

fn spot_one(server: &MockHttp, status: &str) {
    server.on("GET", SPOT_QUERY, ok(spot_order("7310042", status)));
}

fn swap_edit(server: &MockHttp) {
    let data = json!({
        "cancelResult": "SUCCESS", "newOrderResult": "SUCCESS",
        "newOrderResponse": {"orderId": 7_310_044},
    });
    server.on("POST", "/openApi/swap/v1/trade/cancelReplace", ok(data));
}

fn spot_edit(server: &MockHttp) {
    let data = json!({
        "cancelResult": "SUCCESS", "newOrderResult": "SUCCESS",
        "newOrderResponse": {"orderId": 7_310_044},
    });
    server.on(
        "POST",
        "/openApi/spot/v1/trade/order/cancelReplace",
        ok(data),
    );
}

const STATUSES: &[(&str, OrderStatus)] = &[
    ("NEW", OrderStatus::New),
    ("PENDING", OrderStatus::New),
    ("PARTIALLY_FILLED", OrderStatus::PartiallyFilled),
    ("FILLED", OrderStatus::Filled),
    ("CANCELED", OrderStatus::Cancelled),
    ("CANCELLED", OrderStatus::Cancelled),
    ("EXPIRED", OrderStatus::Expired),
    ("FAILED", OrderStatus::Rejected),
    ("SOMETHING_NEW", OrderStatus::Unknown),
];

#[tokio::test]
async fn swap_conforms() {
    check(&Subject {
        market: MarketType::Swap,
        build,
        testnet: true,
        credentials,
        mount,
        symbol: SWAP,
        native: "BTC-USDT",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", SWAP_ORDER),
        read_order,
        accepted: swap_accepted,
        refused: (no_funds, ErrorKind::InsufficientFunds, "101204"),
        cancel: ("DELETE", SWAP_ORDER),
        cancel_unknown: unknown_swap,
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: swap_edit,
            id: "7310044",
        }),
        hedged: Some(HedgeSubject {
            mount: |server| mode(server, true),
            named: true,
        }),
        mount_order: swap_order,
        statuses: STATUSES,
        signature,
        socket: None,
    })
    .await;
}

#[tokio::test]
async fn spot_conforms() {
    check(&Subject {
        market: MarketType::Spot,
        build,
        testnet: false,
        credentials,
        mount,
        symbol: SPOT,
        native: "BTC-USDT",
        quantity: "0.05",
        price: "47000.10",
        order: ("POST", SPOT_ORDER),
        read_order,
        accepted: spot_accepted,
        refused: (no_funds, ErrorKind::InsufficientFunds, "101204"),
        cancel: ("POST", "/openApi/spot/v1/trade/cancel"),
        cancel_unknown: unknown_spot,
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: spot_edit,
            id: "7310044",
        }),
        hedged: None,
        mount_order: spot_one,
        statuses: STATUSES,
        signature,
        socket: None,
    })
    .await;
}

/// The vector was made with `openssl dgst -sha256 -hmac`, not with this code.
#[test]
fn signature_matches_openssl() {
    let message = "quantity=5&side=BUY&symbol=BTC-USDT&timestamp=1696751141337&type=MARKET";
    assert_eq!(
        hmac_sign("bingx-test-secret", message),
        "05daa853bf610bf418a80c0ede88f90d4d23a4d15b54c7d418c82e6e187dd06c"
    );
}
