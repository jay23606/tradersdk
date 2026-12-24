//! Orders and fills of the account as they happen, on a listen key stream.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Map, Value};
use tokio::sync::mpsc;
use tradersdk_core::exchange::{
    run_account_feed, AccountEvent, AccountFeed, AccountStream, ErrorKind, Exchange, ExchangeError,
    ExchangeResult, FeedOutput, InstrumentBook,
};
use tradersdk_core::ws::{Frame, Packing, WsConfig, WsConnection};

use crate::api::refusal;
use crate::config::{COIN_WS, NAME, SPOT_WS, SWAP_WS, SWAP_WS_TEST};
use crate::trader::BingxTrader;
use crate::wire::{FillRow, Names, OrderRow};

/// BingX pings every five seconds, so a longer silence is a dead connection.
const SILENCE: Duration = Duration::from_secs(30);

/// How long to wait for the answer to the subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A listen key lives one hour.
const RENEW: Duration = Duration::from_secs(1_800);

#[derive(Clone, Copy, PartialEq)]
enum Family {
    Spot,
    Linear,
    Inverse,
}

struct Feed {
    trader: BingxTrader,
    family: Family,
    book: Arc<InstrumentBook>,
    listen_key: String,
}

impl Feed {
    fn new(trader: BingxTrader, family: Family) -> Self {
        Self {
            trader,
            family,
            book: Arc::default(),
            listen_key: String::new(),
        }
    }
}

/// The stream of the trader's market. A contract account has two, one per
/// margin, joined into one.
pub(crate) async fn events(trader: BingxTrader, buffer: usize) -> ExchangeResult<AccountStream> {
    let config = trader.api.config();
    config.require_credentials(NAME)?;
    if trader.spot() {
        return run_account_feed(Feed::new(trader, Family::Spot), buffer).await;
    }
    let testnet = config.testnet;
    let linear = run_account_feed(Feed::new(trader.clone(), Family::Linear), buffer).await?;
    // The demo environment has no coin margined contracts.
    if testnet {
        return Ok(linear);
    }
    let inverse = run_account_feed(Feed::new(trader, Family::Inverse), buffer).await?;
    Ok(join(linear, inverse, buffer))
}

fn join(mut first: AccountStream, mut second: AccountStream, buffer: usize) -> AccountStream {
    let (events, receiver) = mpsc::channel(buffer.max(16));
    tokio::spawn(async move {
        let forward = async {
            loop {
                let event = tokio::select! {
                    event = first.recv() => event,
                    event = second.recv() => event,
                };
                let Some(event) = event else { break };
                let last = matches!(event, AccountEvent::Closed(_));
                if events.send(event).await.is_err() || last {
                    break;
                }
            }
        };
        tokio::select! {
            () = events.closed() => {}
            () = forward => {}
        }
    });
    AccountStream::new(receiver)
}

fn unreadable(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {what}"))
}

/// The stream's one letter fields under the names the REST calls use.
fn renamed(from: &Value, names: &[(&str, &str)]) -> Value {
    let found: Map<String, Value> = names
        .iter()
        .filter_map(|(short, long)| {
            let value = from.get(short)?;
            (!value.is_null() && *value != "").then(|| ((*long).to_owned(), value.clone()))
        })
        .collect();
    Value::Object(found)
}

const ORDER: &[(&str, &str)] = &[
    ("s", "symbol"),
    ("S", "side"),
    ("o", "type"),
    ("q", "origQty"),
    ("p", "price"),
    ("sp", "stopPrice"),
    ("ap", "avgPrice"),
    ("X", "status"),
    ("i", "orderId"),
    ("z", "executedQty"),
    ("Z", "cummulativeQuoteQty"),
    ("n", "commission"),
    ("N", "feeAsset"),
    ("T", "updateTime"),
    ("f", "timeInForce"),
    ("ro", "reduceOnly"),
];

const FILL: &[(&str, &str)] = &[
    ("s", "symbol"),
    ("S", "side"),
    ("i", "orderId"),
    ("l", "qty"),
    ("L", "price"),
    ("n", "commission"),
    ("N", "commissionAsset"),
    ("T", "time"),
    ("m", "isMaker"),
];

impl Feed {
    /// An order report, and the fill it tells of if it tells of one.
    fn report(&self, report: &Value, time: &Value) -> ExchangeResult<Vec<AccountEvent>> {
        let names = Names { book: &self.book };
        // Spot calls the client id `C`, the contracts `c`.
        let client = match self.family {
            Family::Spot => "C",
            _ => "c",
        };
        let trade_id = if self.family == Family::Spot {
            "t"
        } else {
            "td"
        };
        let mut order = renamed(report, ORDER);
        let mut fill = renamed(report, FILL);
        for row in [&mut order, &mut fill] {
            if let Some(id) = report.get(client).filter(|id| **id != "") {
                row["clientOrderId"] = id.clone();
            }
        }
        if order.get("updateTime").is_none() {
            order["updateTime"] = time.clone();
        }
        if let Some(id) = report.get(trade_id) {
            fill["tradeId"] = id.clone();
        }
        let order: OrderRow = serde_json::from_value(order).map_err(unreadable)?;
        let order = order.order(names, None).map_err(unreadable)?;
        let mut events = vec![AccountEvent::Order(order)];
        if report["x"] == "TRADE" {
            let fill: FillRow = serde_json::from_value(fill).map_err(unreadable)?;
            events.push(AccountEvent::Fill(
                fill.fill(names, None).map_err(unreadable)?,
            ));
        }
        Ok(events)
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api.config();
        let host = match self.family {
            Family::Spot => config.choose(NAME, SPOT_WS, None)?,
            Family::Linear => config.choose(NAME, SWAP_WS, Some(SWAP_WS_TEST))?,
            Family::Inverse => config.choose(NAME, COIN_WS, None)?,
        };
        let url = config.ws_url(host);
        self.book = self.trader.instruments().await?;
        self.listen_key = self.trader.api.listen_key().await?;
        // The address holds the key: it must not reach a log or an error.
        let settings = WsConfig::new(NAME, format!("{url}?listenKey={}", self.listen_key))
            .packed(Packing::Gzip)
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;
        if self.family == Family::Spot {
            subscribe(&mut socket).await?;
        }
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        if let Some(pong) = pong(&text) {
            out.replies.push(pong);
            return Ok(());
        }
        let message: Value = serde_json::from_str(&text).map_err(unreadable)?;
        let data = match message.get("data") {
            Some(data) if data.get("e").is_some() => data,
            _ => &message,
        };
        let event = data["e"].as_str().unwrap_or_default();
        if event.ends_with("listenKeyExpired") {
            return Err(ExchangeError::new(
                ErrorKind::WebSocket,
                NAME,
                "the listen key expired",
            ));
        }
        let report = match (event, self.family) {
            ("spot.executionReport" | "executionReport", Family::Spot) => data,
            ("ORDER_TRADE_UPDATE" | "TRADE_UPDATE", Family::Linear | Family::Inverse) => &data["o"],
            _ => return Ok(()),
        };
        match self.report(report, &data["E"]) {
            Ok(events) => out.events.extend(events),
            Err(error) => out.events.push(AccountEvent::Unreadable(error)),
        }
        Ok(())
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(RENEW)
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        self.trader.api.renew_listen_key(&self.listen_key).await?;
        // New listings; the old list serves until the next time.
        if let Ok(book) = self.trader.instruments().await {
            self.book = book;
        }
        Ok(())
    }
}

/// The answer to a heartbeat: text for contracts, JSON for spot.
pub(crate) fn pong(text: &str) -> Option<String> {
    if text == "Ping" {
        return Some("Pong".to_owned());
    }
    if !text.contains("\"ping\"") {
        return None;
    }
    let message: Value = serde_json::from_str(text).ok()?;
    let id = message.get("ping")?;
    Some(json!({ "pong": id, "time": message["time"] }).to_string())
}

/// Ask for the spot order reports and wait until that is accepted.
async fn subscribe(socket: &mut WsConnection) -> ExchangeResult<()> {
    let id = uuid::Uuid::new_v4().to_string();
    let request = json!({ "id": id, "reqType": "sub", "dataType": "spot.executionReport" });
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            if let Some(pong) = pong(&text) {
                socket.send(pong).await?;
                continue;
            }
            let message: Value = serde_json::from_str(&text).map_err(unreadable)?;
            if message["id"] == id.as_str() {
                return ExchangeResult::Ok(message);
            }
        }
    };
    let message = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        ExchangeError::new(ErrorKind::Timeout, NAME, "no answer to the subscription")
    })??;
    match message["code"].as_i64().unwrap_or(0) {
        0 => Ok(()),
        code => Err(refusal(
            code,
            message["msg"]
                .as_str()
                .unwrap_or("the subscription was refused"),
            "",
            tradersdk_core::http::Mode::Read,
        )),
    }
}

#[cfg(test)]
mod tests {
    use tradersdk_core::exchange::{ExchangeConfig, MarketType};
    use tradersdk_testkit::{credentials, Answer, MockHttp};

    use super::*;

    /// Issue 58: a refused renewal looked like a renewed key.
    #[tokio::test]
    async fn a_renewal_with_an_error_code_fails() {
        let server = MockHttp::start().await;
        let config = ExchangeConfig::new(MarketType::Spot)
            .credentials(credentials())
            .http_host(server.url());
        let trader = BingxTrader::with_config(config).unwrap();
        let body = serde_json::json!({"code": 100001, "msg": "no such key"});
        server.on(
            "PUT",
            "/openApi/user/auth/userDataStream",
            Answer::json(body),
        );
        let error = trader.api.renew_listen_key("key").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Authentication);
        let empty = Answer::text(200, "");
        server.on("PUT", "/openApi/user/auth/userDataStream", empty);
        trader.api.renew_listen_key("key").await.unwrap();
    }
}
