//! Orders and fills of the account as they happen.
//!
//! Spot sends them to a connection opened with a listen key, futures after a
//! sign-in on the socket. Both send JSON.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::{Method, Mode};
use tradersdk_core::num;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::Access;
use crate::config::{FUTURES_WS, NAME, SPOT_WS};
use crate::trader::OurbitTrader;
use crate::wire::{FuturesFill, FuturesOrder, Names};

/// Futures close a connection that has not pinged for a minute.
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE: Duration = Duration::from_secs(45);

/// How long to wait for the answer to the sign-in or the subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A listen key lives an hour unless it is extended.
const EXTEND_KEY: Duration = Duration::from_secs(30 * 60);
/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

const LISTEN_KEY: &str = "/api/v3/userDataStream";
const ORDERS: &str = "spot@private.orders.v3.api";
const DEALS: &str = "spot@private.deals.v3.api";
/// The order type of a stop order that waits for its price.
const STOP_LIMIT: i64 = 100;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListenKey {
    listen_key: String,
}

pub(crate) struct Feed {
    trader: OurbitTrader,
    book: Arc<InstrumentBook>,
    /// The listen key of the open spot connection.
    listen_key: Option<String>,
}

fn unreadable(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {what}"))
}

/// Ourbit writes zero for a price or a size that does not apply.
fn positive(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| !value.is_zero())
}

fn side(code: Option<i64>) -> ExchangeResult<OrderSide> {
    match code {
        Some(1) => Ok(OrderSide::Buy),
        Some(2) => Ok(OrderSide::Sell),
        Some(other) => Err(unreadable(format!("side {other}"))),
        None => Err(unreadable("no side")),
    }
}

/// A message of the spot socket.
#[derive(Deserialize)]
struct SpotMessage {
    #[serde(default)]
    c: String,
    #[serde(default)]
    d: Value,
    #[serde(default, with = "num::text_opt")]
    s: Option<String>,
    #[serde(default, with = "num::ms_opt")]
    t: Option<i64>,
}

#[derive(Deserialize)]
struct SpotOrderPush {
    #[serde(default, with = "num::text_opt")]
    i: Option<String>,
    #[serde(default, with = "num::text_opt")]
    c: Option<String>,
    #[serde(rename = "S", default, with = "num::int_opt")]
    side: Option<i64>,
    /// 1 new, 2 filled, 3 partly filled, 4 cancelled, 5 partly filled and
    /// then cancelled.
    #[serde(default, with = "num::int_opt")]
    s: Option<i64>,
    #[serde(default, with = "num::int_opt")]
    o: Option<i64>,
    #[serde(default, with = "num::dec_opt")]
    p: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    v: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    a: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    cv: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ap: Option<Decimal>,
    #[serde(rename = "O", default, with = "num::ms_opt")]
    created: Option<i64>,
}

/// `None` for a stop order that waits: it is no order of the book, and its
/// status is a word instead of a number.
fn spot_order(data: Value, symbol: String, sent_us: Option<i64>) -> ExchangeResult<Option<Order>> {
    if data["o"].as_i64() == Some(STOP_LIMIT) {
        return Ok(None);
    }
    let row: SpotOrderPush = serde_json::from_value(data).map_err(unreadable)?;
    let status = match row.s {
        Some(1) => OrderStatus::New,
        Some(2) => OrderStatus::Filled,
        Some(3) => OrderStatus::PartiallyFilled,
        Some(4 | 5) => OrderStatus::Cancelled,
        _ => OrderStatus::Unknown,
    };
    let id = row.i.ok_or_else(|| unreadable("an order without id"))?;
    let raw = row.s.map(|code| code.to_string()).unwrap_or_default();
    let mut order = Order::new(id, symbol, side(row.side)?, status, raw);
    let (order_type, time_in_force) = match row.o {
        Some(1) => (Some(OrderType::Limit), Some(TimeInForce::GTC)),
        Some(2) => (Some(OrderType::Limit), Some(TimeInForce::PostOnly)),
        Some(3) => (Some(OrderType::Limit), Some(TimeInForce::IOC)),
        Some(4) => (Some(OrderType::Limit), Some(TimeInForce::FOK)),
        Some(5) => (Some(OrderType::Market), None),
        _ => (None, None),
    };
    order.order_type = order_type;
    order.time_in_force = time_in_force;
    order.client_order_id = row.c;
    if order_type != Some(OrderType::Market) {
        order.price = positive(row.p);
    }
    order.quantity = positive(row.v);
    if order.quantity.is_none() {
        order.quote_quantity = positive(row.a);
    }
    order.filled = row.cv.unwrap_or_default();
    order.avg_price = positive(row.ap);
    order.created_us = row.created.filter(|us| *us > 0);
    order.updated_us = sent_us;
    Ok(Some(order))
}

#[derive(Deserialize)]
struct SpotDealPush {
    #[serde(default, with = "num::text_opt")]
    t: Option<String>,
    #[serde(default, with = "num::text_opt")]
    i: Option<String>,
    #[serde(default, with = "num::text_opt")]
    c: Option<String>,
    #[serde(rename = "S", default, with = "num::int_opt")]
    side: Option<i64>,
    #[serde(with = "num::dec")]
    p: Decimal,
    #[serde(with = "num::dec")]
    v: Decimal,
    #[serde(default, with = "num::dec_opt")]
    n: Option<Decimal>,
    #[serde(rename = "N", default, with = "num::text_opt")]
    fee_asset: Option<String>,
    #[serde(default, with = "num::int_opt")]
    m: Option<i64>,
    #[serde(rename = "T", with = "num::ms")]
    time: i64,
}

fn spot_fill(data: Value, symbol: String) -> ExchangeResult<Fill> {
    let row: SpotDealPush = serde_json::from_value(data).map_err(unreadable)?;
    let (Some(fill_id), Some(order_id)) = (row.t, row.i) else {
        return Err(unreadable("a fill without ids"));
    };
    let fee = positive(row.n)
        .zip(row.fee_asset)
        .map(|(amount, asset)| Fee { amount, asset });
    Ok(Fill {
        fill_id,
        order_id,
        client_order_id: row.c,
        symbol,
        side: side(row.side)?,
        price: row.p,
        quantity: row.v,
        fee,
        is_maker: row.m.map(|maker| maker == 1),
        ts_us: row.time,
    })
}

/// A JSON message of the futures socket.
#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    channel: String,
    #[serde(default)]
    data: Value,
}

fn read(text: &str) -> ExchangeResult<Message> {
    serde_json::from_str(text).map_err(unreadable)
}

/// Read text until `answer` returns something.
async fn answered(
    socket: &mut WsConnection,
    what: &str,
    mut answer: impl FnMut(&str) -> ExchangeResult<bool>,
) -> ExchangeResult<()> {
    let wait = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            if answer(&text)? {
                return ExchangeResult::Ok(());
            }
        }
    };
    tokio::time::timeout(ANSWER, wait)
        .await
        .map_err(|_| ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer to {what}")))?
}

impl Feed {
    pub fn new(trader: OurbitTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            listen_key: None,
        }
    }

    async fn listen_key_call<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        params: &[(&str, String)],
    ) -> ExchangeResult<T> {
        self.trader
            .api()
            .spot(method, Mode::Read, Access::Signed, LISTEN_KEY, params)
            .await
    }

    async fn open_spot(&mut self) -> ExchangeResult<WsConnection> {
        let key: ListenKey = self.listen_key_call(Method::Post, &[]).await?;
        let config = self.trader.api().config();
        // The listen key is a secret of the account: it is never logged.
        let url = format!(
            "{}?listenKey={}",
            config.ws_url(SPOT_WS),
            tradersdk_core::http::percent_encode(&key.listen_key)
        );
        let settings = WsConfig::new(NAME, url)
            .ping(Ping::Text(PING_EVERY, || r#"{"method":"PING"}"#.to_owned()))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;
        let request = json!({"method": "SUBSCRIPTION", "params": [ORDERS, DEALS]});
        socket.send(request.to_string()).await?;
        answered(&mut socket, "the subscription", |text| {
            let answer: Value = serde_json::from_str(text).map_err(unreadable)?;
            let message = answer["msg"].as_str().unwrap_or_default();
            // A refused channel is answered with code 0 too: the answer names
            // the channels that were taken, so both have to be in it.
            let both = message.contains(ORDERS) && message.contains(DEALS);
            let refused = answer["code"].as_i64().is_some_and(|code| code != 0)
                || message.contains("no subscription success")
                || message.contains("Not Subscribed")
                || (message.contains("@private.") && !both);
            if refused {
                return Err(ExchangeError::new(
                    ErrorKind::PermissionDenied,
                    NAME,
                    format!("account stream: {message}"),
                ));
            }
            Ok(both)
        })
        .await?;
        self.listen_key = Some(key.listen_key);
        Ok(socket)
    }

    async fn open_futures(&mut self) -> ExchangeResult<WsConnection> {
        let api = self.trader.api();
        let config = api.config();
        let credentials = config.require_credentials(NAME)?;
        let settings = WsConfig::new(NAME, config.ws_url(FUTURES_WS))
            .ping(Ping::Text(PING_EVERY, || r#"{"method":"ping"}"#.to_owned()))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;
        let key = credentials.api_key.expose();
        let time = timestamp_ms().to_string();
        let signature =
            crate::api::futures_signature(key, credentials.api_secret.expose(), &time, "");
        let login = json!({
            "method": "login",
            "param": {"apiKey": key, "reqTime": time, "signature": signature},
        });
        socket.send(login.to_string()).await?;
        // Orders and fills are pushed without a subscription.
        answered(&mut socket, "the sign-in", |text| {
            let message = read(text)?;
            let success = message.data.as_str() == Some("success");
            match message.channel.as_str() {
                "rs.login" if success => Ok(true),
                "rs.login" | "rs.error" => Err(ExchangeError::new(
                    ErrorKind::Authentication,
                    NAME,
                    format!("account stream: {}", message.data),
                )),
                _ => Ok(false),
            }
        })
        .await?;
        Ok(socket)
    }

    fn futures_event(&self, message: Message) -> ExchangeResult<Option<AccountEvent>> {
        let names = Names(&self.book);
        Ok(match message.channel.as_str() {
            "push.personal.order" => {
                let row: FuturesOrder = serde_json::from_value(message.data).map_err(unreadable)?;
                Some(AccountEvent::Order(row.order(&names)?))
            }
            "push.personal.order.deal" => {
                let row: FuturesFill = serde_json::from_value(message.data).map_err(unreadable)?;
                Some(AccountEvent::Fill(row.fill(&names)?))
            }
            // Positions, balances and the rest are pushed too.
            _ => None,
        })
    }

    fn spot_events(&self, text: &str, out: &mut FeedOutput) -> ExchangeResult<()> {
        let message: SpotMessage = serde_json::from_str(text).map_err(unreadable)?;
        // Pongs and the balance channel carry no order.
        if message.c != ORDERS && message.c != DEALS {
            return Ok(());
        }
        let symbol = message
            .s
            .map(|native| Names(&self.book).symbol(&native))
            .ok_or_else(|| unreadable("a message without symbol"))?;
        if message.c == ORDERS {
            let order = spot_order(message.d, symbol, message.t)?;
            out.events.extend(order.map(AccountEvent::Order));
        } else {
            out.events
                .push(AccountEvent::Fill(spot_fill(message.d, symbol)?));
        }
        Ok(())
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        config.require_credentials(NAME)?;
        config.choose(NAME, SPOT_WS, None)?;
        self.book = self.trader.instruments().await?;
        match config.market_type {
            MarketType::Spot => self.open_spot().await,
            MarketType::Swap => self.open_futures().await,
        }
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        match frame {
            Frame::Binary(_) => Ok(()),
            Frame::Text(text) => match self.trader.api().config().market_type {
                MarketType::Spot => self.spot_events(&text, out),
                MarketType::Swap => {
                    out.events.extend(self.futures_event(read(&text)?)?);
                    Ok(())
                }
            },
        }
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(match self.listen_key {
            Some(_) => EXTEND_KEY,
            None => NEW_LISTINGS,
        })
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        if let Some(key) = &self.listen_key {
            // A key that cannot be extended is replaced with a new connection.
            let _: Value = self
                .listen_key_call(Method::Put, &[("listenKey", key.clone())])
                .await?;
        }
        // The old list serves until the next time.
        if let Ok(book) = self.trader.instruments().await {
            self.book = book;
        }
        Ok(())
    }
}
