//! Orders and fills of the account as they happen.
//!
//! Spot sends protobuf to a connection opened with a listen key, futures send
//! JSON after a sign-in on the socket.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use prost::Message as _;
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
use crate::proto;
use crate::trader::MexcTrader;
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
const CHANNELS: [&str; 2] = [
    "spot@private.orders.v3.api.pb",
    "spot@private.deals.v3.api.pb",
];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListenKey {
    listen_key: String,
}

pub(crate) struct Feed {
    trader: MexcTrader,
    book: Arc<InstrumentBook>,
    /// The listen key of the open spot connection.
    listen_key: Option<String>,
}

fn unreadable(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {what}"))
}

/// An empty or zero string means the field is not there.
fn decimal(text: &str) -> ExchangeResult<Option<Decimal>> {
    if text.is_empty() {
        return Ok(None);
    }
    let value = num::parse_decimal(text).ok_or_else(|| unreadable(format!("number {text:?}")))?;
    Ok((!value.is_zero()).then_some(value))
}

fn side(code: i32) -> ExchangeResult<OrderSide> {
    match code {
        1 => Ok(OrderSide::Buy),
        2 => Ok(OrderSide::Sell),
        other => Err(unreadable(format!("side {other}"))),
    }
}

fn text(value: String) -> Option<String> {
    Some(value).filter(|value| !value.is_empty())
}

fn spot_order(
    row: proto::PrivateOrder,
    symbol: String,
    sent_us: Option<i64>,
) -> ExchangeResult<Order> {
    let status = match row.status {
        1 => OrderStatus::New,
        2 => OrderStatus::Filled,
        3 => OrderStatus::PartiallyFilled,
        4 | 5 => OrderStatus::Cancelled,
        _ => OrderStatus::Unknown,
    };
    if row.id.is_empty() {
        return Err(unreadable("an order without id"));
    }
    let mut order = Order::new(
        row.id,
        symbol,
        side(row.side)?,
        status,
        row.status.to_string(),
    );
    let (order_type, time_in_force) = match row.order_type {
        1 => (Some(OrderType::Limit), Some(TimeInForce::GTC)),
        2 => (Some(OrderType::Limit), Some(TimeInForce::PostOnly)),
        3 => (Some(OrderType::Limit), Some(TimeInForce::IOC)),
        4 => (Some(OrderType::Limit), Some(TimeInForce::FOK)),
        5 => (Some(OrderType::Market), None),
        _ => (None, None),
    };
    order.order_type = order_type;
    order.time_in_force = time_in_force;
    order.client_order_id = text(row.client_id);
    if order_type != Some(OrderType::Market) {
        order.price = decimal(&row.price)?;
    }
    order.quantity = decimal(&row.quantity)?;
    if order.quantity.is_none() {
        order.quote_quantity = decimal(&row.amount)?;
    }
    order.filled = decimal(&row.cumulative_quantity)?.unwrap_or_default();
    order.avg_price = decimal(&row.avg_price)?;
    order.created_us = (row.create_time > 0).then(|| row.create_time * 1000);
    order.updated_us = sent_us;
    Ok(order)
}

fn spot_fill(row: proto::PrivateDeal, symbol: String) -> ExchangeResult<Fill> {
    let needed = |field: &str, what| {
        decimal(field)?.ok_or_else(|| unreadable(format!("a fill without {what}")))
    };
    if row.trade_id.is_empty() || row.order_id.is_empty() {
        return Err(unreadable("a fill without ids"));
    }
    let fee = decimal(&row.fee_amount)?
        .zip(text(row.fee_currency))
        .map(|(amount, asset)| Fee { amount, asset });
    Ok(Fill {
        price: needed(&row.price, "price")?,
        quantity: needed(&row.quantity, "size")?,
        fill_id: row.trade_id,
        order_id: row.order_id,
        client_order_id: text(row.client_order_id),
        symbol,
        side: side(row.side)?,
        fee,
        is_maker: Some(row.is_maker),
        ts_us: row.time * 1000,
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
    pub fn new(trader: MexcTrader) -> Self {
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
        let request = json!({"method": "SUBSCRIPTION", "params": CHANNELS});
        socket.send(request.to_string()).await?;
        answered(&mut socket, "the subscription", |text| {
            let answer: Value = serde_json::from_str(text).map_err(unreadable)?;
            let message = answer["msg"].as_str().unwrap_or_default();
            // A refused channel is named in an answer that has code 0 too.
            if answer["code"].as_i64().is_some_and(|code| code != 0)
                || message.contains("Not Subscribed")
            {
                return Err(ExchangeError::new(
                    ErrorKind::PermissionDenied,
                    NAME,
                    format!("account stream: {message}"),
                ));
            }
            Ok(message.contains("private."))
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

    fn spot_events(&self, bytes: &[u8], out: &mut FeedOutput) -> ExchangeResult<()> {
        let message = proto::Wrapper::decode(bytes).map_err(unreadable)?;
        if message.order.is_none() && message.deal.is_none() {
            return Ok(());
        }
        let symbol = message
            .symbol
            .map(|native| Names(&self.book).symbol(&native))
            .ok_or_else(|| unreadable("a message without symbol"))?;
        let sent_us = message.send_time.map(|ms| ms * 1000);
        if let Some(row) = message.order {
            out.events
                .push(AccountEvent::Order(spot_order(row, symbol, sent_us)?));
        } else if let Some(row) = message.deal {
            out.events.push(AccountEvent::Fill(spot_fill(row, symbol)?));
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
            Frame::Binary(bytes) => self.spot_events(&bytes, out),
            Frame::Text(text) if self.trader.api().config().market_type == MarketType::Swap => {
                out.events.extend(self.futures_event(read(&text)?)?);
                Ok(())
            }
            Frame::Text(_) => Ok(()),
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
