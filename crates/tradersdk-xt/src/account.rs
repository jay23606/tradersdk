//! Orders and fills of the account as they happen.
//!
//! Spot and contracts have a private socket each, opened with a token that a
//! signed request gives. The frames name that token, so they are never logged.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::{Method, Mode};
use tradersdk_core::models::OrderSide;
use tradersdk_core::num;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::{Access, Params};
use crate::config::{FUTURES_PRIVATE_WS, NAME, SPOT_PRIVATE_WS};
use crate::trader::XtTrader;
use crate::wire::*;

/// Contracts close a connection that is silent for 30 seconds, spot for 60.
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE: Duration = Duration::from_secs(45);

/// How long to wait for the answer to the subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A spot token lives two days and a contract listen key eight hours. Asking
/// again extends them, and brings in new listings on the way.
const RENEW_SPOT: Duration = Duration::from_secs(12 * 3_600);
const RENEW_CONTRACTS: Duration = Duration::from_secs(3_600);

pub(crate) struct Feed {
    trader: XtTrader,
    book: Arc<InstrumentBook>,
    /// The token of the open connection.
    token: String,
}

fn unreadable(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {what}"))
}

fn read<T: DeserializeOwned>(data: Value) -> ExchangeResult<T> {
    serde_json::from_value(data).map_err(unreadable)
}

fn present(value: Option<Decimal>) -> Option<Decimal> {
    value.filter(|value| *value > Decimal::ZERO)
}

#[derive(Deserialize)]
struct SpotOrderPush {
    s: String,
    #[serde(with = "num::text")]
    i: String,
    #[serde(default, with = "num::text_opt")]
    ci: Option<String>,
    st: String,
    sd: String,
    #[serde(default)]
    tp: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    oq: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    oqq: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    eq: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    p: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    ap: Option<Decimal>,
    #[serde(default, with = "num::ms_opt")]
    t: Option<i64>,
    #[serde(default, with = "num::ms_opt")]
    ct: Option<i64>,
}

impl SpotOrderPush {
    fn order(self, names: &Names) -> ExchangeResult<Order> {
        let mut order = Order::new(
            self.i,
            names.symbol(&self.s),
            side(&self.sd)?,
            status(&self.st),
            self.st.clone(),
        );
        order.client_order_id = self.ci;
        order.order_type = self.tp.as_deref().and_then(order_type);
        order.price = present(self.p);
        order.quantity = present(self.oq);
        order.quote_quantity = present(self.oqq);
        order.filled = self.eq.unwrap_or_default();
        order.avg_price = present(self.ap);
        order.created_us = self.ct;
        order.updated_us = self.t.or(self.ct);
        Ok(order)
    }
}

#[derive(Deserialize)]
struct SpotFillPush {
    s: String,
    #[serde(with = "num::text")]
    i: String,
    #[serde(with = "num::text")]
    oi: String,
    #[serde(with = "num::dec")]
    p: Decimal,
    #[serde(with = "num::dec")]
    q: Decimal,
    #[serde(with = "num::ms")]
    t: i64,
    /// The buyer of this trade was the maker.
    b: bool,
    /// The part of this account: 1 took, 2 made.
    tm: u8,
}

impl SpotFillPush {
    fn fill(self, names: &Names) -> ExchangeResult<Fill> {
        let maker = match self.tm {
            1 => false,
            2 => true,
            other => return Err(unreadable(format!("unknown role {other}"))),
        };
        // The buyer made and so did this account, or neither: it bought.
        let side = match self.b == maker {
            true => OrderSide::Buy,
            false => OrderSide::Sell,
        };
        Ok(Fill {
            fill_id: self.i,
            order_id: self.oi,
            client_order_id: None,
            symbol: names.symbol(&self.s),
            side,
            price: self.p,
            quantity: self.q,
            fee: None,
            is_maker: Some(maker),
            ts_us: self.t,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ContractFillPush {
    symbol: String,
    #[serde(with = "num::text")]
    order_id: String,
    #[serde(default, with = "num::text_opt")]
    client_order_id: Option<String>,
    #[serde(default, with = "num::text_opt")]
    exec_id: Option<String>,
    order_side: String,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    quantity: Decimal,
    #[serde(default, with = "num::dec_opt")]
    fee: Option<Decimal>,
    #[serde(default)]
    is_maker: Option<bool>,
    #[serde(with = "num::ms")]
    timestamp: i64,
}

impl ContractFillPush {
    fn fill(self, names: &Names) -> ExchangeResult<Fill> {
        let Some(instrument) = names.find(&self.symbol) else {
            return Err(unreadable(format!("no contract size for {}", self.symbol)));
        };
        // The message has no trade id, so one is made of what names the trade.
        let fill_id = self.exec_id.unwrap_or_else(|| {
            format!(
                "{}-{}-{}-{}",
                self.order_id,
                self.timestamp / 1000,
                num::plain(self.price),
                num::plain(self.quantity)
            )
        });
        // The fee of a USDT margined contract is paid in its settle coin.
        let fee = self
            .fee
            .filter(|fee| !fee.is_zero())
            .zip(instrument.settle.clone())
            .map(|(amount, asset)| Fee { amount, asset });
        Ok(Fill {
            fill_id,
            order_id: self.order_id,
            client_order_id: self.client_order_id,
            symbol: instrument.symbol.clone(),
            side: side(&self.order_side)?,
            price: self.price,
            quantity: instrument.from_contracts(self.quantity),
            fee,
            is_maker: self.is_maker,
            ts_us: self.timestamp,
        })
    }
}

impl Feed {
    pub fn new(trader: XtTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            token: String::new(),
        }
    }

    async fn token(&self) -> ExchangeResult<String> {
        let api = self.trader.api();
        if !self.trader.is_spot() {
            return api
                .futures(
                    Method::Get,
                    Mode::Read,
                    Access::Signed,
                    "/future/user/v1/user/listen-key",
                    Params::default(),
                )
                .await;
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Token {
            access_token: String,
        }
        // One request in ten seconds is allowed, so it is not repeated.
        let token: Token = api
            .spot(
                Method::Post,
                Mode::Write,
                Access::Signed,
                "/v4/ws-token",
                Params::default(),
            )
            .await?;
        Ok(token.access_token)
    }

    fn subscription(&self, token: &str) -> String {
        match self.trader.is_spot() {
            true => json!({
                "method": "subscribe",
                "params": ["order", "trade"],
                "listenKey": token,
                "id": "1",
            }),
            false => json!({
                "method": "SUBSCRIBE",
                "params": [format!("order@{token}"), format!("trade@{token}")],
                "id": "1",
            }),
        }
        .to_string()
    }

    /// Wait until XT confirms the subscription.
    async fn confirmed(socket: &mut WsConnection) -> ExchangeResult<()> {
        let wait = async {
            loop {
                let Frame::Text(text) = socket.next().await? else {
                    continue;
                };
                let Ok(answer) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                let Some(code) = answer["code"].as_i64() else {
                    continue;
                };
                if code == 0 {
                    return Ok(());
                }
                let reason = answer["msg"].as_str().unwrap_or_default();
                return Err(ExchangeError::new(
                    ErrorKind::Authentication,
                    NAME,
                    format!("account stream refused with code {code}: {reason}"),
                )
                .with_code(code.to_string()));
            }
        };
        tokio::time::timeout(ANSWER, wait).await.map_err(|_| {
            ExchangeError::new(ErrorKind::Timeout, NAME, "no answer to the subscription")
        })?
    }

    fn event(&self, topic: &str, data: Value) -> ExchangeResult<Option<AccountEvent>> {
        let names = Names(&self.book);
        Ok(match (topic, self.trader.is_spot()) {
            ("order", true) => Some(AccountEvent::Order(
                read::<SpotOrderPush>(data)?.order(&names)?,
            )),
            ("order", false) => Some(AccountEvent::Order(
                read::<ContractOrder>(data)?.order(&names)?,
            )),
            ("trade", true) => Some(AccountEvent::Fill(
                read::<SpotFillPush>(data)?.fill(&names)?,
            )),
            ("trade", false) => Some(AccountEvent::Fill(
                read::<ContractFillPush>(data)?.fill(&names)?,
            )),
            _ => None,
        })
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        config.require_credentials(NAME)?;
        config.choose(NAME, SPOT_PRIVATE_WS, None)?;
        self.book = self.trader.instruments().await?;
        let token = self.token().await?;
        let ping = Ping::Text(PING_EVERY, || "ping".to_owned());
        let settings = match self.trader.is_spot() {
            true => WsConfig::new(NAME, config.ws_url(SPOT_PRIVATE_WS)),
            false => WsConfig::new(NAME, config.ws_url(FUTURES_PRIVATE_WS)).compressed(),
        };
        let mut socket = WsConnection::connect(settings.ping(ping).idle_timeout(SILENCE)).await?;
        socket.send(self.subscription(&token)).await?;
        Self::confirmed(&mut socket).await?;
        self.token = token;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        if text == "pong" {
            return Ok(());
        }
        // A token that stopped working is replaced with a new connection.
        if text.contains("invalid_listen") {
            return Err(ExchangeError::new(
                ErrorKind::Authentication,
                NAME,
                "account stream: the listen key is no longer valid",
            ));
        }
        let mut message: Value =
            serde_json::from_str(&text).map_err(|_| unreadable("a message that is not JSON"))?;
        if message["code"].as_i64().is_some_and(|code| code != 0) {
            return Err(ExchangeError::new(
                ErrorKind::Authentication,
                NAME,
                "account stream: the subscription ended",
            ));
        }
        let data = message["data"].take();
        let topic = message["topic"].as_str().unwrap_or_default();
        out.events.extend(self.event(topic, data)?);
        Ok(())
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(match self.trader.is_spot() {
            true => RENEW_SPOT,
            false => RENEW_CONTRACTS,
        })
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        let token = self.token().await?;
        // Asking extends a spot token. A new contract key replaces the old
        // one, so the socket has to be opened again.
        if !self.trader.is_spot() && token != self.token {
            return Err(ExchangeError::new(
                ErrorKind::Unavailable,
                NAME,
                "account stream: the listen key changed",
            ));
        }
        // The old list serves until the next time.
        if let Ok(book) = self.trader.instruments().await {
            self.book = book;
        }
        Ok(())
    }
}
