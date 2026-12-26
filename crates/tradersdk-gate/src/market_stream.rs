//! Public trades and order books as they happen.

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tracing::warn;
use tradersdk_core::exchange::{Exchange, ExchangeConfig, Instrument};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    OrderbookLevel, PublicTrade, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::account::ping;
use crate::config::{futures_ws, ping_channel, spot_ws, NAME, ROOT};
use crate::trader::{settle_of, GateTrader};
use crate::wire::Traded;

const PING_EVERY: Duration = Duration::from_secs(10);
const SILENCE: Duration = Duration::from_secs(30);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// Gate's code for a failure of its own.
const SERVER_ERROR: i64 = 3;

/// Public trades and order books of Gate.
///
/// Events carry the symbol as Gate writes it, `BTC_USDT`. Sizes are coins, of
/// inverse contracts US dollars. The stream connects again by itself, and asks
/// for a new order book when updates are missing. It ends when the reader has
/// gone, and when Gate refuses a subscription: the reason is in the log.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    config: ExchangeConfig,
    ws_url: Option<String>,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(market_type: MarketType) -> Self {
        Self::with_config(ExchangeConfig::new(market_type))
    }

    /// The stream with these settings. Credentials are not needed. A clone of
    /// the config of a trader shares its list of instruments.
    pub fn with_config(config: ExchangeConfig) -> Self {
        Self {
            config,
            ws_url: None,
            silence: SILENCE,
        }
    }

    /// Use the test network.
    pub fn testnet(mut self, testnet: bool) -> Self {
        self.config = self.config.testnet(testnet);
        self
    }

    /// Connect to another server.
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_url = Some(url.into());
        self
    }

    /// Read the instruments from another server, for example
    /// `http://127.0.0.1:8080/api/v4`.
    pub fn with_rest_api_url(mut self, url: impl Into<String>) -> Self {
        let url = url.into();
        let url = url.trim_end_matches('/');
        self.config = self.config.http_host(url.strip_suffix(ROOT).unwrap_or(url));
        self
    }

    /// One connection for each websocket that the symbols need.
    async fn connections(&self, subscription: &MarketDataSubscription) -> Result<Vec<Stream>> {
        let ExchangeConfig {
            market_type,
            testnet,
            ..
        } = self.config;
        let trader = GateTrader::with_config(self.config.clone())?;
        let mut groups: BTreeMap<String, Vec<Arc<Instrument>>> = BTreeMap::new();
        // Gate accepts a book of an unknown contract and then says nothing.
        for symbol in &subscription.symbols {
            let instrument = trader.instrument(symbol).await?;
            let settle = match market_type {
                MarketType::Spot => String::new(),
                MarketType::Swap => settle_of(&instrument),
            };
            groups.entry(settle).or_default().push(instrument);
        }
        let mut streams = Vec::new();
        for (settle, instruments) in groups {
            let url = match &self.ws_url {
                Some(url) => url.clone(),
                None => self.config.ws_url(match market_type {
                    MarketType::Spot => spot_ws(testnet),
                    MarketType::Swap => futures_ws(&settle, testnet).ok_or_else(|| {
                        anyhow::anyhow!("gate has no test stream of {settle} contracts")
                    })?,
                }),
            };
            streams.push(Stream {
                market: market_type,
                url,
                silence: self.silence,
                instruments: instruments
                    .into_iter()
                    .map(|instrument| (instrument.native.clone(), instrument))
                    .collect(),
                trades: subscription.trades,
                depth: subscription.book.then(|| depth(subscription.book_depth)),
                connected_before: false,
            });
        }
        Ok(streams)
    }
}

/// Gate streams 50 levels every 20 ms and 400 every 100 ms.
fn depth(wanted: Option<u32>) -> u32 {
    match wanted {
        Some(depth) if depth > 50 => 400,
        _ => 50,
    }
}

#[async_trait]
impl MarketDataStream for MarketStreamService {
    fn exchange_name(&self) -> &str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.config.market_type
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let streams = self.connections(&subscription).await?;
        let (output, events) = mpsc::channel(buffer.max(1));
        let handle = tokio::spawn(async move {
            let mut running = JoinSet::new();
            for stream in streams {
                running.spawn(stream.run(output.clone()));
            }
            // Dropping the set stops the other connections.
            tokio::select! {
                () = output.closed() => {}
                _ = running.join_next() => {}
            }
        });
        Ok((events, handle))
    }
}

/// Why a connection is over.
enum End {
    /// The reader has gone.
    Gone,
    /// To be opened again.
    Lost(String),
    /// Gate does not accept a subscription.
    Refused(String),
}

#[derive(Deserialize)]
struct Message {
    id: Option<u64>,
    #[serde(default)]
    channel: String,
    #[serde(default)]
    event: String,
    error: Option<Value>,
    #[serde(default)]
    result: Value,
}

/// An order book: all of it, or what changed.
#[derive(Deserialize)]
struct Book {
    /// `ob.BTC_USDT.50`
    s: String,
    #[serde(default)]
    full: bool,
    t: Option<i64>,
    /// The first update in a change.
    #[serde(rename = "U")]
    first: Option<u64>,
    /// The last update.
    u: u64,
    #[serde(default, rename = "b")]
    bids: Vec<(Decimal, Decimal)>,
    #[serde(default, rename = "a")]
    asks: Vec<(Decimal, Decimal)>,
}

struct Stream {
    market: MarketType,
    url: String,
    silence: Duration,
    /// By the name Gate gives them.
    instruments: HashMap<String, Arc<Instrument>>,
    trades: bool,
    depth: Option<u32>,
    connected_before: bool,
}

/// What one connection knows.
#[derive(Default)]
struct Session {
    /// The last request.
    requests: u64,
    /// Subscriptions without an answer yet, and when they are given up.
    asked: HashMap<u64, Instant>,
    /// The last update of each order book. A book without one waits for a
    /// snapshot.
    books: HashMap<String, u64>,
}

impl Stream {
    fn channel(&self, what: &str) -> String {
        match self.market {
            MarketType::Spot => format!("spot.{what}"),
            MarketType::Swap => format!("futures.{what}"),
        }
    }

    fn book_name(&self, native: &str) -> String {
        format!("ob.{native}.{}", self.depth.unwrap_or(50))
    }

    async fn run(mut self, output: mpsc::Sender<MarketDataEvent>) {
        let mut pauses = Backoff::default();
        loop {
            let started = Instant::now();
            let Err(end) = self.attempt(&output).await;
            match end {
                End::Gone => return,
                End::Refused(reason) => {
                    tracing::error!("gate: the market stream ends, {reason}");
                    return;
                }
                End::Lost(reason) => warn!("gate: market stream lost: {reason}"),
            }
            if started.elapsed() >= STABLE {
                pauses = Backoff::default();
            }
            tokio::time::sleep(pauses.next_pause()).await;
        }
    }

    /// Connect and read until the connection is over.
    async fn attempt(&mut self, output: &mpsc::Sender<MarketDataEvent>) -> Result<Infallible, End> {
        let ping_text: fn() -> String = match ping_channel(self.market) {
            "spot.ping" => || ping("spot.ping"),
            _ => || ping("futures.ping"),
        };
        let config = WsConfig::new(NAME, &self.url)
            .ping(Ping::Text(PING_EVERY, ping_text))
            .idle_timeout(self.silence);
        let mut socket = WsConnection::connect(config).await.map_err(lost)?;
        let mut session = Session::default();
        let natives: Vec<String> = self.instruments.keys().cloned().collect();
        if self.trades {
            let channel = self.channel("trades");
            self.send(&mut socket, &mut session, &channel, "subscribe", &natives)
                .await?;
        }
        if self.depth.is_some() {
            let channel = self.channel("obu");
            for native in &natives {
                let name = [self.book_name(native)];
                self.send(&mut socket, &mut session, &channel, "subscribe", &name)
                    .await?;
            }
        }
        if self.connected_before {
            let event = MarketDataEvent::Reconnected {
                exchange: NAME.into(),
                ts_local_ns: now_ns(),
            };
            deliver(output, event).await?;
        }
        self.connected_before = true;
        loop {
            let frame = match session.asked.values().min() {
                None => socket.next().await,
                Some(until) => tokio::time::timeout_at(*until, socket.next())
                    .await
                    .map_err(|_| End::Lost("no answer to a subscription".into()))?,
            };
            let local_ns = now_ns();
            let Frame::Text(text) = frame.map_err(lost)? else {
                continue;
            };
            let Ok(message) = serde_json::from_str::<Message>(&text) else {
                warn!("gate: a message of the market stream cannot be read");
                continue;
            };
            match message.event.as_str() {
                "subscribe" => {
                    if let Some(id) = message.id {
                        session.asked.remove(&id);
                    }
                    if let Some(error) = message.error {
                        let reason = format!("{}: {error}", message.channel);
                        return Err(match error["code"].as_i64() {
                            Some(SERVER_ERROR) => End::Lost(reason),
                            _ => End::Refused(reason),
                        });
                    }
                }
                "update" if message.channel == self.channel("trades") => {
                    self.on_trades(message.result, local_ns, output).await?;
                }
                "update" if message.channel == self.channel("obu") => {
                    if let Some(native) = self
                        .on_book(message.result, &mut session, local_ns, output)
                        .await?
                    {
                        let channel = self.channel("obu");
                        let name = [self.book_name(&native)];
                        for event in ["unsubscribe", "subscribe"] {
                            self.send(&mut socket, &mut session, &channel, event, &name)
                                .await?;
                        }
                    }
                }
                _ => {}
            }
        }
    }

    async fn send(
        &self,
        socket: &mut WsConnection,
        session: &mut Session,
        channel: &str,
        event: &str,
        payload: &[String],
    ) -> Result<(), End> {
        session.requests += 1;
        let request = json!({
            "time": now_ns() / 1_000_000_000,
            "id": session.requests,
            "channel": channel,
            "event": event,
            "payload": payload,
        });
        socket.send(request.to_string()).await.map_err(lost)?;
        if event == "subscribe" {
            session
                .asked
                .insert(session.requests, Instant::now() + ANSWER);
        }
        Ok(())
    }

    /// One trade on the spot market, a list of them on the contract market.
    async fn on_trades(
        &self,
        result: Value,
        local_ns: i64,
        output: &mpsc::Sender<MarketDataEvent>,
    ) -> Result<(), End> {
        let rows = match result {
            Value::Array(rows) => rows,
            row => vec![row],
        };
        for row in rows {
            let native = row["contract"]
                .as_str()
                .or_else(|| row["currency_pair"].as_str());
            let Some(instrument) = native.and_then(|native| self.instruments.get(native)) else {
                continue;
            };
            let trade = serde_json::from_value::<Traded>(row).ok().and_then(|row| {
                let id = row.id.clone();
                row.trade(instrument).ok().map(|trade| (id, trade))
            });
            let Some((trade_id, trade)) = trade else {
                warn!("gate: a trade that cannot be read");
                continue;
            };
            let event = MarketDataEvent::Trade(PublicTrade {
                exchange: NAME.into(),
                symbol: instrument.native.clone(),
                trade_id: trade_id.unwrap_or_default(),
                price: float(trade.price),
                quantity: float(trade.quantity),
                taker_side: match trade.side {
                    tradersdk_core::exchange::OrderSide::Buy => TakerSide::Buy,
                    tradersdk_core::exchange::OrderSide::Sell => TakerSide::Sell,
                },
                ts_exchange_ms: trade.ts_us / 1_000,
                ts_local_ns: local_ns,
            });
            deliver(output, event).await?;
        }
        Ok(())
    }

    /// The name of a book that has lost updates and has to be asked again.
    async fn on_book(
        &self,
        result: Value,
        session: &mut Session,
        local_ns: i64,
        output: &mpsc::Sender<MarketDataEvent>,
    ) -> Result<Option<String>, End> {
        let book: Book = serde_json::from_value(result)
            .map_err(|error| End::Lost(format!("an order book cannot be read: {error}")))?;
        let native = book
            .s
            .strip_prefix("ob.")
            .and_then(|name| name.rsplit_once('.'))
            .map(|(native, _)| native)
            .unwrap_or_default();
        let Some(instrument) = self.instruments.get(native) else {
            return Ok(None);
        };
        let symbol = instrument.native.clone();
        if !book.full {
            let Some(last) = session.books.get(&symbol).copied() else {
                return Ok(None);
            };
            let first = book.first.unwrap_or_default();
            if first != last + 1 {
                session.books.remove(&symbol);
                let gap = MarketDataEvent::Gap {
                    exchange: NAME.into(),
                    symbol: symbol.clone(),
                    expected: Some(last + 1),
                    got: Some(first),
                };
                deliver(output, gap).await?;
                return Ok(Some(symbol));
            }
        }
        session.books.insert(symbol.clone(), book.u);
        let levels = |levels: Vec<(Decimal, Decimal)>| {
            levels
                .into_iter()
                .map(|(price, size)| {
                    let quantity = match self.market {
                        MarketType::Spot => size,
                        MarketType::Swap => instrument.from_contracts(size),
                    };
                    OrderbookLevel::new(float(price), float(quantity))
                })
                .collect()
        };
        let update = MarketDataEvent::Book(BookUpdate {
            exchange: NAME.into(),
            symbol,
            kind: match book.full {
                true => BookUpdateKind::Snapshot,
                false => BookUpdateKind::Delta,
            },
            bids: levels(book.bids),
            asks: levels(book.asks),
            first_seq: Some(book.first.unwrap_or(book.u)),
            last_seq: Some(book.u),
            prev_seq: None,
            ts_exchange_ms: book.t.unwrap_or_default(),
            ts_local_ns: local_ns,
        });
        deliver(output, update).await?;
        Ok(None)
    }
}

/// The events of all exchanges carry floating point numbers.
fn float(value: Decimal) -> f64 {
    value.to_f64().unwrap_or_default()
}

fn lost(error: tradersdk_core::exchange::ExchangeError) -> End {
    End::Lost(error.to_string())
}

async fn deliver(
    output: &mpsc::Sender<MarketDataEvent>,
    event: MarketDataEvent,
) -> Result<(), End> {
    output.send(event).await.map_err(|_| End::Gone)
}

#[cfg(test)]
mod tests;
