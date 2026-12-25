//! Public trades and order books as they happen.
//!
//! Phemex numbers the messages of all symbols with one counter, so a lost
//! update cannot be seen from the numbers. The stream keeps each book and asks
//! for a new one when an update is older than the one before or when the book
//! crosses itself. A lost update that leaves the book uncrossed stays until the
//! next snapshot, which USDT and USDC contracts send every minute for the full
//! book.

use std::collections::HashMap;
use std::convert::Infallible;
use std::time::Duration;

use anyhow::{bail, Result};
use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::warn;
use tradersdk_core::exchange::{Exchange, ExchangeConfig, ExchangeResult};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, LocalBook, MarketDataEvent, MarketDataSubscription,
    MarketType, OrderbookLevel, PublicTrade, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::config::{NAME, PING, PING_EVERY, SILENCE, WS, WS_TEST};
use crate::trader::PhemexTrader;
use crate::wire::{kind_of, Kind};

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// Most subscriptions on one connection.
const SUBSCRIPTIONS: usize = 20;

/// Depths of the shallow order book stream.
const DEPTHS: [u32; 4] = [1, 5, 10, 30];

/// Public trades and order books of Phemex.
///
/// Symbols in the events are the names of Phemex, and sizes are in the base
/// coin, or in the quote currency for inverse contracts.
///
/// The order book of USDT and USDC contracts is the full one, or up to 30
/// levels when `book_depth` asks for no more. Spot and inverse books have 30
/// levels at most: the full stream of those does not stay consistent. The
/// updates of inverse books leave out some orders of a few contracts that a
/// fresh snapshot lists.
///
/// The stream connects again by itself. It ends when the reader has gone, and
/// when Phemex refuses a subscription: the reason is in the log. One stream
/// holds 20 subscriptions, so 10 symbols with trades and books.
#[derive(Clone)]
pub struct MarketStreamService {
    trader: PhemexTrader,
    url: String,
    silence: Duration,
}

impl MarketStreamService {
    /// # Panics
    ///
    /// When the TLS library cannot start.
    #[must_use]
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        let config = ExchangeConfig::new(market_type).testnet(testnet);
        Self::with_config(config).expect("the HTTP client starts")
    }

    /// The stream with these settings. Credentials are not needed. A clone of
    /// the config of a trader shares its list of instruments.
    ///
    /// # Errors
    ///
    /// The TLS library cannot start.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        let url = if config.testnet { WS_TEST } else { WS };
        Ok(Self {
            url: config.ws_url(url),
            trader: PhemexTrader::with_config(config)?,
            silence: SILENCE,
        })
    }

    /// Connect to another server.
    #[must_use]
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.url = url.into();
        self
    }

    /// Ask another server for the list of instruments.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start.
    #[must_use]
    pub fn with_http_url(mut self, url: impl Into<String>) -> Self {
        let config: ExchangeConfig = self.trader.api().config().clone().http_host(url);
        self.trader = PhemexTrader::with_config(config).expect("the HTTP client starts");
        self
    }

    /// Take a connection as dead after this long without a message.
    #[must_use]
    pub fn with_silence(mut self, silence: Duration) -> Self {
        self.silence = silence;
        self
    }

    pub fn get_ws_url(&self) -> &str {
        &self.url
    }
}

#[async_trait]
impl MarketDataStream for MarketStreamService {
    fn exchange_name(&self) -> &str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.trader.market_type()
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let mut channels = Vec::new();
        let mut instruments = HashMap::new();
        for symbol in &subscription.symbols {
            let (instrument, meta) = self.trader.found(symbol).await?;
            let kind = kind_of(&instrument);
            let unit = Unit {
                kind,
                price: 10f64.powi(meta.price_scale as i32),
                base: 10f64.powi(meta.base_scale as i32),
                contract: instrument.contract_size.to_string().parse()?,
            };
            let native = instrument.native.clone();
            if subscription.trades {
                channels.push(Channel::trades(kind, &native));
            }
            if subscription.book {
                channels.push(Channel::book(kind, &native, subscription.book_depth));
            }
            instruments.insert(native, unit);
        }
        if channels.len() > SUBSCRIPTIONS {
            bail!("phemex allows {SUBSCRIPTIONS} subscriptions on a connection");
        }
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let reader = tx.clone();
        let stream = Stream {
            url: self.url.clone(),
            silence: self.silence,
            channels,
            instruments,
            output: tx,
            connected_before: false,
            requests: 0,
        };
        let task = tokio::spawn(async move {
            tokio::select! {
                () = reader.closed() => {}
                () = stream.run() => {}
            }
        });
        Ok((rx, task))
    }
}

/// How the numbers of one instrument count.
#[derive(Clone, Copy)]
struct Unit {
    kind: Kind,
    price: f64,
    base: f64,
    contract: f64,
}

#[derive(Debug, Clone)]
struct Channel {
    topic: &'static str,
    params: Value,
    symbol: String,
}

impl Channel {
    fn trades(kind: Kind, symbol: &str) -> Self {
        Self {
            topic: match kind {
                Kind::Linear => "trade_p",
                _ => "trade",
            },
            params: json!([symbol]),
            symbol: symbol.to_owned(),
        }
    }

    fn book(kind: Kind, symbol: &str, depth: Option<u32>) -> Self {
        let deepest = DEPTHS[DEPTHS.len() - 1];
        let params = match (kind, depth) {
            (Kind::Linear, None) => json!([symbol, true]),
            (Kind::Linear, Some(depth)) if depth > deepest => json!([symbol, true]),
            (_, depth) => {
                let wanted = depth.unwrap_or(deepest);
                let depth = DEPTHS.into_iter().find(|depth| *depth >= wanted);
                json!([symbol, false, depth.unwrap_or(deepest)])
            }
        };
        Self {
            topic: match kind {
                Kind::Linear => "orderbook_p",
                _ => "orderbook",
            },
            params,
            symbol: symbol.to_owned(),
        }
    }
}

/// The reader has gone.
struct Gone;

/// Why a connection is over.
enum End {
    Gone,
    Lost,
    /// Phemex does not accept a subscription.
    Refused(String),
}

impl From<Gone> for End {
    fn from(_: Gone) -> Self {
        Self::Gone
    }
}

/// A book as far as it has been passed on.
#[derive(Default)]
struct Book {
    local: LocalBook,
    sequence: Option<u64>,
}

struct Stream {
    url: String,
    silence: Duration,
    channels: Vec<Channel>,
    instruments: HashMap<String, Unit>,
    output: mpsc::Sender<MarketDataEvent>,
    connected_before: bool,
    requests: u64,
}

/// Requests without an answer yet.
struct Asked {
    ids: Vec<u64>,
    until: Instant,
}

impl Stream {
    async fn run(mut self) {
        let mut pauses = Backoff::default();
        loop {
            let started = Instant::now();
            let Err(end) = self.attempt().await;
            match end {
                End::Gone => return,
                End::Refused(reason) => {
                    tracing::error!("phemex: the market stream ends, {reason}");
                    return;
                }
                End::Lost => {}
            }
            if started.elapsed() >= STABLE {
                pauses = Backoff::default();
            }
            tokio::time::sleep(pauses.next_pause()).await;
        }
    }

    async fn request(
        &mut self,
        socket: &mut WsConnection,
        method: String,
        params: &Value,
    ) -> Result<u64, End> {
        self.requests += 1;
        let request = json!({"method": method, "params": params, "id": self.requests});
        let sent = socket.send(request.to_string()).await;
        sent.map_err(|_| End::Lost)?;
        Ok(self.requests)
    }

    async fn send(&self, event: MarketDataEvent) -> Result<(), Gone> {
        self.output.send(event).await.map_err(|_| Gone)
    }

    /// Connect and read until the connection is over.
    async fn attempt(&mut self) -> Result<Infallible, End> {
        let config = WsConfig::new(NAME, &self.url)
            .ping(Ping::Text(PING_EVERY, || PING.to_owned()))
            .idle_timeout(self.silence);
        let mut socket = WsConnection::connect(config).await.map_err(|error| {
            warn!("phemex: no market stream: {error}");
            End::Lost
        })?;
        let mut asked = Asked {
            ids: Vec::new(),
            until: Instant::now() + ANSWER,
        };
        for channel in self.channels.clone() {
            let method = format!("{}.subscribe", channel.topic);
            let id = self.request(&mut socket, method, &channel.params).await?;
            asked.ids.push(id);
        }
        if self.connected_before {
            self.send(MarketDataEvent::Reconnected {
                exchange: NAME.into(),
                ts_local_ns: now_ns(),
            })
            .await?;
        }
        self.connected_before = true;
        let mut books: HashMap<String, Book> = HashMap::new();
        let mut repairing = false;
        loop {
            let frame = match asked.ids.is_empty() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(asked.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("phemex: no answer to a subscription, connecting again");
                        return Err(End::Lost);
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("phemex: market stream lost: {error}");
                    return Err(End::Lost);
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                warn!("phemex: a message of the market stream is not JSON");
                continue;
            };
            if let Some(id) = message["id"].as_u64() {
                // Pings have the id 0.
                if let Some(at) = asked.ids.iter().position(|asked| *asked == id) {
                    asked.ids.swap_remove(at);
                    if !message["error"].is_null() {
                        let reason = message["error"]["message"].as_str().unwrap_or("no reason");
                        if repairing {
                            // The subscription was good before: start over.
                            warn!("phemex: a book is not sent again, connecting again: {reason}");
                            return Err(End::Lost);
                        }
                        return Err(End::Refused(format!("a subscription is refused: {reason}")));
                    }
                }
                continue;
            }
            let Some(symbol) = message["symbol"].as_str() else {
                continue;
            };
            let Some(unit) = self.instruments.get(symbol).copied() else {
                continue;
            };
            let trades = match unit.kind {
                Kind::Linear => &message["trades_p"],
                _ => &message["trades"],
            };
            if let Some(trades) = trades.as_array() {
                // The first message lists trades of the past.
                if message["type"] != "snapshot" {
                    self.trades(symbol, unit, &message, trades, local_ns)
                        .await?;
                }
                continue;
            }
            let Some(update) = parse_book(symbol, unit, &message, local_ns) else {
                continue;
            };
            if !self.book(update, &mut books).await? {
                // An old subscription and a new one for this book only.
                let found = self
                    .channels
                    .iter()
                    .find(|channel| channel.symbol == symbol && channel.topic.starts_with("order"))
                    .cloned();
                let Some(channel) = found else { continue };
                let method = format!("{}.unsubscribe", channel.topic);
                let params = json!([symbol]);
                let first = self.request(&mut socket, method, &params).await?;
                let method = format!("{}.subscribe", channel.topic);
                let second = self.request(&mut socket, method, &channel.params).await?;
                asked.ids.extend([first, second]);
                repairing = true;
                asked.until = Instant::now() + ANSWER;
            }
        }
    }

    async fn trades(
        &self,
        symbol: &str,
        unit: Unit,
        message: &Value,
        rows: &[Value],
        local_ns: i64,
    ) -> Result<(), Gone> {
        let sequence = message["sequence"].as_u64().unwrap_or_default();
        // Newest first on the wire.
        for (index, row) in rows.iter().enumerate().rev() {
            let trade = || {
                let ns = row[0].as_i64()?;
                Some(PublicTrade {
                    exchange: NAME.into(),
                    symbol: symbol.to_owned(),
                    // Phemex names no id.
                    trade_id: format!("{sequence}-{index}-{ns}"),
                    price: unit.to_price(number(&row[2])?),
                    quantity: unit.to_size(number(&row[3])?),
                    taker_side: match row[1].as_str()? {
                        "Buy" => TakerSide::Buy,
                        "Sell" => TakerSide::Sell,
                        _ => TakerSide::Unknown,
                    },
                    ts_exchange_ms: ns / 1_000_000,
                    ts_local_ns: local_ns,
                })
            };
            match trade() {
                Some(trade) => self.send(MarketDataEvent::Trade(trade)).await?,
                None => warn!("phemex: unreadable trade of {symbol}"),
            }
        }
        Ok(())
    }

    /// Pass an order book on. `false` when a new snapshot has to be asked for.
    async fn book(
        &self,
        mut update: BookUpdate,
        books: &mut HashMap<String, Book>,
    ) -> Result<bool, Gone> {
        let symbol = update.symbol.clone();
        let got = update.last_seq;
        let known = books.get(&symbol).map(|book| book.sequence);
        if update.kind == BookUpdateKind::Delta {
            // An update ahead of the snapshot has nothing to change.
            let Some(previous) = known else {
                return Ok(true);
            };
            update.prev_seq = previous;
            // USDT contracts split one moment into messages with one number.
            if got < previous {
                books.remove(&symbol);
                self.gap(symbol, previous, got).await?;
                return Ok(false);
            }
        } else if known.is_some_and(|previous| got < previous) {
            // A snapshot older than the book.
            return Ok(true);
        }
        let book = books.entry(symbol.clone()).or_default();
        let applied = book.local.apply(&update);
        let crossed = matches!(
            (book.local.best_bid(), book.local.best_ask()),
            (Some(bid), Some(ask)) if bid >= ask
        );
        if applied.is_err() || crossed {
            books.remove(&symbol);
            self.gap(symbol, known.flatten(), got).await?;
            return Ok(false);
        }
        book.sequence = got;
        self.send(MarketDataEvent::Book(update)).await?;
        Ok(true)
    }

    async fn gap(
        &self,
        symbol: String,
        previous: Option<u64>,
        got: Option<u64>,
    ) -> Result<(), Gone> {
        warn!("phemex: the order book of {symbol} is out of step, asking again");
        self.send(MarketDataEvent::Gap {
            exchange: NAME.into(),
            symbol,
            expected: previous.map(|previous| previous.saturating_add(1)),
            got,
        })
        .await
    }
}

impl Unit {
    fn to_price(self, raw: f64) -> f64 {
        match self.kind {
            Kind::Linear => raw,
            _ => raw / self.price,
        }
    }

    fn to_size(self, raw: f64) -> f64 {
        match self.kind {
            Kind::Linear => raw,
            Kind::Inverse => raw * self.contract,
            Kind::Spot => raw / self.base,
        }
    }
}

fn number(value: &Value) -> Option<f64> {
    value.as_f64().or_else(|| value.as_str()?.parse().ok())
}

fn parse_book(symbol: &str, unit: Unit, message: &Value, local_ns: i64) -> Option<BookUpdate> {
    let book = match unit.kind {
        Kind::Linear => &message["orderbook_p"],
        _ => &message["book"],
    };
    let kind = match message["type"].as_str()? {
        "snapshot" => BookUpdateKind::Snapshot,
        _ => BookUpdateKind::Delta,
    };
    let levels = |side: &Value| {
        let levels = side.as_array()?.iter().map(|level| {
            let price = unit.to_price(number(&level[0])?);
            let size = unit.to_size(number(&level[1])?);
            Some(OrderbookLevel::new(price, size))
        });
        let levels: Option<Vec<_>> = levels.collect();
        if levels.is_none() {
            warn!("phemex: unreadable order book of {symbol}");
        }
        levels
    };
    let sequence = message["sequence"].as_u64()?;
    Some(BookUpdate {
        exchange: NAME.into(),
        symbol: symbol.to_owned(),
        kind,
        bids: levels(&book["bids"])?,
        asks: levels(&book["asks"])?,
        first_seq: Some(sequence),
        last_seq: Some(sequence),
        prev_seq: None,
        ts_exchange_ms: message["timestamp"].as_i64().unwrap_or(0) / 1_000_000,
        ts_local_ns: local_ns,
    })
}
