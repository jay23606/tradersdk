//! Public trades and order books as they happen.

use std::collections::{HashMap, HashSet};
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
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    OrderbookLevel, PublicTrade, TakerSide,
};
use tradersdk_core::num::decimal_to_f64;
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, WsConfig, WsConnection};

use crate::config::{ANSWER, NAME, SILENCE, WS};
use crate::time::parse_us;
use crate::trader::BitflyerTrader;
use crate::wire::{Board, Level, TradeRow};

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

const SNAPSHOT: &str = "lightning_board_snapshot_";
const CHANGES: &str = "lightning_board_";
const TRADES: &str = "lightning_executions_";

/// Public trades and order books of bitFlyer.
///
/// A symbol is `BTC/JPY` or `BTC_JPY`, `BTC/JPY:JPY` or `FX_BTC_JPY`. An
/// unknown one is an error of `subscribe`: bitFlyer itself accepts it and
/// stays silent.
///
/// bitFlyer numbers no messages, so a lost one cannot be seen. A full book
/// comes every few seconds as a [`BookUpdateKind::Snapshot`] and replaces what
/// the changes built. It is the whole depth bitFlyer sends, whatever depth was
/// asked for. Book messages carry no time: `ts_exchange_ms` is 0.
///
/// The stream connects again by itself. It then reports
/// [`MarketDataEvent::Reconnected`], a gap for each symbol, and new snapshots.
/// It ends when the reader has gone and when bitFlyer refuses a subscription.
#[derive(Clone)]
pub struct MarketStreamService {
    trader: BitflyerTrader,
    market_type: MarketType,
    testnet: bool,
    url: String,
    silence: Duration,
}

impl std::fmt::Debug for MarketStreamService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MarketStreamService")
            .field("market_type", &self.market_type)
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl MarketStreamService {
    /// bitFlyer has no test environment: with `testnet` every subscription fails.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start.
    #[must_use]
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        let stream = Self::with_config(ExchangeConfig::new(market_type));
        Self {
            testnet,
            ..stream.expect("the HTTP client starts")
        }
    }

    /// The stream with these settings. Credentials are not needed. A clone of
    /// the config of a trader shares its list of instruments.
    ///
    /// # Errors
    ///
    /// The config asks for a test environment, or the TLS library cannot start.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            market_type: config.market_type,
            testnet: config.testnet,
            url: config.ws_url(WS),
            silence: SILENCE,
            trader: BitflyerTrader::with_config(config)?,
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
        let config = ExchangeConfig::new(self.market_type).http_host(url);
        self.trader = BitflyerTrader::with_config(config).expect("the HTTP client starts");
        self
    }

    #[must_use]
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
        self.market_type
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        if self.testnet {
            bail!("bitflyer has no test environment");
        }
        let mut symbols = Vec::new();
        for symbol in &subscription.symbols {
            symbols.push(self.trader.instrument(symbol).await?.native.clone());
        }
        if symbols.is_empty() || !(subscription.trades || subscription.book) {
            bail!("bitflyer: nothing to subscribe to");
        }
        let (events, receiver) = mpsc::channel(buffer.max(1));
        let stream = Stream {
            url: self.url.clone(),
            silence: self.silence,
            symbols,
            trades: subscription.trades,
            book: subscription.book,
            events: events.clone(),
            connected_before: false,
        };
        let handle = tokio::spawn(async move {
            tokio::select! {
                () = events.closed() => {}
                () = stream.run() => {}
            }
        });
        Ok((receiver, handle))
    }
}

/// Why a connection is over.
enum End {
    /// The reader has gone.
    Gone,
    /// To be opened again.
    Lost(String),
    /// bitFlyer does not accept a subscription.
    Refused(String),
}

struct Stream {
    url: String,
    silence: Duration,
    symbols: Vec<String>,
    trades: bool,
    book: bool,
    events: mpsc::Sender<MarketDataEvent>,
    connected_before: bool,
}

impl Stream {
    async fn run(mut self) {
        let mut pauses = Backoff::default();
        loop {
            let started = Instant::now();
            match self.connection().await {
                End::Gone => return,
                End::Refused(reason) => {
                    tracing::error!("bitflyer: the market stream ends, {reason}");
                    return;
                }
                End::Lost(reason) => warn!("bitflyer: market stream lost: {reason}"),
            }
            if started.elapsed() >= STABLE {
                pauses = Backoff::default();
            }
            tokio::time::sleep(pauses.next_pause()).await;
        }
    }

    fn channels(&self) -> Vec<String> {
        let mut channels = Vec::new();
        for symbol in &self.symbols {
            if self.book {
                channels.push(format!("{SNAPSHOT}{symbol}"));
                channels.push(format!("{CHANGES}{symbol}"));
            }
            if self.trades {
                channels.push(format!("{TRADES}{symbol}"));
            }
        }
        channels
    }

    async fn send(&self, event: MarketDataEvent) -> Result<(), End> {
        self.events.send(event).await.map_err(|_| End::Gone)
    }

    /// Connect and read until the connection is over.
    async fn connection(&mut self) -> End {
        match self.follow().await {
            Ok(end) | Err(end) => end,
        }
    }

    async fn follow(&mut self) -> Result<End, End> {
        let lost = |error: tradersdk_core::exchange::ExchangeError| End::Lost(error.to_string());
        let config = WsConfig::new(NAME, &self.url).idle_timeout(self.silence);
        let mut socket = WsConnection::connect(config).await.map_err(lost)?;
        let mut asked = HashMap::new();
        for (id, channel) in (1_u64..).zip(self.channels()) {
            let request = json!({
                "jsonrpc": "2.0",
                "method": "subscribe",
                "params": { "channel": channel },
                "id": id,
            });
            socket.send(request.to_string()).await.map_err(lost)?;
            asked.insert(id, channel);
        }
        if self.connected_before {
            self.send(MarketDataEvent::Reconnected {
                exchange: NAME.into(),
                ts_local_ns: now_ns(),
            })
            .await?;
            // What was sent meanwhile is lost.
            for symbol in &self.symbols {
                self.send(MarketDataEvent::Gap {
                    exchange: NAME.into(),
                    symbol: symbol.clone(),
                    expected: None,
                    got: None,
                })
                .await?;
            }
        }
        self.connected_before = true;
        // Symbols whose book has had its snapshot on this connection.
        let mut started = HashSet::new();
        let until = Instant::now() + ANSWER;
        loop {
            let frame = match asked.is_empty() {
                true => socket.next().await,
                false => tokio::time::timeout_at(until, socket.next())
                    .await
                    .map_err(|_| End::Lost("no answer to a subscription".into()))?,
            };
            let local_ns = now_ns();
            let Frame::Text(text) = frame.map_err(lost)? else {
                continue;
            };
            let Ok(mut message) = serde_json::from_str::<Value>(&text) else {
                warn!("bitflyer: a market message that is not JSON");
                continue;
            };
            if let Some(channel) = message["id"].as_u64().and_then(|id| asked.remove(&id)) {
                if message["result"] != true {
                    let reason = message["error"]["message"].as_str().unwrap_or("refused");
                    return Ok(End::Refused(format!("{channel}: {reason}")));
                }
                continue;
            }
            if message["method"] != "channelMessage" {
                continue;
            }
            let channel = message["params"]["channel"].as_str().unwrap_or_default();
            let channel = channel.to_owned();
            let body = message["params"]["message"].take();
            if let Some(symbol) = channel.strip_prefix(TRADES) {
                self.trades(symbol, body, local_ns).await?;
                continue;
            }
            let (symbol, kind) = match channel.strip_prefix(SNAPSHOT) {
                Some(symbol) => (symbol, BookUpdateKind::Snapshot),
                None => match channel.strip_prefix(CHANGES) {
                    Some(symbol) => (symbol, BookUpdateKind::Delta),
                    None => continue,
                },
            };
            match kind {
                BookUpdateKind::Snapshot => {
                    started.insert(symbol.to_owned());
                }
                // A change means nothing without the book it changes.
                BookUpdateKind::Delta if !started.contains(symbol) => continue,
                BookUpdateKind::Delta => {}
            }
            let Ok(board) = serde_json::from_value::<Board>(body) else {
                // A change that cannot be read is a lost one: begin again.
                return Ok(End::Lost(format!(
                    "an order book that cannot be read on {channel}"
                )));
            };
            self.send(MarketDataEvent::Book(update(symbol, kind, board, local_ns)))
                .await?;
        }
    }

    async fn trades(&self, symbol: &str, body: Value, local_ns: i64) -> Result<(), End> {
        let Value::Array(rows) = body else {
            warn!("bitflyer: trades that are not a list");
            return Ok(());
        };
        for row in rows {
            match serde_json::from_value::<TradeRow>(row) {
                Ok(row) => {
                    let Some(time) = parse_us(&row.exec_date) else {
                        warn!("bitflyer: a trade with a time that cannot be read");
                        continue;
                    };
                    self.send(MarketDataEvent::Trade(PublicTrade {
                        exchange: NAME.into(),
                        symbol: symbol.to_owned(),
                        trade_id: row.id.to_string(),
                        price: decimal_to_f64(row.price),
                        quantity: decimal_to_f64(row.size),
                        taker_side: match row.side.as_str() {
                            "BUY" => TakerSide::Buy,
                            "SELL" => TakerSide::Sell,
                            _ => TakerSide::Unknown,
                        },
                        ts_exchange_ms: time / 1_000,
                        ts_local_ns: local_ns,
                    }))
                    .await?;
                }
                Err(error) => warn!("bitflyer: a trade that cannot be read: {error}"),
            }
        }
        Ok(())
    }
}

/// A row with the price 0 is a market order that waits, not a level.
fn update(symbol: &str, kind: BookUpdateKind, board: Board, local_ns: i64) -> BookUpdate {
    let levels = |side: Vec<Level>| {
        side.into_iter()
            .filter(|level| !level.price.is_zero())
            .map(|level| {
                OrderbookLevel::new(decimal_to_f64(level.price), decimal_to_f64(level.size))
            })
            .collect()
    };
    BookUpdate {
        exchange: NAME.into(),
        symbol: symbol.to_owned(),
        kind,
        bids: levels(board.bids),
        asks: levels(board.asks),
        first_seq: None,
        last_seq: None,
        prev_seq: None,
        ts_exchange_ms: 0,
        ts_local_ns: local_ns,
    }
}
