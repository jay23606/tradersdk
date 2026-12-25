//! Public trades and order books as they happen.
//!
//! Every message of a book is the whole book, so there is nothing to put
//! together and no version that could show a lost one. After a new connection
//! the reader gets [`MarketDataEvent::Reconnected`] and a [`MarketDataEvent::Gap`]
//! for every symbol, then whole books again.

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{error, warn};
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, OrderbookLevel,
    PublicTrade, TakerSide,
};
use tradersdk_core::num::decimal_to_f64;
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::config::{NAME, PUBLIC_WS};
use crate::trader::BithumbTrader;
use crate::wire::{BookRow, TradeRow};

/// An idle connection is closed after two minutes. The server answers a ping
/// every ten seconds after that.
const PING_EVERY: Duration = Duration::from_secs(30);
const SILENCE: Duration = Duration::from_secs(70);
/// How long to wait for the first message of a subscription.
const ANSWER: Duration = Duration::from_secs(10);
/// A connection that lived this long was a good one.
const STABLE: Duration = Duration::from_secs(60);
/// Most codes of one public connection. The trades and the book of a symbol
/// are two.
const MOST_CODES: usize = 250;
/// Trades that are remembered, to leave out those that come again.
const REMEMBERED: usize = 10_000;
/// Times in the stream of books are in microseconds, those of trades in
/// milliseconds. No time in milliseconds is as large as this.
const MICROSECONDS_FROM: i64 = 100_000_000_000_000;

/// Public trades and order books of Bithumb.
///
/// Events name instruments as Bithumb does (`KRW-BTC`) and sizes are in coins.
/// Every book event is a snapshot of at most 15 levels on each side. Messages
/// can be lost or come out of order without a sign of it.
#[derive(Clone)]
pub struct MarketStreamService {
    trader: BithumbTrader,
    ws_url: String,
}

impl MarketStreamService {
    /// Stream with these settings. No credentials are needed.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            ws_url: config.ws_url(PUBLIC_WS),
            trader: BithumbTrader::with_config(config)?,
        })
    }
}

#[async_trait]
impl MarketDataStream for MarketStreamService {
    fn exchange_name(&self) -> &str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        MarketType::Spot
    }

    /// An unknown symbol is an error here: Bithumb is silent about one.
    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        anyhow::ensure!(
            !subscription.symbols.is_empty() && (subscription.trades || subscription.book),
            "bithumb: nothing to subscribe to"
        );
        let mut codes: Vec<String> = Vec::new();
        for symbol in &subscription.symbols {
            let code = self.trader.instrument(symbol).await?.native.clone();
            if !codes.contains(&code) {
                codes.push(code);
            }
        }
        let kinds = usize::from(subscription.trades) + usize::from(subscription.book);
        anyhow::ensure!(
            codes.len() * kinds <= MOST_CODES,
            "bithumb: at most {} symbols in one subscription",
            MOST_CODES / kinds
        );
        let (output, events) = mpsc::channel(buffer.max(1));
        let reader = output.clone();
        let stream = Stream {
            url: self.ws_url.clone(),
            codes: Arc::new(codes),
            subscription,
            output,
            seen: HashSet::new(),
            order_of_seen: VecDeque::new(),
            connected_before: false,
            book_times: HashMap::new(),
        };
        let task = tokio::spawn(async move {
            tokio::select! {
                () = reader.closed() => {}
                () = stream.run() => {}
            }
        });
        Ok((events, task))
    }
}

/// Why a connection is over.
enum End {
    /// The reader has gone.
    Gone,
    /// To be opened again.
    Lost(String),
    /// Bithumb does not take the subscription.
    Refused(String),
}

impl From<ExchangeError> for End {
    fn from(error: ExchangeError) -> Self {
        Self::Lost(error.to_string())
    }
}

#[derive(Deserialize)]
struct Head {
    #[serde(rename = "type")]
    kind: Option<String>,
    code: Option<String>,
    error: Option<Value>,
}

struct Stream {
    url: String,
    codes: Arc<Vec<String>>,
    subscription: MarketDataSubscription,
    output: mpsc::Sender<MarketDataEvent>,
    seen: HashSet<(String, String)>,
    order_of_seen: VecDeque<(String, String)>,
    connected_before: bool,
    /// Time of the last book of each market on this connection.
    book_times: HashMap<String, i64>,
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
                    error!("bithumb: the market stream ends, {reason}");
                    return;
                }
                End::Lost(reason) => warn!("bithumb: market stream lost: {reason}"),
            }
            if started.elapsed() >= STABLE {
                pauses = Backoff::default();
            }
            tokio::time::sleep(pauses.next_pause()).await;
        }
    }

    fn request(&self) -> String {
        let mut request = vec![json!({ "ticket": uuid::Uuid::new_v4().to_string() })];
        if self.subscription.book {
            request.push(json!({ "type": "orderbook", "codes": *self.codes }));
        }
        if self.subscription.trades {
            request.push(json!({ "type": "trade", "codes": *self.codes }));
        }
        request.push(json!({ "format": "DEFAULT" }));
        Value::Array(request).to_string()
    }

    async fn send(&self, event: MarketDataEvent) -> Result<(), End> {
        self.output.send(event).await.map_err(|_| End::Gone)
    }

    /// Connect and read until the connection is over.
    async fn attempt(&mut self) -> Result<Infallible, End> {
        let settings = WsConfig::new(NAME, &self.url)
            .ping(Ping::Text(PING_EVERY, || "PING".to_owned()))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;
        socket.send(self.request()).await?;
        self.book_times.clear();
        if self.connected_before {
            self.send(MarketDataEvent::Reconnected {
                exchange: NAME.into(),
                ts_local_ns: now_ns(),
            })
            .await?;
            for code in self.codes.iter() {
                self.send(MarketDataEvent::Gap {
                    exchange: NAME.into(),
                    symbol: code.clone(),
                    expected: None,
                    got: None,
                })
                .await?;
            }
        }
        self.connected_before = true;

        let until = Instant::now() + ANSWER;
        let mut answered = false;
        loop {
            let frame = tokio::select! {
                frame = socket.next() => frame?,
                () = tokio::time::sleep_until(until), if !answered => {
                    return Err(End::Lost("no answer to the subscription".into()));
                }
            };
            let text = match frame {
                Frame::Text(text) => text,
                Frame::Binary(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
            };
            answered |= self.message(&text).await?;
        }
    }

    /// Pass a message on. `true` for data.
    async fn message(&mut self, text: &str) -> Result<bool, End> {
        let Ok(head) = serde_json::from_str::<Head>(text) else {
            warn!("bithumb: unreadable message in the market stream");
            return Ok(false);
        };
        if let Some(error) = head.error {
            return Err(End::Refused(format!("a subscription is refused: {error}")));
        }
        let (Some(kind), Some(code)) = (head.kind, head.code) else {
            return Ok(false);
        };
        match kind.as_str() {
            "orderbook" => match serde_json::from_str::<BookRow>(text) {
                Ok(book) => self.book(code, &book).await?,
                Err(error) => warn!("bithumb: unreadable order book of {code}: {error}"),
            },
            "trade" => match serde_json::from_str::<TradeRow>(text) {
                Ok(trade) => self.trade(code, &trade).await?,
                Err(error) => warn!("bithumb: unreadable trade of {code}: {error}"),
            },
            _ => return Ok(false),
        }
        Ok(true)
    }

    async fn book(&mut self, code: String, book: &BookRow) -> Result<(), End> {
        // Messages can arrive out of order, and an older book must not replace
        // a newer one.
        let last = self.book_times.entry(code.clone()).or_default();
        if book.timestamp < *last {
            return Ok(());
        }
        *last = book.timestamp;
        let (bids, asks) = book.sides();
        let depth = self
            .subscription
            .book_depth
            .map_or(usize::MAX, |d| d as usize);
        let levels = |side: Vec<BookLevel>| {
            side.into_iter()
                .take(depth)
                .map(|level| {
                    OrderbookLevel::new(decimal_to_f64(level.price), decimal_to_f64(level.quantity))
                })
                .collect()
        };
        let time = book.timestamp;
        let ts_exchange_ms = match time >= MICROSECONDS_FROM {
            true => time / 1_000,
            false => time,
        };
        self.send(MarketDataEvent::Book(BookUpdate {
            exchange: NAME.into(),
            symbol: code,
            kind: BookUpdateKind::Snapshot,
            bids: levels(bids),
            asks: levels(asks),
            first_seq: None,
            last_seq: None,
            prev_seq: None,
            ts_exchange_ms,
            ts_local_ns: now_ns(),
        }))
        .await
    }

    /// The last trade comes again with every subscription.
    async fn trade(&mut self, code: String, row: &TradeRow) -> Result<(), End> {
        let Ok(trade) = row.trade(code.clone()) else {
            warn!("bithumb: unreadable trade of {code}");
            return Ok(());
        };
        let key = (code.clone(), row.id());
        if !self.seen.insert(key.clone()) {
            return Ok(());
        }
        self.order_of_seen.push_back(key);
        if self.order_of_seen.len() > REMEMBERED {
            if let Some(oldest) = self.order_of_seen.pop_front() {
                self.seen.remove(&oldest);
            }
        }
        self.send(MarketDataEvent::Trade(PublicTrade {
            exchange: NAME.into(),
            symbol: code,
            trade_id: row.id(),
            price: decimal_to_f64(trade.price),
            quantity: decimal_to_f64(trade.quantity),
            taker_side: match trade.side {
                OrderSide::Buy => TakerSide::Buy,
                OrderSide::Sell => TakerSide::Sell,
            },
            ts_exchange_ms: trade.ts_us / 1_000,
            ts_local_ns: now_ns(),
        }))
        .await
    }
}
