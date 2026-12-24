//! Public trades and order books as they happen.
//!
//! An order book is an HTTP snapshot followed by the changes of the stream.
//! Every change names the versions it covers, so a lost one is noticed: the
//! reader gets a [`MarketDataEvent::Gap`] and then a new snapshot. When no
//! usable snapshot comes, the connection is opened again.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tracing::{error, warn};
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, OrderSide,
    OrderbookLevel, PublicTrade, TakerSide,
};
use tradersdk_core::num::decimal_to_f64;
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::config::{FUTURES_WS, NAME, SPOT_WS};
use crate::trader::XtTrader;
use crate::wire::{ContractTrade, Level, SpotTrade};

/// Contracts close a connection that is silent for 30 seconds, spot for 60.
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE: Duration = Duration::from_secs(45);
/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);
/// A connection that lived this long was a good one.
const STABLE: Duration = Duration::from_secs(60);
/// Pause before a snapshot is asked for again.
const AGAIN: Duration = Duration::from_secs(1);
/// Snapshots asked for in vain before the connection is given up.
const TRIES: u32 = 5;
/// Snapshots asked for at the same time.
const BOOKS_AT_ONCE: usize = 4;
/// Levels of a snapshot when the subscription does not say: the most XT gives.
const SPOT_DEPTH: u32 = 500;
const FUTURES_DEPTH: u32 = 500;
const PER_SOCKET: usize = 30;
/// Frames read ahead of the reader of events.
const AHEAD: usize = 1024;

/// Public trades and order books of XT.
///
/// Events name instruments as XT does (`btc_usdt`) and sizes are in coins. The
/// stream connects again by itself. It ends when the reader has gone, and when
/// XT refuses a subscription: the reason is in the log. A symbol XT does not
/// list is an error of [`MarketDataStream::subscribe`].
#[derive(Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    trader: XtTrader,
    ws_url: String,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(market_type: MarketType) -> Self {
        Self::over(
            XtTrader::new("", "", false, market_type),
            ExchangeConfig::new(market_type),
        )
    }

    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self::over(XtTrader::with_config(config.clone())?, config))
    }

    fn over(trader: XtTrader, config: ExchangeConfig) -> Self {
        let host = match config.market_type {
            MarketType::Spot => SPOT_WS,
            MarketType::Swap => FUTURES_WS,
        };
        Self {
            market_type: config.market_type,
            trader,
            ws_url: config.ws_url(host),
            silence: SILENCE,
        }
    }

    /// XT says nothing about an unknown symbol on spot, so it is looked up.
    async fn find(&self, symbols: &[String]) -> Result<Vec<Arc<Instrument>>> {
        let book = self.trader.instruments().await?;
        let mut found: Vec<Arc<Instrument>> = Vec::new();
        for symbol in symbols {
            let pair = symbol.split(':').next().unwrap_or_default().trim();
            let native = pair.replace('/', "_").to_lowercase();
            let instrument = book
                .all()
                .iter()
                .find(|instrument| instrument.native == native)
                .ok_or_else(|| ExchangeError::symbol_not_found(NAME, symbol))?;
            if !found.iter().any(|known| known.native == instrument.native) {
                found.push(instrument.clone());
            }
        }
        Ok(found)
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
        anyhow::ensure!(
            !subscription.symbols.is_empty() && (subscription.trades || subscription.book),
            "xt: nothing to subscribe to"
        );
        let instruments = self.find(&subscription.symbols).await?;
        let (output, events) = mpsc::channel(buffer.max(1));
        let reader = output.clone();
        let stream = Stream {
            trader: self.trader.clone(),
            spot: self.market_type == MarketType::Spot,
            url: self.ws_url.clone(),
            silence: self.silence,
            subscription,
            output,
            instruments,
            connected_before: false,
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

/// The reader has gone.
struct Gone;

/// Why the connections are over.
enum End {
    Gone,
    /// To be opened again.
    Lost(String),
    /// XT does not give what is asked for.
    Refused(String),
}

impl From<Gone> for End {
    fn from(_: Gone) -> Self {
        Self::Gone
    }
}

impl From<ExchangeError> for End {
    fn from(error: ExchangeError) -> Self {
        Self::Lost(error.to_string())
    }
}

struct Stream {
    trader: XtTrader,
    spot: bool,
    url: String,
    silence: Duration,
    subscription: MarketDataSubscription,
    output: mpsc::Sender<MarketDataEvent>,
    instruments: Vec<Arc<Instrument>>,
    connected_before: bool,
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
                    error!("xt: the market stream ends, {reason}");
                    return;
                }
                End::Lost(reason) => warn!("xt: market stream lost: {reason}"),
            }
            if started.elapsed() >= STABLE {
                pauses = Backoff::default();
            }
            tokio::time::sleep(pauses.next_pause()).await;
        }
    }

    /// The subscription of each connection.
    fn requests(&self) -> Vec<String> {
        self.instruments
            .chunks(PER_SOCKET)
            .map(|instruments| {
                let mut topics = Vec::new();
                for instrument in instruments {
                    let native = &instrument.native;
                    if self.subscription.trades {
                        topics.push(format!("trade@{native}"));
                    }
                    if self.subscription.book {
                        topics.push(match self.spot {
                            true => format!("depth_update@{native}"),
                            false => format!("depth_update@{native},100ms"),
                        });
                    }
                }
                let method = if self.spot { "subscribe" } else { "SUBSCRIBE" };
                json!({"method": method, "params": topics, "id": "1"}).to_string()
            })
            .collect()
    }

    /// Connect and read until a connection is over.
    async fn attempt(&mut self) -> Result<Infallible, End> {
        let mut unanswered = 0;
        let mut sockets = JoinSet::new();
        let (sender, mut frames) = mpsc::channel(AHEAD);
        for request in self.requests() {
            let config = WsConfig::new(NAME, &self.url)
                .ping(Ping::Text(PING_EVERY, || "ping".to_owned()))
                .idle_timeout(self.silence)
                .compressed();
            let mut socket = WsConnection::connect(config).await?;
            socket.send(request).await?;
            unanswered += 1;
            sockets.spawn(read(socket, sender.clone()));
        }
        if self.connected_before {
            let event = MarketDataEvent::Reconnected {
                exchange: NAME.into(),
                ts_local_ns: now_ns(),
            };
            self.output.send(event).await.map_err(|_| Gone)?;
        }
        self.connected_before = true;

        let until = Instant::now() + ANSWER;
        let depth = if self.spot { SPOT_DEPTH } else { FUTURES_DEPTH };
        let mut books = Books {
            trader: self.trader.clone(),
            depth: self.subscription.book_depth.unwrap_or(depth),
            output: self.output.clone(),
            books: HashMap::new(),
            failed: HashMap::new(),
            queue: VecDeque::new(),
            asked: JoinSet::new(),
        };
        loop {
            tokio::select! {
                frame = frames.recv() => {
                    let (local_ns, frame) = frame.ok_or_else(|| End::Lost("closed".into()))?;
                    let Frame::Text(text) = frame? else {
                        continue;
                    };
                    if self.message(&text, &mut books, local_ns).await? && unanswered > 0 {
                        unanswered -= 1;
                        // A snapshot older than its subscription has no use.
                        if unanswered == 0 && self.subscription.book {
                            books.ask_for(&self.instruments);
                        }
                    }
                }
                Some(answer) = books.asked.join_next() => {
                    let Ok((native, local_ns, answer)) = answer else {
                        return Err(End::Lost("a request has failed".into()));
                    };
                    books.arrived(native, answer, local_ns).await?;
                }
                () = tokio::time::sleep_until(until), if unanswered > 0 => {
                    return Err(End::Lost("no answer to a subscription".into()));
                }
            }
        }
    }

    /// One message. `true` when it is the answer to a subscription.
    async fn message(&self, text: &str, books: &mut Books, local_ns: i64) -> Result<bool, End> {
        if text == "pong" {
            return Ok(false);
        }
        let Ok(mut message) = serde_json::from_str::<Value>(text) else {
            warn!("xt: unreadable message in the market stream");
            return Ok(false);
        };
        if let Some(code) = message["code"].as_i64() {
            if code != 0 {
                return Err(End::Refused(format!(
                    "a subscription is refused: {}",
                    message["msg"]
                )));
            }
            return Ok(true);
        }
        let data = message["data"].take();
        let Some(instrument) = data["s"].as_str().and_then(|native| {
            self.instruments
                .iter()
                .find(|instrument| instrument.native == native)
        }) else {
            return Ok(false);
        };
        match message["topic"].as_str() {
            Some("trade") => self.trade(instrument, data, local_ns).await?,
            Some("depth_update") => match change(instrument, &data, local_ns) {
                Some(change) => books.change(change).await?,
                // The next change does not follow, so the book starts again.
                None => warn!("xt: unreadable order book of {}", instrument.native),
            },
            _ => {}
        }
        Ok(false)
    }

    async fn trade(&self, instrument: &Instrument, data: Value, local_ns: i64) -> Result<(), Gone> {
        let trade = match self.spot {
            true => serde_json::from_value::<SpotTrade>(data)
                .ok()
                .map(|row| row.trade(&instrument.symbol)),
            false => serde_json::from_value::<ContractTrade>(data)
                .ok()
                .and_then(|row| row.trade(instrument).ok()),
        };
        let Some(trade) = trade else {
            warn!("xt: unreadable trade of {}", instrument.native);
            return Ok(());
        };
        let event = MarketDataEvent::Trade(PublicTrade {
            exchange: NAME.into(),
            symbol: instrument.native.clone(),
            trade_id: trade.id.unwrap_or_default(),
            price: decimal_to_f64(trade.price),
            quantity: decimal_to_f64(trade.quantity),
            taker_side: match trade.side {
                OrderSide::Buy => TakerSide::Buy,
                OrderSide::Sell => TakerSide::Sell,
            },
            ts_exchange_ms: trade.ts_us / 1_000,
            ts_local_ns: local_ns,
        });
        self.output.send(event).await.map_err(|_| Gone)
    }
}

/// Spot names the versions `fi` and `i`, contracts `fu` and `u`. Contracts
/// count their levels in contracts.
fn change(instrument: &Instrument, data: &Value, local_ns: i64) -> Option<Change> {
    let spot = instrument.market_type == MarketType::Spot;
    let version = |field: &str| {
        let value = &data[field];
        value
            .as_u64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
    };
    let first = version(if spot { "fi" } else { "fu" })?;
    let last = version(if spot { "i" } else { "u" })?;
    // Spot leaves out a side that has not changed.
    let levels = |side: &str| -> Option<Vec<OrderbookLevel>> {
        let rows = match &data[side] {
            Value::Null => Vec::new(),
            rows => Vec::<Level>::deserialize(rows).ok()?,
        };
        Some(
            rows.into_iter()
                .map(|Level(price, size)| {
                    let size = match spot {
                        true => size,
                        false => instrument.from_contracts(size),
                    };
                    OrderbookLevel::new(decimal_to_f64(price), decimal_to_f64(size))
                })
                .collect(),
        )
    };
    let before = first.saturating_sub(1);
    Some(Change {
        before,
        last,
        update: BookUpdate {
            exchange: NAME.into(),
            symbol: instrument.native.clone(),
            kind: BookUpdateKind::Delta,
            bids: levels("b")?,
            asks: levels("a")?,
            first_seq: Some(first),
            last_seq: Some(last),
            prev_seq: Some(before),
            ts_exchange_ms: data["t"].as_i64().unwrap_or(local_ns / 1_000_000),
            ts_local_ns: local_ns,
        },
    })
}

/// Pass the messages of a connection on until it is lost.
async fn read(mut socket: WsConnection, frames: mpsc::Sender<(i64, ExchangeResult<Frame>)>) {
    loop {
        let frame = socket.next().await;
        let lost = frame.is_err();
        if frames.send((now_ns(), frame)).await.is_err() || lost {
            return;
        }
    }
}

/// A change of an order book.
struct Change {
    /// The book that it changes ends here.
    before: u64,
    last: u64,
    update: BookUpdate,
}

enum Book {
    /// To be asked for. Changes until then are in the answer.
    Queued,
    /// Asked for, with the changes that came since.
    Asked(Vec<Change>),
    /// Known to the reader up to this change. A `new` one has had none yet.
    Live { last: u64, new: bool },
}

type Answer = (String, i64, ExchangeResult<OrderBook>);

/// The order books of the stream.
struct Books {
    trader: XtTrader,
    depth: u32,
    output: mpsc::Sender<MarketDataEvent>,
    books: HashMap<String, Book>,
    /// Snapshots of a book that could not be used, in a row.
    failed: HashMap<String, u32>,
    queue: VecDeque<String>,
    asked: JoinSet<Answer>,
}

impl Books {
    fn ask_for(&mut self, instruments: &[Arc<Instrument>]) {
        for instrument in instruments {
            self.books.insert(instrument.native.clone(), Book::Queued);
            self.queue.push_back(instrument.native.clone());
        }
        self.ask_next();
    }

    fn ask_next(&mut self) {
        while self.asked.len() < BOOKS_AT_ONCE {
            let Some(native) = self.queue.pop_front() else {
                return;
            };
            self.ask(native, Vec::new(), Duration::ZERO);
        }
    }

    fn ask(&mut self, native: String, changes: Vec<Change>, pause: Duration) {
        self.books.insert(native.clone(), Book::Asked(changes));
        let (trader, depth) = (self.trader.clone(), self.depth);
        self.asked.spawn(async move {
            tokio::time::sleep(pause).await;
            let answer = trader.order_book(&native, depth).await;
            (native, now_ns(), answer)
        });
    }

    fn ask_again(
        &mut self,
        native: String,
        changes: Vec<Change>,
        pause: Duration,
    ) -> Result<(), End> {
        let failed = self.failed.entry(native.clone()).or_default();
        *failed += 1;
        if *failed >= TRIES {
            return Err(End::Lost(format!("no usable order book of {native}")));
        }
        self.ask(native, changes, pause);
        Ok(())
    }

    /// Take an order book that was asked for.
    async fn arrived(
        &mut self,
        native: String,
        answer: ExchangeResult<OrderBook>,
        local_ns: i64,
    ) -> Result<(), End> {
        let Some(Book::Asked(changes)) = self.books.remove(&native) else {
            return Ok(());
        };
        let book = match answer {
            Ok(book) => book,
            Err(error) => {
                warn!("xt: no order book of {native}: {error}");
                let pause = error.retry_after().unwrap_or_default().max(AGAIN);
                return self.ask_again(native, Vec::new(), pause);
            }
        };
        let Some(last) = book.sequence else {
            return self.ask_again(native, Vec::new(), AGAIN);
        };
        let first = changes.iter().find(|change| change.last > last);
        if first.is_some_and(|change| change.before > last) {
            // The answer is older than the changes at hand.
            return self.ask_again(native, changes, AGAIN);
        }
        self.failed.remove(&native);
        self.books
            .insert(native.clone(), Book::Live { last, new: true });
        let levels = |side: Vec<BookLevel>| {
            side.into_iter()
                .map(|level| {
                    OrderbookLevel::new(decimal_to_f64(level.price), decimal_to_f64(level.quantity))
                })
                .collect()
        };
        self.send(MarketDataEvent::Book(BookUpdate {
            exchange: NAME.into(),
            symbol: native,
            kind: BookUpdateKind::Snapshot,
            bids: levels(book.bids),
            asks: levels(book.asks),
            first_seq: Some(last),
            last_seq: Some(last),
            prev_seq: None,
            ts_exchange_ms: book.ts_us.unwrap_or_default() / 1_000,
            ts_local_ns: local_ns,
        }))
        .await?;
        for change in changes {
            self.change(change).await?;
        }
        self.ask_next();
        Ok(())
    }

    /// Pass a change on, or keep it for the book that it belongs to.
    async fn change(&mut self, change: Change) -> Result<(), Gone> {
        let Change {
            before,
            last,
            mut update,
        } = change;
        match self.books.get_mut(&update.symbol) {
            None | Some(Book::Queued) => Ok(()),
            Some(Book::Asked(changes)) => {
                changes.push(Change {
                    before,
                    last,
                    update,
                });
                Ok(())
            }
            Some(Book::Live { last: known, new }) => {
                if *new && last <= *known {
                    return Ok(());
                }
                let follows = match *new {
                    true => before <= *known,
                    false => before == *known,
                };
                if !follows {
                    let gap = MarketDataEvent::Gap {
                        exchange: NAME.into(),
                        symbol: update.symbol.clone(),
                        expected: Some(known.saturating_add(1)),
                        got: update.first_seq,
                    };
                    self.books.insert(update.symbol.clone(), Book::Queued);
                    self.queue.push_back(update.symbol);
                    self.ask_next();
                    return self.send(gap).await;
                }
                if *new {
                    // The snapshot is somewhere inside this change.
                    update.prev_seq = None;
                }
                *known = last;
                *new = false;
                self.send(MarketDataEvent::Book(update)).await
            }
        }
    }

    async fn send(&self, event: MarketDataEvent) -> Result<(), Gone> {
        self.output.send(event).await.map_err(|_| Gone)
    }
}
