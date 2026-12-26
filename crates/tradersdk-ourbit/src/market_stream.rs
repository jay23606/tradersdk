//! Public trades and order books as they happen.
//!
//! An order book is an HTTP snapshot followed by the changes of the stream.
//! Every change names the versions it covers, so a lost one is noticed: the
//! reader gets a [`MarketDataEvent::Gap`] and then a new snapshot. Spot numbers
//! its changes one by one, futures number versions; both send JSON.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tracing::{error, warn};
use tradersdk_core::exchange::*;
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, OrderbookLevel,
    PublicTrade, TakerSide,
};
use tradersdk_core::num::{self, decimal_to_f64};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::config::{FUTURES_WS, NAME, SPOT_WS};
use crate::trader::OurbitTrader;
use crate::wire::{ContractLevel, FuturesDeal};

/// Futures close a connection that has not pinged for a minute.
const PING_EVERY: Duration = Duration::from_secs(15);
const SILENCE: Duration = Duration::from_secs(45);
/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);
/// A connection that lived this long was a good one.
const STABLE: Duration = Duration::from_secs(60);
/// Pause before a snapshot is asked for again.
const AGAIN: Duration = Duration::from_secs(1);
/// Snapshots asked for at the same time.
const BOOKS_AT_ONCE: usize = 5;
/// Levels of a snapshot when the subscription does not say.
const SPOT_DEPTH: u32 = 1000;
const FUTURES_DEPTH: u32 = 1000;
/// Spot takes 30 subscriptions on one connection.
const SPOT_PER_SOCKET: usize = 30;
const FUTURES_PER_SOCKET: usize = 100;
/// Frames read ahead of the reader of events.
const AHEAD: usize = 1024;
/// Spot channels, each followed by `@SYMBOL`.
const SPOT_DEALS: &str = "spot@public.deals.v3.api";
const SPOT_CHANGES: &str = "spot@public.increase.depth.v3.api";

#[derive(Deserialize)]
struct SpotDeal {
    #[serde(rename = "S", with = "num::int")]
    side: i64,
    #[serde(with = "num::dec")]
    p: Decimal,
    #[serde(with = "num::dec")]
    v: Decimal,
    #[serde(with = "num::int")]
    t: i64,
}

#[derive(Deserialize)]
struct SpotLevel {
    #[serde(with = "num::dec")]
    p: Decimal,
    #[serde(with = "num::dec")]
    v: Decimal,
}

/// Public trades and order books of Ourbit.
///
/// Events name instruments as Ourbit does (`BTCUSDT`, `BTC_USDT`) and sizes are
/// in coins, for inverse contracts in the quote currency. The stream connects
/// again by itself. It ends when the reader has gone, and when Ourbit does not
/// know a symbol or refuses a subscription: the reason is in the log.
#[derive(Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    trader: OurbitTrader,
    ws_url: String,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(market_type: MarketType) -> Self {
        Self::over(
            OurbitTrader::new("", "", false, market_type),
            ExchangeConfig::new(market_type),
        )
    }

    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self::over(
            OurbitTrader::with_config(config.clone())?,
            config,
        ))
    }

    fn over(trader: OurbitTrader, config: ExchangeConfig) -> Self {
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
            "ourbit: nothing to subscribe to"
        );
        let (output, events) = mpsc::channel(buffer.max(1));
        let reader = output.clone();
        let stream = Stream {
            trader: self.trader.clone(),
            spot: self.market_type == MarketType::Spot,
            url: self.ws_url.clone(),
            silence: self.silence,
            subscription,
            output,
            instruments: Vec::new(),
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
    /// Ourbit does not have what is asked for.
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
    trader: OurbitTrader,
    spot: bool,
    url: String,
    silence: Duration,
    subscription: MarketDataSubscription,
    output: mpsc::Sender<MarketDataEvent>,
    /// What was asked for, once it is found in the list.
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
                    error!("ourbit: the market stream ends, {reason}");
                    return;
                }
                End::Lost(reason) => warn!("ourbit: market stream lost: {reason}"),
            }
            if started.elapsed() >= STABLE {
                pauses = Backoff::default();
            }
            tokio::time::sleep(pauses.next_pause()).await;
        }
    }

    /// Ourbit is silent about some unknown symbols, so they are looked up first.
    async fn find_instruments(&mut self) -> Result<(), End> {
        if !self.instruments.is_empty() {
            return Ok(());
        }
        let mut found: Vec<Arc<Instrument>> = Vec::new();
        for symbol in &self.subscription.symbols {
            let pair = symbol.split(':').next().unwrap_or_default().trim();
            let joint = if self.spot { "" } else { "_" };
            let native = pair.replace('/', joint).to_uppercase();
            let instrument = match self.trader.instrument(&native).await {
                Ok(instrument) => instrument,
                Err(error) if error.kind() == ErrorKind::SymbolNotFound => {
                    return Err(End::Refused(format!("Ourbit does not know {symbol}")));
                }
                Err(error) => return Err(error.into()),
            };
            if !found.iter().any(|known| known.native == instrument.native) {
                found.push(instrument);
            }
        }
        self.instruments = found;
        Ok(())
    }

    /// What is subscribed to: spot channel names, or futures messages.
    fn topics(&self) -> Vec<String> {
        let (trades, books) = (self.subscription.trades, self.subscription.book);
        let mut topics = Vec::new();
        for instrument in &self.instruments {
            let native = &instrument.native;
            if self.spot {
                if trades {
                    topics.push(format!("{SPOT_DEALS}@{native}"));
                }
                if books {
                    topics.push(format!("{SPOT_CHANGES}@{native}"));
                }
            } else {
                // Without `reduce: false` trades of one price are merged.
                if trades {
                    let param = json!({"symbol": native, "reduce": false});
                    topics.push(json!({"method": "sub.deal", "param": param}).to_string());
                }
                if books {
                    let param = json!({"symbol": native});
                    topics.push(json!({"method": "sub.depth", "param": param}).to_string());
                }
            }
        }
        topics
    }

    /// Each connection: the messages to send and how many answers they get.
    fn requests(&self) -> Vec<(Vec<String>, usize)> {
        let topics = self.topics();
        if self.spot {
            topics
                .chunks(SPOT_PER_SOCKET)
                .map(|topics| {
                    let request = json!({"method": "SUBSCRIPTION", "params": topics});
                    (vec![request.to_string()], 1)
                })
                .collect()
        } else {
            topics
                .chunks(FUTURES_PER_SOCKET)
                .map(|messages| (messages.to_vec(), messages.len()))
                .collect()
        }
    }

    /// The answer of spot names the channels it took: every channel of the
    /// connection has to be there. `true` for such an answer.
    fn spot_answer(&self, message: &Value) -> Result<bool, End> {
        let reason = message["msg"].as_str().unwrap_or_default();
        let refused = || End::Refused(format!("a subscription is refused: {reason}"));
        if message["code"].as_i64().is_some_and(|code| code != 0)
            || reason == "no subscription success"
            || reason.contains("Not Subscribed")
        {
            return Err(refused());
        }
        let taken: Vec<&str> = reason.split(',').map(str::trim).collect();
        let topics = self.topics();
        let Some(asked) = topics
            .chunks(SPOT_PER_SOCKET)
            .find(|chunk| chunk.iter().any(|topic| taken.contains(&topic.as_str())))
        else {
            return Ok(false);
        };
        if asked.iter().all(|topic| taken.contains(&topic.as_str())) {
            Ok(true)
        } else {
            Err(refused())
        }
    }

    /// Connect and read until a connection is over.
    async fn attempt(&mut self) -> Result<Infallible, End> {
        self.find_instruments().await?;
        let mut unanswered = 0;
        let mut sockets = JoinSet::new();
        let (sender, mut frames) = mpsc::channel(AHEAD);
        for (messages, answers) in self.requests() {
            let ping: fn() -> String = if self.spot {
                || r#"{"method":"PING"}"#.to_owned()
            } else {
                || r#"{"method":"ping"}"#.to_owned()
            };
            let config = WsConfig::new(NAME, &self.url)
                .ping(Ping::Text(PING_EVERY, ping))
                .idle_timeout(self.silence);
            let mut socket = WsConnection::connect(config).await?;
            for message in messages {
                socket.send(message).await?;
            }
            unanswered += answers;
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
            queue: VecDeque::new(),
            asked: JoinSet::new(),
        };
        loop {
            tokio::select! {
                frame = frames.recv() => {
                    let (local_ns, frame) = frame.ok_or_else(|| End::Lost("closed".into()))?;
                    let answered = match frame? {
                        Frame::Binary(_) => false,
                        Frame::Text(text) => self.text_message(&text, &mut books, local_ns).await?,
                    };
                    if answered && unanswered > 0 {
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

    fn instrument(&self, native: &str) -> Option<&Instrument> {
        self.instruments
            .iter()
            .find(|instrument| instrument.native == native)
            .map(|instrument| &**instrument)
    }

    /// Trades or changes of a spot order book.
    async fn spot_data(
        &self,
        message: &Value,
        books: &mut Books,
        local_ns: i64,
    ) -> Result<(), End> {
        let channel = message["c"].as_str().unwrap_or_default();
        let Some(native) = message["s"].as_str() else {
            return Ok(());
        };
        let data = &message["d"];
        if channel.starts_with(SPOT_DEALS) {
            let Ok(mut deals) = Vec::<SpotDeal>::deserialize(&data["deals"]) else {
                warn!("ourbit: unreadable trades of {native}");
                return Ok(());
            };
            deals.sort_by_key(|deal| deal.t);
            for deal in deals {
                let taker_side = match deal.side {
                    1 => TakerSide::Buy,
                    2 => TakerSide::Sell,
                    other => {
                        warn!("ourbit: unknown side {other} of a trade of {native}");
                        continue;
                    }
                };
                let event = MarketDataEvent::Trade(PublicTrade {
                    exchange: NAME.into(),
                    symbol: native.into(),
                    // Ourbit numbers no public trades of spot.
                    trade_id: String::new(),
                    price: decimal_to_f64(deal.p),
                    quantity: decimal_to_f64(deal.v),
                    taker_side,
                    ts_exchange_ms: deal.t,
                    ts_local_ns: local_ns,
                });
                self.output.send(event).await.map_err(|_| Gone)?;
            }
        } else if channel.starts_with(SPOT_CHANGES) {
            // A side that did not change is left out.
            let levels = |side: &Value| -> Option<Vec<OrderbookLevel>> {
                if side.is_null() {
                    return Some(Vec::new());
                }
                let rows = Vec::<SpotLevel>::deserialize(side).ok()?;
                Some(
                    rows.into_iter()
                        .map(|row| {
                            OrderbookLevel::new(decimal_to_f64(row.p), decimal_to_f64(row.v))
                        })
                        .collect(),
                )
            };
            let version = data["r"].as_str().and_then(|r| r.parse::<u64>().ok());
            match (version, levels(&data["bids"]), levels(&data["asks"])) {
                (Some(version), Some(bids), Some(asks)) => {
                    let time = message["t"].as_i64().unwrap_or_default();
                    let native = native.to_owned();
                    books
                        .change(change(native, version, version, bids, asks, time, local_ns))
                        .await?;
                }
                // The next change does not follow, so the book starts again.
                _ => warn!("ourbit: unreadable order book of {native}"),
            }
        }
        Ok(())
    }

    /// A JSON message. `true` when it is the answer to a subscription.
    async fn text_message(
        &self,
        text: &str,
        books: &mut Books,
        local_ns: i64,
    ) -> Result<bool, End> {
        let Ok(message) = serde_json::from_str::<Value>(text) else {
            warn!("ourbit: unreadable message in the market stream");
            return Ok(false);
        };
        if self.spot {
            if message.get("c").is_none() {
                return self.spot_answer(&message);
            }
            self.spot_data(&message, books, local_ns).await?;
            return Ok(false);
        }
        let channel = message["channel"].as_str().unwrap_or_default();
        match channel {
            "rs.sub.deal" | "rs.sub.depth" => return Ok(true),
            "rs.error" => {
                return Err(End::Refused(format!(
                    "a subscription is refused: {}",
                    message["data"]
                )))
            }
            "push.deal" | "push.depth" => {}
            _ => return Ok(false),
        }
        let Some(instrument) = message["symbol"]
            .as_str()
            .and_then(|native| self.instrument(native))
        else {
            return Ok(false);
        };
        let data = &message["data"];
        if channel == "push.deal" {
            let rows = match data {
                Value::Array(rows) => rows.iter().collect(),
                row => vec![row],
            };
            // Newest first.
            for row in rows.into_iter().rev() {
                let Ok(deal) = serde_json::from_value::<FuturesDeal>(row.clone()) else {
                    warn!("ourbit: unreadable trade of {}", instrument.native);
                    continue;
                };
                let ts_exchange_ms = deal.t / 1_000;
                let Ok(trade) = deal.trade(instrument) else {
                    warn!("ourbit: unreadable trade of {}", instrument.native);
                    continue;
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
                    ts_exchange_ms,
                    ts_local_ns: local_ns,
                });
                self.output.send(event).await.map_err(|_| Gone)?;
            }
            return Ok(false);
        }
        let levels = |side: &Value| -> Option<Vec<OrderbookLevel>> {
            let rows: Vec<ContractLevel> = serde_json::from_value(side.clone()).ok()?;
            Some(
                rows.into_iter()
                    .map(|row| {
                        OrderbookLevel::new(
                            decimal_to_f64(row.0),
                            decimal_to_f64(instrument.from_contracts(row.1)),
                        )
                    })
                    .collect(),
            )
        };
        let last = data["version"].as_u64();
        let first = data["begin"].as_u64().or(last);
        let last = data["end"].as_u64().or(last);
        match (
            first.zip(last),
            levels(&data["bids"]),
            levels(&data["asks"]),
        ) {
            (Some((first, last)), Some(bids), Some(asks)) => {
                let time = message["ts"].as_i64().unwrap_or_default();
                let native = instrument.native.clone();
                books
                    .change(change(native, first, last, bids, asks, time, local_ns))
                    .await?;
            }
            _ => warn!("ourbit: unreadable order book of {}", instrument.native),
        }
        Ok(false)
    }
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

fn change(
    symbol: String,
    first: u64,
    last: u64,
    bids: Vec<OrderbookLevel>,
    asks: Vec<OrderbookLevel>,
    ts_exchange_ms: i64,
    ts_local_ns: i64,
) -> Change {
    let before = first.saturating_sub(1);
    Change {
        before,
        last,
        update: BookUpdate {
            exchange: NAME.into(),
            symbol,
            kind: BookUpdateKind::Delta,
            bids,
            asks,
            first_seq: Some(first),
            last_seq: Some(last),
            prev_seq: Some(before),
            ts_exchange_ms,
            ts_local_ns,
        },
    }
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
    trader: OurbitTrader,
    depth: u32,
    output: mpsc::Sender<MarketDataEvent>,
    books: HashMap<String, Book>,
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
            // Too many requests: a new connection would only send more.
            Err(error) if error.kind() == ErrorKind::RateLimited => {
                warn!("ourbit: no order book of {native}: {error}");
                let pause = error.retry_after().unwrap_or_default().max(AGAIN);
                self.ask(native, Vec::new(), pause);
                return Ok(());
            }
            // A book that cannot be had would stay stale without anyone
            // knowing, so everything starts again.
            Err(error) => {
                return Err(End::Lost(format!("no order book of {native}: {error}")));
            }
        };
        let Some(last) = book.sequence else {
            self.ask(native, Vec::new(), AGAIN);
            return Ok(());
        };
        let first = changes.iter().find(|change| change.last > last);
        if first.is_some_and(|change| change.before > last) {
            // The answer is older than the changes at hand.
            self.ask(native, changes, AGAIN);
            return Ok(());
        }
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
