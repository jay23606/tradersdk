//! Public trades and order books as they happen.
//!
//! KuCoin streams changes of a book only. The book itself comes from REST and
//! the changes that are newer than it are applied on top. Without a key spot
//! shows 100 levels, so a book of a stream made without one holds those levels
//! and the ones that have changed since.

use std::collections::{HashMap, HashSet};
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
use tracing::warn;
use tradersdk_core::exchange::{
    Exchange, ExchangeConfig, ExchangeError, ExchangeResult, Instrument,
};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    ObservedMarketDataEvent, OrderbookLevel, PublicTrade, StreamObservation, TakerSide,
};
use tradersdk_core::num::{self, decimal_to_f64};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, WsConnection};

use crate::api::{Access, Host};
use crate::config::NAME;
use crate::trader::KucoinTrader;
use crate::wire::{DepthRow, Num};

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Most symbols in one topic.
const SYMBOLS_AT_ONCE: usize = 100;

/// Most updates kept while a snapshot is on its way.
const KEPT: usize = 20_000;

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of KuCoin.
///
/// The stream connects again by itself, and asks for a new order book when
/// updates are missing. Names in the events are those of KuCoin, sizes are in
/// the base coin. It ends when the reader has gone, and when KuCoin refuses a
/// subscription: the reason is in the log. A stream made with
/// [`MarketStreamService::subscribe_observed`] reports the refusal and goes on.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    config: ExchangeConfig,
}

impl MarketStreamService {
    /// KuCoin has no test environment: with `testnet` subscribing fails.
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        let mut config = ExchangeConfig::new(market_type);
        config.testnet = testnet;
        Self::with_config(config)
    }

    /// With other hosts, or with a key: spot then starts from the whole book.
    pub fn with_config(config: ExchangeConfig) -> Self {
        Self {
            market_type: config.market_type,
            config,
        }
    }

    /// Opt-in single ordered channel; no changes to MarketDataStream consumers.
    /// Missing terminal records (abort/crash) leave the connection unqualified.
    pub async fn subscribe_observed(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<ObservedMarketDataEvent>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let output = Output::Observed {
            tx,
            attempt: String::new(),
            sequence: 0,
        };
        Ok((rx, self.spawn(&subscription, output).await?))
    }

    async fn spawn(
        &self,
        subscription: &MarketDataSubscription,
        output: Output,
    ) -> Result<JoinHandle<()>> {
        let trader = KucoinTrader::with_config(self.config.clone())?;
        // The names and the contract sizes are needed before the first event.
        let mut instruments = HashMap::new();
        for symbol in &subscription.symbols {
            let instrument = trader.instrument(symbol).await?;
            instruments.insert(instrument.native.clone(), instrument);
        }
        let mut names: Vec<&str> = instruments.keys().map(String::as_str).collect();
        names.sort_unstable();
        let topics = topics(self.market_type, &names, subscription);
        let reader = output.clone();
        let stream = Stream {
            trader,
            instruments,
            topics,
            output,
            connected_before: false,
        };
        Ok(tokio::spawn(async move {
            tokio::select! {
                () = reader.closed() => {}
                () = stream.run() => {}
            }
        }))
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
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let task = self.spawn(&subscription, Output::Plain(tx)).await?;
        Ok((rx, task))
    }
}

fn topics(
    market: MarketType,
    symbols: &[&str],
    subscription: &MarketDataSubscription,
) -> Vec<String> {
    let (book, trades) = match market {
        MarketType::Spot => ("/market/level2", "/market/match"),
        MarketType::Swap => ("/contractMarket/level2", "/contractMarket/execution"),
    };
    let mut topics = Vec::new();
    for names in symbols.chunks(SYMBOLS_AT_ONCE) {
        let names = names.join(",");
        if subscription.trades {
            topics.push(format!("{trades}:{names}"));
        }
        if subscription.book {
            topics.push(format!("{book}:{names}"));
        }
    }
    topics
}

/// The reader has gone, or has not taken an event in time.
struct Gone;

/// Why a connection is over.
enum End {
    Gone,
    /// To be opened again.
    Lost(&'static str),
    /// KuCoin does not accept a subscription.
    Refused(String),
}

impl From<Gone> for End {
    fn from(_: Gone) -> Self {
        Self::Gone
    }
}

#[derive(Clone)]
enum Output {
    Plain(mpsc::Sender<MarketDataEvent>),
    Observed {
        tx: mpsc::Sender<ObservedMarketDataEvent>,
        attempt: String,
        sequence: u64,
    },
}

impl Output {
    async fn closed(&self) {
        match self {
            Self::Plain(tx) => tx.closed().await,
            Self::Observed { tx, .. } => tx.closed().await,
        }
    }

    fn observed(&self) -> bool {
        matches!(self, Self::Observed { .. })
    }

    fn begin_attempt(&mut self) {
        if let Self::Observed {
            attempt, sequence, ..
        } = self
        {
            *attempt = uuid::Uuid::new_v4().to_string();
            *sequence = 0;
        }
    }

    async fn observe(&mut self, payload: StreamObservation, ns: i64) -> Result<(), Gone> {
        let Self::Observed {
            tx,
            attempt,
            sequence,
        } = self
        else {
            return Ok(());
        };
        *sequence = sequence.checked_add(1).ok_or(Gone)?;
        let event = ObservedMarketDataEvent {
            attempt_id: attempt.clone(),
            sequence: *sequence,
            observed_ns: ns.to_string(),
            payload,
        };
        match tokio::time::timeout(READER, tx.send(event)).await {
            Ok(Ok(())) => Ok(()),
            _ => Err(Gone),
        }
    }

    async fn send(&mut self, event: MarketDataEvent) -> Result<(), Gone> {
        if let Self::Plain(tx) = self {
            return tx.send(event).await.map_err(|_| Gone);
        }
        let ns = match &event {
            MarketDataEvent::Trade(trade) => trade.ts_local_ns,
            MarketDataEvent::Book(book) => book.ts_local_ns,
            MarketDataEvent::Reconnected { ts_local_ns, .. } => *ts_local_ns,
            MarketDataEvent::Gap { .. } => now_ns(),
        };
        self.observe(StreamObservation::Data(event), ns).await
    }
}

/// Changes of a spot book. Every row carries its own number.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpotChanges {
    symbol: String,
    sequence_start: u64,
    sequence_end: u64,
    #[serde(default, with = "num::int_opt")]
    time: Option<i64>,
    changes: Sides,
}

#[derive(Deserialize)]
struct Sides {
    bids: Vec<(Num, Num, Num)>,
    asks: Vec<(Num, Num, Num)>,
}

/// One change of a futures book: `price,side,contracts`.
#[derive(Deserialize)]
struct FuturesChange {
    sequence: u64,
    change: String,
    #[serde(default, with = "num::int_opt")]
    timestamp: Option<i64>,
}

/// Changes of one book, numbered.
struct Update {
    first: u64,
    last: u64,
    ts_ms: i64,
    local_ns: i64,
    // Number, price, size in contracts.
    bids: Vec<(u64, Decimal, Decimal)>,
    asks: Vec<(u64, Decimal, Decimal)>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TradeData {
    symbol: String,
    #[serde(with = "num::text")]
    trade_id: String,
    #[serde(with = "num::dec")]
    price: Decimal,
    #[serde(with = "num::dec")]
    size: Decimal,
    side: String,
    // Nanoseconds, named `ts` on futures and `time` on spot.
    #[serde(alias = "ts", with = "num::int")]
    time: i64,
}

enum Book {
    /// Waiting for a snapshot; the updates since are kept.
    Waiting(Vec<Update>),
    /// The number of the last change passed on.
    Live(u64),
}

type Snapshot = (String, ExchangeResult<DepthRow>);

/// What one connection knows.
#[derive(Default)]
struct Session {
    /// Topics by request, until answered.
    asked: HashMap<String, String>,
    books: HashMap<String, Book>,
    snapshots: JoinSet<Snapshot>,
    /// Books whose snapshot is on its way.
    fetching: HashSet<String>,
    pauses: HashMap<String, Backoff>,
}

struct Stream {
    trader: KucoinTrader,
    instruments: HashMap<String, Arc<Instrument>>,
    topics: Vec<String>,
    output: Output,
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
                    tracing::error!("kucoin: the market stream ends, {reason}");
                    return;
                }
                End::Lost(_) => {}
            }
            if started.elapsed() >= STABLE {
                pauses = Backoff::default();
            }
            tokio::time::sleep(pauses.next_pause()).await;
        }
    }

    /// Connect and read until the connection is over.
    async fn attempt(&mut self) -> Result<Infallible, End> {
        self.output.begin_attempt();
        self.output
            .observe(StreamObservation::ConnectAttempt, now_ns())
            .await?;
        let socket = self
            .trader
            .api()
            .connect(Access::Public, self.trader.host());
        let socket = match socket.await {
            Ok(socket) => socket,
            Err(error) => {
                warn!("kucoin: no market stream: {error}");
                self.output
                    .observe(StreamObservation::ConnectFailed, now_ns())
                    .await?;
                return Err(End::Lost(LOOP_ENDED));
            }
        };
        self.output
            .observe(StreamObservation::Connected, now_ns())
            .await?;
        // The socket is closed before a reader that is behind is waited for.
        let Err(end) = self.follow(socket).await;
        if let End::Lost(reason) = end {
            let reason = reason.to_owned();
            self.output
                .observe(StreamObservation::Disconnected { reason }, now_ns())
                .await?;
        }
        Err(end)
    }

    async fn follow(&mut self, mut socket: WsConnection) -> Result<Infallible, End> {
        let mut session = Session::default();
        for topic in self.topics.clone() {
            let id = uuid::Uuid::new_v4().simple().to_string();
            let request = json!({
                "id": id,
                "type": "subscribe",
                "topic": topic,
                "response": true,
            });
            let sent = socket.send(request.to_string()).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            session.asked.insert(id.clone(), topic.clone());
            let observation = StreamObservation::SubscriptionSent {
                request_id: id,
                topics: vec![topic],
            };
            self.output.observe(observation, now_ns()).await?;
        }
        let answer_by = Instant::now() + ANSWER;
        if self.connected_before {
            self.output
                .send(MarketDataEvent::Reconnected {
                    exchange: NAME.into(),
                    ts_local_ns: now_ns(),
                })
                .await?;
        }
        self.connected_before = true;
        loop {
            tokio::select! {
                frame = socket.next() => {
                    let local_ns = now_ns();
                    match frame {
                        Ok(Frame::Text(text)) => self.read(&text, local_ns, &mut session).await?,
                        Ok(Frame::Binary(_)) => {}
                        Err(error) => {
                            warn!("kucoin: market stream lost: {error}");
                            return Err(End::Lost(LOOP_ENDED));
                        }
                    }
                }
                Some(snapshot) = session.snapshots.join_next() => {
                    if let Ok((symbol, row)) = snapshot {
                        self.snapshot(symbol, row, &mut session).await?;
                    }
                }
                () = tokio::time::sleep_until(answer_by), if !session.asked.is_empty() => {
                    warn!("kucoin: no answer to a subscription, connecting again");
                    return Err(End::Lost(LOOP_ENDED));
                }
            }
        }
    }

    async fn read(&mut self, text: &str, local_ns: i64, session: &mut Session) -> Result<(), End> {
        let Ok(mut message) = serde_json::from_str::<Value>(text) else {
            self.output
                .observe(StreamObservation::MalformedText, local_ns)
                .await?;
            return Ok(());
        };
        match message["type"].as_str() {
            Some("ack") => self.answered(&message, true, local_ns, session).await,
            Some("error") => self.answered(&message, false, local_ns, session).await,
            Some("message") => {
                let data = message["data"].take();
                let topic = message["topic"].as_str().unwrap_or_default();
                let channel = topic.split(':').next().unwrap_or_default();
                match channel {
                    "/market/match" | "/contractMarket/execution" => {
                        Ok(self.trade(topic, data, local_ns).await?)
                    }
                    "/market/level2" => {
                        let update = serde_json::from_value::<SpotChanges>(data).map(|data| {
                            let rows = |rows: Vec<(Num, Num, Num)>| {
                                let mut rows: Vec<_> = rows
                                    .into_iter()
                                    .map(|(price, size, number)| {
                                        let number = u64::try_from(number.0).unwrap_or_default();
                                        (number, price.0, size.0)
                                    })
                                    .collect();
                                rows.sort_by_key(|row| row.0);
                                rows
                            };
                            let update = Update {
                                first: data.sequence_start,
                                last: data.sequence_end,
                                ts_ms: data.time.unwrap_or_default(),
                                local_ns,
                                bids: rows(data.changes.bids),
                                asks: rows(data.changes.asks),
                            };
                            (data.symbol, update)
                        });
                        self.update(topic, update.ok(), session).await
                    }
                    "/contractMarket/level2" => {
                        let symbol = topic.rsplit(':').next().unwrap_or_default().to_owned();
                        let update = serde_json::from_value::<FuturesChange>(data)
                            .ok()
                            .and_then(|data| futures_update(&data, local_ns))
                            .map(|update| (symbol, update));
                        self.update(topic, update, session).await
                    }
                    _ => Ok(()),
                }
            }
            _ => Ok(()),
        }
    }

    async fn answered(
        &mut self,
        message: &Value,
        success: bool,
        local_ns: i64,
        session: &mut Session,
    ) -> Result<(), End> {
        let id = message["id"].as_str().unwrap_or_default();
        let topic = session.asked.remove(id);
        let observation = match &topic {
            Some(topic) => StreamObservation::SubscriptionResponse {
                request_id: id.to_owned(),
                topics: vec![topic.clone()],
                success,
            },
            None => StreamObservation::UncorrelatedSubscriptionResponse,
        };
        self.output.observe(observation, local_ns).await?;
        if !success {
            let reason = message["data"].as_str().unwrap_or("no reason given");
            let refused = format!("a subscription is refused: {reason}");
            warn!("kucoin: {refused}");
            return match (topic.is_some(), self.output.observed()) {
                (true, true) => Ok(()),
                (true, false) => Err(End::Refused(refused)),
                // An error nobody asked about: nothing can be relied on.
                (false, _) => Err(End::Lost(LOOP_ENDED)),
            };
        }
        // A snapshot taken from now on cannot be older than the updates.
        let Some((channel, symbols)) = topic.as_deref().and_then(|topic| topic.split_once(':'))
        else {
            return Ok(());
        };
        if channel.ends_with("/level2") {
            for symbol in symbols.split(',') {
                session
                    .books
                    .entry(symbol.to_owned())
                    .or_insert_with(|| Book::Waiting(Vec::new()));
                self.fetch(symbol.to_owned(), Duration::ZERO, session);
            }
        }
        Ok(())
    }

    fn fetch(&self, symbol: String, pause: Duration, session: &mut Session) {
        if !session.fetching.insert(symbol.clone()) {
            return;
        }
        let trader = self.trader.clone();
        session.snapshots.spawn(async move {
            tokio::time::sleep(pause).await;
            let row = snapshot(&trader, &symbol).await;
            (symbol, row)
        });
    }

    fn retry(&self, symbol: String, session: &mut Session) {
        let pause = session
            .pauses
            .entry(symbol.clone())
            .or_default()
            .next_pause();
        self.fetch(symbol, pause, session);
    }

    async fn snapshot(
        &mut self,
        symbol: String,
        row: ExchangeResult<DepthRow>,
        session: &mut Session,
    ) -> Result<(), End> {
        session.fetching.remove(&symbol);
        let row = row.and_then(
            |row| match row.sequence.and_then(|n| u64::try_from(n).ok()) {
                Some(sequence) => Ok((sequence, row)),
                None => Err(ExchangeError::invalid_response(
                    NAME,
                    "an order book without a number",
                )),
            },
        );
        let (sequence, row) = match row {
            Ok(read) => read,
            Err(error) => {
                warn!("kucoin: no order book of {symbol}: {error}");
                self.retry(symbol, session);
                return Ok(());
            }
        };
        let Some(Book::Waiting(kept)) = session.books.get_mut(&symbol) else {
            return Ok(());
        };
        // Updates between the snapshot and the first one kept are lost.
        let newer = kept.iter().find(|update| update.last > sequence);
        if newer.is_some_and(|update| update.first > sequence + 1) {
            self.retry(symbol, session);
            return Ok(());
        }
        let kept = std::mem::take(kept);
        session.books.insert(symbol.clone(), Book::Live(sequence));
        session.pauses.remove(&symbol);
        let Some(instrument) = self.instruments.get(&symbol) else {
            return Ok(());
        };
        let levels = |rows: &[(Num, Num)]| {
            rows.iter()
                .map(|(price, size)| level(instrument, price.0, size.0))
                .collect()
        };
        let book = BookUpdate {
            exchange: NAME.into(),
            symbol: symbol.clone(),
            kind: BookUpdateKind::Snapshot,
            bids: levels(&row.bids),
            asks: levels(&row.asks),
            first_seq: Some(sequence),
            last_seq: Some(sequence),
            prev_seq: None,
            ts_exchange_ms: row
                .ts
                .map(|ns| ns / 1_000_000)
                .or(row.time.map(|us| us / 1_000))
                .unwrap_or_default(),
            ts_local_ns: now_ns(),
        };
        self.output.send(MarketDataEvent::Book(book)).await?;
        for update in kept {
            self.apply(&symbol, update, session).await?;
        }
        Ok(())
    }

    async fn update(
        &mut self,
        topic: &str,
        update: Option<(String, Update)>,
        session: &mut Session,
    ) -> Result<(), End> {
        let Some((symbol, update)) = update else {
            // The next one will show what is missing.
            warn!("kucoin: unreadable order book in {topic}");
            return Ok(());
        };
        self.apply(&symbol, update, session).await
    }

    /// Pass an update on, keep it, or see that others are missing before it.
    async fn apply(
        &mut self,
        symbol: &str,
        update: Update,
        session: &mut Session,
    ) -> Result<(), End> {
        let previous = match session.books.get_mut(symbol) {
            Some(Book::Live(previous)) => *previous,
            Some(Book::Waiting(kept)) => {
                if kept.len() >= KEPT {
                    warn!("kucoin: no order book of {symbol} for too long, connecting again");
                    return Err(End::Lost(LOOP_ENDED));
                }
                kept.push(update);
                return Ok(());
            }
            // Before the answer to the subscription: the snapshot is newer.
            None => return Ok(()),
        };
        if update.last <= previous {
            return Ok(());
        }
        if update.first > previous + 1 {
            self.output
                .send(MarketDataEvent::Gap {
                    exchange: NAME.into(),
                    symbol: symbol.to_owned(),
                    expected: Some(previous + 1),
                    got: Some(update.first),
                })
                .await?;
            session
                .books
                .insert(symbol.to_owned(), Book::Waiting(vec![update]));
            self.fetch(symbol.to_owned(), Duration::ZERO, session);
            return Ok(());
        }
        session
            .books
            .insert(symbol.to_owned(), Book::Live(update.last));
        let Some(instrument) = self.instruments.get(symbol) else {
            return Ok(());
        };
        let levels = |rows: &[(u64, Decimal, Decimal)]| {
            rows.iter()
                // A price of zero only moves the number on.
                .filter(|(number, price, _)| *number > previous && !price.is_zero())
                .map(|(_, price, size)| level(instrument, *price, *size))
                .collect()
        };
        let book = BookUpdate {
            exchange: NAME.into(),
            symbol: symbol.to_owned(),
            kind: BookUpdateKind::Delta,
            bids: levels(&update.bids),
            asks: levels(&update.asks),
            first_seq: Some(update.first.max(previous + 1)),
            last_seq: Some(update.last),
            prev_seq: Some(previous),
            ts_exchange_ms: update.ts_ms,
            ts_local_ns: update.local_ns,
        };
        Ok(self.output.send(MarketDataEvent::Book(book)).await?)
    }

    async fn trade(&mut self, topic: &str, data: Value, local_ns: i64) -> Result<(), Gone> {
        let trade = serde_json::from_value::<TradeData>(data)
            .ok()
            .and_then(|row| {
                let instrument = self.instruments.get(&row.symbol)?;
                let taker_side = match row.side.as_str() {
                    "buy" => TakerSide::Buy,
                    "sell" => TakerSide::Sell,
                    _ => TakerSide::Unknown,
                };
                Some(PublicTrade {
                    exchange: NAME.into(),
                    price: decimal_to_f64(row.price),
                    quantity: decimal_to_f64(instrument.from_contracts(row.size)),
                    symbol: row.symbol,
                    trade_id: row.trade_id,
                    taker_side,
                    ts_exchange_ms: row.time / 1_000_000,
                    ts_local_ns: local_ns,
                })
            })
            .filter(|trade| !self.output.observed() || valid(trade));
        match trade {
            Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await,
            None => {
                warn!("kucoin: unreadable trade in {topic}");
                let topic = topic.to_owned();
                self.output
                    .observe(StreamObservation::TradeParseRejected { topic }, local_ns)
                    .await
            }
        }
    }
}

fn valid(trade: &PublicTrade) -> bool {
    !trade.trade_id.trim().is_empty()
        && trade.price > 0.0
        && trade.quantity > 0.0
        && trade.ts_exchange_ms > 0
        && !matches!(trade.taker_side, TakerSide::Unknown)
}

fn level(instrument: &Instrument, price: Decimal, contracts: Decimal) -> OrderbookLevel {
    OrderbookLevel::new(
        decimal_to_f64(price),
        decimal_to_f64(instrument.from_contracts(contracts)),
    )
}

fn futures_update(data: &FuturesChange, local_ns: i64) -> Option<Update> {
    let mut parts = data.change.split(',');
    let price = num::parse_decimal(parts.next()?)?;
    let side = parts.next()?;
    let size = num::parse_decimal(parts.next()?)?;
    let row = vec![(data.sequence, price, size)];
    let (bids, asks) = match side {
        "buy" => (row, Vec::new()),
        "sell" => (Vec::new(), row),
        _ => return None,
    };
    Some(Update {
        first: data.sequence,
        last: data.sequence,
        ts_ms: data.timestamp.unwrap_or_default(),
        local_ns,
        bids,
        asks,
    })
}

async fn snapshot(trader: &KucoinTrader, symbol: &str) -> ExchangeResult<DepthRow> {
    let api = trader.api();
    let (access, path) = match trader.host() {
        Host::Futures => (
            Access::Public,
            format!("/api/v1/level2/snapshot?symbol={symbol}"),
        ),
        Host::Spot if api.config().credentials.is_some() => (
            Access::Private,
            format!("/api/v3/market/orderbook/level2?symbol={symbol}"),
        ),
        Host::Spot => (
            Access::Public,
            format!("/api/v1/market/orderbook/level2_100?symbol={symbol}"),
        ),
    };
    api.get(access, trader.host(), &path).await
}
