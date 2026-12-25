//! Public trades and order books as they happen.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::time::Duration;

use anyhow::{bail, Result};
use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::warn;
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeResult};
use tradersdk_core::http::Mode;
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    ObservedMarketDataEvent, OrderbookLevel, PublicTrade, StreamObservation, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Packing, WsConfig, WsConnection};

use crate::account::pong;
use crate::api::refusal;
use crate::config::{public_ws, COIN_WS, NAME};

/// BingX pings every five seconds, so a longer silence is a dead connection.
const SILENCE: Duration = Duration::from_secs(30);

/// How long to wait for the answers to the subscriptions and for the first
/// order books.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Depths of the coin margined order book.
const COIN_DEPTHS: [u32; 5] = [5, 10, 20, 50, 100];

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of BingX.
///
/// The stream connects again by itself, also when updates of an order book are
/// missing: after `Reconnected` every book starts with a new snapshot. It ends
/// when the reader has gone, and when BingX refuses a subscription, for example
/// to an unknown symbol: the reason is in the log. A stream made with
/// [`MarketStreamService::subscribe_observed`] reports the refusal and goes on.
///
/// Spot and linear books are the whole book, whatever depth is asked for.
/// Sizes of coin margined contracts are counted in contracts, and they have
/// their own server: ask for them in a separate subscription.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    testnet: bool,
    url: String,
    moved: bool,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        Self {
            market_type,
            testnet,
            url: public_ws(market_type, testnet).to_owned(),
            moved: false,
            silence: SILENCE,
        }
    }

    /// Stream with these settings. No credentials are needed.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Unsupported`] for the test network of spot: there is none.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        let test = (config.market_type == MarketType::Swap).then_some(());
        config.choose(NAME, (), test)?;
        let stream = Self::new(config.testnet, config.market_type);
        if config.ws_host.is_none() {
            return Ok(stream);
        }
        let url = config.ws_url(stream.get_ws_url());
        Ok(stream.with_ws_url(url))
    }

    /// Connect to another server.
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.url = url.into();
        self.moved = true;
        self
    }

    /// Give up a connection after this long without a message.
    pub fn with_silence(mut self, silence: Duration) -> Self {
        self.silence = silence;
        self
    }

    pub fn get_ws_url(&self) -> &str {
        &self.url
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
        Ok((rx, self.spawn(&subscription, output)?))
    }

    fn spawn(
        &self,
        subscription: &MarketDataSubscription,
        output: Output,
    ) -> Result<JoinHandle<()>> {
        let mut symbols = Vec::new();
        for symbol in &subscription.symbols {
            let Some(native) = native(symbol) else {
                bail!("bingx: {symbol} is not a symbol, write it as BTC/USDT");
            };
            symbols.push(native);
        }
        let swap = self.market_type == MarketType::Swap;
        let coins = symbols
            .iter()
            .filter(|symbol| swap && symbol.ends_with("-USD"))
            .count();
        if coins > 0 && coins < symbols.len() {
            bail!("bingx: subscribe to coin margined and linear contracts separately");
        }
        let coin = coins > 0;
        let url = match (coin && !self.moved, self.testnet) {
            (true, true) => bail!("bingx: coin margined contracts have no test server"),
            (true, false) => COIN_WS.to_owned(),
            _ => self.url.clone(),
        };
        let reader = output.clone();
        let stream = Stream {
            url,
            silence: self.silence,
            topics: topics(coin, &symbols, subscription),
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
        Ok((rx, self.spawn(&subscription, Output::Plain(tx))?))
    }
}

/// The reader has gone, or has not taken an event in time.
struct Gone;

/// Why a connection is over.
enum End {
    Gone,
    /// To be opened again.
    Lost(&'static str),
    /// BingX does not accept a subscription.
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

/// What a new connection still waits for.
struct Waiting {
    /// Topics by subscription id, without an answer yet.
    answers: HashMap<String, String>,
    /// Incremental books without their snapshot.
    books: HashSet<String>,
    until: Instant,
}

impl Waiting {
    fn is_over(&self) -> bool {
        self.answers.is_empty() && self.books.is_empty()
    }
}

struct Stream {
    url: String,
    silence: Duration,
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
                    tracing::error!("bingx: the market stream ends, {reason}");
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
        let config = WsConfig::new(NAME, &self.url)
            .packed(Packing::Gzip)
            .idle_timeout(self.silence);
        let socket = match WsConnection::connect(config).await {
            Ok(socket) => socket,
            Err(error) => {
                warn!("bingx: no market stream: {error}");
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
        let mut waiting = self.subscribe(&mut socket).await?;
        if self.connected_before {
            self.output
                .send(MarketDataEvent::Reconnected {
                    exchange: NAME.into(),
                    ts_local_ns: now_ns(),
                })
                .await?;
        }
        self.connected_before = true;
        // The last update of each incremental book, once it has a snapshot.
        let mut books = HashMap::new();
        loop {
            let frame = match waiting.is_over() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(waiting.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("bingx: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("bingx: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            if let Some(pong) = pong(&text) {
                let sent = socket.send(pong).await;
                sent.map_err(|_| End::Lost(LOOP_ENDED))?;
                continue;
            }
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                // A lost update would leave a book wrong for good.
                if !books.is_empty() {
                    return Err(End::Lost(LOOP_ENDED));
                }
                continue;
            };
            let code = message["code"].as_i64().unwrap_or(0);
            if message.get("id").is_some() || code != 0 {
                self.answered(&message, &mut waiting, local_ns).await?;
                continue;
            }
            let data = &message["data"];
            let Some(topic) = message["dataType"].as_str() else {
                continue;
            };
            let Some((symbol, channel)) = topic.split_once('@') else {
                continue;
            };
            if data.is_null() {
                continue;
            }
            if channel == "trade" {
                self.trades(topic, symbol, data, local_ns).await?;
            } else if channel == "incrDepth" {
                let kept = self
                    .increment(symbol, &message, &mut books, local_ns)
                    .await?;
                if !kept {
                    return Err(End::Lost(LOOP_ENDED));
                }
                if books.contains_key(symbol) {
                    waiting.books.remove(symbol);
                }
            } else if channel.starts_with("depth") {
                match parse_book(symbol, data, data["timestamp"].as_i64(), "v", local_ns) {
                    Some(book) => self.output.send(MarketDataEvent::Book(book)).await?,
                    None => warn!("bingx: unreadable order book in {topic}"),
                }
            }
        }
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Waiting, End> {
        let mut answers = HashMap::new();
        let mut books = HashSet::new();
        for (index, topic) in self.topics.iter().enumerate() {
            let id = format!("s{index}");
            let request = json!({"id": id, "reqType": "sub", "dataType": topic});
            let sent = socket.send(request.to_string()).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            answers.insert(id.clone(), topic.clone());
            if let Some(symbol) = topic.strip_suffix("@incrDepth") {
                books.insert(symbol.to_owned());
            }
            let observation = StreamObservation::SubscriptionSent {
                request_id: id,
                topics: vec![topic.clone()],
            };
            self.output.observe(observation, now_ns()).await?;
        }
        Ok(Waiting {
            answers,
            books,
            until: Instant::now() + ANSWER,
        })
    }

    async fn answered(
        &mut self,
        message: &Value,
        waiting: &mut Waiting,
        local_ns: i64,
    ) -> Result<(), End> {
        let id = message["id"].as_str().unwrap_or_default();
        let success = message["code"].as_i64().unwrap_or(0) == 0;
        let observation = match waiting.answers.remove(id) {
            Some(topic) => {
                if !success {
                    if let Some(symbol) = topic.strip_suffix("@incrDepth") {
                        waiting.books.remove(symbol);
                    }
                }
                StreamObservation::SubscriptionResponse {
                    request_id: id.to_owned(),
                    topics: vec![topic],
                    success,
                }
            }
            None => StreamObservation::UncorrelatedSubscriptionResponse,
        };
        self.output.observe(observation, local_ns).await?;
        if success {
            return Ok(());
        }
        let reason = message["msg"].as_str().unwrap_or("no reason given");
        let refused = format!("a subscription is refused: {reason}");
        warn!("bingx: {refused}");
        if self.output.observed() {
            return Ok(());
        }
        let code = message["code"].as_i64().unwrap_or(0);
        let error = refusal(code, reason, "", Mode::Read);
        // These pass: the connection is opened again after a pause.
        if error.is_rate_limited() || error.kind() == ErrorKind::Unavailable {
            return Err(End::Lost(LOOP_ENDED));
        }
        Err(End::Refused(refused))
    }

    async fn trades(
        &mut self,
        topic: &str,
        symbol: &str,
        data: &Value,
        local_ns: i64,
    ) -> Result<(), Gone> {
        let rows = match data.as_array() {
            Some(rows) => rows.as_slice(),
            None => std::slice::from_ref(data),
        };
        for row in rows {
            let trade = parse_trade(symbol, row, local_ns)
                .filter(|trade| !self.output.observed() || valid_observed_trade(symbol, trade));
            match trade {
                Some(trade) => self.output.send(MarketDataEvent::Trade(trade)).await?,
                None => {
                    warn!("bingx: unreadable trade in {topic}");
                    let rejected = StreamObservation::TradeParseRejected {
                        topic: topic.to_owned(),
                    };
                    self.output.observe(rejected, local_ns).await?;
                }
            }
        }
        Ok(())
    }

    /// Pass an incremental book on. `false` when the book can no longer be
    /// trusted: an update is missing or unreadable.
    async fn increment(
        &mut self,
        symbol: &str,
        message: &Value,
        books: &mut HashMap<String, u64>,
        local_ns: i64,
    ) -> Result<bool, Gone> {
        let data = &message["data"];
        let previous = books.get(symbol).copied();
        let snapshot = data["action"] == "all";
        // An update ahead of the snapshot has nothing to change.
        if !snapshot && previous.is_none() {
            return Ok(true);
        }
        // The contracts write the moment as `time`, spot as `timestamp`.
        let time = data["time"]
            .as_i64()
            .or_else(|| data["T"].as_i64())
            .or_else(|| message["timestamp"].as_i64());
        let sequence = data["lastUpdateId"].as_u64();
        let expected = previous.map(|previous| previous.saturating_add(1));
        let book = parse_book(symbol, data, time, "1", local_ns)
            .filter(|_| sequence.is_some() && (snapshot || sequence == expected));
        let Some(mut book) = book else {
            books.remove(symbol);
            self.output
                .send(MarketDataEvent::Gap {
                    exchange: NAME.into(),
                    symbol: symbol.to_owned(),
                    expected,
                    got: sequence,
                })
                .await?;
            return Ok(false);
        };
        if !snapshot {
            book.kind = BookUpdateKind::Delta;
        }
        book.first_seq = sequence;
        book.last_seq = sequence;
        books.extend(sequence.map(|sequence| (symbol.to_owned(), sequence)));
        self.output.send(MarketDataEvent::Book(book)).await?;
        Ok(true)
    }
}

fn topics(coin: bool, symbols: &[String], subscription: &MarketDataSubscription) -> Vec<String> {
    let wanted = subscription.book_depth.unwrap_or(20);
    let depth = COIN_DEPTHS
        .into_iter()
        .find(|depth| *depth >= wanted)
        .unwrap_or(100);
    let mut topics = Vec::new();
    for symbol in symbols {
        if subscription.trades {
            topics.push(format!("{symbol}@trade"));
        }
        if subscription.book {
            topics.push(match coin {
                true => format!("{symbol}@depth{depth}"),
                false => format!("{symbol}@incrDepth"),
            });
        }
    }
    topics
}

/// The name of an instrument on BingX: `BTC/USDT`, `BTC/USDT:USDT` and
/// `BTCUSDT` are `BTC-USDT`.
fn native(symbol: &str) -> Option<String> {
    let symbol = symbol.trim().to_ascii_uppercase();
    let pair = symbol.split(':').next()?;
    let (base, quote) = match pair.split_once('/').or_else(|| pair.split_once('-')) {
        Some(parts) => parts,
        None => ["USDT", "USDC", "USD"]
            .into_iter()
            .find_map(|quote| Some((pair.strip_suffix(quote)?, quote)))?,
    };
    let plain = |part: &str| !part.is_empty() && part.chars().all(|c| c.is_ascii_alphanumeric());
    (plain(base) && plain(quote)).then(|| format!("{base}-{quote}"))
}

fn valid_observed_trade(symbol: &str, trade: &PublicTrade) -> bool {
    trade.symbol == symbol
        && !trade.trade_id.trim().is_empty()
        && trade.price.is_finite()
        && trade.price > 0.0
        && trade.quantity.is_finite()
        && trade.quantity > 0.0
        && trade.ts_exchange_ms > 0
        && !matches!(trade.taker_side, TakerSide::Unknown)
}

fn parse_trade(symbol: &str, row: &Value, local_ns: i64) -> Option<PublicTrade> {
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: row["s"].as_str().unwrap_or(symbol).to_owned(),
        trade_id: row["t"].as_str()?.to_owned(),
        price: number(&row["p"])?,
        quantity: number(&row["q"])?,
        // `m`: the buyer was the resting side.
        taker_side: match row["m"].as_bool() {
            Some(true) => TakerSide::Sell,
            Some(false) => TakerSide::Buy,
            None => TakerSide::Unknown,
        },
        ts_exchange_ms: row["T"].as_i64()?,
        ts_local_ns: local_ns,
    })
}

/// A book as a snapshot, best prices first. `size` names the size of a level:
/// its index in a pair or its field in an object.
fn parse_book(
    symbol: &str,
    data: &Value,
    time: Option<i64>,
    size: &str,
    local_ns: i64,
) -> Option<BookUpdate> {
    let mut bids = levels(&data["bids"], size)?;
    let mut asks = levels(&data["asks"], size)?;
    bids.sort_by(|a, b| b.price.total_cmp(&a.price));
    asks.sort_by(|a, b| a.price.total_cmp(&b.price));
    Some(BookUpdate {
        exchange: NAME.into(),
        symbol: symbol.to_owned(),
        kind: BookUpdateKind::Snapshot,
        bids,
        asks,
        first_seq: None,
        last_seq: None,
        prev_seq: None,
        ts_exchange_ms: time.unwrap_or(0),
        ts_local_ns: local_ns,
    })
}

/// Spot writes a side as `{price: size}`, linear contracts as pairs, coin
/// margined ones as objects with `p` and a size.
fn levels(side: &Value, size: &str) -> Option<Vec<OrderbookLevel>> {
    if let Some(by_price) = side.as_object() {
        return by_price
            .iter()
            .map(|(price, size)| Some(OrderbookLevel::new(price.parse().ok()?, number(size)?)))
            .collect();
    }
    side.as_array()?
        .iter()
        .map(|level| {
            let (price, amount) = match level.is_array() {
                true => (&level[0], &level[1]),
                false => (&level["p"], &level[size]),
            };
            Some(OrderbookLevel::new(number(price)?, number(amount)?))
        })
        .collect()
}

fn number(value: &Value) -> Option<f64> {
    value.as_f64().or_else(|| value.as_str()?.parse().ok())
}

#[cfg(test)]
mod tests {
    use super::native;

    #[test]
    fn unified_and_joined_symbols_become_native() {
        for given in ["BTC/USDT", "BTC/USDT:USDT", "btcusdt", "BTC-USDT"] {
            assert_eq!(native(given).as_deref(), Some("BTC-USDT"), "{given}");
        }
        assert_eq!(native("BTC/USD:BTC").as_deref(), Some("BTC-USD"));
        for given in ["", "BTC", "USDT", "/USDT", "BTC/", "BTC USDT"] {
            assert_eq!(native(given), None, "{given}");
        }
    }
}
