//! Public trades and order books as they happen.

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::warn;
use tradersdk_core::exchange::{ExchangeConfig, ExchangeResult};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    ObservedMarketDataEvent, OrderbookLevel, PublicTrade, StreamObservation, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::config::{NAME, PUBLIC_WS};

const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Most pairs in one request.
const PAIRS_AT_ONCE: usize = 30;

/// Depths of the spot order book. Contracts have 25 levels only.
const SPOT_DEPTHS: [u32; 4] = [25, 50, 100, 200];
const DEFAULT_DEPTH: u32 = 50;
const SWAP_DEPTH: u32 = 25;

/// Older books in a row after which the connection is taken to be broken.
const OLD_BOOKS: u32 = 5;

/// Trade ids remembered for each pair. LBank repeats the latest trades to a new
/// subscriber.
const REMEMBERED: usize = 1_000;

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of LBank.
///
/// Every order book is a complete one. A new subscriber first gets the latest
/// trades of each symbol. The stream connects again by itself. It ends when the
/// reader has gone, and when LBank refuses a subscription, for example to an
/// unknown symbol: the reason is in the log. A stream made with
/// [`MarketStreamService::subscribe_observed`] reports the refusal and goes on.
/// LBank has no test network: a stream asked for one does not connect.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    url: String,
    silence: Duration,
}

impl MarketStreamService {
    #[must_use]
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        Self {
            market_type,
            url: if testnet { "" } else { PUBLIC_WS }.to_owned(),
            silence: SILENCE,
        }
    }

    /// Stream with these settings. No credentials are needed.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Unsupported`](tradersdk_core::ErrorKind::Unsupported) for the
    /// test network: there is none.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        config.choose(NAME, (), None)?;
        let stream = Self::new(config.testnet, config.market_type);
        if config.ws_host.is_none() {
            return Ok(stream);
        }
        let url = config.ws_url(stream.get_ws_url());
        Ok(stream.with_ws_url(url))
    }

    /// Connect to another server.
    #[must_use]
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.url = url.into();
        self
    }

    #[must_use]
    pub fn get_ws_url(&self) -> &str {
        &self.url
    }

    /// Events with what happened to the connection, in one ordered channel.
    pub async fn subscribe_observed(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<ObservedMarketDataEvent>, JoinHandle<()>)> {
        self.refuse_testnet()?;
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let output = Output::Observed {
            tx,
            attempt: String::new(),
            sequence: 0,
        };
        Ok((rx, self.spawn(&subscription, output)))
    }

    fn refuse_testnet(&self) -> Result<()> {
        anyhow::ensure!(!self.url.is_empty(), "lbank has no test network");
        Ok(())
    }

    fn spawn(&self, subscription: &MarketDataSubscription, output: Output) -> JoinHandle<()> {
        let reader = output.clone();
        let stream = Stream {
            url: self.url.clone(),
            silence: self.silence,
            requests: requests(self.market_type, subscription),
            output,
            connected_before: false,
            seen: HashMap::new(),
        };
        tokio::spawn(async move {
            tokio::select! {
                () = reader.closed() => {}
                () = stream.run() => {}
            }
        })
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
        self.refuse_testnet()?;
        let (tx, rx) = mpsc::channel(buffer.max(1));
        Ok((rx, self.spawn(&subscription, Output::Plain(tx))))
    }
}

/// The reader has gone, or has not taken an event in time.
struct Gone;

/// Why a connection is over.
enum End {
    Gone,
    /// To be opened again.
    Lost(&'static str),
    /// LBank does not accept a subscription.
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

/// One request for one topic of up to 30 pairs.
#[derive(Debug, Clone)]
struct Request {
    topic: &'static str,
    channel: &'static str,
    pairs: Vec<String>,
    depth: Option<u32>,
}

impl Request {
    fn name(&self, pair: &str) -> String {
        format!("{}.{pair}", self.topic)
    }
}

fn requests(market: MarketType, subscription: &MarketDataSubscription) -> Vec<Request> {
    let (channel, depth) = match market {
        MarketType::Spot => ("spot", selected_depth(subscription.book_depth)),
        MarketType::Swap => ("linear", SWAP_DEPTH),
    };
    let pairs: Vec<String> = subscription
        .symbols
        .iter()
        .map(|symbol| native(market, symbol))
        .collect();
    let topics = [
        ("trade", subscription.trades, None),
        ("depth", subscription.book, Some(depth)),
    ];
    let mut requests = Vec::new();
    for (topic, wanted, depth) in topics {
        if !wanted {
            continue;
        }
        requests.extend(pairs.chunks(PAIRS_AT_ONCE).map(|pairs| Request {
            topic,
            channel,
            pairs: pairs.to_vec(),
            depth,
        }));
    }
    requests
}

/// The name of an instrument on LBank: `BTC/USDT` is `btc_usdt` on spot, and
/// `BTC/USDT:USDT` is `BTCUSDT`.
fn native(market: MarketType, symbol: &str) -> String {
    let symbol = symbol.trim();
    let pair = symbol.split(':').next().unwrap_or_default();
    match market {
        MarketType::Spot => pair.replace(['/', '-'], "_").to_ascii_lowercase(),
        MarketType::Swap => pair.replace(['/', '-', '_'], "").to_ascii_uppercase(),
    }
}

/// The depth next to the one asked for.
fn selected_depth(requested: Option<u32>) -> u32 {
    let wanted = requested.unwrap_or(DEFAULT_DEPTH);
    SPOT_DEPTHS
        .into_iter()
        .min_by_key(|depth| depth.abs_diff(wanted))
        .unwrap_or(DEFAULT_DEPTH)
}

/// The latest trade ids of a pair.
#[derive(Default)]
struct Seen {
    ids: HashSet<String>,
    order: VecDeque<String>,
}

impl Seen {
    /// `false` when the id was there before.
    fn add(&mut self, id: &str) -> bool {
        if !self.ids.insert(id.to_owned()) {
            return false;
        }
        self.order.push_back(id.to_owned());
        if self.order.len() > REMEMBERED {
            if let Some(oldest) = self.order.pop_front() {
                self.ids.remove(&oldest);
            }
        }
        true
    }
}

/// Subscriptions without an answer yet, as `topic.pair`.
struct Asked {
    waiting: HashMap<String, String>,
    until: Instant,
}

struct Stream {
    url: String,
    silence: Duration,
    requests: Vec<Request>,
    output: Output,
    connected_before: bool,
    seen: HashMap<String, Seen>,
}

fn ping() -> String {
    json!({ "op": "ping", "ts": timestamp_ms() }).to_string()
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
                    tracing::error!("lbank: the market stream ends, {reason}");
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
            .ping(Ping::Text(PING_EVERY, ping))
            .idle_timeout(self.silence);
        let socket = match WsConnection::connect(config).await {
            Ok(socket) => socket,
            Err(error) => {
                warn!("lbank: no market stream: {error}");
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
        let mut asked = self.subscribe(&mut socket).await?;
        if self.connected_before {
            self.output
                .send(MarketDataEvent::Reconnected {
                    exchange: NAME.into(),
                    ts_local_ns: now_ns(),
                })
                .await?;
        }
        self.connected_before = true;
        // The sequence of the last book of each pair, and the older ones since.
        let mut books: HashMap<String, (u64, u32)> = HashMap::new();
        loop {
            let frame = match asked.waiting.is_empty() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(asked.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("lbank: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("lbank: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            if message["op"] == "ping" {
                let pong = json!({ "op": "pong", "ts": message["ts"] });
                let sent = socket.send(pong.to_string()).await;
                sent.map_err(|_| End::Lost(LOOP_ENDED))?;
                continue;
            }
            // Answers name the operation inside their data.
            if message["data"]["op"] == "sub" || message["op"] == "sub" {
                self.answered(&message, &mut asked, local_ns).await?;
                continue;
            }
            match message["tps"]["t"].as_str() {
                Some("trade") => self.trades(&message, local_ns).await?,
                Some("depth") => {
                    let Some(book) = parse_book(&message["data"], local_ns) else {
                        warn!("lbank: unreadable order book");
                        continue;
                    };
                    let sequence = book.last_seq.unwrap_or(0);
                    let last = books.entry(book.symbol.clone()).or_default();
                    if sequence < last.0 {
                        last.1 += 1;
                        if last.1 >= OLD_BOOKS {
                            warn!("lbank: {} books go back, connecting again", book.symbol);
                            return Err(End::Lost(LOOP_ENDED));
                        }
                        continue;
                    }
                    *last = (sequence, 0);
                    self.output.send(MarketDataEvent::Book(book)).await?;
                }
                _ => {}
            }
        }
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Asked, End> {
        let mut waiting = HashMap::new();
        for (index, request) in self.requests.clone().into_iter().enumerate() {
            let id = format!("initial-{index}");
            let mut params = json!({ "pairs": request.pairs });
            if let Some(depth) = request.depth {
                params["l"] = json!(depth);
            }
            let body = json!({
                "op": "sub",
                "ts": timestamp_ms(),
                "tid": id,
                "tps": [{ "t": request.topic, "ch": request.channel, "p": params }],
            });
            let sent = socket.send(body.to_string()).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            let topics: Vec<String> = request.pairs.iter().map(|p| request.name(p)).collect();
            waiting.extend(topics.iter().map(|topic| (topic.clone(), id.clone())));
            let observation = StreamObservation::SubscriptionSent {
                request_id: id,
                topics,
            };
            self.output.observe(observation, now_ns()).await?;
        }
        Ok(Asked {
            waiting,
            until: Instant::now() + ANSWER,
        })
    }

    async fn answered(
        &mut self,
        message: &Value,
        asked: &mut Asked,
        local_ns: i64,
    ) -> Result<(), End> {
        let topic = message["tps"]["t"].as_str().unwrap_or_default();
        let pair = message["tps"]["p"]["pairs"][0].as_str().unwrap_or_default();
        let name = format!("{topic}.{pair}");
        let code = &message["data"]["code"];
        let success = code == 200 || code == "200";
        let observation = match asked.waiting.remove(&name) {
            Some(request_id) => StreamObservation::SubscriptionResponse {
                request_id,
                topics: vec![name.clone()],
                success,
            },
            None => StreamObservation::UncorrelatedSubscriptionResponse,
        };
        self.output.observe(observation, local_ns).await?;
        if success {
            return Ok(());
        }
        let reason = message["data"]["message"]
            .as_str()
            .unwrap_or("no reason given");
        let refused = format!("the subscription to {name} is refused: {reason}");
        warn!("lbank: {refused}");
        match self.output.observed() {
            true => Ok(()),
            false => Err(End::Refused(refused)),
        }
    }

    async fn trades(&mut self, message: &Value, local_ns: i64) -> Result<(), Gone> {
        let symbol = message["data"]["s"].as_str().unwrap_or_default();
        let rows = message["data"]["x"]
            .as_array()
            .map_or(&[][..], Vec::as_slice);
        let rejected = || StreamObservation::TradeParseRejected {
            topic: format!("trade.{symbol}"),
        };
        if symbol.is_empty() || rows.is_empty() {
            return self.output.observe(rejected(), local_ns).await;
        }
        for row in rows {
            let Some(trade) = parse_trade(symbol, row, local_ns) else {
                warn!("lbank: unreadable trade of {symbol}");
                self.output.observe(rejected(), local_ns).await?;
                continue;
            };
            let seen = self.seen.entry(symbol.to_owned()).or_default();
            if seen.add(&trade.trade_id) {
                self.output.send(MarketDataEvent::Trade(trade)).await?;
            }
        }
        Ok(())
    }
}

fn parse_trade(symbol: &str, row: &Value, local_ns: i64) -> Option<PublicTrade> {
    let side = match row["d"].as_str()? {
        "b" => TakerSide::Buy,
        "s" => TakerSide::Sell,
        _ => TakerSide::Unknown,
    };
    let price = parse_num(&row["p"]).filter(|price| *price > 0.0)?;
    let quantity = parse_num(&row["z"]).filter(|quantity| *quantity > 0.0)?;
    let time = &row["t"];
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: symbol.to_owned(),
        trade_id: row["i"].as_str().filter(|id| !id.is_empty())?.to_owned(),
        price,
        quantity,
        taker_side: side,
        ts_exchange_ms: time.as_i64().or_else(|| time.as_str()?.parse().ok())?,
        ts_local_ns: local_ns,
    })
}

fn parse_book(data: &Value, local_ns: i64) -> Option<BookUpdate> {
    let sequence = data["q"]
        .as_u64()
        .or_else(|| data["q"].as_str()?.parse().ok())?;
    let symbol = data["s"].as_str().filter(|symbol| !symbol.is_empty())?;
    Some(BookUpdate {
        exchange: NAME.into(),
        symbol: symbol.to_owned(),
        kind: BookUpdateKind::Snapshot,
        bids: parse_levels(&data["b"])?,
        asks: parse_levels(&data["a"])?,
        first_seq: Some(sequence),
        last_seq: Some(sequence),
        prev_seq: None,
        ts_exchange_ms: data["t"].as_i64().unwrap_or(0),
        ts_local_ns: local_ns,
    })
}

fn parse_levels(value: &Value) -> Option<Vec<OrderbookLevel>> {
    value
        .as_array()?
        .iter()
        .map(|level| {
            Some(OrderbookLevel::new(
                parse_num(level.get(0)?)?,
                parse_num(level.get(1)?)?,
            ))
        })
        .collect()
}

fn parse_num(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|number: &f64| number.is_finite())
}
