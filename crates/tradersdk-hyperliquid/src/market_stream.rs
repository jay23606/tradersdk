//! Public trades and order books as they happen.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::warn;
use tradersdk_core::exchange::{Exchange, ExchangeConfig};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    ObservedMarketDataEvent, OrderbookLevel, PublicTrade, StreamObservation, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::config::{NAME, PING, WS, WS_TEST};
use crate::trader::HyperliquidTrader;

/// The exchange closes a connection it has heard nothing on for a minute.
const PING_EVERY: Duration = Duration::from_secs(20);
/// Pings are answered, so a longer silence is a dead connection.
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// How long an observed event waits for its reader.
const READER: Duration = Duration::from_secs(5);

/// Most levels of a side of the book.
const BOOK_DEPTH: u32 = 20;
/// Levels of a side of the book the exchange sends often. The whole book comes
/// only every several seconds, so it is asked for only by a deeper request.
const FAST_DEPTH: u32 = 5;

/// Reasons of a lost connection, as observers get them.
const SEND_FAILED: &str = "subscribe_send_failed";
const LOOP_ENDED: &str = "read_or_write_loop_ended";

/// Public trades and order books of Hyperliquid.
///
/// Every update of a book is a whole book, without sequence numbers: a lost
/// update cannot be seen, and the next one repairs the book. The book has 5
/// levels a side and comes about twice a second. A `book_depth` above 5 gives
/// up to 20 levels, which the exchange sends only every several seconds. Events
/// name an instrument as the exchange does: `BTC`, `PURR/USDC`, `@107`.
///
/// The stream connects again by itself and then passes on the latest trades it
/// missed, at most as many as the exchange repeats. It ends when the reader has
/// gone, and when the exchange refuses a subscription: the reason is in the
/// log. A stream made with [`MarketStreamService::subscribe_observed`] reports
/// the refusal and goes on.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    config: ExchangeConfig,
    url: String,
    silence: Duration,
}

impl MarketStreamService {
    #[must_use]
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        Self::with_config(ExchangeConfig::new(market_type).testnet(testnet))
    }

    /// The stream with these settings. Credentials are not needed. A clone of
    /// the config of a trader shares its list of instruments.
    #[must_use]
    pub fn with_config(config: ExchangeConfig) -> Self {
        let url = if config.testnet { WS_TEST } else { WS };
        Self {
            url: config.ws_url(url),
            config,
            silence: SILENCE,
        }
    }

    /// Connect to another server.
    #[must_use]
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.url = url.into();
        self
    }

    /// Ask another server for the instruments.
    #[must_use]
    pub fn with_http_url(mut self, url: impl Into<String>) -> Self {
        self.config = self.config.http_host(url);
        self
    }

    #[must_use]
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
        Ok((rx, self.spawn(&subscription, output).await?))
    }

    /// The exchange closes the connection, without a word, on a coin it does
    /// not have: only coins of its list are asked for.
    async fn coins(&self, symbols: &[String]) -> Result<Vec<String>> {
        let trader = HyperliquidTrader::with_config(self.config.clone())?;
        let mut coins = Vec::with_capacity(symbols.len());
        for symbol in symbols {
            let instrument = trader.instrument(symbol).await?;
            if !coins.contains(&instrument.native) {
                coins.push(instrument.native.clone());
            }
        }
        Ok(coins)
    }

    async fn spawn(
        &self,
        subscription: &MarketDataSubscription,
        output: Output,
    ) -> Result<JoinHandle<()>> {
        let mut topics = Vec::new();
        for coin in self.coins(&subscription.symbols).await? {
            if subscription.trades {
                topics.push(Topic::new("trades", &coin));
            }
            if subscription.book {
                topics.push(Topic::new("l2Book", &coin));
            }
        }
        let depth = subscription
            .book_depth
            .unwrap_or(FAST_DEPTH)
            .clamp(1, BOOK_DEPTH);
        let reader = output.clone();
        let stream = Stream {
            url: self.url.clone(),
            silence: self.silence,
            depth: depth as usize,
            topics,
            output,
            connected_before: false,
            seen: HashMap::new(),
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
        self.config.market_type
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

/// The reader has gone, or has not taken an event in time.
struct Gone;

/// Why a connection is over.
enum End {
    Gone,
    /// To be opened again.
    Lost(&'static str),
    /// The exchange does not accept a subscription.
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

/// One subscription.
#[derive(Clone, PartialEq, Eq)]
struct Topic {
    kind: &'static str,
    coin: String,
}

impl Topic {
    fn new(kind: &'static str, coin: &str) -> Self {
        Self {
            kind,
            coin: coin.to_owned(),
        }
    }

    fn name(&self) -> String {
        format!("{}.{}", self.kind, self.coin)
    }
}

/// The newest trades passed on for a coin.
#[derive(Default)]
struct Seen {
    time: i64,
    /// Trades of that moment.
    ids: HashSet<u64>,
}

impl Seen {
    /// Whether a trade is new, noting it.
    fn note(&mut self, time: i64, id: u64) -> bool {
        if time > self.time {
            self.time = time;
            self.ids.clear();
        }
        time == self.time && self.ids.insert(id)
    }
}

struct Stream {
    url: String,
    silence: Duration,
    depth: usize,
    topics: Vec<Topic>,
    output: Output,
    connected_before: bool,
    seen: HashMap<String, Seen>,
}

/// What one connection still waits for.
struct Asked {
    /// Subscriptions without an answer, by request id.
    pending: Vec<(String, Topic)>,
    /// Coins whose list of old trades has not come.
    snapshots: HashSet<String>,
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
                    tracing::error!("hyperliquid: the market stream ends, {reason}");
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
            .ping(Ping::Text(PING_EVERY, || PING.to_owned()))
            .idle_timeout(self.silence);
        let socket = match WsConnection::connect(config).await {
            Ok(socket) => socket,
            Err(error) => {
                warn!("hyperliquid: no market stream: {error}");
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
        loop {
            let frame = match asked.pending.is_empty() {
                true => socket.next().await,
                false => match tokio::time::timeout_at(asked.until, socket.next()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        warn!("hyperliquid: no answer to a subscription, connecting again");
                        return Err(End::Lost(LOOP_ENDED));
                    }
                },
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("hyperliquid: market stream lost: {error}");
                    return Err(End::Lost(LOOP_ENDED));
                }
            };
            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                self.output
                    .observe(StreamObservation::MalformedText, local_ns)
                    .await?;
                continue;
            };
            let data = &message["data"];
            match message["channel"].as_str() {
                Some("subscriptionResponse") => {
                    self.answered(data, &mut asked, local_ns).await?;
                }
                Some("error") => {
                    let reason = data.as_str().unwrap_or("no reason given");
                    self.refused(reason, &mut asked, local_ns).await?;
                }
                Some("trades") => self.trades(data, &mut asked, local_ns).await?,
                Some("l2Book") => self.book(data, local_ns).await?,
                _ => {}
            }
        }
    }

    async fn subscribe(&mut self, socket: &mut WsConnection) -> Result<Asked, End> {
        let mut pending = Vec::with_capacity(self.topics.len());
        let mut snapshots = HashSet::new();
        for (index, topic) in self.topics.iter().enumerate() {
            let id = format!("initial-{index}");
            let mut request = json!({
                "method": "subscribe",
                "subscription": { "type": topic.kind, "coin": topic.coin },
            });
            if topic.kind == "l2Book" && self.depth <= FAST_DEPTH as usize {
                request["subscription"]["fast"] = json!(true);
            }
            let sent = socket.send(request.to_string()).await;
            sent.map_err(|_| End::Lost(SEND_FAILED))?;
            if topic.kind == "trades" {
                snapshots.insert(topic.coin.clone());
            }
            let observation = StreamObservation::SubscriptionSent {
                request_id: id.clone(),
                topics: vec![topic.name()],
            };
            self.output.observe(observation, now_ns()).await?;
            pending.push((id, topic.clone()));
        }
        Ok(Asked {
            pending,
            snapshots,
            until: Instant::now() + ANSWER,
        })
    }

    async fn answered(
        &mut self,
        data: &Value,
        asked: &mut Asked,
        local_ns: i64,
    ) -> Result<(), End> {
        let subscription = &data["subscription"];
        let position = asked.pending.iter().position(|(_, topic)| {
            subscription["type"] == topic.kind && subscription["coin"] == topic.coin.as_str()
        });
        let observation = match position {
            Some(position) => {
                let (request_id, topic) = asked.pending.remove(position);
                StreamObservation::SubscriptionResponse {
                    request_id,
                    topics: vec![topic.name()],
                    success: true,
                }
            }
            None => StreamObservation::UncorrelatedSubscriptionResponse,
        };
        self.output.observe(observation, local_ns).await?;
        Ok(())
    }

    /// An error names the request it answers only by repeating it.
    async fn refused(&mut self, reason: &str, asked: &mut Asked, local_ns: i64) -> Result<(), End> {
        warn!("hyperliquid: market stream: {reason}");
        // Repeating a subscription is complained about and harms nothing.
        if reason.starts_with("Already") {
            return Ok(());
        }
        let position = asked.pending.iter().position(|(_, topic)| {
            reason.contains(&format!("\"{}\"", topic.kind))
                && reason.contains(&format!("\"{}\"", topic.coin))
        });
        if let Some(position) = position {
            let (request_id, topic) = asked.pending.remove(position);
            let observation = StreamObservation::SubscriptionResponse {
                request_id,
                topics: vec![topic.name()],
                success: false,
            };
            self.output.observe(observation, local_ns).await?;
        }
        if self.output.observed() {
            Ok(())
        } else {
            Err(End::Refused(reason.to_owned()))
        }
    }

    async fn trades(&mut self, data: &Value, asked: &mut Asked, local_ns: i64) -> Result<(), Gone> {
        let rows = data.as_array().map_or(&[][..], Vec::as_slice);
        let mut trades = Vec::with_capacity(rows.len());
        for row in rows {
            match parse_trade(row, local_ns) {
                Some(trade) => trades.push(trade),
                None => {
                    warn!("hyperliquid: unreadable trade");
                    let topic = format!("trades.{}", row["coin"].as_str().unwrap_or_default());
                    let rejected = StreamObservation::TradeParseRejected { topic };
                    self.output.observe(rejected, local_ns).await?;
                }
            }
        }
        trades.sort_by_key(|(trade, _)| trade.ts_exchange_ms);
        // The first list of a connection is of trades made before it: after a
        // reconnect the missed ones of it are wanted, at the start none are.
        let coin = data[0]["coin"].as_str().unwrap_or_default();
        let old = asked.snapshots.remove(coin) && !self.seen.contains_key(coin);
        for (trade, id) in trades {
            let seen = self.seen.entry(trade.symbol.clone()).or_default();
            if seen.note(trade.ts_exchange_ms, id) && !old {
                self.output.send(MarketDataEvent::Trade(trade)).await?;
            }
        }
        Ok(())
    }

    async fn book(&mut self, data: &Value, local_ns: i64) -> Result<(), Gone> {
        match parse_book(data, self.depth, local_ns) {
            Some(book) => self.output.send(MarketDataEvent::Book(book)).await,
            None => {
                warn!("hyperliquid: unreadable order book");
                Ok(())
            }
        }
    }
}

/// A trade and its number.
fn parse_trade(row: &Value, local_ns: i64) -> Option<(PublicTrade, u64)> {
    let id = row["tid"].as_u64()?;
    let price = parse_num(&row["px"]).filter(|price| *price > 0.0)?;
    let quantity = parse_num(&row["sz"]).filter(|quantity| *quantity > 0.0)?;
    let trade = PublicTrade {
        exchange: NAME.into(),
        symbol: row["coin"].as_str()?.to_owned(),
        trade_id: id.to_string(),
        price,
        quantity,
        taker_side: match row["side"].as_str()? {
            "B" => TakerSide::Buy,
            "A" => TakerSide::Sell,
            _ => TakerSide::Unknown,
        },
        ts_exchange_ms: row["time"].as_i64()?,
        ts_local_ns: local_ns,
    };
    Some((trade, id))
}

fn parse_book(data: &Value, depth: usize, local_ns: i64) -> Option<BookUpdate> {
    let side = |index: usize| -> Option<Vec<OrderbookLevel>> {
        data["levels"][index]
            .as_array()?
            .iter()
            .take(depth)
            .map(|level| {
                Some(OrderbookLevel::new(
                    parse_num(&level["px"])?,
                    parse_num(&level["sz"])?,
                ))
            })
            .collect()
    };
    Some(BookUpdate {
        exchange: NAME.into(),
        symbol: data["coin"].as_str()?.to_owned(),
        kind: BookUpdateKind::Snapshot,
        bids: side(0)?,
        asks: side(1)?,
        first_seq: None,
        last_seq: None,
        prev_seq: None,
        ts_exchange_ms: data["time"].as_i64()?,
        ts_local_ns: local_ns,
    })
}

fn parse_num(value: &Value) -> Option<f64> {
    value.as_f64().or_else(|| value.as_str()?.parse().ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tradersdk_testkit::{Answer, MockHttp, MockWs};

    /// A connection that stops answering, pongs included, is given up.
    #[tokio::test]
    async fn a_silent_connection_is_opened_again() {
        let server = MockHttp::start().await;
        server.on_fn("POST", "/info", |request| {
            let name = match request.json()["type"].as_str() {
                Some("meta") => "meta",
                _ => "meta_ctxs",
            };
            let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
            Answer::text(200, std::fs::read_to_string(path).unwrap())
        });
        let socket = MockWs::start(|frame| match frame["method"].as_str() {
            Some("subscribe") => vec![json!({ "channel": "subscriptionResponse", "data": frame })],
            _ => Vec::new(),
        })
        .await;
        let mut stream = MarketStreamService::new(false, MarketType::Swap)
            .with_http_url(server.url())
            .with_ws_url(socket.url());
        stream.silence = Duration::from_millis(300);
        let asked = MarketDataSubscription::trades_and_book(&["BTC"]);
        let (mut events, task) = stream.subscribe(asked, 16).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
        assert!(matches!(
            event,
            Ok(Some(MarketDataEvent::Reconnected { .. }))
        ));
        assert!(socket.connections().len() >= 2);
        task.abort();
    }

    /// The whole book comes too rarely to be what a caller gets by default.
    #[tokio::test]
    async fn the_frequent_book_is_asked_for_unless_more_levels_are_wanted() {
        let server = MockHttp::start().await;
        server.on_fn("POST", "/info", |request| {
            let name = match request.json()["type"].as_str() {
                Some("meta") => "meta",
                _ => "meta_ctxs",
            };
            let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
            Answer::text(200, std::fs::read_to_string(path).unwrap())
        });
        for (depth, fast) in [(None, json!(true)), (Some(20), Value::Null)] {
            let (asked, mut frames) = mpsc::unbounded_channel();
            let socket = MockWs::start(move |frame| {
                let _ = asked.send(frame.clone());
                vec![json!({ "channel": "subscriptionResponse", "data": frame })]
            })
            .await;
            let stream = MarketStreamService::new(false, MarketType::Swap)
                .with_http_url(server.url())
                .with_ws_url(socket.url());
            let mut wanted = MarketDataSubscription::trades_and_book(&["BTC"]);
            (wanted.trades, wanted.book_depth) = (false, depth);
            let (_events, task) = stream.subscribe(wanted, 16).await.unwrap();
            let sent = tokio::time::timeout(Duration::from_secs(5), frames.recv()).await;
            assert_eq!(sent.unwrap().unwrap()["subscription"]["fast"], fast);
            task.abort();
        }
    }
}
