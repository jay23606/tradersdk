//! Public trades and order books as they happen.

use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tracing::{error, warn};
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeError, ExchangeResult};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    OrderbookLevel, PublicTrade, TakerSide,
};
use tradersdk_core::num::decimal_to_f64;
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::api::{Access, Api, Params};
use crate::config::{books_ws, trades_ws, NAME};
use crate::wire::{Depth, Level};

/// Binance answers a ping at once, so a longer silence is a dead connection.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answers to the subscriptions.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// Most streams in one request: Binance closes the connection after a longer
/// message.
const STREAMS_AT_ONCE: usize = 100;

/// The spot market takes five messages a second.
const BETWEEN_REQUESTS: Duration = Duration::from_millis(250);

/// Most streams in one connection. Binance allows 1024.
const STREAMS_IN_ONE: usize = 1_000;

/// Messages read ahead of the reader.
const AHEAD: usize = 1_024;

/// Order books asked for at the same time.
const BOOKS_AT_ONCE: usize = 5;

/// The pause before an order book is asked for again.
const AGAIN: Duration = Duration::from_secs(1);

/// Levels on each side of an order book.
const DEFAULT_DEPTH: u32 = 1_000;
const LEAST_DEPTH: u32 = 100;

/// Public trades and order books of Binance.
///
/// The stream connects again by itself, and asks for a new order book when
/// updates are missing. It ends when the reader has gone, and when Binance does
/// not know a symbol or refuses a subscription: the reason is in the log.
///
/// What is special about Binance:
///
/// - It accepts a subscription to an unknown symbol and stays silent, so the
///   symbols are compared with its price list before the first connection.
/// - An order book starts with a request over HTTP. The start of many books
///   takes a while: a book of 1000 levels costs 50 of the 6000 points that an
///   address has each minute on the spot market, and 20 of 2400 on the
///   contracts. A smaller `book_depth` costs less.
/// - The updates change every level, also those below `book_depth`, which is
///   only the size of the first book: from 100 to 1000, on the spot market to
///   5000.
/// - Binance does not say when the first book of a spot instrument was made, so
///   its `ts_exchange_ms` is 0.
/// - A trade of a contract is what one order took at one price
///   (`aggTrade`), and its id is the id of that group.
/// - Contracts send trades and order books over two connections. When one is
///   lost, both are opened again.
#[derive(Clone)]
pub struct MarketStreamService {
    api: Api,
    silence: Duration,
    again: Duration,
}

impl MarketStreamService {
    /// The stream of the exchange or its testnet.
    ///
    /// # Panics
    ///
    /// When the TLS library cannot start. [`MarketStreamService::with_config`]
    /// returns that as an error.
    #[must_use]
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        let config = ExchangeConfig::new(market_type).testnet(testnet);
        Self::with_config(config).expect("the HTTP client starts")
    }

    /// The stream with other addresses. Credentials are not needed.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            api: Api::new(config)?,
            silence: SILENCE,
            again: AGAIN,
        })
    }

    /// The connections that a subscription needs.
    fn routes(&self, subscription: &MarketDataSubscription) -> ExchangeResult<Vec<Route>> {
        let market = self.api.market();
        let symbols = natives(&subscription.symbols);
        let names = |kind: &str| -> Vec<String> {
            let name = |symbol: &String| format!("{}@{kind}", symbol.to_lowercase());
            symbols.iter().map(name).collect()
        };
        let trades = match (subscription.trades, market) {
            (false, _) => Vec::new(),
            (true, MarketType::Spot) => names("trade"),
            (true, MarketType::Swap) => names("aggTrade"),
        };
        let books = match subscription.book {
            false => Vec::new(),
            true => names("depth@100ms"),
        };
        let groups = match market {
            MarketType::Spot => vec![(trades_ws(market), [trades, books].concat())],
            MarketType::Swap => vec![(trades_ws(market), trades), (books_ws(market), books)],
        };
        let config = self.api.config();
        let mut routes = Vec::new();
        for (host, streams) in groups {
            let url = config.ws_url(config.choose(NAME, host.live, Some(host.test))?);
            for streams in streams.chunks(STREAMS_IN_ONE) {
                routes.push(Route {
                    url: url.clone(),
                    streams: streams.to_vec(),
                });
            }
        }
        Ok(routes)
    }
}

#[async_trait]
impl MarketDataStream for MarketStreamService {
    fn exchange_name(&self) -> &str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.api.market()
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let routes = self.routes(&subscription)?;
        anyhow::ensure!(!routes.is_empty(), "binance: nothing to subscribe to");
        let depth = subscription.book_depth.unwrap_or(DEFAULT_DEPTH);
        let (output, events) = mpsc::channel(buffer.max(1));
        let reader = output.clone();
        let stream = Stream {
            api: self.api.clone(),
            symbols: natives(&subscription.symbols),
            books: subscription.book,
            depth: depth.max(LEAST_DEPTH),
            routes,
            output,
            silence: self.silence,
            again: self.again,
            symbols_known: false,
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

/// One connection.
struct Route {
    url: String,
    streams: Vec<String>,
}

/// The reader has gone.
struct Gone;

/// Why the connections are over.
enum End {
    Gone,
    /// To be opened again.
    Lost(String),
    /// Binance does not have what is asked for.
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
    api: Api,
    symbols: Vec<String>,
    books: bool,
    depth: u32,
    routes: Vec<Route>,
    output: mpsc::Sender<MarketDataEvent>,
    silence: Duration,
    again: Duration,
    symbols_known: bool,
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
                    error!("binance: the market stream ends, {reason}");
                    return;
                }
                End::Lost(reason) => warn!("binance: market stream lost: {reason}"),
            }
            if started.elapsed() >= STABLE {
                pauses = Backoff::default();
            }
            tokio::time::sleep(pauses.next_pause()).await;
        }
    }

    /// Connect and read until a connection is over.
    async fn attempt(&mut self) -> Result<Infallible, End> {
        if !self.symbols_known {
            self.check_symbols().await?;
            self.symbols_known = true;
        }
        let mut unanswered = HashSet::new();
        let mut sockets = JoinSet::new();
        let (sender, mut frames) = mpsc::channel(AHEAD);
        for route in &self.routes {
            let socket = self.connect(route, &mut unanswered).await?;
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
        let mut books = Books {
            api: self.api.clone(),
            depth: self.depth,
            again: self.again,
            output: self.output.clone(),
            books: HashMap::new(),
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
                    let Ok(message) = serde_json::from_str::<Value>(&text) else {
                        warn!("binance: unreadable message in the market stream");
                        continue;
                    };
                    if self.event(&message, &mut books, local_ns).await? {
                        continue;
                    }
                    let waited = !unanswered.is_empty();
                    answered(&message, &mut unanswered)?;
                    // A book that is older than its subscription has no use.
                    if waited && unanswered.is_empty() && self.books {
                        books.ask_for(&self.symbols);
                    }
                }
                Some(answer) = books.asked.join_next() => {
                    let Ok((symbol, local_ns, answer)) = answer else {
                        return Err(End::Lost("a request has failed".into()));
                    };
                    books.arrived(symbol, answer, local_ns).await?;
                }
                () = tokio::time::sleep_until(until), if !unanswered.is_empty() => {
                    return Err(End::Lost("no answer to a subscription".into()));
                }
            }
        }
    }

    async fn check_symbols(&self) -> Result<(), End> {
        #[derive(Deserialize)]
        struct Price {
            symbol: String,
        }
        let (path, weight) = match self.api.market() {
            MarketType::Spot => ("/api/v3/ticker/price", 4),
            MarketType::Swap => ("/fapi/v1/ticker/price", 2),
        };
        let prices: Vec<Price> = self
            .api
            .get(Access::Public, path, weight, &Params::default())
            .await?;
        let known: HashSet<&str> = prices.iter().map(|price| price.symbol.as_str()).collect();
        let unknown: Vec<&str> = self
            .symbols
            .iter()
            .map(String::as_str)
            .filter(|symbol| !known.contains(symbol))
            .collect();
        match unknown.is_empty() {
            true => Ok(()),
            false => Err(End::Refused(format!(
                "Binance does not know {}",
                unknown.join(", ")
            ))),
        }
    }

    /// Open a connection and ask for its streams.
    async fn connect(
        &self,
        route: &Route,
        unanswered: &mut HashSet<usize>,
    ) -> ExchangeResult<WsConnection> {
        let config = WsConfig::new(NAME, &route.url)
            .ping(Ping::Frame(PING_EVERY))
            .idle_timeout(self.silence);
        let mut socket = WsConnection::connect(config).await?;
        for (index, streams) in route.streams.chunks(STREAMS_AT_ONCE).enumerate() {
            if index > 0 {
                tokio::time::sleep(BETWEEN_REQUESTS).await;
            }
            let id = unanswered.len() + 1;
            let request = json!({"method": "SUBSCRIBE", "params": streams, "id": id});
            socket.send(request.to_string()).await?;
            unanswered.insert(id);
        }
        Ok(socket)
    }

    /// Pass an event on. `false` when the message is something else.
    async fn event(&self, message: &Value, books: &mut Books, local_ns: i64) -> Result<bool, End> {
        let data = message.get("data").unwrap_or(message);
        match data["e"].as_str() {
            Some("trade" | "aggTrade") => match parse_trade(data, local_ns) {
                Some(trade) => {
                    let event = MarketDataEvent::Trade(trade);
                    self.output.send(event).await.map_err(|_| Gone)?;
                }
                None => warn!("binance: unreadable trade in {}", message["stream"]),
            },
            Some("depthUpdate") => match parse_change(data, local_ns) {
                Some(change) => books.change(change).await?,
                None => warn!("binance: unreadable order book in {}", message["stream"]),
            },
            Some("serverShutdown") => return Err(End::Lost("the server shuts down".into())),
            Some(_) => {}
            None => return Ok(false),
        }
        Ok(true)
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

/// Take the answer to a subscription.
fn answered(message: &Value, unanswered: &mut HashSet<usize>) -> Result<(), End> {
    let refusal = message.get("error").unwrap_or(message);
    if let Some(code) = refusal["code"].as_i64() {
        let reason = refusal["msg"].as_str().unwrap_or("no reason given");
        return Err(End::Refused(format!(
            "a subscription is refused: {reason} ({code})"
        )));
    }
    let id = message["id"]
        .as_u64()
        .and_then(|id| usize::try_from(id).ok());
    if let Some(id) = id {
        unanswered.remove(&id);
    }
    Ok(())
}

/// A change of an order book.
#[derive(Debug)]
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

type Answer = (String, i64, ExchangeResult<Depth>);

/// The order books of the stream.
struct Books {
    api: Api,
    depth: u32,
    again: Duration,
    output: mpsc::Sender<MarketDataEvent>,
    books: HashMap<String, Book>,
    queue: VecDeque<String>,
    asked: JoinSet<Answer>,
}

impl Books {
    fn ask_for(&mut self, symbols: &[String]) {
        for symbol in symbols {
            self.books.insert(symbol.clone(), Book::Queued);
            self.queue.push_back(symbol.clone());
        }
        self.ask_next();
    }

    /// Ask for the next books of the queue.
    fn ask_next(&mut self) {
        while self.asked.len() < BOOKS_AT_ONCE {
            let Some(symbol) = self.queue.pop_front() else {
                return;
            };
            self.ask(symbol, Vec::new(), Duration::ZERO);
        }
    }

    fn ask(&mut self, symbol: String, changes: Vec<Change>, pause: Duration) {
        self.books.insert(symbol.clone(), Book::Asked(changes));
        let (api, depth) = (self.api.clone(), self.depth);
        self.asked.spawn(async move {
            tokio::time::sleep(pause).await;
            let answer = api.depth(&symbol, depth).await;
            (symbol, now_ns(), answer)
        });
    }

    /// Take an order book that was asked for.
    async fn arrived(
        &mut self,
        symbol: String,
        answer: ExchangeResult<Depth>,
        local_ns: i64,
    ) -> Result<(), End> {
        let Some(Book::Asked(changes)) = self.books.remove(&symbol) else {
            return Ok(());
        };
        let book = match answer {
            Ok(book) => book,
            Err(error) if error.kind() == ErrorKind::SymbolNotFound => {
                return Err(End::Refused(format!("Binance does not know {symbol}")));
            }
            Err(error) => {
                warn!("binance: no order book of {symbol}: {error}");
                let pause = error.retry_after().unwrap_or_default().max(self.again);
                self.ask(symbol, Vec::new(), pause);
                return Ok(());
            }
        };
        let last = book.last_update_id;
        let first = changes.iter().find(|change| change.last > last);
        if first.is_some_and(|change| change.before > last) {
            // The answer is older than the changes at hand.
            self.ask(symbol, changes, self.again);
            return Ok(());
        }
        self.books
            .insert(symbol.clone(), Book::Live { last, new: true });
        self.send(MarketDataEvent::Book(snapshot(symbol, book, local_ns)))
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
                    // The book is somewhere inside this change, not at its
                    // start.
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

/// The names of instruments on Binance, each once: `BTC/USDT` and
/// `BTC/USDT:USDT` are `BTCUSDT`.
fn natives(symbols: &[String]) -> Vec<String> {
    let mut names = Vec::new();
    for symbol in symbols {
        let pair = symbol.split(':').next().unwrap_or_default();
        let name = pair.trim().replace('/', "").to_uppercase();
        if !name.is_empty() && !names.contains(&name) {
            names.push(name);
        }
    }
    names
}

fn parse_trade(data: &Value, local_ns: i64) -> Option<PublicTrade> {
    let id = data.get("t").or_else(|| data.get("a"))?.as_u64()?;
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: data["s"].as_str()?.to_owned(),
        trade_id: id.to_string(),
        price: number(&data["p"])?,
        quantity: number(&data["q"])?,
        // Whether the buyer was in the book before.
        taker_side: match data["m"].as_bool()? {
            true => TakerSide::Sell,
            false => TakerSide::Buy,
        },
        ts_exchange_ms: data["T"].as_i64()?,
        ts_local_ns: local_ns,
    })
}

fn parse_change(data: &Value, local_ns: i64) -> Option<Change> {
    let last = data["u"].as_u64()?;
    // Numbers of a contract are shared by all contracts, so only `pu` names the
    // change before this one.
    let previous = data["pu"].as_u64();
    let before = match previous {
        Some(previous) => previous,
        None => data["U"].as_u64()?.checked_sub(1)?,
    };
    Some(Change {
        before,
        last,
        update: BookUpdate {
            exchange: NAME.into(),
            symbol: data["s"].as_str()?.to_owned(),
            kind: BookUpdateKind::Delta,
            bids: parse_levels(&data["b"])?,
            asks: parse_levels(&data["a"])?,
            first_seq: Some(before + 1),
            last_seq: Some(last),
            prev_seq: previous,
            ts_exchange_ms: data["T"].as_i64().or_else(|| data["E"].as_i64())?,
            ts_local_ns: local_ns,
        },
    })
}

fn parse_levels(value: &Value) -> Option<Vec<OrderbookLevel>> {
    let level = |row: &Value| Some(OrderbookLevel::new(number(&row[0])?, number(&row[1])?));
    value.as_array()?.iter().map(level).collect()
}

fn number(value: &Value) -> Option<f64> {
    value.as_str()?.parse().ok()
}

fn snapshot(symbol: String, book: Depth, local_ns: i64) -> BookUpdate {
    let levels = |side: Vec<Level>| {
        side.into_iter()
            .map(|Level(price, size)| {
                OrderbookLevel::new(decimal_to_f64(price), decimal_to_f64(size))
            })
            .collect()
    };
    BookUpdate {
        exchange: NAME.into(),
        symbol,
        kind: BookUpdateKind::Snapshot,
        bids: levels(book.bids),
        asks: levels(book.asks),
        first_seq: Some(book.last_update_id),
        last_seq: Some(book.last_update_id),
        prev_seq: None,
        ts_exchange_ms: book.time.unwrap_or_default() / 1_000,
        ts_local_ns: local_ns,
    }
}

#[cfg(test)]
mod tests;
