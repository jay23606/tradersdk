//! Public trades and order books as they happen.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::warn;
use tradersdk_core::exchange::{ErrorKind, ExchangeConfig, ExchangeResult};
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    OrderbookLevel, PublicTrade, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_core::ws::{Backoff, Frame, Ping, WsConfig, WsConnection};

use crate::api::{refusal, Refusal};
use crate::config::{NAME, WS, WS_TEST};
use crate::wire::{message, Arg, Params};

/// The test call is answered at once, so a longer silence is a dead connection.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How often the exchange is to ask whether the other side is still there.
const HEARTBEAT_SECONDS: i64 = 30;

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// A connection that lived this long was a good one: the pauses between
/// attempts start again from the shortest.
const STABLE: Duration = Duration::from_secs(60);

/// Public trades and order books of Deribit.
///
/// Order books are the whole book, whatever depth is asked, with changes every
/// 100 milliseconds. Sizes of an inverse perpetual are in US dollars.
///
/// The stream connects again by itself, and asks for a new order book when
/// updates are missing. It ends when the reader has gone, and when Deribit
/// refuses a subscription, for example to an unknown symbol: the reason is in
/// the log. Spot pairs routed to Coinbase have no public trades, so ask for
/// their order books alone.
#[derive(Debug, Clone)]
pub struct MarketStreamService {
    market_type: MarketType,
    url: String,
    silence: Duration,
}

impl MarketStreamService {
    pub fn new(testnet: bool, market_type: MarketType) -> Self {
        let url = if testnet { WS_TEST } else { WS };
        Self {
            market_type,
            url: url.to_owned(),
            silence: SILENCE,
        }
    }

    /// Stream with these settings. No credentials are needed.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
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
        self.market_type
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let reader = tx.clone();
        let stream = Stream {
            url: self.url.clone(),
            silence: self.silence,
            channels: channels(self.market_type, &subscription),
            output: tx,
            connected_before: false,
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

/// The name of an instrument on Deribit: `BTC/USD:BTC` is `BTC-PERPETUAL`,
/// `BTC/USDC:USDC` is `BTC_USDC-PERPETUAL` and the pair `BTC/USDC` is
/// `BTC_USDC`. A name of the exchange stays as it is.
fn native(market: MarketType, symbol: &str) -> String {
    let symbol = symbol.trim().to_ascii_uppercase();
    let pair = symbol.split(':').next().unwrap_or_default();
    let Some((base, quote)) = pair.split_once('/') else {
        return symbol;
    };
    match (market, quote) {
        (MarketType::Swap, "USD") => format!("{base}-PERPETUAL"),
        (MarketType::Swap, _) => format!("{base}_{quote}-PERPETUAL"),
        (MarketType::Spot, _) => format!("{base}_{quote}"),
    }
}

fn channels(market: MarketType, subscription: &MarketDataSubscription) -> Vec<String> {
    let mut channels = Vec::new();
    for symbol in &subscription.symbols {
        let name = native(market, symbol);
        if subscription.trades {
            channels.push(format!("trades.{name}.100ms"));
        }
        if subscription.book {
            channels.push(format!("book.{name}.100ms"));
        }
    }
    channels
}

/// Why a connection is over.
enum End {
    /// The reader has gone.
    Gone,
    /// To be opened again.
    Lost,
    /// Deribit does not accept a subscription.
    Refused(String),
}

#[derive(Deserialize)]
struct Incoming {
    id: Option<String>,
    method: Option<String>,
    params: Option<Published>,
    result: Option<Value>,
    error: Option<Refusal>,
}

#[derive(Deserialize)]
struct Published {
    #[serde(rename = "type")]
    kind: Option<String>,
    channel: Option<String>,
    data: Option<Value>,
}

/// Subscriptions without an answer yet, by request.
struct Asked {
    channels: HashMap<String, Vec<String>>,
    /// Requests for a new order book.
    again: HashSet<String>,
    requests: usize,
    until: Instant,
}

struct Stream {
    url: String,
    silence: Duration,
    channels: Vec<String>,
    output: mpsc::Sender<MarketDataEvent>,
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
                    tracing::error!("deribit: the market stream ends, {reason}");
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

    async fn send(&self, event: MarketDataEvent) -> Result<(), End> {
        self.output.send(event).await.map_err(|_| End::Gone)
    }

    /// Connect and read until the connection is over.
    async fn attempt(&mut self) -> Result<Infallible, End> {
        let config = WsConfig::new(NAME, &self.url)
            .ping(Ping::Text(PING_EVERY, test_message))
            .idle_timeout(self.silence);
        let mut socket = WsConnection::connect(config).await.map_err(|error| {
            warn!("deribit: no market stream: {error}");
            End::Lost
        })?;
        let params = Params::new().int("interval", HEARTBEAT_SECONDS);
        let heartbeat = message("heartbeat", "public/set_heartbeat", &params);
        put(&mut socket, heartbeat).await?;
        let mut asked = Asked {
            channels: HashMap::new(),
            again: HashSet::new(),
            requests: 0,
            until: Instant::now() + ANSWER,
        };
        ask(&mut socket, &mut asked, "subscribe", self.channels.clone()).await?;
        if self.connected_before {
            self.send(MarketDataEvent::Reconnected {
                exchange: NAME.into(),
                ts_local_ns: now_ns(),
            })
            .await?;
        }
        self.connected_before = true;
        // The last update of each order book. A book without one waits for a
        // snapshot.
        let mut books = HashMap::new();
        loop {
            let frame = match asked.channels.is_empty() {
                true => socket.next().await,
                false => tokio::time::timeout_at(asked.until, socket.next())
                    .await
                    .map_err(|_| {
                        warn!("deribit: no answer to a subscription, connecting again");
                        End::Lost
                    })?,
            };
            let local_ns = now_ns();
            let text = match frame {
                Ok(Frame::Text(text)) => text,
                Ok(Frame::Binary(_)) => continue,
                Err(error) => {
                    warn!("deribit: market stream lost: {error}");
                    return Err(End::Lost);
                }
            };
            let Ok(incoming) = serde_json::from_str::<Incoming>(&text) else {
                warn!("deribit: unreadable message in the market stream");
                continue;
            };
            if let Some(id) = &incoming.id {
                answered(id, &incoming, &mut asked)?;
                continue;
            }
            let Some(params) = incoming.params else {
                continue;
            };
            if incoming.method.as_deref() == Some("heartbeat") {
                if params.kind.as_deref() == Some("test_request") {
                    put(&mut socket, test_message()).await?;
                }
                continue;
            }
            let (Some(channel), Some(data)) = (params.channel, params.data) else {
                continue;
            };
            if channel.starts_with("trades.") {
                self.trades(&data, local_ns).await?;
            } else if channel.starts_with("book.")
                && !self.book(&data, &mut books, local_ns).await?
            {
                asked.requests += 1;
                let id = format!("again-{}", asked.requests);
                let params = Params::new().with("channels", Arg::Texts(vec![channel.clone()]));
                let leave = message("leave", "public/unsubscribe", &params);
                put(&mut socket, leave).await?;
                asked.again.insert(id.clone());
                asked.until = Instant::now() + ANSWER;
                ask(&mut socket, &mut asked, &id, vec![channel]).await?;
            }
        }
    }

    async fn trades(&self, data: &Value, local_ns: i64) -> Result<(), End> {
        for row in data.as_array().map_or(&[][..], Vec::as_slice) {
            match parse_trade(row, local_ns) {
                Some(trade) => self.send(MarketDataEvent::Trade(trade)).await?,
                None => warn!("deribit: unreadable trade"),
            }
        }
        Ok(())
    }

    /// Pass an order book on. `false` when updates are missing before this one.
    async fn book(
        &self,
        data: &Value,
        books: &mut HashMap<String, u64>,
        local_ns: i64,
    ) -> Result<bool, End> {
        let Some(book) = parse_book(data, local_ns) else {
            // What follows would not fit a book with this update left out.
            warn!("deribit: unreadable order book, asking for it again");
            let name = data["instrument_name"].as_str().unwrap_or_default();
            return Ok(books.remove(name).is_none());
        };
        if book.kind == BookUpdateKind::Delta {
            // An update ahead of the snapshot has nothing to change.
            let Some(previous) = books.get(&book.symbol).copied() else {
                return Ok(true);
            };
            if book.prev_seq != Some(previous) {
                books.remove(&book.symbol);
                self.send(MarketDataEvent::Gap {
                    exchange: NAME.into(),
                    symbol: book.symbol,
                    expected: Some(previous),
                    got: book.prev_seq,
                })
                .await?;
                return Ok(false);
            }
        }
        if let Some(sequence) = book.last_seq {
            books.insert(book.symbol.clone(), sequence);
        }
        self.send(MarketDataEvent::Book(book)).await?;
        Ok(true)
    }
}

fn test_message() -> String {
    message("test", "public/test", &Params::new())
}

async fn put(socket: &mut WsConnection, text: String) -> Result<(), End> {
    socket.send(text).await.map_err(|_| End::Lost)
}

async fn ask(
    socket: &mut WsConnection,
    asked: &mut Asked,
    id: &str,
    channels: Vec<String>,
) -> Result<(), End> {
    let params = Params::new().with("channels", Arg::Texts(channels.clone()));
    put(socket, message(id, "public/subscribe", &params)).await?;
    asked.channels.insert(id.to_owned(), channels);
    Ok(())
}

/// A channel that is refused is answered with an error or left out of the list
/// of those that were taken.
fn answered(id: &str, incoming: &Incoming, asked: &mut Asked) -> Result<(), End> {
    let Some(channels) = asked.channels.remove(id) else {
        return Ok(());
    };
    let again = asked.again.remove(id);
    let taken = incoming.result.as_ref().and_then(Value::as_array);
    let missing = channels
        .iter()
        .find(|channel| !taken.is_some_and(|taken| taken.iter().any(|name| name == *channel)));
    let Some(missing) = missing else {
        return Ok(());
    };
    let error = incoming.error.as_ref();
    let error = error.map(|error| refusal(error, "public/subscribe"));
    // A limit or a pause of the exchange passes, an unknown channel does not.
    let passes = error.as_ref().is_some_and(|error| {
        matches!(
            error.kind(),
            ErrorKind::RateLimited | ErrorKind::Unavailable
        )
    });
    let reason = error.map_or_else(String::new, |error| format!(": {error}"));
    let refused = format!("the subscription to {missing} is refused{reason}");
    warn!("deribit: {refused}");
    match again || passes {
        true => Err(End::Lost),
        false => Err(End::Refused(refused)),
    }
}

fn parse_trade(row: &Value, local_ns: i64) -> Option<PublicTrade> {
    let side = match row["direction"].as_str()? {
        "buy" => TakerSide::Buy,
        "sell" => TakerSide::Sell,
        _ => TakerSide::Unknown,
    };
    Some(PublicTrade {
        exchange: NAME.into(),
        symbol: row["instrument_name"].as_str()?.to_owned(),
        trade_id: row["trade_id"].as_str()?.to_owned(),
        price: row["price"].as_f64()?,
        quantity: row["amount"].as_f64()?,
        taker_side: side,
        ts_exchange_ms: row["timestamp"].as_i64()?,
        ts_local_ns: local_ns,
    })
}

fn parse_book(data: &Value, local_ns: i64) -> Option<BookUpdate> {
    let kind = match data["type"].as_str()? {
        "snapshot" => BookUpdateKind::Snapshot,
        "change" => BookUpdateKind::Delta,
        _ => return None,
    };
    let sequence = data["change_id"].as_u64()?;
    Some(BookUpdate {
        exchange: NAME.into(),
        symbol: data["instrument_name"].as_str()?.to_owned(),
        kind,
        bids: parse_levels(&data["bids"])?,
        asks: parse_levels(&data["asks"])?,
        first_seq: Some(sequence),
        last_seq: Some(sequence),
        prev_seq: data["prev_change_id"].as_u64(),
        ts_exchange_ms: data["timestamp"].as_i64()?,
        ts_local_ns: local_ns,
    })
}

/// Each level says what became of it, then its price and size.
fn parse_levels(levels: &Value) -> Option<Vec<OrderbookLevel>> {
    levels
        .as_array()?
        .iter()
        .map(|level| {
            let price = level[1].as_f64()?;
            let amount = match level[0].as_str()? {
                "new" | "change" => level[2].as_f64()?,
                "delete" => 0.0,
                _ => return None,
            };
            Some(OrderbookLevel::new(price, amount))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbols_get_the_names_of_the_exchange() {
        let names = [
            (MarketType::Swap, "BTC/USD:BTC", "BTC-PERPETUAL"),
            (MarketType::Swap, "BTC/USDC:USDC", "BTC_USDC-PERPETUAL"),
            (MarketType::Swap, "btc-perpetual", "BTC-PERPETUAL"),
            (MarketType::Spot, "ETH/BTC", "ETH_BTC"),
            (MarketType::Spot, "BTC_USDC", "BTC_USDC"),
        ];
        for (market, symbol, expected) in names {
            assert_eq!(native(market, symbol), expected);
        }
    }
}
