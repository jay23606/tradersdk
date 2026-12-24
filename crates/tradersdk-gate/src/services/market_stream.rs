//! Continuous public trade and L2 order-book streams for Gate.io.
//!
//! Gate's incremental book channels must be reconciled with a REST snapshot.
//! The implementation below follows the documented `U`/`u` procedure: it
//! buffers updates while a snapshot request is in flight, drops updates older
//! than the snapshot, requires the first remaining update to cover
//! `base_id + 1`, and requires exact continuity afterwards.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc,
    task::{JoinHandle, JoinSet},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::warn;
use tradersdk_core::{
    models::{
        now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
        OrderbookLevel, PublicTrade, TakerSide,
    },
    traits::MarketDataStream,
    utils::timestamp_ms,
};

use crate::{
    config::{FUTURES_MAINNET_URL, INITIAL_RECONNECT_DELAY_SECS, SPOT_MAINNET_URL},
    helpers::{format_symbol, next_reconnect_delay},
};

use super::ws_stream::MarketStreamService;

const PING_INTERVAL: Duration = Duration::from_secs(20);
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(10);
// Gate publishes the requested 100 ms book stream in batches.  Leave a small
// drain window after the REST response so notifications already queued by the
// socket reader join the pre-snapshot buffer before it is reconciled.
const SNAPSHOT_BUFFER_SETTLE: Duration = Duration::from_millis(250);
const DEFAULT_BOOK_DEPTH: u32 = 100;
const GATE_BOOK_DEPTHS: &[u32] = &[20, 50, 100];

/// A parsed Gate order-book notification.
#[derive(Debug, Clone)]
struct Delta {
    first_seq: u64,
    last_seq: u64,
    ts_exchange_ms: i64,
    bids: Vec<OrderbookLevel>,
    asks: Vec<OrderbookLevel>,
    full: bool,
    ts_local_ns: i64,
}

/// A REST book snapshot paired with the timestamp when its response was read.
#[derive(Debug)]
struct RestSnapshot {
    symbol: String,
    base_seq: u64,
    ts_exchange_ms: i64,
    bids: Vec<OrderbookLevel>,
    asks: Vec<OrderbookLevel>,
    ts_local_ns: i64,
}

type SnapshotTaskOutput = (String, std::result::Result<RestSnapshot, String>);

/// Reasons why buffered notifications cannot be applied to a REST snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SyncError {
    SequenceOverflow,
    /// The snapshot is older than the first update that is still buffered.
    SnapshotBehind {
        expected: u64,
        got: u64,
    },
    /// Buffered notifications themselves have a sequence break.
    Gap {
        expected: u64,
        got: u64,
    },
}

#[async_trait]
impl MarketDataStream for MarketStreamService {
    fn exchange_name(&self) -> &str {
        "gate"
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
        let market_type = self.market_type;
        let ws_url = self.ws_url().to_owned();
        let rest_api_url = self.rest_api_url_override.clone();
        let task = tokio::spawn(async move {
            run_stream(market_type, subscription, tx, ws_url, rest_api_url).await
        });
        Ok((rx, task))
    }
}

fn selected_depth(requested: Option<u32>) -> u32 {
    let requested = requested.unwrap_or(DEFAULT_BOOK_DEPTH);
    *GATE_BOOK_DEPTHS
        .iter()
        .min_by_key(|depth| depth.abs_diff(requested))
        .unwrap_or(&DEFAULT_BOOK_DEPTH)
}

fn number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse::<f64>().ok())
}

fn sequence(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str()?.parse::<u64>().ok())
}

fn string_value(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(_) => Some(value.to_string()),
        _ => None,
    }
}

fn parse_timestamp_ms(value: Option<&Value>) -> Option<i64> {
    let timestamp = number(value?)?;
    // Gate's `create_time`/REST `update` fields are seconds, while `t` and
    // `create_time_ms` are milliseconds.  This safely covers both forms.
    Some(if timestamp.abs() < 10_000_000_000.0 {
        (timestamp * 1_000.0) as i64
    } else {
        timestamp as i64
    })
}

fn parse_levels(value: &Value, quantity_multiplier: f64) -> Option<Vec<OrderbookLevel>> {
    value
        .as_array()?
        .iter()
        .map(|level| {
            let (price, quantity) = match level {
                Value::Array(level) => (level.first()?, level.get(1)?),
                Value::Object(_) => (level.get("p")?, level.get("s")?),
                _ => return None,
            };
            let price = number(price)?;
            let quantity = number(quantity)? * quantity_multiplier;
            if !price.is_finite() || !quantity.is_finite() || quantity < 0.0 {
                return None;
            }
            Some(OrderbookLevel::new(price, quantity))
        })
        .collect()
}

fn parse_delta(value: &Value, quantity_multiplier: f64, ts_local_ns: i64) -> Option<Delta> {
    let first_seq = sequence(value.get("U")?)?;
    let last_seq = sequence(value.get("u")?)?;
    if first_seq > last_seq {
        return None;
    }

    Some(Delta {
        first_seq,
        last_seq,
        ts_exchange_ms: parse_timestamp_ms(value.get("t")).unwrap_or_default(),
        bids: parse_levels(value.get("b")?, quantity_multiplier)?,
        asks: parse_levels(value.get("a")?, quantity_multiplier)?,
        full: value.get("full").and_then(Value::as_bool).unwrap_or(false),
        ts_local_ns,
    })
}

fn parse_trade(
    value: &Value,
    market_type: MarketType,
    fallback_symbol: &str,
    quantity_multiplier: f64,
    ts_local_ns: i64,
) -> Option<PublicTrade> {
    let (symbol, quantity, taker_side) = match market_type {
        MarketType::Spot => {
            let side = match value.get("side").and_then(Value::as_str) {
                Some(side) if side.eq_ignore_ascii_case("buy") => TakerSide::Buy,
                Some(side) if side.eq_ignore_ascii_case("sell") => TakerSide::Sell,
                _ => TakerSide::Unknown,
            };
            (
                value
                    .get("currency_pair")
                    .and_then(Value::as_str)
                    .unwrap_or(fallback_symbol)
                    .to_owned(),
                number(value.get("amount")?)?,
                side,
            )
        }
        MarketType::Swap => {
            let contracts = number(value.get("size")?)?;
            let side = if contracts > 0.0 {
                TakerSide::Buy
            } else if contracts < 0.0 {
                TakerSide::Sell
            } else {
                TakerSide::Unknown
            };
            (
                value
                    .get("contract")
                    .and_then(Value::as_str)
                    .unwrap_or(fallback_symbol)
                    .to_owned(),
                contracts.abs() * quantity_multiplier,
                side,
            )
        }
    };

    Some(PublicTrade {
        exchange: "gate".to_owned(),
        symbol,
        trade_id: string_value(value.get("id")?)?,
        price: number(value.get("price")?)?,
        quantity,
        taker_side,
        ts_exchange_ms: parse_timestamp_ms(value.get("create_time_ms"))
            .or_else(|| parse_timestamp_ms(value.get("create_time")))
            .unwrap_or_default(),
        ts_local_ns,
    })
}

async fn fetch_snapshot(
    client: reqwest::Client,
    market_type: MarketType,
    symbol: String,
    depth: u32,
    quantity_multiplier: f64,
    rest_api_url: &str,
) -> Result<RestSnapshot> {
    let (url, symbol_parameter) = match market_type {
        MarketType::Spot => (format!("{rest_api_url}/spot/order_book"), "currency_pair"),
        MarketType::Swap => (
            format!("{rest_api_url}/futures/usdt/order_book"),
            "contract",
        ),
    };
    let depth = depth.to_string();
    let response = client
        .get(url)
        .query(&[
            (symbol_parameter, symbol.as_str()),
            ("with_id", "true"),
            ("limit", depth.as_str()),
        ])
        .send()
        .await?
        .error_for_status()?;
    let response = response.bytes().await?;
    // The REST response is the source frame for this snapshot.  Capture its
    // receive timestamp before parsing the response fields.
    let ts_local_ns = now_ns();
    let response: Value = serde_json::from_slice(&response)?;

    Ok(RestSnapshot {
        symbol,
        base_seq: sequence(response.get("id").context("snapshot missing id")?)
            .context("snapshot id is not an unsigned integer")?,
        ts_exchange_ms: parse_timestamp_ms(response.get("update"))
            .or_else(|| parse_timestamp_ms(response.get("current")))
            .unwrap_or_default(),
        bids: parse_levels(
            response.get("bids").context("snapshot missing bids")?,
            quantity_multiplier,
        )
        .context("snapshot has invalid bids")?,
        asks: parse_levels(
            response.get("asks").context("snapshot missing asks")?,
            quantity_multiplier,
        )
        .context("snapshot has invalid asks")?,
        ts_local_ns,
    })
}

async fn fetch_quanto_multiplier(client: &reqwest::Client, symbol: &str) -> Result<f64> {
    let response: Value = client
        .get(format!(
            "{FUTURES_MAINNET_URL}/futures/usdt/contracts/{symbol}"
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    number(
        response
            .get("quanto_multiplier")
            .context("contract response missing quanto_multiplier")?,
    )
    .context("contract quanto_multiplier is invalid")
}

async fn ensure_quanto_multipliers(
    client: &reqwest::Client,
    symbols: &[String],
    multipliers: &mut HashMap<String, f64>,
) -> bool {
    for symbol in symbols {
        if multipliers.contains_key(symbol) {
            continue;
        }
        match fetch_quanto_multiplier(client, symbol).await {
            Ok(multiplier) => {
                multipliers.insert(symbol.clone(), multiplier);
            }
            Err(error) => {
                warn!("Gate contract multiplier request for {symbol} failed: {error:#}");
                return false;
            }
        }
    }
    true
}

fn start_snapshot(
    tasks: &mut JoinSet<SnapshotTaskOutput>,
    client: reqwest::Client,
    market_type: MarketType,
    symbol: String,
    depth: u32,
    quantity_multiplier: f64,
    rest_api_url: String,
) {
    tasks.spawn(async move {
        let result = fetch_snapshot(
            client,
            market_type,
            symbol.clone(),
            depth,
            quantity_multiplier,
            &rest_api_url,
        )
        .await;
        if result.is_ok() {
            tokio::time::sleep(SNAPSHOT_BUFFER_SETTLE).await;
        }
        let result = result.map_err(|error| format!("{error:#}"));
        (symbol, result)
    });
}

/// Wait until Gate has accepted every subscription before requesting the REST
/// baseline.  Without this barrier the REST snapshot can predate the first
/// server-side book subscription and its next update may already be ahead of
/// the snapshot's sequence id.
async fn wait_for_subscription_acks<S>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
    trade_channel: &str,
    book_channel: &str,
    expect_trade: bool,
    expected_books: usize,
    tx: &mpsc::Sender<MarketDataEvent>,
) -> bool
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if !expect_trade && expected_books == 0 {
        return true;
    }

    let deadline = tokio::time::Instant::now() + SUBSCRIBE_TIMEOUT;
    let mut trade_confirmed = !expect_trade;
    let mut confirmed_books = 0_usize;
    loop {
        tokio::select! {
            _ = tx.closed() => return false,
            _ = tokio::time::sleep_until(deadline) => {
                warn!("Gate market-data subscription acknowledgement timed out");
                return false;
            }
            frame = socket.next() => {
                let frame = match frame {
                    Some(Ok(frame)) => frame,
                    Some(Err(error)) => {
                        warn!("Gate market-data WebSocket read failed while subscribing: {error}");
                        return false;
                    }
                    None => return false,
                };
                // Capture immediately after the WebSocket frame is read.  The
                // acknowledgement itself is not emitted, but this preserves
                // the stream timestamping invariant for every received frame.
                let _ts_local_ns = now_ns();
                match frame {
                    Message::Ping(payload) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            return false;
                        }
                    }
                    Message::Text(text) => {
                        let Ok(message) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };
                        if message.get("event").and_then(Value::as_str) != Some("subscribe") {
                            continue;
                        }
                        if message.get("error").is_some_and(|error| !error.is_null()) {
                            warn!("Gate market-data subscription was rejected: {message}");
                            return false;
                        }
                        match message.get("channel").and_then(Value::as_str) {
                            Some(channel) if channel == trade_channel => trade_confirmed = true,
                            Some(channel) if channel == book_channel => {
                                confirmed_books = confirmed_books.saturating_add(1);
                            }
                            _ => {}
                        }
                        if trade_confirmed && confirmed_books >= expected_books {
                            return true;
                        }
                    }
                    Message::Close(_) => return false,
                    _ => {}
                }
            }
        }
    }
}

/// Apply Gate's documented initial REST/WS alignment procedure to buffered
/// updates.  A returned vector begins with the first update whose range covers
/// `base_seq + 1`; all later updates must be exactly contiguous.
fn align_snapshot(base_seq: u64, buffered: &[Delta]) -> std::result::Result<Vec<Delta>, SyncError> {
    let expected = base_seq.checked_add(1).ok_or(SyncError::SequenceOverflow)?;
    let retained: Vec<_> = buffered
        .iter()
        .filter(|delta| delta.last_seq >= expected)
        .cloned()
        .collect();

    let Some(first) = retained.first() else {
        // The REST snapshot is newer than every buffered update.  It is safe
        // to emit it and require the next WebSocket update to be contiguous.
        return Ok(Vec::new());
    };
    if first.first_seq > expected {
        return Err(SyncError::SnapshotBehind {
            expected,
            got: first.first_seq,
        });
    }

    let mut applied = vec![first.clone()];
    let mut last_seq = first.last_seq;
    for delta in retained.into_iter().skip(1) {
        let expected = last_seq.checked_add(1).ok_or(SyncError::SequenceOverflow)?;
        if delta.first_seq != expected {
            return Err(SyncError::Gap {
                expected,
                got: delta.first_seq,
            });
        }
        last_seq = delta.last_seq;
        applied.push(delta);
    }
    Ok(applied)
}

fn is_gap(last_seq: u64, next_first_seq: u64) -> bool {
    last_seq.checked_add(1) != Some(next_first_seq)
}

fn is_stale(last_seq: u64, update_last_seq: u64) -> bool {
    update_last_seq <= last_seq
}

fn covers_sequence(delta: &Delta, sequence: u64) -> bool {
    delta.first_seq <= sequence && sequence <= delta.last_seq
}

fn book_event(symbol: &str, delta: Delta, kind: BookUpdateKind) -> MarketDataEvent {
    MarketDataEvent::Book(BookUpdate {
        exchange: "gate".to_owned(),
        symbol: symbol.to_owned(),
        kind,
        bids: delta.bids,
        asks: delta.asks,
        first_seq: Some(delta.first_seq),
        last_seq: Some(delta.last_seq),
        prev_seq: None,
        ts_exchange_ms: delta.ts_exchange_ms,
        ts_local_ns: delta.ts_local_ns,
    })
}

fn snapshot_event(snapshot: RestSnapshot) -> MarketDataEvent {
    MarketDataEvent::Book(BookUpdate {
        exchange: "gate".to_owned(),
        symbol: snapshot.symbol,
        kind: BookUpdateKind::Snapshot,
        bids: snapshot.bids,
        asks: snapshot.asks,
        first_seq: Some(snapshot.base_seq),
        last_seq: Some(snapshot.base_seq),
        prev_seq: None,
        ts_exchange_ms: snapshot.ts_exchange_ms,
        ts_local_ns: snapshot.ts_local_ns,
    })
}

async fn wait_before_reconnect(delay: u64, tx: &mpsc::Sender<MarketDataEvent>) -> bool {
    tokio::select! {
        _ = tx.closed() => false,
        _ = tokio::time::sleep(Duration::from_secs(delay)) => true,
    }
}

async fn run_stream(
    market_type: MarketType,
    subscription: MarketDataSubscription,
    tx: mpsc::Sender<MarketDataEvent>,
    ws_url: String,
    rest_api_override: Option<String>,
) {
    let mut symbols = Vec::new();
    for symbol in &subscription.symbols {
        let formatted = format_symbol(symbol, market_type);
        if !symbols.contains(&formatted) {
            symbols.push(formatted);
        }
    }
    if symbols.is_empty() {
        return;
    }

    let is_futures = market_type == MarketType::Swap;
    let rest_api_url = rest_api_override.unwrap_or_else(|| match market_type {
        MarketType::Spot => SPOT_MAINNET_URL.to_owned(),
        MarketType::Swap => FUTURES_MAINNET_URL.to_owned(),
    });
    let depth = selected_depth(subscription.book_depth);
    let http = reqwest::Client::new();
    let mut multipliers = HashMap::new();
    let mut reconnect_delay = INITIAL_RECONNECT_DELAY_SECS;
    let mut connected_before = false;

    loop {
        if tx.is_closed() {
            return;
        }

        if is_futures && !ensure_quanto_multipliers(&http, &symbols, &mut multipliers).await {
            if !wait_before_reconnect(reconnect_delay, &tx).await {
                return;
            }
            reconnect_delay = next_reconnect_delay(reconnect_delay);
            continue;
        }

        let (mut socket, _) = match connect_async(&ws_url).await {
            Ok(connection) => connection,
            Err(error) => {
                warn!("Gate market-data WebSocket connection failed: {error}");
                if !wait_before_reconnect(reconnect_delay, &tx).await {
                    return;
                }
                reconnect_delay = next_reconnect_delay(reconnect_delay);
                continue;
            }
        };

        let trade_channel = if is_futures {
            "futures.trades"
        } else {
            "spot.trades"
        };
        let book_channel = if is_futures {
            "futures.order_book_update"
        } else {
            "spot.order_book_update"
        };
        let mut subscribed = true;
        if subscription.trades {
            let request = serde_json::json!({
                "time": timestamp_ms() / 1_000,
                "channel": trade_channel,
                "event": "subscribe",
                "payload": symbols.clone(),
            });
            subscribed = socket
                .send(Message::Text(request.to_string()))
                .await
                .is_ok();
        }
        if subscribed && subscription.book {
            for symbol in &symbols {
                let payload = if is_futures {
                    serde_json::json!([symbol, "100ms", depth.to_string()])
                } else {
                    serde_json::json!([symbol, "100ms"])
                };
                let request = serde_json::json!({
                    "time": timestamp_ms() / 1_000,
                    "channel": book_channel,
                    "event": "subscribe",
                    "payload": payload,
                });
                if socket
                    .send(Message::Text(request.to_string()))
                    .await
                    .is_err()
                {
                    subscribed = false;
                    break;
                }
            }
        }
        let expected_book_subscriptions = if subscription.book { symbols.len() } else { 0 };
        if !subscribed
            || !wait_for_subscription_acks(
                &mut socket,
                trade_channel,
                book_channel,
                subscription.trades,
                expected_book_subscriptions,
                &tx,
            )
            .await
        {
            let _ = socket.close(None).await;
            if !wait_before_reconnect(reconnect_delay, &tx).await {
                return;
            }
            reconnect_delay = next_reconnect_delay(reconnect_delay);
            continue;
        }

        if connected_before
            && tx
                .send(MarketDataEvent::Reconnected {
                    exchange: "gate".to_owned(),
                    ts_local_ns: now_ns(),
                })
                .await
                .is_err()
        {
            return;
        }
        connected_before = true;
        reconnect_delay = INITIAL_RECONNECT_DELAY_SECS;

        let mut buffered: HashMap<String, Vec<Delta>> = HashMap::new();
        let mut synced: HashMap<String, u64> = HashMap::new();
        // A REST snapshot can land in the middle of a server-batched `U`/`u`
        // notification.  Its first following update is allowed to cover the
        // expected id rather than start exactly at it.
        let mut awaiting_initial_alignment: HashSet<String> = HashSet::new();
        let mut resyncing: HashSet<String> = HashSet::new();
        let mut snapshot_tasks: JoinSet<SnapshotTaskOutput> = JoinSet::new();
        if subscription.book {
            for symbol in &symbols {
                let multiplier = if is_futures {
                    // `ensure_quanto_multipliers` populated this before we
                    // opened the WebSocket.  Avoid ever emitting contracts as
                    // if they were base-asset amounts.
                    *multipliers.get(symbol).expect("cached quanto multiplier")
                } else {
                    1.0
                };
                resyncing.insert(symbol.clone());
                start_snapshot(
                    &mut snapshot_tasks,
                    http.clone(),
                    market_type,
                    symbol.clone(),
                    depth,
                    multiplier,
                    rest_api_url.clone(),
                );
            }
        }

        let mut ping = tokio::time::interval(PING_INTERVAL);
        ping.tick().await;
        'connection: loop {
            tokio::select! {
                _ = tx.closed() => {
                    let _ = socket.close(None).await;
                    return;
                }
                _ = ping.tick() => {
                    if socket.send(Message::Ping(Vec::new())).await.is_err() {
                        break 'connection;
                    }
                }
                snapshot = snapshot_tasks.join_next(), if !snapshot_tasks.is_empty() => {
                    let Some(snapshot) = snapshot else {
                        continue;
                    };
                    let (symbol, snapshot) = match snapshot {
                        Ok(snapshot) => snapshot,
                        Err(error) => {
                            warn!("Gate REST snapshot task failed: {error}");
                            continue;
                        }
                    };
                    match snapshot {
                        Ok(snapshot) => {
                            let base_seq = snapshot.base_seq;
                            match align_snapshot(base_seq, buffered.get(&symbol).map(Vec::as_slice).unwrap_or_default()) {
                                Ok(aligned) => {
                                    if tx.send(snapshot_event(snapshot)).await.is_err() {
                                        return;
                                    }
                                    let mut last_seq = base_seq;
                                    let had_aligned_updates = !aligned.is_empty();
                                    for delta in aligned {
                                        let kind = if delta.full { BookUpdateKind::Snapshot } else { BookUpdateKind::Delta };
                                        last_seq = delta.last_seq;
                                        if tx.send(book_event(&symbol, delta, kind)).await.is_err() {
                                            return;
                                        }
                                    }
                                    synced.insert(symbol.clone(), last_seq);
                                    if had_aligned_updates {
                                        awaiting_initial_alignment.remove(&symbol);
                                    } else {
                                        awaiting_initial_alignment.insert(symbol.clone());
                                    }
                                    resyncing.remove(&symbol);
                                    buffered.remove(&symbol);
                                }
                                Err(error) => {
                                    warn!("Gate book snapshot for {symbol} could not be aligned: {error:?}");
                                    let multiplier = if is_futures { *multipliers.get(&symbol).expect("cached quanto multiplier") } else { 1.0 };
                                    start_snapshot(&mut snapshot_tasks, http.clone(), market_type, symbol, depth, multiplier, rest_api_url.clone());
                                }
                            }
                        }
                        Err(error) => {
                            warn!("Gate REST snapshot for {symbol} failed: {error}");
                            let multiplier = if is_futures { *multipliers.get(&symbol).expect("cached quanto multiplier") } else { 1.0 };
                            start_snapshot(&mut snapshot_tasks, http.clone(), market_type, symbol, depth, multiplier, rest_api_url.clone());
                        }
                    }
                }
                frame = socket.next() => {
                    let local_ns = now_ns();
                    let frame = match frame {
                        Some(Ok(frame)) => frame,
                        Some(Err(error)) => {
                            warn!("Gate market-data WebSocket read failed: {error}");
                            break 'connection;
                        }
                        None => break 'connection,
                    };
                    match frame {
                        Message::Ping(payload) => {
                            if socket.send(Message::Pong(payload)).await.is_err() {
                                break 'connection;
                            }
                        }
                        Message::Text(text) => {
                            let Ok(message) = serde_json::from_str::<Value>(&text) else {
                                continue;
                            };
                            if message.get("event").and_then(Value::as_str) != Some("update") {
                                continue;
                            }
                            let Some(channel) = message.get("channel").and_then(Value::as_str) else {
                                continue;
                            };
                            let Some(result) = message.get("result") else {
                                continue;
                            };

                            if channel == trade_channel && subscription.trades {
                                let rows: Vec<&Value> = result.as_array().map(|rows| rows.iter().collect()).unwrap_or_else(|| vec![result]);
                                for row in rows {
                                    let native_symbol = match market_type {
                                        MarketType::Spot => row.get("currency_pair").and_then(Value::as_str),
                                        MarketType::Swap => row.get("contract").and_then(Value::as_str),
                                    };
                                    let Some(native_symbol) = native_symbol.filter(|symbol| symbols.iter().any(|subscribed| subscribed == *symbol)) else {
                                        continue;
                                    };
                                    let multiplier = if is_futures {
                                        match multipliers.get(native_symbol) {
                                            Some(multiplier) => *multiplier,
                                            None => continue,
                                        }
                                    } else {
                                        1.0
                                    };
                                    if let Some(trade) = parse_trade(row, market_type, native_symbol, multiplier, local_ns) {
                                        if tx.send(MarketDataEvent::Trade(trade)).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                            } else if channel == book_channel && subscription.book {
                                let Some(native_symbol) = result.get("s").and_then(Value::as_str) else {
                                    continue;
                                };
                                if !symbols.iter().any(|subscribed| subscribed == native_symbol) {
                                    continue;
                                }
                                let multiplier = if is_futures {
                                    match multipliers.get(native_symbol) {
                                        Some(multiplier) => *multiplier,
                                        None => continue,
                                    }
                                } else {
                                    1.0
                                };
                                let Some(delta) = parse_delta(result, multiplier, local_ns) else {
                                    continue;
                                };

                                let symbol = native_symbol.to_owned();
                                let Some(last_seq) = synced.get(&symbol).copied() else {
                                    buffered.entry(symbol).or_default().push(delta);
                                    continue;
                                };
                                // `select!` can observe the REST future before a
                                // previously received WebSocket frame is pulled
                                // from the socket buffer.  That frame is already
                                // represented by the accepted REST snapshot, so
                                // it is stale rather than a forward sequence gap.
                                if is_stale(last_seq, delta.last_seq) {
                                    continue;
                                }
                                let expected = last_seq.checked_add(1);
                                let initial_update = awaiting_initial_alignment.contains(&symbol);
                                let is_contiguous = match expected {
                                    Some(expected) if initial_update => covers_sequence(&delta, expected),
                                    Some(_) => !is_gap(last_seq, delta.first_seq),
                                    None => false,
                                };
                                if !is_contiguous {
                                    if tx.send(MarketDataEvent::Gap {
                                        exchange: "gate".to_owned(),
                                        symbol: symbol.clone(),
                                        expected,
                                        got: Some(delta.first_seq),
                                    }).await.is_err() {
                                        return;
                                    }
                                    synced.remove(&symbol);
                                    awaiting_initial_alignment.remove(&symbol);
                                    buffered.insert(symbol.clone(), vec![delta]);
                                    if resyncing.insert(symbol.clone()) {
                                        start_snapshot(&mut snapshot_tasks, http.clone(), market_type, symbol, depth, multiplier, rest_api_url.clone());
                                    }
                                    continue;
                                }

                                let last_seq = delta.last_seq;
                                let kind = if delta.full { BookUpdateKind::Snapshot } else { BookUpdateKind::Delta };
                                if tx.send(book_event(&symbol, delta, kind)).await.is_err() {
                                    return;
                                }
                                awaiting_initial_alignment.remove(&symbol);
                                synced.insert(symbol, last_seq);
                            }
                        }
                        Message::Close(_) => break 'connection,
                        _ => {}
                    }
                }
            }
        }

        if !wait_before_reconnect(reconnect_delay, &tx).await {
            return;
        }
        reconnect_delay = next_reconnect_delay(reconnect_delay);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        time::timeout,
    };
    use tokio_tungstenite::accept_async;
    use tradersdk_core::models::LocalBook;

    fn delta(first_seq: u64, last_seq: u64) -> Delta {
        Delta {
            first_seq,
            last_seq,
            ts_exchange_ms: 0,
            bids: Vec::new(),
            asks: Vec::new(),
            full: false,
            ts_local_ns: 0,
        }
    }

    #[test]
    fn parses_recorded_spot_trade_and_book_delta() {
        let trade: Value = serde_json::from_str(
            r#"{"id":309143071,"create_time_ms":"1606292218213.4578","side":"sell","currency_pair":"BTC_USDT","amount":"0.01","price":"19137.74"}"#,
        )
        .unwrap();
        let trade = parse_trade(&trade, MarketType::Spot, "BTC_USDT", 1.0, 77).unwrap();
        assert_eq!(trade.trade_id, "309143071");
        assert_eq!(trade.taker_side, TakerSide::Sell);
        assert_eq!(trade.ts_exchange_ms, 1_606_292_218_213);
        assert_eq!(trade.ts_local_ns, 77);

        let update: Value = serde_json::from_str(
            r#"{"t":1606294781123,"s":"BTC_USDT","U":48776301,"u":48776306,"b":[["19137.74","0.0001"],["19088.37","0"]],"a":[["19137.75","0.6135"]]}"#,
        )
        .unwrap();
        let update = parse_delta(&update, 1.0, 88).unwrap();
        assert_eq!(
            (update.first_seq, update.last_seq),
            (48_776_301, 48_776_306)
        );
        assert_eq!(update.bids[1].quantity, 0.0);
        assert_eq!(update.ts_local_ns, 88);
    }

    #[test]
    fn parses_futures_trade_and_object_book_sizes_as_base_quantity() {
        let trade: Value = serde_json::from_str(
            r#"{"size":"-108","id":27753479,"create_time_ms":1545136464123,"price":"96.4","contract":"BTC_USDT"}"#,
        )
        .unwrap();
        let trade = parse_trade(&trade, MarketType::Swap, "BTC_USDT", 0.001, 1).unwrap();
        assert_eq!(trade.taker_side, TakerSide::Sell);
        assert_eq!(trade.quantity, 0.108);

        let update: Value = serde_json::from_str(
            r#"{"t":1615366381417,"s":"BTC_USDT","U":2517661101,"u":2517661113,"b":[{"p":"54672.1","s":"0"},{"p":"54664.5","s":"58794"}],"a":[{"p":"54742","s":95}]}"#,
        )
        .unwrap();
        let update = parse_delta(&update, 0.001, 2).unwrap();
        assert!((update.bids[1].quantity - 58.794).abs() < 1e-12);
        assert!((update.asks[0].quantity - 0.095).abs() < 1e-12);
    }

    #[test]
    fn aligns_rest_snapshot_with_buffered_gate_updates() {
        let buffered = vec![delta(90, 100), delta(99, 101), delta(102, 104)];
        let aligned = align_snapshot(100, &buffered).unwrap();
        assert_eq!(aligned.len(), 2);
        assert_eq!((aligned[0].first_seq, aligned[0].last_seq), (99, 101));
        assert_eq!((aligned[1].first_seq, aligned[1].last_seq), (102, 104));
    }

    #[test]
    fn requests_new_snapshot_for_misaligned_or_gapped_buffer() {
        assert!(matches!(
            align_snapshot(100, &[delta(102, 104)]),
            Err(SyncError::SnapshotBehind {
                expected: 101,
                got: 102,
            })
        ));
        assert!(matches!(
            align_snapshot(100, &[delta(100, 101), delta(103, 104)]),
            Err(SyncError::Gap {
                expected: 102,
                got: 103,
            })
        ));
        assert!(!is_gap(101, 102));
        assert!(is_gap(101, 103));
        assert!(is_stale(102, 102));
        assert!(is_stale(102, 101));
        assert!(!is_stale(102, 103));
        assert!(covers_sequence(&delta(99, 101), 101));
        assert!(!covers_sequence(&delta(102, 103), 101));
    }

    async fn send_gate_update<S: AsyncRead + AsyncWrite + Unpin>(
        socket: &mut tokio_tungstenite::WebSocketStream<S>,
        channel: &str,
        result: Value,
    ) {
        socket
            .send(Message::Text(
                serde_json::json!({
                    "time": 1_606_294_781,
                    "channel": channel,
                    "event": "update",
                    "result": result,
                })
                .to_string(),
            ))
            .await
            .unwrap();
    }

    async fn acknowledge_subscriptions<S: AsyncRead + AsyncWrite + Unpin>(
        socket: &mut tokio_tungstenite::WebSocketStream<S>,
    ) {
        let mut acknowledged = HashSet::new();
        while acknowledged.len() < 2 {
            let Some(Ok(Message::Text(text))) = socket.next().await else {
                panic!("client did not send both Gate subscriptions");
            };
            let request: Value = serde_json::from_str(&text).unwrap();
            let channel = request["channel"].as_str().unwrap();
            acknowledged.insert(channel.to_owned());
            socket
                .send(Message::Text(
                    serde_json::json!({
                        "time": 1_606_294_781,
                        "channel": channel,
                        "event": "subscribe",
                        "result": {"status": "success"},
                    })
                    .to_string(),
                ))
                .await
                .unwrap();
        }
    }

    async fn serve_snapshot_api(listener: TcpListener) {
        let mut ids = [100_u64, 200, 202].into_iter();
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut request = vec![0_u8; 2048];
            let _ = stream.read(&mut request).await;
            // Another program on the machine may knock on this port: skip it.
            if !request.starts_with(b"GET ") {
                continue;
            }
            let id = ids.next().unwrap_or(202);
            tokio::spawn(async move {
                // Keep the WS notification in the pre-snapshot buffer, as it
                // can arrive while the REST request is being served in prod.
                tokio::time::sleep(Duration::from_millis(80)).await;
                let body = serde_json::json!({
                    "id": id,
                    "current": 1_606_294_781,
                    "update": 1_606_294_781,
                    "bids": [["99", "1"]],
                    "asks": [["101", "1"]],
                })
                .to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(), body
                );
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    }

    async fn serve_market_socket(listener: TcpListener) {
        for connection in 0..2 {
            // Another program on the machine may knock on this port: skip it.
            let mut socket = loop {
                let (stream, _) = listener.accept().await.unwrap();
                if let Ok(socket) = accept_async(stream).await {
                    break socket;
                }
            };
            acknowledge_subscriptions(&mut socket).await;
            let (channel, base) = (
                "spot.order_book_update",
                if connection == 0 { 100 } else { 200 },
            );
            send_gate_update(
                &mut socket,
                channel,
                serde_json::json!({
                    "t": 1_606_294_781_123_u64,
                    "s": "BTC_USDT",
                    "U": base + 1,
                    "u": base + 1,
                    "b": [["100", "2"]],
                    "a": [],
                }),
            )
            .await;
            if connection == 0 {
                tokio::time::sleep(Duration::from_millis(350)).await;
                send_gate_update(
                    &mut socket,
                    channel,
                    serde_json::json!({
                        "t": 1_606_294_781_123_u64,
                        "s": "BTC_USDT",
                        "U": 102,
                        "u": 102,
                        "b": [["100", "3"]],
                        "a": [],
                    }),
                )
                .await;
                socket
                    .send(Message::Text(
                        serde_json::json!({
                            "time": 1_606_294_781,
                            "channel": "spot.trades",
                            "event": "update",
                            "result": [{
                                "id": 309143071,
                                "create_time_ms": "1606292218213.4578",
                                "side": "sell",
                                "currency_pair": "BTC_USDT",
                                "amount": "0.01",
                                "price": "100.5"
                            }]
                        })
                        .to_string(),
                    ))
                    .await
                    .unwrap();
                // Abrupt EOF exercises reconnect handling without a Close frame.
                drop(socket);
            } else {
                tokio::time::sleep(Duration::from_millis(350)).await;
                send_gate_update(
                    &mut socket,
                    channel,
                    serde_json::json!({
                        "t": 1_606_294_781_123_u64,
                        "s": "BTC_USDT",
                        "U": 203,
                        "u": 203,
                        "b": [["100", "4"]],
                        "a": [],
                    }),
                )
                .await;
                socket
                    .send(Message::Text(
                        serde_json::json!({
                            "time": 1_606_294_781,
                            "channel": "spot.trades",
                            "event": "update",
                            "result": [{
                                "id": 309143072,
                                "create_time_ms": 1606292218214_i64,
                                "side": "buy",
                                "currency_pair": "BTC_USDT",
                                "amount": "0.02",
                                "price": "100.5"
                            }]
                        })
                        .to_string(),
                    ))
                    .await
                    .unwrap();
                // Keep this connection alive until the subscriber cancels.
                while socket.next().await.is_some() {}
            }
        }
    }

    #[tokio::test]
    async fn local_gate_stream_resyncs_after_reconnect_and_sequence_gap() {
        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest_listener.local_addr().unwrap();
        let ws_server = tokio::spawn(serve_market_socket(ws_listener));
        let rest_server = tokio::spawn(serve_snapshot_api(rest_listener));

        let service = MarketStreamService::new(MarketType::Spot)
            .with_ws_url(format!("ws://{ws_addr}"))
            .with_rest_api_url(format!("http://{rest_addr}/api/v4"));
        let (mut events, task) = service
            .subscribe(MarketDataSubscription::trades_and_book(&["BTC_USDT"]), 64)
            .await
            .unwrap();

        let mut local_book = LocalBook::new();
        let mut snapshots = Vec::new();
        let mut deltas = Vec::new();
        let mut trades = 0;
        let mut saw_reconnect = false;
        let mut saw_gap = false;
        let mut observed = Vec::new();
        timeout(Duration::from_secs(8), async {
            while snapshots.len() < 3
                || deltas.len() < 4
                || trades < 2
                || !saw_reconnect
                || !saw_gap
            {
                match events
                    .recv()
                    .await
                    .expect("stream ended before resynchronizing")
                {
                    MarketDataEvent::Book(book) => {
                        if book.kind == BookUpdateKind::Snapshot {
                            local_book.clear();
                            local_book.apply(&book).unwrap();
                            let sequence = book.last_seq.unwrap();
                            snapshots.push(sequence);
                            observed.push(("snapshot", Some(sequence)));
                        } else {
                            local_book.apply(&book).unwrap();
                            let sequence = book.last_seq.unwrap();
                            deltas.push(sequence);
                            observed.push(("delta", Some(sequence)));
                        }
                        assert!(local_book.best_bid().unwrap() < local_book.best_ask().unwrap());
                    }
                    MarketDataEvent::Trade(trade) => {
                        assert_eq!(trade.exchange, "gate");
                        trades += 1;
                        observed.push(("trade", None));
                    }
                    MarketDataEvent::Gap { expected, got, .. } => {
                        assert_eq!(expected, Some(202));
                        assert_eq!(got, Some(203));
                        local_book.clear();
                        saw_gap = true;
                        observed.push(("gap", got));
                    }
                    MarketDataEvent::Reconnected { .. } => {
                        saw_reconnect = true;
                        observed.push(("reconnected", None));
                    }
                }
            }
        })
        .await
        .expect("timed out waiting for reconnect and gap resync");

        assert_eq!(snapshots, vec![100, 200, 202]);
        assert_eq!(deltas, vec![101, 102, 201, 203]);
        assert_eq!(
            trades, 2,
            "trade delivery should continue across reconnect and book gap"
        );
        assert_eq!(local_book.last_sequence(), Some(203));
        assert!(local_book.best_bid().unwrap() < local_book.best_ask().unwrap());
        let event_index = |kind, sequence| {
            observed
                .iter()
                .position(|(observed_kind, observed_sequence)| {
                    *observed_kind == kind && *observed_sequence == sequence
                })
                .unwrap_or_else(|| panic!("missing {kind} event with sequence {sequence:?}"))
        };
        let initial_snapshot = event_index("snapshot", Some(100));
        let initial_delta = event_index("delta", Some(101));
        let pre_disconnect_delta = event_index("delta", Some(102));
        let reconnected = event_index("reconnected", None);
        let reconnect_snapshot = event_index("snapshot", Some(200));
        let reconnect_delta = event_index("delta", Some(201));
        let gap = event_index("gap", Some(203));
        let gap_snapshot = event_index("snapshot", Some(202));
        let gap_delta = event_index("delta", Some(203));
        assert!(initial_snapshot < initial_delta && initial_delta < pre_disconnect_delta);
        assert!(
            pre_disconnect_delta < reconnected
                && reconnected < reconnect_snapshot
                && reconnect_snapshot < reconnect_delta,
            "reconnect must emit Snapshot -> Deltas -> Reconnected -> Snapshot -> Deltas"
        );
        assert!(gap < gap_snapshot && gap_snapshot < gap_delta);

        drop(events);
        timeout(Duration::from_secs(2), task)
            .await
            .expect("stream task did not terminate after receiver was dropped")
            .unwrap();
        timeout(Duration::from_secs(2), ws_server)
            .await
            .expect("mock WebSocket server did not observe client shutdown")
            .expect("mock WebSocket server panicked");
        rest_server.abort();
        let _ = rest_server.await;
    }
}
