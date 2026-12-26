# TraderSDK

Unified Rust SDK for cryptocurrency trading. One trait, 24 exchanges, spot and perpetuals.

```rust
use tradersdk::prelude::*;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let credentials = ExchangeCredentials {
        api_key: "your_key".into(),
        api_secret: "your_secret".into(),
        passphrase: None,
        testnet: true,
    };

    let trader = create_trader("bybit", credentials, MarketType::Swap)?;

    let price = trader.get_current_price("BTCUSDT").await?;
    println!("BTC: {price}");

    Ok(())
}
```

Swap `"bybit"` for `"binance"`, `"okx"`, `"gate"` — the rest of your code stays the same.

## Install

Not published to crates.io yet — depend on the repository directly:

```toml
[dependencies]
tradersdk = { git = "https://github.com/suenot/tradersdk" }
```

Every exchange is behind a feature flag. The default `full` feature pulls all 24; compile only what you use:

```toml
tradersdk = { git = "https://github.com/suenot/tradersdk", default-features = false, features = ["bybit", "binance"] }
```

## Supported exchanges

| | | | |
|---|---|---|---|
| Binance | Bybit | OKX | Gate.io |
| Bitget | BingX | MEXC | KuCoin |
| HTX | Kraken | Deribit | Hyperliquid |
| Bitfinex | LBank | Phemex | XT |
| WEEX | Ourbit | Upbit | WhiteBIT |
| Bithumb | Crypto.com | Gemini | bitFlyer |

`testnet: true` works for Binance, Bitfinex, Bitget, Bybit, Crypto.com, Deribit, Gate, Gemini, Hyperliquid,
OKX and Phemex, and for swaps on BingX and WEEX. On Bitfinex it means the paper trading pairs, such as
`TESTBTC:TESTUSD`, which need a paper trading sub-account. The test network of WEEX has no streams. On that of Crypto.com the order books were empty in December 2026.
Elsewhere `create_trader` returns an error, so an order meant for a test never reaches the real market.

Upbit has spot pairs only and is a separate exchange in each region, with its own keys. The adapter talks to Upbit Korea.
For Singapore, Indonesia or Thailand set `http_host` and `ws_host` of `ExchangeConfig`.
Bithumb has spot pairs only, in KRW and BTC. bitFlyer has spot pairs and one contract, `BTC/JPY:JPY`.

What only one adapter has, such as its stream types, is in its own module:
`tradersdk::exchanges::binance`, `tradersdk::exchanges::bybit` and so on.

Coverage is not uniform — every adapter reports what it actually supports through
`trader.capabilities()`, so you can check before you call rather than discovering
at runtime.

## The trait

Everything is built on one trait. Implement it and your exchange works with the
rest of the SDK; call it and you are exchange-agnostic.

```rust
#[async_trait]
pub trait ExchangeTrader: Send + Sync {
    fn exchange_name(&self) -> &str;
    fn market_type(&self) -> MarketType;
    fn capabilities(&self) -> ExchangeCapabilities;

    // Connection
    async fn test_connection(&self) -> Result<bool>;
    async fn get_server_time(&self) -> Result<i64>;

    // Market data
    async fn get_current_price(&self, symbol: &str) -> Result<f64>;
    async fn get_ticker(&self, symbol: &str) -> Result<TickerInfo>;
    async fn get_orderbook(&self, symbol: &str, depth: u32) -> Result<Orderbook>;
    async fn get_funding_rate_history(&self, symbol: &str, limit: u32) -> Result<Vec<FundingRateEntry>>;
    async fn get_open_interest_history(&self, symbol: &str, interval: &str, limit: u32) -> Result<Vec<OpenInterestEntry>>;

    // Account
    async fn get_balance(&self) -> Result<AccountBalance>;
    async fn set_leverage(&self, symbol: Option<&str>, leverage: u32) -> Result<bool>;

    // Trading
    async fn place_market_order(&self, symbol: &str, side: OrderSide, quantity: f64) -> Result<OrderResult>;
    async fn place_limit_order(&self, symbol: &str, side: OrderSide, quantity: f64, price: f64, reduce_only: bool) -> Result<OrderResult>;
    async fn execute_fast_entry(
        &self,
        symbol: &str,
        direction: &str,
        usdt_amount: f64,
        leverage: u32,
        tp_percent: Option<f64>,
        sl_percent: Option<f64>,
        current_price: Option<f64>,
    ) -> Result<OrderResult>;
    async fn cancel_order(&self, symbol: &str, order_id: &str) -> Result<bool>;
    async fn get_order_status(&self, symbol: &str, order_id: &str) -> Result<OrderInfo>;
    async fn close_position(&self, symbol: &str) -> Result<OrderResult>;
}
```

`execute_fast_entry` sets the leverage and opens a position by a market order. bitFlyer, Crypto.com, Deribit,
Gemini and WhiteBIT have no setting of leverage per contract: there it is only in the size of the order.

On BingX, Bitget, Bybit, Deribit, HTX, Hyperliquid, KuCoin, LBank, MEXC, OKX, Ourbit, Phemex, WEEX and XT
the take profit and the stop loss go with that order. On Binance, Crypto.com, Kraken and WhiteBIT they are two reduce-only
orders right after it. When one of them is refused, `error` of the result says why. They watch the last price, on Hyperliquid the mark price.
On bitFlyer, Bithumb, Gate, Gemini and Upbit an entry with one of them is refused, and nothing is sent. On Bitfinex the stop loss is an
order of its own right after the entry, and an entry with a take profit is refused.

Bitfinex, KuCoin on isolated margin and HTX on coin-margined contracts take the leverage with each order. Name it in
`OrderRequest::leverage`: what `set_leverage` has set on Bitfinex and KuCoin is known to that client only and is gone after a restart.

bitFlyer and Gemini have no reduce-only orders, so `close_position` is refused there: such an order could open the
opposite position. Close a position with an opposite order of its size.

## The new trait: `Exchange`

`ExchangeTrader` works in `f64` and milliseconds and reports failures as text. `tradersdk::exchange::Exchange` replaces it. Every adapter implements both, so existing code keeps working.

Orders and account events of these adapters are written from the documentation and tested against a local server. They have not run on a real account yet ([Binance](https://github.com/suenot/tradersdk/issues/107), [BingX](https://github.com/suenot/tradersdk/issues/162), [Bitfinex](https://github.com/suenot/tradersdk/issues/164), [bitFlyer](https://github.com/suenot/tradersdk/issues/199), [Bitget](https://github.com/suenot/tradersdk/issues/115), [Bithumb](https://github.com/suenot/tradersdk/issues/192), [Bybit](https://github.com/suenot/tradersdk/issues/109), [Crypto.com](https://github.com/suenot/tradersdk/issues/194), [Deribit](https://github.com/suenot/tradersdk/issues/160), [Gate](https://github.com/suenot/tradersdk/issues/128), [Gemini](https://github.com/suenot/tradersdk/issues/196), [HTX](https://github.com/suenot/tradersdk/issues/153), [Hyperliquid](https://github.com/suenot/tradersdk/issues/147), [Kraken](https://github.com/suenot/tradersdk/issues/165), [KuCoin](https://github.com/suenot/tradersdk/issues/118), [LBank](https://github.com/suenot/tradersdk/issues/172), [MEXC](https://github.com/suenot/tradersdk/issues/144), [OKX](https://github.com/suenot/tradersdk/issues/130), [Ourbit](https://github.com/suenot/tradersdk/issues/177), [Phemex](https://github.com/suenot/tradersdk/issues/150), [Upbit](https://github.com/suenot/tradersdk/issues/188), [WEEX](https://github.com/suenot/tradersdk/issues/176), [WhiteBIT](https://github.com/suenot/tradersdk/issues/190), [XT](https://github.com/suenot/tradersdk/issues/181)): start on the test network, then with small sizes. bitFlyer, Bithumb, HTX, Kraken, KuCoin, LBank, MEXC, Ourbit, Upbit, WhiteBIT and XT have no test network, and BingX and WEEX have one for perpetuals only, so start there with the smallest size. Public data and live streams are checked on the real exchanges. The Bitget adapter needs a classic account, not a unified one. The LBank adapter needs a key for the V3 API.

```rust
use tradersdk::exchange::{Amount, Exchange, ExchangeConfig, ExitTrigger, OrderRequest};
use tradersdk::{create_exchange, Credentials, ErrorKind, ExchangeResult, MarketType, OrderSide};

fn connect(key: &str, secret: &str) -> ExchangeResult<std::sync::Arc<dyn Exchange>> {
    let config = ExchangeConfig::new(MarketType::Swap).credentials(Credentials::new(key, secret));
    create_exchange("bybit", config)
}

async fn buy(exchange: &dyn Exchange) -> ExchangeResult<()> {
    let size = Amount::Base("0.01".parse().expect("a number"));
    let order = OrderRequest::market("BTC/USDT:USDT", OrderSide::Buy, size)
        .stop_loss(ExitTrigger::market("90000".parse().expect("a number")));
    match exchange.place_order(&order).await {
        Ok(placed) => println!("{} {:?}, stop loss {:?}", placed.order_id, placed.status, placed.stop_loss),
        // The order may exist: look it up by its client id before trying again.
        Err(error) if error.kind() == ErrorKind::OutcomeUnknown => println!("{:?}", error.client_order_id()),
        Err(error) => return Err(error),
    }
    Ok(())
}
```

- **Sizes and prices are decimals** in coins, rounded to the rules of the instrument. An order that breaks a rule is refused before it is sent. Contracts are converted by the adapter.
- **Every order has a client id,** yours or one that the crate makes. When the answer to an order is lost, the error is `OutcomeUnknown` and carries the id. The order is never sent twice. bitFlyer has no client ids: after a lost answer look at the open orders and the fills.
- **Orders go over a WebSocket on Binance, Bitfinex, Bitget, Bybit, Crypto.com, Deribit, Gate, Gemini, HTX, Hyperliquid, Kraken, KuCoin, OKX and WhiteBIT.** Call `connect_orders()` at the start: it opens the connection, which then stays open and comes back by itself. While it is closed, orders go over REST, except on perpetuals of Kraken and for market orders on Gemini, which go over the WebSocket only: such an order is then refused and not sent. BingX, bitFlyer, Bithumb, LBank, MEXC, Ourbit, Phemex, Upbit, WEEX and XT take no orders over a WebSocket, so there orders go over REST. `Capability::ConnectOrders` says which is which.
- **Errors are typed:** `InsufficientFunds`, `RateLimited` with the time to wait, `Authentication` and so on, with the code of the exchange.
- **A call the exchange lacks is `Unsupported`,** and `capabilities()` says so in advance.
- **Times are in microseconds.**
- **Clones of one config share the list of instruments.** For several accounts, or for an account and a stream, use `config.clone().credentials(..)` instead of a new config: the list is then loaded once.

## Live trades and order books

`create_market_stream` makes the public stream of an exchange by its name. It needs no key. A subscription takes the name of the symbol on the exchange, which `instrument` gives:

```rust,no_run
use tradersdk::exchange::ExchangeConfig;
use tradersdk::models::{MarketDataEvent, MarketDataSubscription};
use tradersdk::{create_exchange, create_market_stream, MarketType};

async fn watch(name: &str) -> Result<(), Box<dyn std::error::Error>> {
    let config = ExchangeConfig::new(MarketType::Swap);
    let stream = create_market_stream(name, config.clone())?;
    let bitcoin = create_exchange(name, config)?.instrument("BTC/USDT:USDT").await?;
    let wanted = MarketDataSubscription::trades_and_book(&[&bitcoin.native]);
    let (mut events, _task) = stream.subscribe(wanted, 1024).await?;
    while let Some(event) = events.recv().await {
        match event {
            MarketDataEvent::Trade(trade) => println!("{} x {}", trade.price, trade.quantity),
            MarketDataEvent::Book(update) => println!("{:?} of the book", update.kind),
            // The book is out of date until the next snapshot.
            MarketDataEvent::Gap { .. } => println!("lost a message"),
            MarketDataEvent::Reconnected { .. } => println!("connected again"),
        }
    }
    Ok(())
}
```

A book starts with a `Snapshot`, and changes follow it. `models::LocalBook` puts them together.

## Workspace

The SDK is a workspace of small crates. Depend on the `tradersdk` facade for everything,
or pick individual crates to keep your build lean.

| Crate | Purpose |
|---|---|
| `tradersdk-core` | The `Exchange` and `ExchangeTrader` traits, instruments and order checks, shared models, the HTTP and WebSocket clients of the adapters |
| `tradersdk-providers` | Exchange registry and the factories `create_exchange`, `create_market_stream` and `create_trader` |
| `tradersdk-<exchange>` | One crate per exchange adapter (24 of them) |
| `tradersdk-trading` | PnL calculators, position sizing, symbol formatting, exit grids |
| `tradersdk-proxy` | Proxy rotation with cooldown, requests on a schedule |
| `tradersdk-storage` | In-memory cache with TTL, file persistence, a record of trades with PnL |
| `tradersdk-price-cache` | USD prices from CoinGecko in a file; a price past its age is not returned |
| `tradersdk-leverage-cache` | The highest leverage of each pair, read from a file and reloaded when it changes |
| `tradersdk-monitoring` | Detects markets added to or removed from an exchange |
| `tradersdk-notifications` | Telegram and webhook alerts |
| `tradersdk-warming` | Keeps the connections of adapters open, so an order does not wait for a new one; latency and a circuit breaker for each exchange |
| `tradersdk-signal` | Signal deduplication: a repeated or outdated message is not new, also after a restart |
| `tradersdk-api` | HTTP API for exercising adapters |
| `tradersdk-python` | Python bindings via PyO3 |
| `tradersdk-utils` | Retry with growing pauses, time helpers |
| `tradersdk-schema-export` | JSON Schema export for the shared models |
| `tradersdk-testkit` | Test-only: a mock exchange server and the checks every adapter must pass. Not published |
| `tradersdk-stream` | Stream (stream.marketmaker.cc) as a market data source, with its prices and a live bill (feature `stream`) |
| `tradersdk-marketdata` | Prices, 24h volumes, trades and order books of more than 110 exchanges over public REST, each described by a JSON file; not part of the facade |
| `tradersdk-history` | Historical public trades from REST (Binance, OKX, Bitget, Gate, Kraken, Bitfinex) for backtests; library and CLI |

## Stream

[Stream](https://stream.marketmaker.cc) delivers exchange trades and order books from servers next to the exchanges. In TraderSDK it is one more `MarketDataStream`: the bot code that reads Binance directly reads Stream after one changed constructor, with the same events, the same book snapshot first, and the same `Gap` on a lost message followed by a fresh snapshot. After a `Gap` no change of that book comes before the snapshot. A `Gap` without numbers means the book is out of date for now: the connection is lost, or nobody serves snapshots of this symbol. The client keeps trying, and the other symbols go on. After an outage it sends `Reconnected` and a fresh snapshot of every book.

```toml
tradersdk = { git = "https://github.com/suenot/tradersdk", default-features = false, features = ["stream"] }
```

```rust,ignore
use tradersdk::stream::{MarketDataStream, MarketDataSubscription, MarketType, Stream};

let stream = Stream::connect(STREAM_URL, MM_TOKEN).await?;
// before: let source = binance::MarketStreamService::new(false, MarketType::Spot);
let source = stream.market("binance", MarketType::Spot);
let (mut rx, _task) = source
    .subscribe(MarketDataSubscription::trades_and_book(&["BTCUSDT"]), 4096)
    .await?;

let bill = stream.bill(); // open channels, $/hour, accrued this month, projected month
```

The bill is computed locally with the published price version (`PRICE_V1`: weight 1 for trades, 5 for a book, $0.02 per weight per channel-month, at most $19 a month, under $1 free), so a bot sees what its channels cost while it runs. `tradersdk::stream::account::Account` reads the balance and the Stream charges of the marketmaker.cc account. The crate also owns the Stream wire format (`envelope`): subjects `md.v1.<venue>.<market>.<symbol>.<kind>`, decimal strings, microsecond clocks, a sequence number per subject and edge run. Example: `cargo run -p tradersdk-stream --example read_stream`.

## Utilities

Each of these crates is a module of the facade behind a feature of the same name: `utils`, `storage`, `notifications`, `trading`, `signal`, `price-cache`, `leverage-cache`, `monitoring`, `proxy`, `warming`. None is on by default.

```toml
tradersdk = { git = "https://github.com/suenot/tradersdk", features = ["storage", "signal"] }
```

Caching:

```rust
use std::time::Duration;
use tradersdk::storage::MemoryCache;

let cache: MemoryCache<String, f64> = MemoryCache::with_max_size(1000);
cache.set("BTCUSDT".into(), 50_000.0, Some(Duration::from_secs(60))).await;
let price = cache.get(&"BTCUSDT".into()).await;
```

Signals that act once:

```rust
use std::time::Duration;
use tradersdk::signal::{SignalConfig, SignalOutcome, SignalProcessor};

let config = SignalConfig { max_age: Some(Duration::from_secs(60)), ..Default::default() };
// The file keeps the processed messages over a restart.
let mut processor = SignalProcessor::open(config, "signals.seen")?;

match processor.process(&message).outcome {
    SignalOutcome::New => trade(&message).await?,
    SignalOutcome::Duplicate | SignalOutcome::TooOld => {}
}
```

Alerts:

```rust
use tradersdk::notifications::*;

let mut manager = NotificationManager::new();
manager.add_telegram("alerts", "BOT_TOKEN", 123456789);
manager.add_webhook("discord", "https://discord.com/api/webhooks/...");

manager.notify_trade("BTCUSDT", "Buy", 50_000.0, 0.1).await;
```

Detecting new markets:

```rust
use tradersdk::monitoring::{MarketDiffDetector, MarketInfo};

let mut detector = MarketDiffDetector::new();
detector.load_initial(fetch_markets().await?);

// later
for change in detector.detect_changes(fetch_markets().await?) {
    println!("{} {}", change.change_type, change.market);
}
```

An empty list of markets is a failed answer, not a delisting of everything: the detector ignores it.

Open connections for orders:

```rust
use std::time::Duration;
use tradersdk::warming::{Warmer, KEEP_ALIVE};

// `bybit` is the Arc<dyn Exchange> that places the orders. The first ping also
// has it open its order connection, where the exchange has one.
let warmer = Warmer::new(Duration::from_secs(5)).exchange("bybit", bybit.clone());
// Pings through the adapter every 25 seconds, until `warm` is dropped.
let warm = warmer.keep_alive(KEEP_ALIVE);
```

A ping reads the time of the exchange and counts against its rate limit. An adapter that has only the old trait is added with `Warmer::target` and its own request.

## Tests of an adapter

`tradersdk-testkit` runs one list of checks against every adapter that implements `Exchange`: side, size and price of an order as the exchange reads them, contracts against coins, reduce-only and hedge mode, a refused order, a changed order, a lost answer, a rate limit, an unknown status, signatures, and no secrets in logs and errors. An adapter with an order WebSocket passes the checks of orders over it as well. The adapter talks to a local server, so no key and no network are needed.

A test describes the exchange in a `Subject`, written from its documentation, and calls `check(&subject).await`. [`crates/tradersdk-testkit/tests/toy.rs`](crates/tradersdk-testkit/tests/toy.rs) is a complete small example. `live::check_public` reads the public endpoints of the real exchange and compares the answers: candles with those of other pages and other intervals, the volume, high and low of the day with the candles. Run such tests by hand with `cargo test -p <crate> -- --ignored --nocapture`.

[docs/ADAPTERS.md](docs/ADAPTERS.md) says how an adapter is written; `crates/tradersdk-bybit` and `crates/tradersdk-binance` are the references.

## Adapter test server

`tradersdk-api` runs the read-only calls of an adapter over HTTP: connection, prices, order book, balance, and the first trade and the first book of the live stream. It works with exchange keys from `config.json`, so it needs an access token, listens on `127.0.0.1` by default and never places orders or changes leverage.

```bash
export TRADERSDK_API_TOKEN="$(openssl rand -hex 32)"
CONFIG_PATH=config.json cargo run -p tradersdk-api &
curl -H "Authorization: Bearer $TRADERSDK_API_TOKEN" http://127.0.0.1:8085/api/v1/exchanges/bots
```

```json
{ "bots": [ { "name": "okx-swap", "exchange": "okx", "market_type": "swap", "enabled": true, "api_key": "", "api_secret": "", "api_passphrase": "" } ] }
```

`HOST` and `PORT` (default `8085`) change the address. The server speaks plain HTTP, so put TLS in front of it before you open it to other machines.

## Python

Bindings are built with PyO3 and require Python 3.9+.

```bash
cd crates/tradersdk-python
maturin develop
```

## Status

Pre-1.0. The trait is stable in shape but not yet frozen — minor releases may
break it while adapter coverage fills in. Pin a tag if that matters to you:
`tradersdk = { git = "https://github.com/suenot/tradersdk", tag = "v0.13.0" }`.

## License

MIT
