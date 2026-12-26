//! API request handlers.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    extract::{Json, State},
    http::StatusCode,
    response::IntoResponse,
};
use tokio::sync::RwLock;

use tradersdk_core::exchange::ExchangeConfig;
use tradersdk_core::models::{
    BookUpdateKind, LocalBook, MarketDataEvent, MarketDataSubscription, MarketType,
};
use tradersdk_core::{ExchangeResult, MarketDataStream};
use tradersdk_providers::{
    create_exchange, create_market_stream, create_trader, supported_exchanges, ExchangeCredentials,
    ExchangeTrader,
};

use crate::config::Config;
use crate::types::*;

/// Builds the adapter a test runs against.
pub type TraderFactory = Box<
    dyn Fn(&str, ExchangeCredentials, MarketType) -> anyhow::Result<Arc<dyn ExchangeTrader>>
        + Send
        + Sync,
>;

/// Opens what a stream test reads. Takes the exchange, its settings and a symbol
/// in any spelling.
pub type StreamFactory = Box<dyn Fn(String, ExchangeConfig, String) -> OpeningStream + Send + Sync>;

/// A market stream, and the name of the symbol on the exchange.
pub type OpeningStream =
    Pin<Box<dyn Future<Output = ExchangeResult<(Arc<dyn MarketDataStream>, String)>> + Send>>;

/// How long a test waits for the first trade or book of a stream.
const STREAM_WAIT: Duration = Duration::from_secs(10);

/// Adapter methods available for testing. Calls that change the state of an
/// account (orders, leverage) do not belong here: a test must be safe to run on
/// a live account.
pub const ADAPTER_METHODS: &[&str] = &[
    "test_connection",
    "get_server_time",
    "get_current_price",
    "get_balance",
    "format_symbol",
    "get_orderbook",
    "test_ws_orderbook",
    "test_ws_trades",
    "test_market_order",
    "test_limit_order",
    "get_ticker",
    "get_funding_rate_history",
    "get_open_interest_history",
];

/// Application state.
pub struct AppState {
    pub config: RwLock<Config>,
    pub config_path: String,
    factory: TraderFactory,
    streams: StreamFactory,
}

impl AppState {
    pub fn new(config: Config, config_path: String) -> Self {
        Self::with_factory(config, config_path, Box::new(create_trader))
    }

    /// Use another adapter factory, for example one that returns a mock.
    pub fn with_factory(config: Config, config_path: String, factory: TraderFactory) -> Self {
        Self {
            config: RwLock::new(config),
            config_path,
            factory,
            streams: Box::new(|exchange, config, symbol| {
                Box::pin(open_stream(exchange, config, symbol))
            }),
        }
    }

    /// Use another factory of market streams, for example one that returns a mock.
    pub fn with_streams(mut self, streams: StreamFactory) -> Self {
        self.streams = streams;
        self
    }
}

/// Health check handler.
pub async fn health_check() -> impl IntoResponse {
    Json(ApiResponse::success(HealthResponse {
        status: "healthy".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        backend: "tradersdk".to_string(),
    }))
}

/// List supported exchanges.
pub async fn list_exchanges() -> impl IntoResponse {
    Json(ApiResponse::success(supported_exchanges()))
}

/// List adapter methods.
pub async fn list_adapter_methods() -> impl IntoResponse {
    Json(ApiResponse::success(ADAPTER_METHODS))
}

/// List bots available for testing.
pub async fn list_bots_for_testing(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let config = state.config.read().await;

    let bots: Vec<BotTestInfo> = config
        .enabled_bots()
        .map(|bot| BotTestInfo {
            name: bot.name.clone(),
            exchange: bot.exchange.clone(),
            market_type: bot.market_type.clone(),
            testnet: bot.testnet,
            has_api_key: !bot.api_key.is_empty(),
            has_api_secret: !bot.api_secret.is_empty(),
            has_passphrase: !bot.api_passphrase.is_empty(),
        })
        .collect();

    Json(ApiResponse::success(bots))
}

/// Test an exchange adapter.
pub async fn test_exchange(
    State(state): State<Arc<AppState>>,
    Json(request): Json<TestExchangeRequest>,
) -> impl IntoResponse {
    if let Some(unknown) = request
        .methods
        .iter()
        .find(|m| !ADAPTER_METHODS.contains(&m.as_str()))
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiResponse::<TestExchangeResponse>::error(format!(
                "Unknown test method '{unknown}'"
            ))),
        );
    }

    // Find bot configuration. The lock is not held while the tests run.
    let bot = state
        .config
        .read()
        .await
        .get_bot(&request.bot_name)
        .cloned();
    let bot = match bot {
        Some(bot) if !bot.enabled => {
            return (
                StatusCode::FORBIDDEN,
                Json(ApiResponse::<TestExchangeResponse>::error(format!(
                    "Bot '{}' is disabled in configuration",
                    request.bot_name
                ))),
            );
        }
        Some(bot) => bot,
        None => {
            return (
                StatusCode::NOT_FOUND,
                Json(ApiResponse::<TestExchangeResponse>::error(format!(
                    "Bot '{}' not found in configuration",
                    request.bot_name
                ))),
            );
        }
    };

    // Create credentials
    let credentials = ExchangeCredentials {
        api_key: bot.api_key.clone(),
        api_secret: bot.api_secret.clone(),
        passphrase: if bot.api_passphrase.is_empty() {
            None
        } else {
            Some(bot.api_passphrase.clone())
        },
        testnet: bot.testnet,
    };

    let has_credentials = !bot.api_key.is_empty() && !bot.api_secret.is_empty();

    // Parse market type
    let market_type = match bot.market_type.to_lowercase().as_str() {
        "spot" => MarketType::Spot,
        "swap" => MarketType::Swap,
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::<TestExchangeResponse>::error(format!(
                    "Unknown market type '{other}', expected 'spot' or 'swap'"
                ))),
            );
        }
    };

    // Create trader
    let trader = match (state.factory)(&bot.exchange, credentials, market_type) {
        Ok(t) => t,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::<TestExchangeResponse>::error(format!(
                    "Failed to create trader: {}",
                    e
                ))),
            );
        }
    };

    // Determine which methods to test
    let methods_to_test: Vec<&str> = if request.methods.is_empty() {
        ADAPTER_METHODS.to_vec()
    } else {
        request.methods.iter().map(|s| s.as_str()).collect()
    };

    // Run tests
    let mut tests = Vec::new();
    let symbol = &request.symbol;

    for method in methods_to_test {
        let result = match method {
            "test_ws_orderbook" | "test_ws_trades" => {
                let config = ExchangeConfig::new(market_type).testnet(bot.testnet);
                let stream = (state.streams)(bot.exchange.clone(), config, symbol.clone());
                run_stream_test(stream, method).await
            }
            _ => run_test_method(&*trader, method, symbol, has_credentials, market_type).await,
        };
        tests.push(result);
    }

    let overall_success = tests.iter().all(|t| t.success);

    let response = TestExchangeResponse {
        bot_name: bot.name,
        exchange: bot.exchange,
        testnet: bot.testnet,
        market_type: bot.market_type,
        has_credentials,
        tests,
        overall_success,
    };

    (StatusCode::OK, Json(ApiResponse::success(response)))
}

/// The stream of an exchange by its name. A subscription takes the name of the
/// symbol on the exchange, so it is looked up in the list of instruments.
async fn open_stream(
    exchange: String,
    config: ExchangeConfig,
    symbol: String,
) -> ExchangeResult<(Arc<dyn MarketDataStream>, String)> {
    let stream = create_market_stream(&exchange, config.clone())?;
    let instrument = create_exchange(&exchange, config)?
        .instrument(&symbol)
        .await?;
    Ok((stream, instrument.native.clone()))
}

/// Read the first trade or the first book of a market stream.
async fn run_stream_test(stream: OpeningStream, method: &str) -> TestResult {
    let start = Instant::now();
    let answer = match stream.await {
        Ok((stream, symbol)) => first_event(&*stream, &symbol, method == "test_ws_orderbook").await,
        Err(error) => Err(error.into()),
    };
    let (result, error) = match answer {
        Ok(event) => (Some(event), None),
        Err(error) => (None, Some(error.to_string())),
    };
    TestResult {
        name: method.to_string(),
        success: error.is_none(),
        duration_us: micros(start),
        result,
        error,
    }
}

async fn first_event(
    stream: &dyn MarketDataStream,
    symbol: &str,
    book: bool,
) -> anyhow::Result<serde_json::Value> {
    let subscription = MarketDataSubscription {
        symbols: vec![symbol.to_owned()],
        trades: !book,
        book,
        book_depth: None,
    };
    let (mut events, task) = stream.subscribe(subscription, 64).await?;
    let read = async {
        while let Some(event) = events.recv().await {
            match event {
                MarketDataEvent::Trade(trade) if !book => return Ok(serde_json::to_value(trade)?),
                MarketDataEvent::Book(update) if update.kind == BookUpdateKind::Snapshot => {
                    let (bid_levels, ask_levels) = (update.bids.len(), update.asks.len());
                    let mut whole = LocalBook::new();
                    whole.apply(&update)?;
                    return Ok(serde_json::json!({
                        "symbol": update.symbol,
                        "best_bid": whole.best_bid(),
                        "best_ask": whole.best_ask(),
                        "bid_levels": bid_levels,
                        "ask_levels": ask_levels,
                    }));
                }
                _ => {}
            }
        }
        anyhow::bail!("the stream ended, the exchange may not know {symbol}")
    };
    let answer = tokio::time::timeout(STREAM_WAIT, read).await;
    task.abort();
    answer.unwrap_or_else(|_| {
        let what = if book { "book" } else { "trade" };
        anyhow::bail!("no {what} of {symbol} in {} seconds", STREAM_WAIT.as_secs())
    })
}

fn micros(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX)
}

/// Run a single test method.
async fn run_test_method(
    trader: &dyn ExchangeTrader,
    method: &str,
    symbol: &str,
    has_credentials: bool,
    market_type: MarketType,
) -> TestResult {
    let start = Instant::now();

    let (success, result, error) = match method {
        "test_connection" => match trader.test_connection().await {
            Ok(connected) => (
                true,
                Some(serde_json::json!({ "connected": connected })),
                None,
            ),
            Err(e) => (false, None, Some(e.to_string())),
        },
        "get_server_time" => match trader.get_server_time().await {
            Ok(time) => (true, Some(serde_json::json!({ "server_time": time })), None),
            Err(e) => (false, None, Some(e.to_string())),
        },
        "get_current_price" => match trader.get_current_price(symbol).await {
            Ok(price) => (
                true,
                Some(serde_json::json!({ "price": price, "symbol": symbol })),
                None,
            ),
            Err(e) => (false, None, Some(e.to_string())),
        },
        "get_balance" => {
            if !has_credentials {
                (false, None, Some("Requires API credentials".to_string()))
            } else {
                match trader.get_balance().await {
                    Ok(balance) => (
                        true,
                        Some(serde_json::to_value(&balance).unwrap_or_default()),
                        None,
                    ),
                    Err(e) => (false, None, Some(e.to_string())),
                }
            }
        }
        "format_symbol" => {
            let formatted = trader.format_symbol(symbol);
            (
                true,
                Some(serde_json::json!({ "input": symbol, "formatted": formatted })),
                None,
            )
        }
        "get_orderbook" => match trader.get_orderbook(symbol, 10).await {
            Ok(orderbook) => (
                true,
                Some(serde_json::to_value(&orderbook).unwrap_or_default()),
                None,
            ),
            Err(e) => (false, None, Some(e.to_string())),
        },
        "test_market_order" => {
            if !has_credentials {
                (false, None, Some("Requires API credentials".to_string()))
            } else {
                match trader
                    .test_market_order(symbol, tradersdk_core::models::OrderSide::Buy, 100.0)
                    .await
                {
                    Ok(result) => (
                        true,
                        Some(serde_json::to_value(&result).unwrap_or_default()),
                        None,
                    ),
                    Err(e) => (false, None, Some(e.to_string())),
                }
            }
        }
        "test_limit_order" => {
            if !has_credentials {
                (false, None, Some("Requires API credentials".to_string()))
            } else {
                // Get current price for limit order
                let price = trader.get_current_price(symbol).await.unwrap_or(50000.0) * 0.95;
                match trader
                    .test_limit_order(symbol, tradersdk_core::models::OrderSide::Buy, 100.0, price)
                    .await
                {
                    Ok(result) => (
                        true,
                        Some(serde_json::to_value(&result).unwrap_or_default()),
                        None,
                    ),
                    Err(e) => (false, None, Some(e.to_string())),
                }
            }
        }
        "get_ticker" => match trader.get_ticker(symbol).await {
            Ok(ticker) => (
                true,
                Some(serde_json::to_value(&ticker).unwrap_or_default()),
                None,
            ),
            Err(e) => (false, None, Some(e.to_string())),
        },
        "get_funding_rate_history" => {
            if market_type == MarketType::Spot {
                (
                    false,
                    None,
                    Some("Only available for perpetual/swap markets".to_string()),
                )
            } else {
                match trader.get_funding_rate_history(symbol, 10).await {
                    Ok(history) => (
                        true,
                        Some(serde_json::to_value(&history).unwrap_or_default()),
                        None,
                    ),
                    Err(e) => (false, None, Some(e.to_string())),
                }
            }
        }
        "get_open_interest_history" => {
            if market_type == MarketType::Spot {
                (
                    false,
                    None,
                    Some("Only available for perpetual/swap markets".to_string()),
                )
            } else {
                match trader.get_open_interest_history(symbol, "5m", 10).await {
                    Ok(history) => (
                        true,
                        Some(serde_json::to_value(&history).unwrap_or_default()),
                        None,
                    ),
                    Err(e) => (false, None, Some(e.to_string())),
                }
            }
        }
        _ => (false, None, Some(format!("Unknown method: {}", method))),
    };

    TestResult {
        name: method.to_string(),
        success,
        duration_us: micros(start),
        result,
        error,
    }
}
