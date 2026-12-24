//! Exchange trader trait - the unified interface for all exchanges.
//!
//! Unified trading interface implemented by every exchange adapter.

use crate::models::{
    AccountBalance, ExchangeCapabilities, FundingRateEntry, MarketDataEvent,
    MarketDataSubscription, MarketType, OpenInterestEntry, OrderInfo, OrderResult, OrderSide,
    OrderTestResult, OrderUpdateEvent, Orderbook, TickerInfo, WsTestResult,
};
use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

/// Common trait for all exchange traders.
///
/// This trait provides a unified interface for interacting with different
/// cryptocurrency exchanges. All exchange implementations must implement
/// this trait.
///
/// # Example
/// ```rust,ignore
/// use tradersdk::exchanges::{ExchangeTrader, create_trader, ExchangeCredentials};
/// use tradersdk::models::MarketType;
///
/// async fn example() -> anyhow::Result<()> {
///     let creds = ExchangeCredentials::new("key", "secret");
///     let trader = create_trader("bybit", creds, MarketType::Swap)?;
///
///     let price = trader.get_current_price("BTCUSDT").await?;
///     println!("BTC price: {}", price);
///
///     Ok(())
/// }
/// ```
#[async_trait]
pub trait ExchangeTrader: Send + Sync {
    // ═══════════════════════════════════════════════════════════════════
    // BASIC INFO
    // ═══════════════════════════════════════════════════════════════════

    /// Get the exchange name.
    fn exchange_name(&self) -> &str;

    /// Get the market type.
    fn market_type(&self) -> MarketType;

    /// Get the capabilities matrix for this exchange.
    ///
    /// Returns what operations this exchange supports. Consumers should
    /// check capabilities before calling optional methods.
    fn capabilities(&self) -> ExchangeCapabilities {
        ExchangeCapabilities::default()
    }

    // ═══════════════════════════════════════════════════════════════════
    // CONNECTION & ACCOUNT
    // ═══════════════════════════════════════════════════════════════════

    /// Test the connection to the exchange, and the API key when there is one.
    /// It changes nothing.
    async fn test_connection(&self) -> Result<bool>;

    /// Get the current server time from the exchange.
    async fn get_server_time(&self) -> Result<i64>;

    /// Get account balance.
    async fn get_balance(&self) -> Result<AccountBalance>;

    // ═══════════════════════════════════════════════════════════════════
    // MARKET DATA
    // ═══════════════════════════════════════════════════════════════════

    /// Get current price for a symbol.
    async fn get_current_price(&self, symbol: &str) -> Result<f64>;

    /// Get ticker info including Open Interest and Funding Rate (REST API).
    async fn get_ticker(&self, _symbol: &str) -> Result<TickerInfo> {
        anyhow::bail!("get_ticker not implemented for {}", self.exchange_name())
    }

    /// Get orderbook via REST API.
    async fn get_orderbook(&self, _symbol: &str, _depth: u32) -> Result<Orderbook> {
        anyhow::bail!("get_orderbook not implemented for {}", self.exchange_name())
    }

    /// Get funding rate history.
    async fn get_funding_rate_history(
        &self,
        _symbol: &str,
        _limit: u32,
    ) -> Result<Vec<FundingRateEntry>> {
        anyhow::bail!(
            "get_funding_rate_history not implemented for {}",
            self.exchange_name()
        )
    }

    /// Get open interest history.
    async fn get_open_interest_history(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: u32,
    ) -> Result<Vec<OpenInterestEntry>> {
        anyhow::bail!(
            "get_open_interest_history not implemented for {}",
            self.exchange_name()
        )
    }

    // ═══════════════════════════════════════════════════════════════════
    // LEVERAGE
    // ═══════════════════════════════════════════════════════════════════

    /// Set leverage for a symbol.
    async fn set_leverage(&self, symbol: Option<&str>, leverage: u32) -> Result<bool>;

    // ═══════════════════════════════════════════════════════════════════
    // TRADING
    // ═══════════════════════════════════════════════════════════════════

    /// Execute a fast market entry with optional TP/SL.
    ///
    /// Places a market order and attaches take-profit / stop-loss in a single
    /// call on exchanges whose API supports it, which is meaningfully faster
    /// than submitting three separate orders.
    #[allow(clippy::too_many_arguments)]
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

    /// Place a market order.
    async fn place_market_order(
        &self,
        symbol: &str,
        side: OrderSide,
        quantity: f64,
    ) -> Result<OrderResult>;

    /// Place a limit order.
    async fn place_limit_order(
        &self,
        symbol: &str,
        side: OrderSide,
        quantity: f64,
        price: f64,
        reduce_only: bool,
    ) -> Result<OrderResult>;

    /// Cancel an order.
    async fn cancel_order(&self, symbol: &str, order_id: &str) -> Result<bool>;

    /// Get order status and information.
    async fn get_order_status(&self, _symbol: &str, _order_id: &str) -> Result<OrderInfo> {
        anyhow::bail!(
            "get_order_status not implemented for {}",
            self.exchange_name()
        )
    }

    /// Close a position.
    async fn close_position(&self, symbol: &str) -> Result<OrderResult>;

    // ═══════════════════════════════════════════════════════════════════
    // SYMBOL FORMATTING
    // ═══════════════════════════════════════════════════════════════════

    /// Get exchange-specific symbol format.
    ///
    /// Accepts "BTC/USDT", "BTC-USDT", "BTCUSDT" and "BTC", which means
    /// "BTCUSDT". Another quote currency is kept: "BTCUSDC" stays "BTCUSDC".
    fn format_symbol(&self, base_symbol: &str) -> String {
        let symbol = crate::utils::normalize_symbol(base_symbol);
        match crate::utils::parse_symbol(base_symbol) {
            Some(_) => symbol,
            None => format!("{symbol}USDT"),
        }
    }

    // ═══════════════════════════════════════════════════════════════════
    // WEBSOCKET TESTING
    // ═══════════════════════════════════════════════════════════════════

    /// Test WebSocket orderbook subscription.
    async fn test_ws_orderbook(
        &self,
        _symbol: &str,
        _depth: u32,
        _timeout_ms: u64,
    ) -> Result<WsTestResult> {
        anyhow::bail!(
            "test_ws_orderbook not implemented for {}",
            self.exchange_name()
        )
    }

    /// Test WebSocket trades subscription.
    async fn test_ws_trades(&self, _symbol: &str, _timeout_ms: u64) -> Result<WsTestResult> {
        anyhow::bail!(
            "test_ws_trades not implemented for {}",
            self.exchange_name()
        )
    }

    /// Test WebSocket ticker subscription (includes OI, Funding Rate for perpetuals).
    async fn test_ws_ticker(&self, _symbol: &str, _timeout_ms: u64) -> Result<WsTestResult> {
        anyhow::bail!(
            "test_ws_ticker not implemented for {}",
            self.exchange_name()
        )
    }

    // ═══════════════════════════════════════════════════════════════════
    // ORDER TESTING (DRY RUN)
    // ═══════════════════════════════════════════════════════════════════

    /// Test market order creation (dry run - validates without execution).
    async fn test_market_order(
        &self,
        symbol: &str,
        side: OrderSide,
        usdt_amount: f64,
    ) -> Result<OrderTestResult> {
        // Default: get price and calculate quantity
        let price = self.get_current_price(symbol).await?;
        let quantity = usdt_amount / price;

        Ok(OrderTestResult {
            valid: true,
            order_type: "MARKET".to_string(),
            side: side.to_string(),
            symbol: symbol.to_string(),
            quantity,
            price: Some(price),
            estimated_cost: usdt_amount,
            error: None,
        })
    }

    /// Test limit order creation (dry run - validates without execution).
    async fn test_limit_order(
        &self,
        symbol: &str,
        side: OrderSide,
        usdt_amount: f64,
        price: f64,
    ) -> Result<OrderTestResult> {
        let quantity = usdt_amount / price;

        Ok(OrderTestResult {
            valid: true,
            order_type: "LIMIT".to_string(),
            side: side.to_string(),
            symbol: symbol.to_string(),
            quantity,
            price: Some(price),
            estimated_cost: usdt_amount,
            error: None,
        })
    }

    // ═══════════════════════════════════════════════════════════════════
    // PRIVATE WEBSOCKET
    // ═══════════════════════════════════════════════════════════════════

    /// Subscribe to real-time order updates via private WebSocket.
    ///
    /// Spawns a background tokio task that maintains a persistent WebSocket connection
    /// to the exchange's private channel and publishes order update events.
    /// Auto-reconnects on disconnect with exponential backoff.
    ///
    /// Returns a JoinHandle that can be aborted for graceful shutdown.
    async fn subscribe_order_updates(
        &self,
        _sender: broadcast::Sender<OrderUpdateEvent>,
    ) -> Result<JoinHandle<()>> {
        anyhow::bail!(
            "subscribe_order_updates not implemented for {}",
            self.exchange_name()
        )
    }
}

/// Continuous public market data stream (trades + L2 book), no credentials needed.
///
/// Separate from [`ExchangeTrader`] because recorders and detectors run on hosts
/// that never trade, and one venue may need a different connection per market type.
///
/// Contract for implementations:
/// - `subscribe` spawns a background task that owns the WebSocket(s), reconnects
///   with exponential backoff (starting at 1 s, capped at 30 s) and emits
///   `MarketDataEvent::Reconnected`. A new `Snapshot` of every book follows it,
///   also when only one of several connections was lost.
/// - Trades are raw per-fill events (never aggregated trade streams).
/// - The book starts with a `Snapshot` per symbol (from the WS snapshot, or REST
///   snapshot + buffered deltas per the venue's sync procedure), then `Delta`s.
/// - On a sequence break the task emits `MarketDataEvent::Gap`, resyncs the symbol
///   and sends a new `Snapshot`.
/// - `ts_local_ns` is taken right after the frame is read, before JSON parsing.
/// - The task stops when the receiver is dropped or the handle is aborted.
#[async_trait]
pub trait MarketDataStream: Send + Sync {
    /// Lowercase exchange name, e.g. `binance`.
    fn exchange_name(&self) -> &str;

    /// Market type this stream connects to.
    fn market_type(&self) -> MarketType;

    /// Start streaming. `buffer` is the bounded channel size; when the consumer
    /// lags and the channel is full, the task waits (backpressure), it never drops.
    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(tokio::sync::mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)>;
}
