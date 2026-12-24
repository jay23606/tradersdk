use serde::Serialize;

/// What one request of a warmer found.
#[derive(Debug, Clone, Serialize)]
pub struct Ping {
    /// Name of the connection, as given to the warmer.
    pub exchange: String,
    /// Whether the exchange answered.
    pub success: bool,
    /// Time of the exchange in epoch microseconds, if the answer had one.
    pub server_time_us: Option<i64>,
    /// Time from the request to the answer in microseconds. Zero when the
    /// circuit breaker blocked the request.
    pub latency_us: u64,
    /// Why there is no answer.
    pub error_message: Option<String>,
}

/// Metrics of one connection.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ConnectionMetrics {
    /// Name of the connection, as given to the warmer.
    pub exchange: String,
    /// Requests sent. Requests blocked by the circuit breaker are not counted.
    pub total_queries: u64,
    /// Requests with an answer.
    pub successful_queries: u64,
    /// Requests without an answer.
    pub failed_queries: u64,
    /// Average latency of the successful requests in microseconds.
    pub average_latency_us: u64,
    /// Time of the last success in epoch microseconds.
    pub last_success_us: Option<i64>,
    /// The last error, cleared by a success.
    pub last_error: Option<String>,
    /// Health score from 0.0 to 100.0: up to 70 for the share of successes, up
    /// to 20 for latency, 10 for a success in the last 30 seconds. Halved while
    /// the circuit breaker is open.
    pub health_score: f64,
    /// Failures in a row.
    pub consecutive_failures: u32,
    /// Whether the circuit breaker is open.
    pub circuit_breaker_open: bool,
}

/// A unique exchange account identified by API credentials.
#[derive(Debug, Clone, Serialize)]
pub struct UniqueAccount {
    /// Exchange name.
    pub exchange: String,
    /// Hashed account identifier (first 16 hex chars of SHA-256).
    pub account_id: String,
    /// Names of bots that share this account.
    pub bot_names: Vec<String>,
}

/// Summary of health across all monitored exchanges.
#[derive(Debug, Clone, Serialize)]
pub struct HealthSummary {
    /// Total number of exchanges being monitored.
    pub total_exchanges: usize,
    /// Number of healthy exchanges (health_score >= 50).
    pub healthy_exchanges: usize,
    /// Number of unhealthy exchanges (health_score < 50).
    pub unhealthy_exchanges: usize,
    /// Number of exchanges with open circuit breakers.
    pub circuit_breakers_open: usize,
    /// Average health score across all exchanges.
    pub average_health_score: f64,
}

/// Statistics about detected accounts.
#[derive(Debug, Clone, Serialize)]
pub struct AccountStats {
    /// Total number of unique accounts.
    pub total_accounts: usize,
    /// Total number of bots.
    pub total_bots: usize,
    /// Number of accounts per exchange.
    pub accounts_per_exchange: std::collections::HashMap<String, usize>,
}
