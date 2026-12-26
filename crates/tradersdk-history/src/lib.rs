//! Historical public trades from exchange REST APIs.
//!
//! [History::trades] returns every trade of one market in a time window. It reads
//! small pages (about 20 KB gzipped; Gate futures sends up to 130 KB, uncompressed),
//! paces requests per venue, retries rate limits and network errors, and caps the number of requests
//! per call. [History::find] tries venues in order and returns the first tape that
//! has trades near given moments (for a backtest: the entry and the exit).
//!
//! Time is integer microseconds everywhere (`ts_us`).
//!
//! | Venue | Market | Reach |
//! |---|---|---|
//! | `binance_spot` | BASEUSDT | about 2 years |
//! | `okx_spot` | BASE-USDT | 3 months |
//! | `okx_swap` | BASE-USDT-SWAP | 3 months, qty in coins (contracts x ctVal) |
//! | `bitget_spot` | BASEUSDT | 90 days |
//! | `bitget_futures` | BASEUSDT USDT-FUTURES | 90 days |
//! | `gate_spot` | BASE_USDT | 30 days |
//! | `gate_futures` | BASE_USDT, USDT-margined | 180 days, qty in coins (contracts x quanto_multiplier) |
//! | `kraken_spot` | BASEUSD, BASEUSDT | full history |
//! | `bitfinex_spot` | tBASEUSD, tBASEUST | full history |
//!
//! Bybit, KuCoin and HTX: no public trade history over REST was found, so they are not here.
//! MEXC spot serves about one day, without trade ids, so it is not here either.
//! Bybit and Binance perps have daily archives instead.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::Instant;

#[cfg(test)]
mod tests;
mod venues;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The longest wait a venue may ask for. A longer one is an error instead.
const MAX_WAIT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    BinanceSpot,
    OkxSpot,
    OkxSwap,
    BitgetSpot,
    BitgetFutures,
    GateSpot,
    GateFutures,
    KrakenSpot,
    BitfinexSpot,
}

impl Venue {
    pub const ALL: [Venue; 9] = [
        Venue::BinanceSpot,
        Venue::OkxSpot,
        Venue::OkxSwap,
        Venue::BitgetSpot,
        Venue::BitgetFutures,
        Venue::GateSpot,
        Venue::GateFutures,
        Venue::KrakenSpot,
        Venue::BitfinexSpot,
    ];

    pub fn id(self) -> &'static str {
        match self {
            Venue::BinanceSpot => "binance_spot",
            Venue::OkxSpot => "okx_spot",
            Venue::OkxSwap => "okx_swap",
            Venue::BitgetSpot => "bitget_spot",
            Venue::BitgetFutures => "bitget_futures",
            Venue::GateSpot => "gate_spot",
            Venue::GateFutures => "gate_futures",
            Venue::KrakenSpot => "kraken_spot",
            Venue::BitfinexSpot => "bitfinex_spot",
        }
    }

    pub fn parse(s: &str) -> Option<Venue> {
        Venue::ALL.into_iter().find(|v| v.id() == s)
    }

    /// How far back the venue serves trades, in days; None = full history.
    pub fn max_age_days(self) -> Option<u32> {
        match self {
            Venue::BinanceSpot => Some(700),
            Venue::OkxSpot | Venue::OkxSwap => Some(90),
            Venue::BitgetSpot | Venue::BitgetFutures => Some(89),
            Venue::GateSpot => Some(29),
            Venue::GateFutures => Some(179),
            Venue::KrakenSpot | Venue::BitfinexSpot => None,
        }
    }

    /// Minimum gap between two requests to the venue (public rate limits with margin).
    pub fn min_interval(self) -> Duration {
        Duration::from_millis(match self {
            Venue::BinanceSpot => 120,
            Venue::OkxSpot | Venue::OkxSwap => 120,
            Venue::BitgetSpot | Venue::BitgetFutures => 120,
            Venue::GateSpot | Venue::GateFutures => 120,
            Venue::KrakenSpot => 1100,
            Venue::BitfinexSpot => 2100,
        })
    }

    /// The server of the venue. Markets on one server share its rate limit.
    fn host(self) -> &'static str {
        match self {
            Venue::BinanceSpot => "api.binance.com",
            Venue::OkxSpot | Venue::OkxSwap => "www.okx.com",
            Venue::BitgetSpot | Venue::BitgetFutures => "api.bitget.com",
            Venue::KrakenSpot => "api.kraken.com",
            Venue::BitfinexSpot => "api-pub.bitfinex.com",
            Venue::GateSpot | Venue::GateFutures => "api.gateio.ws",
        }
    }

    pub fn is_perp(self) -> bool {
        matches!(
            self,
            Venue::OkxSwap | Venue::BitgetFutures | Venue::GateFutures
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

/// One public trade. `side` is the taker side; `qty` is in coins (base units).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistTrade {
    pub ts_us: i64,
    pub price: f64,
    pub qty: f64,
    pub side: Side,
    pub id: String,
}

/// The trades of one market in a window, sorted by time, without duplicates.
#[derive(Debug, Clone, Serialize)]
pub struct Tape {
    pub venue: Venue,
    pub symbol: String,
    pub trades: Vec<HistTrade>,
    /// The request cap stopped the read before the end of the window.
    pub truncated: bool,
    /// Every trade with `ts_us < complete_to_us` is in the tape (`to_us + 1` when not truncated).
    pub complete_to_us: i64,
    pub requests: u32,
}

impl Tape {
    /// True when every moment has a trade within `tol_us` of it.
    pub fn covers(&self, moments_us: &[i64], tol_us: i64) -> bool {
        moments_us.iter().all(|&m| {
            let i = self.trades.partition_point(|t| t.ts_us < m - tol_us);
            self.trades.get(i).is_some_and(|t| t.ts_us <= m + tol_us)
        })
    }

    /// True when the read passed one of the moments and found no trade near it, so a
    /// longer read would not help.
    fn misses(&self, moments_us: &[i64], tol_us: i64) -> bool {
        moments_us
            .iter()
            .any(|&m| m + tol_us < self.complete_to_us && !self.covers(&[m], tol_us))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HistoryError {
    #[error("no such market")]
    NoSymbol,
    #[error("window is older than the venue keeps ({0} days)")]
    OutOfRange(u32),
    #[error("rate limited: {0}")]
    RateLimited(String),
    #[error("banned by the venue: {0}")]
    Banned(String),
    #[error("http {0}: {1}")]
    Http(u16, String),
    #[error("venue error: {0}")]
    Venue(String),
    #[error("network: {0}")]
    Network(String),
    #[error("decode: {0}")]
    Decode(String),
}

#[derive(Debug, Clone)]
pub struct Options {
    /// Requests per [History::trades] call, counted per venue market.
    pub max_requests: u32,
    pub timeout: Duration,
    /// Extra attempts after a rate limit, a 5xx or a network error.
    pub retries: u32,
    /// Read each venue's market list once and answer "no market" without a trades
    /// request for a base the venue does not list. Delisted markets that still serve
    /// trades stay in these lists (Binance keeps them; OKX and Bitget drop both). Gate
    /// names an unknown market in its first answer, so its long lists are not read.
    pub market_lists: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            max_requests: 60,
            timeout: Duration::from_secs(20),
            retries: 3,
            market_lists: true,
        }
    }
}

/// What [History::find] looks for.
#[derive(Debug, Clone, Deserialize)]
pub struct FindRequest {
    pub base: String,
    pub from_us: i64,
    pub to_us: i64,
    pub venues: Vec<Venue>,
    /// A tape counts only if it has a trade within `near_tol_us` of each moment.
    #[serde(default)]
    pub near_us: Vec<i64>,
    #[serde(default = "default_tol")]
    pub near_tol_us: i64,
}

fn default_tol() -> i64 {
    60_000_000
}

#[derive(Debug, Clone, Serialize)]
pub struct Attempt {
    pub venue: Venue,
    /// ok, empty, not_near, truncated, no_symbol, out_of_range, error, banned.
    /// `truncated` means that [Options::max_requests] ended the read too early to tell.
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub count: usize,
    pub requests: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct FindResult {
    pub tape: Option<Tape>,
    pub attempts: Vec<Attempt>,
}

impl FindResult {
    /// A miss that will not change on a retry: every venue said no market, no trades,
    /// no trades near the moments or out of reach. Errors, bans and reads cut by
    /// [Options::max_requests] are not final.
    pub fn final_miss(&self) -> bool {
        self.tape.is_none()
            && self.attempts.iter().all(|a| {
                matches!(
                    a.status,
                    "empty" | "not_near" | "no_symbol" | "out_of_range"
                )
            })
    }

    pub fn banned(&self) -> bool {
        self.attempts.iter().any(|a| a.status == "banned")
    }
}

pub fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// Upper-case ASCII letters and digits only; anything else is not a ticker a venue lists.
pub fn clean_base(base: &str) -> Option<String> {
    let b = base.trim().to_ascii_uppercase();
    (!b.is_empty() && b.len() <= 20 && b.bytes().all(|c| c.is_ascii_alphanumeric())).then_some(b)
}

pub struct History {
    http: reqwest::Client,
    /// Kraken only: a new connection per request. Some networks freeze a TLS
    /// connection to api.kraken.com after about 20 KB; a fresh connection with a
    /// small page stays under that, and the handshake is small next to Kraken's
    /// 1.1 s pacing.
    kraken_http: reqwest::Client,
    /// Venue market list; None when it could not be read (then every base is tried).
    markets: HashMap<Venue, Option<HashSet<String>>>,
    opts: Options,
    /// When a server may be asked again.
    next_call: HashMap<&'static str, Instant>,
    /// Tests ask this server instead of the venues.
    server: Option<String>,
    no_symbol: HashSet<(Venue, String)>,
    pub(crate) ct_val: HashMap<String, f64>,
    /// Requests left in the current call.
    pub(crate) budget: u32,
    pub(crate) used: u32,
    /// TRADERSDK_HISTORY_DEBUG=1 prints every request URL on stderr.
    debug: bool,
}

impl History {
    pub fn new(opts: Options) -> Result<Self, HistoryError> {
        let client = |pool: bool| {
            let mut b = reqwest::Client::builder()
                .gzip(true)
                .timeout(opts.timeout)
                .connect_timeout(Duration::from_secs(10))
                .user_agent(concat!("tradersdk-history/", env!("CARGO_PKG_VERSION")));
            if !pool {
                b = b.pool_max_idle_per_host(0);
            }
            b.build().map_err(|e| HistoryError::Network(e.to_string()))
        };
        let http = client(true)?;
        let kraken_http = client(false)?;
        let debug = std::env::var("TRADERSDK_HISTORY_DEBUG").is_ok_and(|v| v == "1");
        Ok(History {
            http,
            kraken_http,
            markets: HashMap::new(),
            opts,
            next_call: HashMap::new(),
            server: None,
            no_symbol: HashSet::new(),
            ct_val: HashMap::new(),
            budget: 0,
            used: 0,
            debug,
        })
    }

    /// Every trade of `base` on `venue` with `from_us <= ts_us <= to_us`.
    pub async fn trades(
        &mut self,
        venue: Venue,
        base: &str,
        from_us: i64,
        to_us: i64,
    ) -> Result<Tape, HistoryError> {
        self.budget = self.opts.max_requests;
        self.used = 0;
        let base = clean_base(base).ok_or(HistoryError::NoSymbol)?;
        if self.no_symbol.contains(&(venue, base.clone())) {
            return Err(HistoryError::NoSymbol);
        }
        if let Some(days) = venue.max_age_days() {
            if from_us < now_us() - days as i64 * 86_400_000_000 {
                return Err(HistoryError::OutOfRange(days));
            }
        }
        if self.opts.market_lists && self.listed(venue, &base).await == Some(false) {
            self.no_symbol.insert((venue, base));
            return Err(HistoryError::NoSymbol);
        }
        let res = match venue {
            Venue::BinanceSpot => venues::binance_spot(self, &base, from_us, to_us).await,
            Venue::OkxSpot | Venue::OkxSwap => {
                venues::okx(self, venue, &base, from_us, to_us).await
            }
            Venue::BitgetSpot | Venue::BitgetFutures => {
                venues::bitget(self, venue, &base, from_us, to_us).await
            }
            Venue::KrakenSpot => venues::kraken(self, &base, from_us, to_us).await,
            Venue::BitfinexSpot => venues::bitfinex(self, &base, from_us, to_us).await,
            Venue::GateSpot | Venue::GateFutures => {
                venues::gate(self, venue, &base, from_us, to_us).await
            }
        };
        match res {
            Ok((symbol, trades, cut)) => {
                let complete_to_us = cut.map_or(to_us + 1, |c| c.clamp(from_us, to_us + 1));
                let trades = normalize(trades, from_us, complete_to_us - 1);
                Ok(Tape {
                    venue,
                    symbol,
                    trades,
                    truncated: cut.is_some(),
                    complete_to_us,
                    requests: self.used,
                })
            }
            Err(HistoryError::NoSymbol) => {
                self.no_symbol.insert((venue, base));
                Err(HistoryError::NoSymbol)
            }
            Err(e) => Err(e),
        }
    }

    /// Whether `venue` lists `base` in any quote this crate reads; None when the list
    /// could not be read and always for Gate. The list is fetched once per [History].
    pub async fn listed(&mut self, venue: Venue, base: &str) -> Option<bool> {
        if !self.markets.contains_key(&venue) {
            let path = venues::market_list_path(venue)?;
            let list = match self.get(venue, path).await {
                Ok(j) => venues::parse_market_list(venue, &j),
                Err(e) => {
                    if self.debug {
                        eprintln!("market list {}: {e}", venue.id());
                    }
                    None
                }
            };
            self.markets.insert(venue, list);
        }
        let list = self.markets.get(&venue)?.as_ref()?;
        Some(
            venues::market_names(venue, base)
                .iter()
                .any(|m| list.contains(m)),
        )
    }

    /// Tries `req.venues` in order; the first tape with trades near every moment wins.
    pub async fn find(&mut self, req: &FindRequest) -> FindResult {
        let mut attempts = Vec::new();
        for &venue in &req.venues {
            let r = self.trades(venue, &req.base, req.from_us, req.to_us).await;
            let used = self.used;
            let mut push = |status: &'static str, detail: Option<String>, count: usize| {
                attempts.push(Attempt {
                    venue,
                    status,
                    detail,
                    count,
                    requests: used,
                })
            };
            match r {
                Ok(tape)
                    if tape.trades.is_empty() || !tape.covers(&req.near_us, req.near_tol_us) =>
                {
                    let count = tape.trades.len();
                    if tape.truncated && !tape.misses(&req.near_us, req.near_tol_us) {
                        let to = format!("read to {}", tape.complete_to_us);
                        push("truncated", Some(to), count)
                    } else if tape.trades.is_empty() && !tape.truncated {
                        push("empty", None, 0)
                    } else {
                        push("not_near", None, count)
                    }
                }
                Ok(tape) => {
                    push(
                        "ok",
                        tape.truncated.then(|| "truncated".to_string()),
                        tape.trades.len(),
                    );
                    return FindResult {
                        tape: Some(tape),
                        attempts,
                    };
                }
                Err(HistoryError::NoSymbol) => push("no_symbol", None, 0),
                Err(HistoryError::OutOfRange(d)) => {
                    push("out_of_range", Some(format!("{d} days")), 0)
                }
                Err(HistoryError::Banned(m)) => {
                    push("banned", Some(m), 0);
                    return FindResult {
                        tape: None,
                        attempts,
                    };
                }
                Err(e) => push("error", Some(e.to_string()), 0),
            }
        }
        FindResult {
            tape: None,
            attempts,
        }
    }

    /// Waits until the venue may be asked again.
    async fn turn(&mut self, venue: Venue) -> Result<(), HistoryError> {
        let host = venue.host();
        if let Some(&at) = self.next_call.get(host) {
            let wait = at.saturating_duration_since(Instant::now());
            if wait > MAX_WAIT {
                let left = wait.as_secs();
                return Err(HistoryError::RateLimited(format!(
                    "{host} is not to be asked for {left} s"
                )));
            }
            tokio::time::sleep(wait).await;
        }
        let next = Instant::now() + venue.min_interval();
        self.next_call.insert(host, next);
        Ok(())
    }

    /// GET a JSON answer: paced per venue, counted against the call budget, retried on
    /// rate limits, 5xx and network errors, never before the time in `Retry-After`. 4xx
    /// bodies that parse as JSON are returned so the venue code can read its own error
    /// codes.
    pub(crate) async fn get(&mut self, venue: Venue, path: &str) -> Result<Value, HistoryError> {
        let url = match &self.server {
            Some(server) => format!("{server}{path}"),
            None => format!("https://{}{path}", venue.host()),
        };
        let mut attempt = 0u32;
        loop {
            self.turn(venue).await?;
            self.used += 1;
            if self.debug {
                eprintln!("GET {url}");
            }
            let client = if venue == Venue::KrakenSpot {
                &self.kraken_http
            } else {
                &self.http
            };
            let mut request = client.get(&url);
            if venue == Venue::GateFutures {
                // Without this the sizes of contracts with decimals are cut.
                request = request.header("X-Gate-Size-Decimal", "1");
            }
            let res = request.send().await;
            let retry_err = match res {
                Err(e) => HistoryError::Network(e.to_string()),
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    if let Some(wait) = retry_after(&resp).filter(|_| status >= 400) {
                        let until = Instant::now() + wait;
                        let next = self.next_call.entry(venue.host()).or_insert(until);
                        *next = until.max(*next);
                    }
                    let body = resp
                        .text()
                        .await
                        .map_err(|e| HistoryError::Network(e.to_string()));
                    match body {
                        Err(e) => e,
                        Ok(body) => {
                            if status == 418 || (status == 403 && venue == Venue::BinanceSpot) {
                                return Err(HistoryError::Banned(format!("http {status}")));
                            }
                            let json: Option<Value> = serde_json::from_str(&body).ok();
                            if status == 429
                                || json
                                    .as_ref()
                                    .is_some_and(|j| venues::rate_limited(venue, j))
                            {
                                HistoryError::RateLimited(snippet(&body))
                            } else if status >= 500 {
                                HistoryError::Http(status, snippet(&body))
                            } else {
                                return match json {
                                    Some(j) => Ok(j),
                                    None => Err(HistoryError::Http(status, snippet(&body))),
                                };
                            }
                        }
                    }
                }
            };
            if attempt >= self.opts.retries {
                return Err(retry_err);
            }
            let wait = [2u64, 5, 15, 30][attempt.min(3) as usize];
            tokio::time::sleep(Duration::from_secs(wait)).await;
            attempt += 1;
        }
    }

    /// Takes one request from the call budget; false when it is spent.
    pub(crate) fn take(&mut self) -> bool {
        if self.budget == 0 {
            return false;
        }
        self.budget -= 1;
        true
    }
}

/// The wait in seconds a server asks for.
fn retry_after(resp: &reqwest::Response) -> Option<Duration> {
    let secs: f64 = resp
        .headers()
        .get("retry-after")?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    const MONTH: f64 = 30.0 * 86_400.0;
    (secs >= 0.0).then(|| Duration::from_secs_f64(secs.min(MONTH)))
}

fn snippet(s: &str) -> String {
    s.chars().take(160).collect()
}

/// Window filter, sort by time, drop duplicate ids.
pub(crate) fn normalize(mut trades: Vec<HistTrade>, from_us: i64, to_us: i64) -> Vec<HistTrade> {
    trades.retain(|t| t.ts_us >= from_us && t.ts_us <= to_us && t.price > 0.0);
    trades.sort_by(|a, b| a.ts_us.cmp(&b.ts_us).then_with(|| a.id.cmp(&b.id)));
    let mut seen = HashSet::new();
    trades.retain(|t| t.id.is_empty() || seen.insert(t.id.clone()));
    trades
}
