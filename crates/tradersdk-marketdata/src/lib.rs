//! All tickers of an exchange market with ONE HTTP call, driven by declarative JSON specs.
//!
//! A spec file (see `schemas/market-spec.schema.json` and the README) says which URL to call
//! and where in the JSON answer the symbol, last price and 24h volumes live. The same code
//! then covers any exchange whose public "all tickers" endpoint is a single response.
//!
//! * [`parse_tickers`] is pure (bytes in, tickers out) and unit tested on fixtures.
//! * [`fetch_all_tickers`] / [`fetch_market`] do the HTTP call and parse.
//! * [`builtin_specs`] returns the specs embedded at compile time, [`load_specs_dir`] reads a folder.
//!
//! Time is integer microseconds (`ts_us` is the moment the response was received).

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod capture;
pub use capture::*;

include!(concat!(env!("OUT_DIR"), "/builtin_specs.rs"));

/// Browser-like User-Agent: several exchanges answer 403 to the default reqwest agent.
pub const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36";

/// Library error.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Transport failure (connect, TLS, timeout, body read).
    #[error("{0}")]
    Http(#[from] reqwest::Error),
    /// Non-2xx HTTP status; `snippet` is the start of the body.
    #[error("HTTP {status}: {snippet}")]
    Status { status: u16, snippet: String },
    /// The body is not JSON.
    #[error("not JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// The JSON does not have the shape the spec describes.
    #[error("{0}")]
    Shape(String),
    /// Spec file problem.
    #[error("spec: {0}")]
    Spec(String),
}

/// Result alias of this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Market kind of one spec entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MarketKind {
    Spot,
    Swap,
}

impl MarketKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MarketKind::Spot => "spot",
            MarketKind::Swap => "swap",
        }
    }
}

impl fmt::Display for MarketKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How the answer is laid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Shape {
    /// `root` is an array of objects.
    Objects,
    /// `root` is an object: key = symbol (path `$key`), value = object with the fields.
    Map,
    /// `root` is an array of arrays; paths are column indexes ("7").
    Arrays,
    /// Hyperliquid `metaAndAssetCtxs`: `[ {universe:[{name}..]}, [ctx..] ]`. The `symbol` path is
    /// read from `universe[i]`, the other paths from `ctxs[i]` (same index). Delisted entries are dropped.
    HlCtx,
}

/// True when `text` is one of `equals`, starts with one of `prefix` or ends with one of `suffix`.
fn text_matches(text: &str, equals: &[String], prefix: &[String], suffix: &[String]) -> bool {
    equals.iter().any(|x| text == x)
        || prefix.iter().any(|x| text.starts_with(x.as_str()))
        || suffix.iter().any(|x| text.ends_with(x.as_str()))
}

/// Picks rows by one text value. A row matches when any of the listed texts does.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RowMatch {
    /// Path of the value in the row; absent: the symbol. Numbers and bools are compared as text ("1", "true").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub equals: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefix: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suffix: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contains: Vec<String>,
}

impl RowMatch {
    /// A row without the value does not match.
    fn matches(&self, symbol: &str, row: &Value) -> bool {
        let hit = |text: &str| {
            text_matches(text, &self.equals, &self.prefix, &self.suffix)
                || self.contains.iter().any(|x| text.contains(x.as_str()))
        };
        match self.path.as_deref() {
            None => hit(symbol),
            Some(p) => match get_path(row, p) {
                Some(Value::String(s)) => hit(s),
                Some(Value::Number(n)) => hit(&n.to_string()),
                Some(Value::Bool(b)) => hit(&b.to_string()),
                _ => false,
            },
        }
    }

    fn is_empty(&self) -> bool {
        self.equals.is_empty()
            && self.prefix.is_empty()
            && self.suffix.is_empty()
            && self.contains.is_empty()
    }
}

/// Where the volumes of inverse contracts sit when an exchange lists them next to linear ones. An inverse
/// contract is counted in the quote currency, so the same field holds another unit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InverseVolumes {
    /// Which rows are inverse.
    pub when: RowMatch,
    /// These paths replace both volume paths of the market; a missing one is derived with the last price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_vol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_vol: Option<String>,
}

/// One market (spot or swap) of one exchange: one URL, one answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketSpec {
    pub market: MarketKind,
    pub url: String,
    /// `GET` (default) or `POST`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// POST body (a JSON string); sent with `Content-Type: application/json` unless overridden.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// Dot path to the array / object with the rows; default: the whole document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    pub shape: Shape,
    pub symbol: String,
    pub last: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_vol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_vol: Option<String>,
    /// Volume paths of the inverse contracts, when they differ.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inverse: Option<InverseVolumes>,
    /// The exchange counts every trade for its buyer and for its seller. Both volumes, those of `inverse` too,
    /// are halved, so that a trade counts once, as on the other exchanges.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub counted_twice: bool,
    /// The volumes do not cover the last 24 hours, but the time since this hour of the day in UTC (0 to 23).
    /// They fall to zero then and grow until the next day, so they do not compare with those of other exchanges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume_since_utc_hour: Option<u8>,
    /// Rows to keep, when the answer also holds other instruments. The rest is left out and not counted as skipped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub only: Option<RowMatch>,
    /// Rows to leave out, of those that `only` keeps: test pairs, instruments of another market.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub except: Option<RowMatch>,
    /// Suggested polling period in seconds (default 30).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_s: Option<f64>,
    /// Free text for humans (quirks, geo-blocks, why a field is chosen).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl MarketSpec {
    pub fn poll_s(&self) -> f64 {
        self.poll_s.unwrap_or(30.0)
    }
}

/// One exchange: a name and its markets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExchangeSpec {
    pub exchange: String,
    /// CoinMarketCap exchange slug, to join with other data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmc: Option<String>,
    pub markets: Vec<MarketSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// One instrument at one moment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ticker {
    pub exchange: String,
    pub market: MarketKind,
    pub symbol: String,
    pub last: f64,
    /// 24h volume in base currency. `None`: the answer has no volume, or a zero price leaves it unknown.
    /// Where [`MarketSpec::volume_since_utc_hour`] is set, both volumes cover only the time since that hour.
    pub base_vol: Option<f64>,
    /// 24h volume in quote currency. `None`: the answer has no volume.
    pub quote_vol: Option<f64>,
    /// The answer has no turnover: `quote_vol` is `base_vol * last` and moves with the price alone, without trades.
    #[serde(default)]
    pub quote_derived: bool,
    /// Fetch time, microseconds since the Unix epoch.
    pub ts_us: i64,
}

/// Result of one fetch with the numbers a monitor needs.
#[derive(Debug, Clone)]
pub struct Fetched {
    pub tickers: Vec<Ticker>,
    /// Rows dropped because symbol or last price could not be read. Rows that `only` and `except` leave out are not counted.
    pub skipped_rows: usize,
    /// Request start to body fully read, microseconds.
    pub latency_us: u64,
}

// ---------------------------------------------------------------- spec loading

/// Specs embedded at compile time from `specs/*.json` (sorted by file name).
///
/// Panics when an embedded file is not valid; the unit test `builtin_specs_parse` guards this.
pub fn builtin_specs() -> Vec<ExchangeSpec> {
    BUILTIN_FILES
        .iter()
        .map(|(name, text)| {
            parse_spec_text(text).unwrap_or_else(|e| panic!("builtin spec {name}: {e}"))
        })
        .collect()
}

/// Loads every `*.json` of a directory (sorted by file name).
pub fn load_specs_dir(path: impl AsRef<Path>) -> Result<Vec<ExchangeSpec>> {
    let path = path.as_ref();
    let io = |e: std::io::Error| Error::Spec(format!("{}: {e}", path.display()));
    let mut files: Vec<_> = std::fs::read_dir(path)
        .map_err(io)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    files.sort();
    files
        .iter()
        .map(|p| {
            let text = std::fs::read_to_string(p)
                .map_err(|e| Error::Spec(format!("{}: {e}", p.display())))?;
            parse_spec_text(&text).map_err(|e| Error::Spec(format!("{}: {e}", p.display())))
        })
        .collect()
}

/// Parses and validates one spec file text.
pub fn parse_spec_text(text: &str) -> Result<ExchangeSpec> {
    let spec: ExchangeSpec = serde_json::from_str(text)?;
    if spec.exchange.trim().is_empty() {
        return Err(Error::Spec("empty exchange name".into()));
    }
    if spec.markets.is_empty() {
        return Err(Error::Spec(format!("{}: no markets", spec.exchange)));
    }
    for m in &spec.markets {
        if m.symbol.is_empty() || m.last.is_empty() {
            return Err(Error::Spec(format!(
                "{} {}: empty symbol or last path",
                spec.exchange, m.market
            )));
        }
        let rules = [
            ("only", m.only.as_ref()),
            ("except", m.except.as_ref()),
            ("inverse.when", m.inverse.as_ref().map(|i| &i.when)),
        ];
        for (name, rule) in rules {
            if rule.is_some_and(RowMatch::is_empty) {
                return Err(Error::Spec(format!(
                    "{} {}: {name} needs equals, prefix, suffix or contains",
                    spec.exchange, m.market
                )));
            }
        }
        if let Some(i) = &m.inverse {
            if i.base_vol.is_none() && i.quote_vol.is_none() {
                return Err(Error::Spec(format!(
                    "{} {}: inverse needs base_vol or quote_vol",
                    spec.exchange, m.market
                )));
            }
        }
        if m.volume_since_utc_hour.is_some_and(|hour| hour > 23) {
            return Err(Error::Spec(format!(
                "{} {}: volume_since_utc_hour must be 0 to 23",
                spec.exchange, m.market
            )));
        }
        if let Some(method) = &m.method {
            if !matches!(method.to_ascii_uppercase().as_str(), "GET" | "POST") {
                return Err(Error::Spec(format!(
                    "{} {}: method must be GET or POST",
                    spec.exchange, m.market
                )));
            }
        }
    }
    Ok(spec)
}

// ---------------------------------------------------------------- parsing

fn get_path<'a>(v: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = v;
    if path.is_empty() {
        return Some(cur);
    }
    for seg in path.split('.') {
        cur = match cur {
            Value::Object(m) => m.get(seg)?,
            Value::Array(a) => a.get(seg.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn as_f64(v: &Value) -> Option<f64> {
    let x = match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }?;
    x.is_finite().then_some(x)
}

fn as_symbol(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn snippet(body: &[u8]) -> String {
    String::from_utf8_lossy(&body[..body.len().min(120)])
        .replace(['\n', '\r'], " ")
        .trim()
        .to_owned()
}

/// Collects the tickers of one answer.
struct Rows<'a> {
    spec: &'a MarketSpec,
    exchange: &'a str,
    ts_us: i64,
    tickers: Vec<Ticker>,
    skipped: usize,
}

impl Rows<'_> {
    /// Adds the row that holds the numbers of `symbol`, unless the spec leaves it out.
    fn add(&mut self, symbol: Option<String>, row: &Value) {
        let Some(symbol) = symbol else {
            self.skipped += 1;
            return;
        };
        if let Some(only) = &self.spec.only {
            if !only.matches(&symbol, row) {
                return;
            }
        }
        if let Some(except) = &self.spec.except {
            if except.matches(&symbol, row) {
                return;
            }
        }
        match self.ticker(symbol, row) {
            Some(t) => self.tickers.push(t),
            None => self.skipped += 1,
        }
    }

    fn ticker(&self, symbol: String, row: &Value) -> Option<Ticker> {
        let spec = self.spec;
        let last = get_path(row, &spec.last).and_then(as_f64)?;
        let sides = if spec.counted_twice { 2.0 } else { 1.0 };
        let read = |p: &Option<String>| {
            let volume = p.as_deref().and_then(|p| get_path(row, p)).and_then(as_f64);
            volume.map(|v| v / sides)
        };
        let (base_path, quote_path) = match &spec.inverse {
            Some(i) if i.when.matches(&symbol, row) => (&i.base_vol, &i.quote_vol),
            _ => (&spec.base_vol, &spec.quote_vol),
        };
        let (base, quote) = (read(base_path), read(quote_path));
        let (base_vol, quote_vol) = match (base, quote) {
            (Some(b), None) => (Some(b), Some(b * last)),
            (None, Some(q)) => ((last > 0.0).then_some(q / last), Some(q)),
            both => both,
        };
        Some(Ticker {
            exchange: self.exchange.to_owned(),
            market: spec.market,
            symbol,
            last,
            base_vol,
            quote_vol,
            quote_derived: quote.is_none() && quote_vol.is_some(),
            ts_us: self.ts_us,
        })
    }
}

/// Row symbol: `$key` takes the map key, any other path is read from the row.
fn symbol_of(spec: &MarketSpec, key: Option<&str>, row: &Value) -> Option<String> {
    if spec.symbol == "$key" {
        key.map(str::trim)
            .filter(|k| !k.is_empty())
            .map(str::to_owned)
    } else {
        get_path(row, &spec.symbol).and_then(as_symbol)
    }
}

/// Parses one answer body into tickers. Pure: no IO.
///
/// Returns the tickers and the number of skipped rows (symbol or last price unreadable). Rows that
/// `only` and `except` leave out are in neither. An answer without a single readable row is an error: it means the spec does not match the API.
pub fn parse_tickers(
    spec: &MarketSpec,
    exchange: &str,
    body: &[u8],
    ts_us: i64,
) -> Result<(Vec<Ticker>, usize)> {
    let doc: Value = serde_json::from_slice(body)?;
    let root_path = spec.root.as_deref().unwrap_or("");
    let root = get_path(&doc, root_path).ok_or_else(|| {
        Error::Shape(format!(
            "root '{root_path}' not found in: {}",
            snippet(body)
        ))
    })?;

    let mut rows = Rows {
        spec,
        exchange,
        ts_us,
        tickers: Vec::new(),
        skipped: 0,
    };
    let bad_root = |want: &str| {
        Error::Shape(format!(
            "root '{root_path}' is not {want}; body: {}",
            snippet(body)
        ))
    };

    match spec.shape {
        Shape::Objects | Shape::Arrays => {
            let objects = spec.shape == Shape::Objects;
            for row in root.as_array().ok_or_else(|| bad_root("an array"))? {
                let shaped = if objects {
                    row.is_object()
                } else {
                    row.is_array()
                };
                rows.add(shaped.then(|| symbol_of(spec, None, row)).flatten(), row);
            }
        }
        Shape::Map => {
            for (key, row) in root.as_object().ok_or_else(|| bad_root("an object"))? {
                if !row.is_object() {
                    continue; // metadata entries such as "date": "..."
                }
                rows.add(symbol_of(spec, Some(key), row), row);
            }
        }
        Shape::HlCtx => {
            let pair = root
                .as_array()
                .filter(|a| a.len() == 2)
                .ok_or_else(|| bad_root("a [meta, ctxs] pair"))?;
            let universe = get_path(&pair[0], "universe")
                .and_then(Value::as_array)
                .ok_or_else(|| bad_root("a pair with meta.universe"))?;
            let ctxs = pair[1]
                .as_array()
                .ok_or_else(|| bad_root("a pair with a ctx array"))?;
            for (u, ctx) in universe.iter().zip(ctxs) {
                if u.get("isDelisted").and_then(Value::as_bool) == Some(true) {
                    continue;
                }
                rows.add(symbol_of(spec, None, u), ctx);
            }
        }
    }

    let Rows {
        tickers, skipped, ..
    } = rows;
    if tickers.is_empty() {
        return Err(Error::Shape(format!(
            "0 rows parsed (skipped {skipped}); check root/symbol/last paths, 'only' and 'except'; body: {}",
            snippet(body)
        )));
    }
    Ok((tickers, skipped))
}

// ---------------------------------------------------------------- fetching

/// A reqwest client with browser-like User-Agent, gzip and a per-call timeout.
pub fn default_client(timeout: Duration) -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .user_agent(DEFAULT_USER_AGENT)
        .timeout(timeout)
        .connect_timeout(timeout)
        .build()?)
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// One HTTP call plus parse, with skipped-row count and latency.
pub async fn fetch_market(
    client: &reqwest::Client,
    exchange: &str,
    spec: &MarketSpec,
) -> Result<Fetched> {
    let method = match spec
        .method
        .as_deref()
        .map(str::to_ascii_uppercase)
        .as_deref()
    {
        None | Some("GET") => reqwest::Method::GET,
        Some("POST") => reqwest::Method::POST,
        Some(m) => return Err(Error::Spec(format!("unsupported method {m}"))),
    };
    let mut req = client.request(method, &spec.url);
    let mut has_content_type = false;
    for (k, v) in &spec.headers {
        has_content_type |= k.eq_ignore_ascii_case("content-type");
        req = req.header(k.as_str(), v.as_str());
    }
    if let Some(body) = &spec.body {
        if !has_content_type {
            req = req.header("Content-Type", "application/json");
        }
        req = req.body(body.clone());
    }

    let started = Instant::now();
    let resp = req.send().await?;
    let status = resp.status();
    let bytes = resp.bytes().await?;
    let latency_us = started.elapsed().as_micros() as u64;
    let ts_us = now_us();

    if !status.is_success() {
        return Err(Error::Status {
            status: status.as_u16(),
            snippet: snippet(&bytes),
        });
    }
    let (tickers, skipped_rows) = parse_tickers(spec, exchange, &bytes, ts_us)?;
    Ok(Fetched {
        tickers,
        skipped_rows,
        latency_us,
    })
}

/// Fetches all tickers of one market with ONE HTTP call.
pub async fn fetch_all_tickers(
    client: &reqwest::Client,
    exchange: &str,
    spec: &MarketSpec,
) -> Result<Vec<Ticker>> {
    Ok(fetch_market(client, exchange, spec).await?.tickers)
}

// ---------------------------------------------------------------- tests

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(json: &str) -> MarketSpec {
        serde_json::from_str(json).expect("spec json")
    }

    const TS: i64 = 1_700_000_000_123_456;

    #[test]
    fn objects_with_nested_root_and_string_numbers() {
        let s = spec(
            r#"{"market":"spot","url":"u","root":"result.list","shape":"objects",
            "symbol":"symbol","last":"lastPrice","base_vol":"volume24h","quote_vol":"turnover24h"}"#,
        );
        let body = br#"{"retCode":0,"result":{"list":[
            {"symbol":"BTCUSDT","lastPrice":"60000.5","volume24h":"10","turnover24h":"600005"},
            {"symbol":"ETHUSDT","lastPrice":3000,"volume24h":100,"turnover24h":300000}]}}"#;
        let (t, skipped) = parse_tickers(&s, "bybit", body, TS).unwrap();
        assert_eq!(skipped, 0);
        assert_eq!(t.len(), 2);
        assert_eq!(t[0].symbol, "BTCUSDT");
        assert_eq!(t[0].exchange, "bybit");
        assert_eq!(t[0].market, MarketKind::Spot);
        assert_eq!(t[0].last, 60000.5);
        assert_eq!(t[0].base_vol, Some(10.0));
        assert_eq!(t[0].quote_vol, Some(600005.0));
        assert_eq!(t[0].ts_us, TS);
        assert_eq!(t[1].last, 3000.0);
    }

    #[test]
    fn objects_root_is_the_document_and_bad_rows_are_counted() {
        let s = spec(
            r#"{"market":"swap","url":"u","shape":"objects","symbol":"s","last":"c","quote_vol":"qv"}"#,
        );
        let body = br#"[{"s":"A","c":"1","qv":"5"},{"s":"","c":"1"},{"s":"B","c":"x"},{"c":"2"},7,{"s":"C","c":null}]"#;
        let (t, skipped) = parse_tickers(&s, "x", body, TS).unwrap();
        assert_eq!(t.len(), 1);
        assert_eq!(skipped, 5);
    }

    #[test]
    fn map_with_key_symbol_and_array_index_paths() {
        let s = spec(
            r#"{"market":"spot","url":"u","root":"result","shape":"map",
            "symbol":"$key","last":"c.0","base_vol":"v.1"}"#,
        );
        let body = br#"{"error":[],"result":{"XBTUSD":{"c":["60000.0","0.1"],"v":["1","12.5"]},
            "ETHUSD":{"c":["3000","1"],"v":["2","40"]},"junk":"not an object"}}"#;
        let (mut t, skipped) = parse_tickers(&s, "kraken", body, TS).unwrap();
        t.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        assert_eq!(
            skipped, 0,
            "non-object map entries are ignored, not counted"
        );
        assert_eq!(t.len(), 2);
        assert_eq!(t[0].symbol, "ETHUSD");
        assert_eq!(t[0].last, 3000.0);
        assert_eq!(t[0].base_vol, Some(40.0));
        assert_eq!(t[1].symbol, "XBTUSD");
        assert_eq!(t[1].quote_vol, Some(12.5 * 60000.0));
    }

    #[test]
    fn map_symbol_can_also_be_a_field() {
        let s = spec(r#"{"market":"swap","url":"u","shape":"map","symbol":"ticker","last":"p"}"#);
        let body = br#"{"k1":{"ticker":"AAA-PERP","p":"2"}}"#;
        let (t, _) = parse_tickers(&s, "x", body, TS).unwrap();
        assert_eq!(t[0].symbol, "AAA-PERP");
    }

    #[test]
    fn arrays_by_column_index() {
        let s = spec(
            r#"{"market":"spot","url":"u","shape":"arrays","symbol":"0","last":"7","base_vol":"8"}"#,
        );
        let body = br#"[["tBTCUSD",1,2,3,4,5,6,60000.0,12.5,60100,59000],
                       ["tETHUSD",1,2,3,4,5,6,3000,80,3100,2900],
                       ["short"], "oops"]"#;
        let (t, skipped) = parse_tickers(&s, "bitfinex", body, TS).unwrap();
        assert_eq!(skipped, 2);
        assert_eq!(t.len(), 2);
        assert_eq!(t[0].symbol, "tBTCUSD");
        assert_eq!(t[0].last, 60000.0);
        assert_eq!(t[1].base_vol, Some(80.0));
        assert_eq!(t[1].quote_vol, Some(80.0 * 3000.0));
    }

    #[test]
    fn missing_quote_vol_is_base_times_last() {
        let s = spec(
            r#"{"market":"spot","url":"u","shape":"objects","symbol":"s","last":"p","base_vol":"v"}"#,
        );
        let (t, _) = parse_tickers(&s, "x", br#"[{"s":"A","p":"2.5","v":"4"}]"#, TS).unwrap();
        assert_eq!(t[0].base_vol, Some(4.0));
        assert_eq!(t[0].quote_vol, Some(10.0));
    }

    #[test]
    fn missing_base_vol_is_quote_over_last() {
        let s = spec(
            r#"{"market":"spot","url":"u","shape":"objects","symbol":"s","last":"p","quote_vol":"q"}"#,
        );
        let (t, _) = parse_tickers(
            &s,
            "x",
            br#"[{"s":"A","p":"2","q":"10"},{"s":"Z","p":"0","q":"10"}]"#,
            TS,
        )
        .unwrap();
        assert_eq!(t[0].base_vol, Some(5.0));
        assert_eq!(t[0].quote_vol, Some(10.0));
        assert_eq!(t[1].base_vol, None, "no division by a zero price");
        assert_eq!(t[1].quote_vol, Some(10.0));
    }

    #[test]
    fn unreadable_volume_value_falls_back_to_the_other_one() {
        let s = spec(
            r#"{"market":"spot","url":"u","shape":"objects","symbol":"s","last":"p","base_vol":"v","quote_vol":"q"}"#,
        );
        let (t, _) = parse_tickers(
            &s,
            "x",
            br#"[{"s":"A","p":"2","v":"","q":"10"},{"s":"B","p":"2","v":null,"q":"nan"}]"#,
            TS,
        )
        .unwrap();
        assert_eq!(t[0].base_vol, Some(5.0));
        assert_eq!((t[1].base_vol, t[1].quote_vol), (None, None));
    }

    #[test]
    fn a_row_without_volume_fields_has_no_volume() {
        let s = spec(r#"{"market":"swap","url":"u","shape":"objects","symbol":"s","last":"p"}"#);
        let (t, skipped) = parse_tickers(&s, "x", br#"[{"s":"A","p":"2"}]"#, TS).unwrap();
        assert_eq!((t[0].base_vol, t[0].quote_vol), (None, None));
        assert_eq!(skipped, 0, "the price is still good");
    }

    #[test]
    fn inverse_rows_read_their_own_volume_paths() {
        let s = spec(
            r#"{"market":"swap","url":"u","shape":"objects","symbol":"s","last":"p","base_vol":"v","quote_vol":"q",
            "inverse":{"when":{"path":"inv","equals":["true"]},"quote_vol":"v"}}"#,
        );
        let body = br#"[{"s":"LIN","p":"2","v":"10","q":"20","inv":false},
            {"s":"INV","p":"2","v":"10","q":"5","inv":true},
            {"s":"OLD","p":"2","v":"10","q":"20"}]"#;
        let (t, _) = parse_tickers(&s, "x", body, TS).unwrap();
        let vols: Vec<_> = t.iter().map(|t| (t.base_vol, t.quote_vol)).collect();
        assert_eq!(vols[0], (Some(10.0), Some(20.0)));
        assert_eq!(vols[1], (Some(5.0), Some(10.0)), "base derived from quote");
        assert_eq!(vols[2], (Some(10.0), Some(20.0)), "no flag: linear");
    }

    #[test]
    fn a_quote_volume_made_from_the_price_is_marked() {
        let s = spec(
            r#"{"market":"swap","url":"u","shape":"objects","symbol":"s","last":"p","quote_vol":"q",
            "inverse":{"when":{"suffix":["_USD"]},"base_vol":"q"}}"#,
        );
        let body = br#"[{"s":"A_USDT","p":"2","q":"10"},{"s":"A_USD","p":"2","q":"10"},{"s":"B_USDT","p":"2"}]"#;
        let (t, _) = parse_tickers(&s, "x", body, TS).unwrap();
        let marks: Vec<_> = t.iter().map(|t| (t.quote_vol, t.quote_derived)).collect();
        assert_eq!(
            marks,
            [(Some(10.0), false), (Some(20.0), true), (None, false)]
        );
    }

    #[test]
    fn only_keeps_the_wanted_rows_and_does_not_count_the_rest() {
        let s = spec(
            r#"{"market":"swap","url":"u","shape":"objects","symbol":"s","last":"p","only":{"suffix":["-PERP"]}}"#,
        );
        let body = br#"[{"s":"BTC-PERP","p":"2"},{"s":"BTC-100-C"},{"s":"ETH-PERP"},{"p":"1"}]"#;
        let (t, skipped) = parse_tickers(&s, "x", body, TS).unwrap();
        assert_eq!(t.len(), 1);
        assert_eq!(
            skipped, 2,
            "a perpetual without a price, a row without a symbol"
        );
        let none = parse_tickers(&s, "x", br#"[{"s":"BTC-100-C","p":"1"}]"#, TS);
        assert!(none.unwrap_err().to_string().contains("'only'"));
    }

    #[test]
    fn except_leaves_rows_out_after_only() {
        let s = spec(
            r#"{"market":"swap","url":"u","shape":"objects","symbol":"s","last":"p","only":{"contains":["PERP"]},"except":{"prefix":["TEST"]}}"#,
        );
        let body = br#"[{"s":"BTC-PERP-USD","p":"2"},{"s":"TEST-PERP-USD"},{"s":"BTC","p":"2"}]"#;
        let (t, skipped) = parse_tickers(&s, "x", body, TS).unwrap();
        assert_eq!((t.len(), skipped), (1, 0));
        assert_eq!(t[0].symbol, "BTC-PERP-USD");
        for empty in [r#""only":{}"#, r#""except":{"path":"kind"}"#] {
            let text = format!(
                r#"{{"exchange":"x","markets":[{{"market":"swap","url":"u","shape":"objects","symbol":"s","last":"p",{empty}}}]}}"#
            );
            assert!(parse_spec_text(&text).is_err(), "{empty}");
        }
    }

    /// The symbols that the embedded spec of an exchange reads from one answer, per market.
    fn symbols_of(exchange: &str, market: MarketKind, body: &str) -> Vec<String> {
        let specs = builtin_specs();
        let spec = specs.iter().find(|s| s.exchange == exchange).unwrap();
        let market = spec.markets.iter().find(|m| m.market == market).unwrap();
        let (tickers, skipped) = parse_tickers(market, exchange, body.as_bytes(), TS).unwrap();
        assert_eq!(skipped, 0, "{exchange}");
        let mut symbols: Vec<_> = tickers.into_iter().map(|t| t.symbol).collect();
        symbols.sort();
        symbols
    }

    #[test]
    fn a_mixed_list_gives_every_row_to_its_own_market() {
        // exchange, answer, spot symbols, swap symbols; the other rows belong to neither
        let cases: [(&str, &str, &[&str], &[&str]); 9] = [
            (
                "bitstamp",
                r#"[{"pair":"BTC/USD","market_type":"SPOT","last":"47803","volume":"10"},
                {"pair":"BTC/USD-PERP","market_type":"PERPETUAL","last":"47825","volume":"20"}]"#,
                &["BTC/USD"],
                &["BTC/USD-PERP"],
            ),
            (
                "crypto-com-exchange",
                r#"{"result":{"data":[{"i":"BTC_USD","a":"47803","v":"10"},{"i":"BTCUSD-PERP","a":"47813","v":"20"},
                {"i":"BTCUSD-270326","a":"48500","v":"1"}]}}"#,
                &["BTC_USD"],
                &["BTCUSD-PERP"],
            ),
            (
                "backpack",
                r#"[{"symbol":"BTC_USDC","lastPrice":"47800","volume":"1","quoteVolume":"47800"},
                {"symbol":"BTC_USDC_PERP","lastPrice":"47788","volume":"2","quoteVolume":"95576"}]"#,
                &["BTC_USDC"],
                &["BTC_USDC_PERP"],
            ),
            (
                "whitebit",
                r#"{"BTC_USDT":{"last_price":"47800","base_volume":"1","quote_volume":"47800"},
                "BTC_PERP":{"last_price":"47758","base_volume":"2","quote_volume":"95516"}}"#,
                &["BTC_USDT"],
                &["BTC_PERP"],
            ),
            (
                "icrypex",
                r#"[{"symbol":"SOLUSDT","last":"59.8","volume":"10"},{"symbol":"SOLUSDT/P","last":"59.7","volume":"20"}]"#,
                &["SOLUSDT"],
                &["SOLUSDT/P"],
            ),
            (
                "valr",
                r#"[{"currencyPair":"BTCUSDT","lastTradedPrice":"47800","baseVolume":"1","quoteVolume":"47800"},
                {"currencyPair":"BTCUSDTPERP","lastTradedPrice":"47863","baseVolume":"2","quoteVolume":"95726"}]"#,
                &["BTCUSDT"],
                &["BTCUSDTPERP"],
            ),
            (
                "gmo-coin",
                r#"{"data":[{"symbol":"BTC","last":"7742440","volume":"10"},{"symbol":"BTC_JPY","last":"7739609","volume":"20"}]}"#,
                &["BTC"],
                &["BTC_JPY"],
            ),
            (
                "bitfinex",
                r#"[["tBTCUST",1,1,1,1,1,1,47811,1635,1,1],["tBTCF0:USTF0",1,1,1,1,1,1,47862,509,1,1],
                ["fUSD",0.0002,0.0002,30,1,0.0002,2,1,0.00001,0.05,0.0002,1,1,1,null,null,1],
                ["tTESTBTC:TESTUSD",1,1,1,1,1,1,47800,3,1,1],["tTESTBTCF0:TESTUSDTF0",1,1,1,1,1,1,47800,3,1,1]]"#,
                &["tBTCUST"],
                &["tBTCF0:USTF0"],
            ),
            (
                "pacifica",
                r#"{"data":[{"symbol":"SOL","mid":"59.8","volume_24h":"100"},{"symbol":"SOL-USDC","mid":"59.8","volume_24h":"10"}]}"#,
                &["SOL-USDC"],
                &["SOL"],
            ),
        ];
        for (exchange, body, spot, swap) in cases {
            assert_eq!(
                symbols_of(exchange, MarketKind::Spot, body),
                spot,
                "{exchange} spot"
            );
            assert_eq!(
                symbols_of(exchange, MarketKind::Swap, body),
                swap,
                "{exchange} swap"
            );
        }
    }

    #[test]
    fn test_and_demo_instruments_are_left_out() {
        let row = |s: &str| format!(r#"{{"s":"{s}","c":"2","v":"5","qv":"10"}}"#);
        let list = |symbols: &[&str]| {
            let rows: Vec<_> = symbols.iter().map(|s| row(s)).collect();
            format!("[{}]", rows.join(","))
        };
        let spot = list(&["BTCUSDT", "TEST10086USDT", "TESTA1S2USDT", "BTCTESTX8Z9"]);
        assert_eq!(symbols_of("toobit", MarketKind::Spot, &spot), ["BTCUSDT"]);
        let swap = list(&[
            "BTC-SWAP-USDT",
            "ETH-SWAP-USDC",
            "TBV_BTC-SWAP-TBV_USDT",
            "TESTA1S2-SWAP-TESTX8Z9",
            "KITE2511030000",
            "BCH-USDT-SWAPUSDT",
        ]);
        assert_eq!(
            symbols_of("toobit", MarketKind::Swap, &swap),
            ["BTC-SWAP-USDT", "ETH-SWAP-USDC"]
        );
        let aster = r#"[{"symbol":"BTCUSDT","lastPrice":"47800","volume":"1","quoteVolume":"47800"},
            {"symbol":"EVENT56_FRANCE_YUSDT","lastPrice":"0.4","volume":"1","quoteVolume":"0.4"},
            {"symbol":"EVENT56_FRANCE_NUSDT","lastPrice":"0.6","volume":"1","quoteVolume":"0.6"}]"#;
        assert_eq!(symbols_of("aster", MarketKind::Spot, aster), ["BTCUSDT"]);
    }

    /// Reads an answer with the embedded spec of an exchange.
    fn builtin_tickers(exchange: &str, url_part: &str, body: &str) -> Vec<Ticker> {
        let specs = builtin_specs();
        let market = specs
            .iter()
            .find(|s| s.exchange == exchange)
            .and_then(|s| s.markets.iter().find(|m| m.url.contains(url_part)))
            .unwrap_or_else(|| panic!("{exchange}: no spec with {url_part}"));
        let (tickers, skipped) = parse_tickers(market, exchange, body.as_bytes(), TS).unwrap();
        assert_eq!(skipped, 0, "{exchange}");
        tickers
    }

    fn volumes(tickers: &[Ticker], symbol: &str) -> (f64, f64) {
        let t = tickers
            .iter()
            .find(|t| t.symbol == symbol)
            .unwrap_or_else(|| panic!("no {symbol}"));
        (t.base_vol.unwrap(), t.quote_vol.unwrap())
    }

    /// The base and quote volume must tell the same story: quote / base is a price near the last one.
    fn assert_same_units(t: &Ticker) {
        let ratio = t.quote_vol.unwrap() / (t.base_vol.unwrap() * t.last);
        assert!((0.9..1.1).contains(&ratio), "{t:?}: ratio {ratio}");
    }

    #[test]
    fn kucoin_inverse_volumes_are_in_the_right_units() {
        let body = r#"{"code":"200000","data":[
            {"symbol":"XBTUSDM","isInverse":true,"multiplier":-1.0,"lastTradePrice":47872.2,
             "volumeOf24h":3173366.0,"turnoverOf24h":67.26008828},
            {"symbol":"XBTUSDTM","isInverse":false,"multiplier":0.001,"lastTradePrice":47752.6,
             "volumeOf24h":4018.546,"turnoverOf24h":189174901.3964}]}"#;
        for exchange in ["kucoin", "kucoinfutures"] {
            let t = builtin_tickers(exchange, "api-futures.kucoin.com", body);
            assert_eq!(volumes(&t, "XBTUSDM"), (33.63004414, 1586683.0));
            assert_eq!(volumes(&t, "XBTUSDTM"), (2009.273, 94587450.6982));
            t.iter().for_each(assert_same_units);
        }
    }

    /// These exchanges count a trade for its buyer and for its seller: their volume is twice the sum of the trades.
    #[test]
    fn a_volume_of_both_sides_is_halved() {
        let cases = [
            (
                "kucoin",
                "api.kucoin.com",
                r#"{"data":{"ticker":[{"symbol":"BTC-USDT","last":"50000","vol":"10","volValue":"498000"}]}}"#,
                "BTC-USDT",
                (5.0, 249_000.0),
            ),
            (
                "htx",
                "api.hbdm.com",
                r#"{"ticks":[{"contract_code":"BTC-USDT","close":50000,"amount":"10","trade_turnover":"498000"}]}"#,
                "BTC-USDT",
                (5.0, 249_000.0),
            ),
            (
                "bitopro",
                "api.bitopro.com",
                r#"{"data":[{"pair":"btc_twd","lastPrice":"1600000","volume24hr":"10"}]}"#,
                "btc_twd",
                (5.0, 8_000_000.0),
            ),
            (
                "extended",
                "extended.exchange",
                r#"{"data":[{"name":"BTC-USD","marketStats":{"lastPrice":"50000","dailyVolumeBase":"10","dailyVolume":"498000"}}]}"#,
                "BTC-USD",
                (5.0, 249_000.0),
            ),
        ];
        for (exchange, url, body, symbol, want) in cases {
            let t = builtin_tickers(exchange, url, body);
            assert_eq!(volumes(&t, symbol), want, "{exchange}");
        }
        let body = r#"{"data":[{"symbol":"BTC","last":"8000000","volume":"10"},{"symbol":"BTC_JPY","last":"8000000","volume":"6"}]}"#;
        let t = builtin_tickers("gmo-coin", "api.coin.z.com", body);
        assert_eq!(volumes(&t, "BTC"), (5.0, 40_000_000.0));
        let body = r#"{"data":[{"symbol":"btcusdt","close":50000,"amount":10,"vol":498000}]}"#;
        let t = builtin_tickers("htx", "api.huobi.pro", body);
        assert_eq!(
            volumes(&t, "btcusdt"),
            (10.0, 498_000.0),
            "HTX spot counts a trade once"
        );
    }

    #[test]
    fn a_turnover_in_usd_is_not_the_quote_volume_of_a_btc_pair() {
        let cases = [
            (
                "crypto-com-exchange",
                "crypto.com",
                r#"{"result":{"data":[{"i":"ETH_BTC","a":"0.032377","v":"333.7728","vv":"508750.51"}]}}"#,
                "ETH_BTC",
                333.7728 * 0.032377,
            ),
            (
                "cex-io",
                "cex.io",
                r#"{"data":{"BTC-EUR":{"last":"44730.0","volume":"0.19097659","volumeUSD":"9104.09"}}}"#,
                "BTC-EUR",
                0.19097659 * 44730.0,
            ),
            (
                "xbo",
                "xbo.com",
                r#"[{"symbol":"ETH/BTC","lastPrice":0.032347,"last24HTradeVolume":22.3269,"last24HTradeVolumeUsd":34450.4067}]"#,
                "ETH/BTC",
                22.3269 * 0.032347,
            ),
        ];
        for (exchange, url, body, symbol, quote) in cases {
            let t = builtin_tickers(exchange, url, body);
            assert_eq!(volumes(&t, symbol).1, quote, "{exchange}");
        }
    }

    #[test]
    fn mexc_and_ourbit_inverse_turnover_is_in_coins() {
        let body = r#"{"success":true,"code":0,"data":[
            {"symbol":"BTC_USD","lastPrice":46883.3,"volume24":255522,"amount24":539.568},
            {"symbol":"BTC_USDT","lastPrice":46880.0,"volume24":100000,"amount24":468800000.0},
            {"symbol":"BTC_USD1","lastPrice":46880.0,"volume24":100,"amount24":468800.0}]}"#;
        for (exchange, url) in [
            ("mexc", "contract.mexc.com"),
            ("ourbit", "futures.ourbit.com"),
        ] {
            let t = builtin_tickers(exchange, url, body);
            assert_eq!(volumes(&t, "BTC_USD"), (539.568, 539.568 * 46883.3));
            assert_eq!(volumes(&t, "BTC_USDT"), (10_000.0, 468_800_000.0));
            assert_eq!(volumes(&t, "BTC_USD1"), (10.0, 468_800.0), "USD1 is a coin");
        }
    }

    #[test]
    fn bitunix_blofin_and_deepcoin_inverse_volumes() {
        let t = builtin_tickers(
            "bitunix",
            "bitunix.com",
            r#"{"code":0,"data":[
            {"symbol":"BTCUSD","last":"47667.6","baseVol":"44821857.2","quoteVol":"954.824"},
            {"symbol":"BTCUSDT","last":"47667.6","baseVol":"954.824","quoteVol":"45000000"}]}"#,
        );
        assert_eq!(volumes(&t, "BTCUSD"), (954.824, 44821857.2));
        assert_eq!(volumes(&t, "BTCUSDT"), (954.824, 45_000_000.0));

        let t = builtin_tickers(
            "blofin",
            "blofin.com",
            r#"{"code":"0","data":[
            {"instId":"BTC-USD","last":"50000","vol24h":"1000000","volCurrency24h":"1000000"},
            {"instId":"BTC-USDT","last":"50000","vol24h":"20000","volCurrency24h":"20"}]}"#,
        );
        assert_eq!(volumes(&t, "BTC-USD"), (20.0, 1_000_000.0));
        assert_eq!(volumes(&t, "BTC-USDT"), (20.0, 1_000_000.0));

        let t = builtin_tickers(
            "deepcoin",
            "instType=SWAP",
            r#"{"code":"0","data":[
            {"instId":"BCH-USD-SWAP","last":"183","vol24h":"2787568","volCcy24h":"15323.5"},
            {"instId":"BTC-USDT-SWAP","last":"47713.8","vol24h":"20033117","volCcy24h":"945103465.723306"}]}"#,
        );
        assert_eq!(volumes(&t, "BCH-USD-SWAP"), (15323.5, 15323.5 * 183.0));
        assert_eq!(volumes(&t, "BTC-USDT-SWAP").1, 945103465.723306);
        t.iter().for_each(assert_same_units);
    }

    #[test]
    fn kraken_inverse_volume_is_in_usd() {
        let body = r#"{"result":"success","tickers":[
            {"symbol":"PI_XBTUSD","last":50000,"vol24h":1000000,"volumeQuote":1000000},
            {"symbol":"PF_XBTUSD","last":50000,"vol24h":20,"volumeQuote":1000000}]}"#;
        for exchange in ["kraken", "krakenfutures"] {
            let t = builtin_tickers(exchange, "futures.kraken.com", body);
            assert_eq!(volumes(&t, "PI_XBTUSD"), (20.0, 1_000_000.0));
            assert_eq!(volumes(&t, "PF_XBTUSD"), (20.0, 1_000_000.0));
        }
    }

    #[test]
    fn delta_and_paradex_return_perpetuals_only() {
        let t = builtin_tickers(
            "delta",
            "contract_types=perpetual_futures",
            r#"{"success":true,"result":[
            {"symbol":"C-BTC-48000-251226","contract_type":"call_options","close":120,"volume":5,"turnover_usd":600},
            {"symbol":"BTCUSD","contract_type":"perpetual_futures","close":47700,"volume":10,"turnover_usd":477000}]}"#,
        );
        assert_eq!(t.len(), 1);
        assert_eq!(volumes(&t, "BTCUSD"), (10.0, 477_000.0));

        let t = builtin_tickers(
            "paradex",
            "paradex.trade",
            r#"{"results":[
            {"symbol":"BTC-USD-48000-C","last_traded_price":"","volume_24h":"0"},
            {"symbol":"ETH-USD","last_traded_price":"1541","volume_24h":"10"},
            {"symbol":"BTC-USD-PERP","last_traded_price":"47700","volume_24h":"477000"}]}"#,
        );
        assert_eq!(t.len(), 1);
        assert_eq!(volumes(&t, "BTC-USD-PERP"), (10.0, 477_000.0));
    }

    #[test]
    fn numeric_symbol_is_stringified() {
        let s = spec(r#"{"market":"spot","url":"u","shape":"objects","symbol":"id","last":"p"}"#);
        let (t, _) = parse_tickers(&s, "x", br#"[{"id":42,"p":1}]"#, TS).unwrap();
        assert_eq!(t[0].symbol, "42");
    }

    #[test]
    fn hl_ctx_pairs_universe_with_ctx_and_drops_delisted() {
        let s = spec(
            r#"{"market":"swap","url":"u","method":"POST","body":"{}","shape":"hl_ctx",
            "symbol":"name","last":"markPx","base_vol":"dayBaseVlm","quote_vol":"dayNtlVlm"}"#,
        );
        let body =
            br#"[{"universe":[{"name":"BTC"},{"name":"OLD","isDelisted":true},{"name":"ETH"}]},
            [{"markPx":"60000","dayBaseVlm":"10","dayNtlVlm":"600000"},
             {"markPx":"1","dayBaseVlm":"0","dayNtlVlm":"0"},
             {"markPx":"3000","dayBaseVlm":"100","dayNtlVlm":"300000"}]]"#;
        let (t, skipped) = parse_tickers(&s, "hyperliquid", body, TS).unwrap();
        assert_eq!(skipped, 0);
        assert_eq!(
            t.iter().map(|x| x.symbol.as_str()).collect::<Vec<_>>(),
            ["BTC", "ETH"]
        );
        assert_eq!(t[1].quote_vol, Some(300000.0));
    }

    #[test]
    fn errors_are_loud() {
        let s = spec(
            r#"{"market":"spot","url":"u","root":"data","shape":"objects","symbol":"s","last":"p"}"#,
        );
        assert!(matches!(
            parse_tickers(&s, "x", b"<html>", TS),
            Err(Error::Json(_))
        ));
        let e = parse_tickers(&s, "x", br#"{"code":1,"msg":"banned"}"#, TS)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("root 'data' not found") && e.contains("banned"),
            "{e}"
        );
        let e = parse_tickers(&s, "x", br#"{"data":{"a":1}}"#, TS)
            .unwrap_err()
            .to_string();
        assert!(e.contains("not an array"), "{e}");
        let e = parse_tickers(&s, "x", br#"{"data":[{"s":"A"}]}"#, TS)
            .unwrap_err()
            .to_string();
        assert!(e.contains("0 rows parsed (skipped 1)"), "{e}");
    }

    #[test]
    fn spec_defaults_and_validation() {
        let s = spec(r#"{"market":"swap","url":"u","shape":"map","symbol":"$key","last":"p"}"#);
        assert_eq!(s.poll_s(), 30.0);
        assert!(s.method.is_none() && s.headers.is_empty());
        assert!(parse_spec_text(r#"{"exchange":"x","markets":[{"market":"spot","url":"u","shape":"objects","symbol":"","last":"p"}]}"#).is_err());
        assert!(parse_spec_text(r#"{"exchange":"x","markets":[]}"#).is_err());
        assert!(parse_spec_text(r#"{"exchange":"x","markets":[{"market":"spot","url":"u","shape":"objects","symbol":"s","last":"p","typo":1}]}"#).is_err());
        let with = |extra: &str| {
            parse_spec_text(&format!(
                r#"{{"exchange":"x","markets":[{{"market":"swap","url":"u","shape":"objects","symbol":"s","last":"p",{extra}}}]}}"#
            ))
        };
        assert!(with(r#""only":{"suffix":["-PERP"]}"#).is_ok());
        assert!(
            with(r#""only":{"path":"kind"}"#).is_err(),
            "nothing to compare with"
        );
        assert!(with(r#""inverse":{"when":{"suffix":["_USD"]},"base_vol":"v"}"#).is_ok());
        assert!(
            with(r#""inverse":{"when":{"suffix":["_USD"]}}"#).is_err(),
            "no volume path"
        );
        assert!(with(r#""inverse":{"when":{},"base_vol":"v"}"#).is_err());
        assert!(with(r#""volume_since_utc_hour":23"#).is_ok());
        assert!(with(r#""volume_since_utc_hour":24"#).is_err());
    }

    /// Deepcoin counts its volume from 16:00 UTC, which no field of the answer says.
    #[test]
    fn a_spec_tells_a_volume_that_is_not_of_24_hours() {
        let specs = builtin_specs();
        let hours = |exchange: &str| -> Vec<Option<u8>> {
            let spec = specs.iter().find(|s| s.exchange == exchange).unwrap();
            spec.markets
                .iter()
                .map(|m| m.volume_since_utc_hour)
                .collect()
        };
        assert_eq!(hours("deepcoin"), [Some(16), Some(16)]);
        assert!(hours("okx").iter().all(Option::is_none));
    }

    #[test]
    fn builtin_specs_parse() {
        let specs = builtin_specs();
        assert!(!specs.is_empty());
        let mut names: Vec<_> = specs.iter().map(|s| s.exchange.as_str()).collect();
        let n = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), n, "duplicate exchange in specs/");
    }

    #[test]
    fn schema_file_is_valid_json() {
        let text = include_str!("../schemas/market-spec.schema.json");
        let v: Value = serde_json::from_str(text).unwrap();
        assert_eq!(v["title"], "tradersdk-marketdata exchange spec");
    }
}
