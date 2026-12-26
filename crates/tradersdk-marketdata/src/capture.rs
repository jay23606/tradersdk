//! Recent trades and order book of ONE instrument over public REST, driven by declarative JSON specs.
//!
//! Stage 2 of a market scan: the ticker scan (see the crate root) flags an instrument, a collector then
//! calls [fetch_trades] and [fetch_book] about once per second for a few minutes. A capture file
//! ("captures/<exchange>.json", schema "schemas/capture-spec.schema.json") says which URL to call and where
//! price, size, time and side sit in the JSON answer. The "{symbol}" placeholder is the SAME symbol string
//! the ticker spec of that exchange returns, so there is no mapping layer.
//!
//! * [parse_trades] / [parse_book] are pure (bytes in, normalized data out) and unit tested.
//! * [fetch_trades] / [fetch_book] do the HTTP call, time it and parse.
//! * [builtin_captures] returns the files embedded at compile time, [load_captures_dir] reads a folder.
//!
//! Time is integer microseconds (`ts_us`). A trade side is the TAKER (aggressor) side. Sizes of trades and book
//! levels are normalized to base units when the spec allows it (see [Sizing]).

use crate::{
    as_f64, as_symbol, now_us, snippet, text_matches, Error, MarketKind, MarketSpec, Result,
    RowMatch,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::time::Instant;

include!(concat!(env!("OUT_DIR"), "/builtin_captures.rs"));

// ---------------------------------------------------------------- spec types

/// Unit of a time field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum TsUnit {
    /// Seconds (integer or fractional).
    S,
    /// Milliseconds (integer or fractional).
    #[default]
    Ms,
    /// Microseconds.
    Us,
    /// Nanoseconds.
    Ns,
    /// RFC 3339 text such as 2026-11-27T21:03:52.086911406Z (a space instead of T is accepted).
    Iso,
}

/// Unit of the size of a trade or of a book level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum SizeUnit {
    /// Units of the base asset (coins).
    #[default]
    Base,
    /// Units of the quote asset; converted to base with the price of the trade or of the level.
    Quote,
    /// Exchange contracts / lots; converted only when the spec gives "contract_size", else kept and flagged.
    Contracts,
}

impl SizeUnit {
    pub fn as_str(self) -> &'static str {
        match self {
            SizeUnit::Base => "base",
            SizeUnit::Quote => "quote",
            SizeUnit::Contracts => "contracts",
        }
    }
}

/// Another size unit for some symbols of a call, such as the inverse contracts between linear ones. A symbol
/// matches when any of the listed texts does; symbols are compared before "symbol_transform".
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SizeRule {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub equals: Vec<String>,
    /// The ticker symbol starts with one of these.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefix: Vec<String>,
    /// The ticker symbol ends with one of these.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suffix: Vec<String>,
    pub size_unit: SizeUnit,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract_size: Option<f64>,
}

/// What a size of one instrument means in an answer.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sizing {
    pub unit: SizeUnit,
    /// Worth of one contract: in base units with [SizeUnit::Contracts], in quote units with [SizeUnit::Quote].
    pub contract_size: Option<f64>,
}

impl Sizing {
    fn of(symbol: &str, rules: &[SizeRule], unit: SizeUnit, contract_size: Option<f64>) -> Sizing {
        rules
            .iter()
            .find(|r| text_matches(symbol, &r.equals, &r.prefix, &r.suffix))
            .map_or(
                Sizing {
                    unit,
                    contract_size,
                },
                |r| Sizing {
                    unit: r.size_unit,
                    contract_size: r.contract_size,
                },
            )
    }

    /// Unit of a parsed size: [SizeUnit::Contracts] when the worth of a contract is not known, else
    /// [SizeUnit::Base].
    pub fn parsed_unit(self) -> SizeUnit {
        match (self.unit, self.contract_size) {
            (SizeUnit::Contracts, None) => SizeUnit::Contracts,
            _ => SizeUnit::Base,
        }
    }

    /// The size in [Sizing::parsed_unit]; `price` must be positive.
    fn parsed(self, size: f64, price: f64) -> f64 {
        let contract = self.contract_size.unwrap_or(1.0);
        match self.unit {
            SizeUnit::Base => size,
            SizeUnit::Quote => size * contract / price,
            SizeUnit::Contracts => size * contract,
        }
    }
}

/// Taker (aggressor) side of a trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
    Unknown,
}

/// How the rows of a trades answer are laid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum RowShape {
    /// Array of objects (paths are keys).
    #[default]
    Objects,
    /// Array of arrays (paths are column indexes such as "2").
    Arrays,
    /// Object whose entries are the rows; the path "$key" reads the entry key (use it for "id").
    Map,
}

/// How the levels of one book side are laid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum LevelShape {
    /// Each level is [price, size, ...]; "price" and "size" are indexes (default "0" and "1").
    #[default]
    Arrays,
    /// Each level is an object; "price" and "size" are keys.
    Objects,
    /// One flat array ["p1","s1","p2","s2",...].
    Flat,
}

/// Which ticker spec entry of the same exchange a capture market belongs to.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct CaptureMatch {
    /// The ticker spec URL must contain this text (used when an exchange has several entries of one market kind).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticker_url_contains: Option<String>,
}

/// The call and field map for recent trades of one instrument.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TradesSpec {
    /// URL with the "{symbol}" placeholder (percent-encoded when substituted).
    pub url: String,
    /// "GET" (default) or "POST".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// POST body; "{symbol}" is substituted raw.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// Dot path to the rows; "*" takes the first array or object entry of an object (dynamic keys).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    #[serde(default)]
    pub shape: RowShape,
    /// Rows are groups: path inside each root row to the real trades array (flattened in order).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flatten: Option<String>,
    /// Trade id path (optional; the id is "" when absent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub ts: String,
    #[serde(default)]
    pub ts_unit: TsUnit,
    /// Seconds a zone-less ISO timestamp is ahead of UTC (KST = 32400); ignored for other forms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts_utc_offset_s: Option<i64>,
    pub price: String,
    pub size: String,
    #[serde(default)]
    pub size_unit: SizeUnit,
    /// Worth of one contract: base units with size_unit "contracts", quote units with "quote".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract_size: Option<f64>,
    /// Symbols with another unit; the first rule that matches replaces "size_unit" and "contract_size".
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub size_rules: Vec<SizeRule>,
    /// Path of the side field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub side: Option<String>,
    /// Value text to "buy"/"sell" (taker side). Numbers and bools are matched as text ("1", "true").
    /// Without a map "buy"/"b" and "sell"/"s" (any case) are understood.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub side_map: BTreeMap<String, String>,
    /// The side field is a Binance-style isBuyerMaker bool: true means the taker sold.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub buyer_maker_bool: bool,
    /// The side is the sign of the size (positive buy, negative sell); the size is stored as absolute value.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub side_from_size_sign: bool,
    /// The answer lists every trade once per side. One row is kept and its side is unknown: the rows do not tell
    /// who the taker was. The two rows are found by `id`, or without an id by the same time, price and size on
    /// opposite sides.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub both_sides: bool,
    /// The size of a row counts the buyer and the seller. It is halved.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub counted_twice: bool,
    /// The rows to read when the answer also holds others, for example a maker row next to each taker row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub only: Option<RowMatch>,
    /// Most trades the endpoint returns per call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl TradesSpec {
    /// What a trade size of this ticker symbol means.
    pub fn sizing(&self, symbol: &str) -> Sizing {
        Sizing::of(symbol, &self.size_rules, self.size_unit, self.contract_size)
    }
}

/// The call and field map for the order book of one instrument.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BookSpec {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    /// Path (below root) of the bid side array; with "split_by" the path of the one mixed array.
    pub bids: String,
    /// Path of the ask side array; omitted when "split_by" is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asks: Option<String>,
    #[serde(default)]
    pub level_shape: LevelShape,
    /// Price key or index (default "0"). Ignored for "flat".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    /// Size key or index (default "1"). Ignored for "flat".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<String>,
    #[serde(default)]
    pub size_unit: SizeUnit,
    /// Worth of one contract: base units with size_unit "contracts", quote units with "quote".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract_size: Option<f64>,
    /// Symbols with another unit; the first rule that matches replaces "size_unit" and "contract_size".
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub size_rules: Vec<SizeRule>,
    /// Per-side overrides for rows that carry both sides (bid_price/ask_price, bid_size/ask_size).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bid_price: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bid_size: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask_price: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask_size: Option<String>,
    /// One mixed array of levels: "sign" (positive size bid, negative ask) or the path of a side field,
    /// compared with "bid_tag" / "ask_tag".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bid_tag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask_tag: Option<String>,
    /// Book time path (below root). Absent: the fetch time is used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    #[serde(default)]
    pub ts_unit: TsUnit,
    /// Deepest side the call returns (levels) or the maximum the endpoint accepts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl BookSpec {
    /// What a level size of this ticker symbol means.
    pub fn sizing(&self, symbol: &str) -> Sizing {
        Sizing::of(symbol, &self.size_rules, self.size_unit, self.contract_size)
    }
}

/// One market (spot or swap) of one exchange: its trades call and its book call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureMarket {
    pub market: MarketKind,
    /// Binds this entry to one ticker spec entry when the exchange has several of the same market kind.
    #[serde(default, rename = "match", skip_serializing_if = "Option::is_none")]
    pub r#match: Option<CaptureMatch>,
    /// Comma separated steps applied to the ticker symbol before it is put into "{symbol}":
    /// lower, upper, strip_separators (removes / - _ :), strip_slash, dash_to_underscore, underscore_to_dash, slash_to_underscore,
    /// reverse_pair (THB_USDT becomes USDT_THB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symbol_transform: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trades: Option<TradesSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub book: Option<BookSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl CaptureMarket {
    /// True when a ticker spec entry is the one this capture market belongs to.
    pub fn matches_ticker(&self, ticker: &MarketSpec) -> bool {
        if ticker.market != self.market {
            return false;
        }
        match self
            .r#match
            .as_ref()
            .and_then(|m| m.ticker_url_contains.as_deref())
        {
            Some(s) => ticker.url.contains(s),
            None => true,
        }
    }

    /// The ticker symbol after "symbol_transform".
    pub fn transform_symbol(&self, symbol: &str) -> String {
        let mut s = symbol.to_owned();
        for step in self
            .symbol_transform
            .as_deref()
            .unwrap_or("")
            .split(',')
            .map(str::trim)
            .filter(|x| !x.is_empty())
        {
            s = apply_transform(step, &s).unwrap_or(s);
        }
        s
    }
}

const TRANSFORMS: &[&str] = &[
    "lower",
    "upper",
    "strip_separators",
    "strip_slash",
    "dash_to_underscore",
    "underscore_to_dash",
    "slash_to_underscore",
    "reverse_pair",
];

fn apply_transform(step: &str, s: &str) -> Option<String> {
    Some(match step {
        "lower" => s.to_lowercase(),
        "upper" => s.to_uppercase(),
        "strip_separators" => s.replace(['/', '-', '_', ':'], ""),
        "strip_slash" => s.replace('/', ""),
        "dash_to_underscore" => s.replace('-', "_"),
        "underscore_to_dash" => s.replace('_', "-"),
        "slash_to_underscore" => s.replace('/', "_"),
        // "THB_USDT" -> "USDT_THB": swaps the two halves around the first underscore
        "reverse_pair" => {
            let (a, b) = s.split_once('_')?;
            format!("{b}_{a}")
        }
        _ => return None,
    })
}

/// One exchange: a name and its capture markets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureSpec {
    pub exchange: String,
    pub markets: Vec<CaptureMarket>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

// ---------------------------------------------------------------- data types

/// One executed trade. Sizes are base units unless the spec says otherwise (see [TradesFetched::size_unit]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    /// Exchange trade id ("" when the endpoint has none).
    pub id: String,
    /// Execution time, microseconds since the Unix epoch.
    pub ts_us: i64,
    pub price: f64,
    pub size: f64,
    /// Taker side.
    pub side: Side,
}

/// A book snapshot: bids best (highest) first, asks best (lowest) first. A level is (price, size); sizes are base
/// units unless the spec says otherwise (see [BookFetched::size_unit]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Book {
    /// Exchange book time when the endpoint gives one, else the fetch time; microseconds.
    pub ts_us: i64,
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
}

impl Book {
    pub fn best_bid(&self) -> Option<f64> {
        self.bids.first().map(|l| l.0)
    }
    pub fn best_ask(&self) -> Option<f64> {
        self.asks.first().map(|l| l.0)
    }
    /// True when the best bid is not below the best ask (a broken or mis-parsed book).
    pub fn is_crossed(&self) -> bool {
        matches!((self.best_bid(), self.best_ask()), (Some(b), Some(a)) if b >= a)
    }
    /// (ask - bid) / mid in basis points.
    pub fn spread_bps(&self) -> Option<f64> {
        let (b, a) = (self.best_bid()?, self.best_ask()?);
        let mid = (a + b) / 2.0;
        (mid > 0.0).then_some((a - b) / mid * 1e4)
    }
}

/// Result of one trades fetch.
#[derive(Debug, Clone)]
pub struct TradesFetched {
    /// Oldest first.
    pub trades: Vec<Trade>,
    /// Rows dropped because a field was unreadable.
    pub skipped_rows: usize,
    /// Unit of every [Trade::size]: Base, or Contracts when the exchange counts contracts and their worth is not known.
    pub size_unit: SizeUnit,
    /// Request start to body fully read.
    pub latency_us: u64,
    /// Fetch time (response received).
    pub ts_us: i64,
}

/// Result of one book fetch.
#[derive(Debug, Clone)]
pub struct BookFetched {
    pub book: Book,
    /// Unit of every level size: Base, or Contracts when the exchange counts contracts and their worth is not known.
    /// It can differ from the unit of the trades of the same instrument.
    pub size_unit: SizeUnit,
    pub latency_us: u64,
}

// ---------------------------------------------------------------- spec loading

/// Capture specs embedded at compile time from "captures/*.json" (sorted by file name).
///
/// Panics when an embedded file is not valid; the unit test `builtin_captures_parse` guards this.
pub fn builtin_captures() -> Vec<CaptureSpec> {
    BUILTIN_CAPTURE_FILES
        .iter()
        .map(|(name, text)| {
            parse_capture_text(text).unwrap_or_else(|e| panic!("builtin capture {name}: {e}"))
        })
        .collect()
}

/// Loads every "*.json" of a directory (sorted by file name).
pub fn load_captures_dir(path: impl AsRef<Path>) -> Result<Vec<CaptureSpec>> {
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
            parse_capture_text(&text).map_err(|e| Error::Spec(format!("{}: {e}", p.display())))
        })
        .collect()
}

fn check_method(who: &str, method: &Option<String>) -> Result<()> {
    match method {
        Some(m) if !matches!(m.to_ascii_uppercase().as_str(), "GET" | "POST") => {
            Err(Error::Spec(format!("{who}: method must be GET or POST")))
        }
        _ => Ok(()),
    }
}

fn check_sizes(
    who: &str,
    unit: SizeUnit,
    contract_size: Option<f64>,
    rules: &[SizeRule],
) -> Result<()> {
    let own = std::iter::once((unit, contract_size));
    for (unit, size) in own.chain(rules.iter().map(|r| (r.size_unit, r.contract_size))) {
        match size {
            Some(c) if c.is_nan() || c <= 0.0 => {
                return Err(Error::Spec(format!("{who}: contract_size must be > 0")))
            }
            Some(_) if unit == SizeUnit::Base => {
                return Err(Error::Spec(format!(
                    "{who}: contract_size needs size_unit contracts or quote"
                )))
            }
            _ => {}
        }
    }
    if rules
        .iter()
        .any(|r| r.equals.is_empty() && r.prefix.is_empty() && r.suffix.is_empty())
    {
        return Err(Error::Spec(format!(
            "{who}: a size rule needs equals, prefix or suffix"
        )));
    }
    Ok(())
}

/// Parses and validates one capture file text.
pub fn parse_capture_text(text: &str) -> Result<CaptureSpec> {
    let spec: CaptureSpec = serde_json::from_str(text)?;
    if spec.exchange.trim().is_empty() {
        return Err(Error::Spec("empty exchange name".into()));
    }
    if spec.markets.is_empty() {
        return Err(Error::Spec(format!("{}: no markets", spec.exchange)));
    }
    for m in &spec.markets {
        let who = format!("{} {}", spec.exchange, m.market);
        if m.trades.is_none() && m.book.is_none() {
            return Err(Error::Spec(format!("{who}: neither trades nor book")));
        }
        for step in m
            .symbol_transform
            .as_deref()
            .unwrap_or("")
            .split(',')
            .map(str::trim)
            .filter(|x| !x.is_empty())
        {
            if !TRANSFORMS.contains(&step) {
                return Err(Error::Spec(format!(
                    "{who}: unknown symbol_transform step '{step}' (allowed: {})",
                    TRANSFORMS.join(", ")
                )));
            }
        }
        if let Some(t) = &m.trades {
            check_method(&who, &t.method)?;
            if !t.url.contains("{symbol}") && !t.body.as_deref().unwrap_or("").contains("{symbol}")
            {
                return Err(Error::Spec(format!("{who}: trades has no {{symbol}}")));
            }
            check_sizes(&who, t.size_unit, t.contract_size, &t.size_rules)?;
            let has_side = t.side.is_some() || t.side_from_size_sign;
            if t.both_sides && t.id.is_some() == has_side {
                return Err(Error::Spec(format!(
                    "{who}: both_sides needs either an id or a side"
                )));
            }
            if let Some(only) = &t.only {
                if only.path.is_none() || only.is_empty() {
                    return Err(Error::Spec(format!(
                        "{who}: only needs a path and equals, prefix, suffix or contains"
                    )));
                }
            }
            if t.buyer_maker_bool && t.side.is_none() {
                return Err(Error::Spec(format!(
                    "{who}: buyer_maker_bool needs a side path"
                )));
            }
        }
        if let Some(b) = &m.book {
            check_method(&who, &b.method)?;
            if !b.url.contains("{symbol}") && !b.body.as_deref().unwrap_or("").contains("{symbol}")
            {
                return Err(Error::Spec(format!("{who}: book has no {{symbol}}")));
            }
            check_sizes(&who, b.size_unit, b.contract_size, &b.size_rules)?;
            match (&b.split_by, &b.asks) {
                (Some(_), Some(_)) => {
                    return Err(Error::Spec(format!("{who}: split_by and asks together")))
                }
                (None, None) => return Err(Error::Spec(format!("{who}: book needs asks"))),
                (Some(s), None) if s != "sign" && (b.bid_tag.is_none() || b.ask_tag.is_none()) => {
                    return Err(Error::Spec(format!(
                        "{who}: split_by a field needs bid_tag and ask_tag"
                    )))
                }
                _ => {}
            }
        }
    }
    Ok(spec)
}

// ---------------------------------------------------------------- parsing helpers

/// Dot path with one extension: "*" picks the first array/object entry of an object (a key that
/// changes per request, such as a Kraken pair name) or the first element of an array.
fn cpath<'a>(v: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = v;
    if path.is_empty() {
        return Some(cur);
    }
    for seg in path.split('.') {
        cur = match cur {
            Value::Object(m) if seg == "*" => m.values().find(|x| x.is_array() || x.is_object())?,
            Value::Object(m) => m.get(seg)?,
            Value::Array(a) if seg == "*" => a.first()?,
            Value::Array(a) => a.get(seg.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// RFC 3339 / "YYYY-MM-DD HH:MM:SS[.f]" to microseconds. Zone-less text uses `naive_offset_s`.
fn parse_iso_us(s: &str, naive_offset_s: i64) -> Option<i64> {
    let s = s.trim();
    let b = s.as_bytes();
    if b.len() < 19 {
        return None;
    }
    let num = |a: usize, n: usize| -> Option<i64> {
        let t = s.get(a..a + n)?;
        t.bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| t.parse().ok())?
    };
    if b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't' | b' ')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let (y, mo, d) = (num(0, 4)?, num(5, 2)?, num(8, 2)?);
    let (h, mi, sec) = (num(11, 2)?, num(14, 2)?, num(17, 2)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 60 {
        return None;
    }
    let mut i = 19;
    let mut frac_us = 0i64;
    if b.get(i) == Some(&b'.') {
        i += 1;
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        let digits = &s[start..i];
        if digits.is_empty() {
            return None;
        }
        let six: String = digits.chars().chain("000000".chars()).take(6).collect();
        frac_us = six.parse().ok()?;
    }
    let offset_s = match b.get(i) {
        None => naive_offset_s,
        Some(b'Z') | Some(b'z') => 0,
        Some(&c) if c == b'+' || c == b'-' => {
            let hh = num(i + 1, 2)?;
            let mm = if b.get(i + 3) == Some(&b':') {
                num(i + 4, 2)?
            } else {
                num(i + 3, 2).unwrap_or(0)
            };
            (if c == b'+' { 1 } else { -1 }) * (hh * 3600 + mm * 60)
        }
        _ => return None,
    };
    let secs = days_from_civil(y, mo, d) * 86_400 + h * 3600 + mi * 60 + sec - offset_s;
    secs.checked_mul(1_000_000)?.checked_add(frac_us)
}

/// A time value to microseconds. Integers are converted exactly; fractional values are rounded.
fn parse_ts(v: &Value, unit: TsUnit, naive_offset_s: i64) -> Option<i64> {
    if unit == TsUnit::Iso {
        return parse_iso_us(v.as_str()?, naive_offset_s);
    }
    let int = match v {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok())),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    };
    if let Some(i) = int {
        return match unit {
            TsUnit::S => i.checked_mul(1_000_000),
            TsUnit::Ms => i.checked_mul(1_000),
            TsUnit::Us => Some(i),
            TsUnit::Ns => Some(i / 1_000),
            TsUnit::Iso => None,
        };
    }
    let f = as_f64(v)?;
    let us = match unit {
        TsUnit::S => f * 1e6,
        TsUnit::Ms => f * 1e3,
        TsUnit::Us => f,
        TsUnit::Ns => f / 1e3,
        TsUnit::Iso => return None,
    };
    (us.is_finite() && us.abs() < 9.0e18).then(|| us.round() as i64)
}

fn read_side(spec: &TradesSpec, row: &Value) -> Side {
    let Some(v) = spec.side.as_deref().and_then(|p| cpath(row, p)) else {
        return Side::Unknown;
    };
    if spec.buyer_maker_bool {
        let buyer_maker = match v {
            Value::Bool(b) => *b,
            Value::String(s) => s.eq_ignore_ascii_case("true") || s == "1",
            Value::Number(n) => n.as_i64() == Some(1),
            _ => return Side::Unknown,
        };
        return if buyer_maker { Side::Sell } else { Side::Buy };
    }
    let key = match v {
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        _ => return Side::Unknown,
    };
    let mapped = spec.side_map.get(&key).unwrap_or(&key);
    match mapped.to_ascii_lowercase().as_str() {
        "buy" | "b" => Side::Buy,
        "sell" | "s" => Side::Sell,
        _ => Side::Unknown,
    }
}

fn trade_of(spec: &TradesSpec, sizing: Sizing, key: Option<&str>, row: &Value) -> Option<Trade> {
    let price = cpath(row, &spec.price).and_then(as_f64)?;
    let mut size = cpath(row, &spec.size).and_then(as_f64)?;
    let ts_us = parse_ts(
        cpath(row, &spec.ts)?,
        spec.ts_unit,
        spec.ts_utc_offset_s.unwrap_or(0),
    )?;
    if price <= 0.0 {
        return None;
    }
    let mut side = read_side(spec, row);
    if spec.side_from_size_sign {
        side = match size.partial_cmp(&0.0) {
            Some(std::cmp::Ordering::Greater) => Side::Buy,
            Some(std::cmp::Ordering::Less) => Side::Sell,
            _ => Side::Unknown,
        };
        size = size.abs();
    }
    if spec.counted_twice {
        size /= 2.0;
    }
    let id = match spec.id.as_deref() {
        Some("$key") => key.unwrap_or("").to_owned(),
        Some(p) => cpath(row, p).and_then(as_symbol).unwrap_or_default(),
        None => String::new(),
    };
    Some(Trade {
        id,
        ts_us,
        price,
        size: sizing.parsed(size, price),
        side,
    })
}

/// Parses one trades answer into trades, oldest first. Pure: no IO. `symbol` is the ticker symbol; it decides
/// the size unit (see [TradesSpec::sizing]).
///
/// Returns the trades and the number of skipped rows (price, size or time unreadable). An answer without a
/// single readable row is an error, except an empty array (an idle market is a valid answer).
pub fn parse_trades(spec: &TradesSpec, symbol: &str, body: &[u8]) -> Result<(Vec<Trade>, usize)> {
    let sizing = spec.sizing(symbol);
    let doc: Value = serde_json::from_slice(body)?;
    let root_path = spec.root.as_deref().unwrap_or("");
    let bad = |what: &str| {
        Error::Shape(format!(
            "trades root '{root_path}' {what}; body: {}",
            snippet(body)
        ))
    };
    let root = cpath(&doc, root_path).ok_or_else(|| bad("not found"))?;

    let mut rows: Vec<(Option<&str>, &Value)> = Vec::new();
    match spec.shape {
        RowShape::Objects | RowShape::Arrays => {
            for r in root.as_array().ok_or_else(|| bad("is not an array"))? {
                rows.push((None, r));
            }
        }
        RowShape::Map => {
            for (k, r) in root.as_object().ok_or_else(|| bad("is not an object"))? {
                rows.push((Some(k.as_str()), r));
            }
        }
    }
    if let Some(inner) = spec.flatten.as_deref() {
        rows = rows
            .iter()
            .flat_map(|&(_, group)| {
                cpath(group, inner)
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .map(|r| (None, r))
            })
            .collect::<Vec<_>>();
    }
    if let Some(only) = &spec.only {
        rows.retain(|(_, row)| only.matches(symbol, row));
    }
    let want_object = spec.shape != RowShape::Arrays;
    let mut out = Vec::with_capacity(rows.len());
    let mut skipped = 0usize;
    for (key, row) in &rows {
        let shaped = if want_object {
            row.is_object()
        } else {
            row.is_array()
        };
        match shaped.then(|| trade_of(spec, sizing, *key, row)).flatten() {
            Some(t) => out.push(t),
            None => skipped += 1,
        }
    }
    if out.is_empty() && !rows.is_empty() {
        return Err(Error::Shape(format!(
            "0 trades parsed (skipped {skipped}); check the paths; body: {}",
            snippet(body)
        )));
    }
    if spec.both_sides {
        merge_sides(&mut out, spec.id.is_some());
    }
    // Sources differ in order: put them oldest first, keeping the source order inside one timestamp.
    if out.len() > 1 && out[0].ts_us > out[out.len() - 1].ts_us {
        out.reverse();
    }
    out.sort_by_key(|t| t.ts_us);
    Ok((out, skipped))
}

/// Keeps one row of every trade that is listed as a buy and as a sell.
fn merge_sides(trades: &mut Vec<Trade>, by_id: bool) {
    if by_id {
        let mut seen = HashSet::new();
        trades.retain(|t| t.id.is_empty() || seen.insert(t.id.clone()));
    } else {
        // buys, sells and kept rows of one time, price and size; a row is new when its side is ahead of the kept ones
        let mut seen: HashMap<(i64, u64, u64), [usize; 3]> = HashMap::new();
        trades.retain(|t| {
            let n = seen
                .entry((t.ts_us, t.price.to_bits(), t.size.to_bits()))
                .or_default();
            let side = usize::from(t.side == Side::Sell);
            n[side] += 1;
            let new = n[side] > n[2];
            n[2] += usize::from(new);
            new
        });
    }
    for t in trades {
        t.side = Side::Unknown;
    }
}

fn level_of(level: &Value, shape: LevelShape, pk: &str, sk: &str) -> Option<(f64, f64)> {
    let ok = match shape {
        LevelShape::Arrays => level.is_array(),
        LevelShape::Objects => level.is_object(),
        LevelShape::Flat => false,
    };
    if !ok {
        return None;
    }
    let p = cpath(level, pk).and_then(as_f64)?;
    let s = cpath(level, sk).and_then(as_f64)?;
    (p > 0.0).then_some((p, s))
}

/// Reads the levels of one side. Rows that cannot be read are skipped.
fn read_levels(
    arr: &Value,
    shape: LevelShape,
    pk: &str,
    sk: &str,
) -> std::result::Result<Vec<(f64, f64)>, &'static str> {
    let items = arr.as_array().ok_or("is not an array")?;
    let mut out = Vec::with_capacity(items.len());
    if shape == LevelShape::Flat {
        for pair in items.chunks(2) {
            let [p, s] = pair else { continue };
            if let (Some(p), Some(s)) = (as_f64(p), as_f64(s)) {
                if p > 0.0 {
                    out.push((p, s));
                }
            }
        }
    } else {
        out.extend(items.iter().filter_map(|l| level_of(l, shape, pk, sk)));
    }
    Ok(out)
}

/// Parses one book answer into a snapshot. Pure: no IO. `symbol` is the ticker symbol; it decides the size unit
/// (see [BookSpec::sizing]). `now_us` is used when the spec has no time path.
///
/// Bids are sorted best (highest) first, asks best (lowest) first; levels with a size of 0 or less are dropped.
pub fn parse_book(spec: &BookSpec, symbol: &str, body: &[u8], now_us: i64) -> Result<Book> {
    let doc: Value = serde_json::from_slice(body)?;
    let root_path = spec.root.as_deref().unwrap_or("");
    let root = cpath(&doc, root_path).ok_or_else(|| {
        Error::Shape(format!(
            "book root '{root_path}' not found; body: {}",
            snippet(body)
        ))
    })?;
    let side_err =
        |side: &str, why: &str| Error::Shape(format!("book {side} {why}; body: {}", snippet(body)));
    let dflt = |o: &Option<String>, d: &'static str| o.clone().unwrap_or_else(|| d.to_owned());
    let (pk, sk) = (dflt(&spec.price, "0"), dflt(&spec.size, "1"));
    let bid_pk = spec.bid_price.clone().unwrap_or_else(|| pk.clone());
    let bid_sk = spec.bid_size.clone().unwrap_or_else(|| sk.clone());
    let ask_pk = spec.ask_price.clone().unwrap_or_else(|| pk.clone());
    let ask_sk = spec.ask_size.clone().unwrap_or_else(|| sk.clone());

    let (mut bids, mut asks);
    if let Some(split) = spec.split_by.as_deref() {
        let arr = cpath(root, &spec.bids).ok_or_else(|| side_err("levels", "not found"))?;
        let items = arr
            .as_array()
            .ok_or_else(|| side_err("levels", "is not an array"))?;
        bids = Vec::new();
        asks = Vec::new();
        for l in items {
            let Some((p, s)) = level_of(l, spec.level_shape, &pk, &sk) else {
                continue;
            };
            if split == "sign" {
                match s.partial_cmp(&0.0) {
                    Some(std::cmp::Ordering::Greater) => bids.push((p, s)),
                    Some(std::cmp::Ordering::Less) => asks.push((p, -s)),
                    _ => {}
                }
            } else {
                let tag = cpath(l, split).and_then(|v| match v {
                    Value::Bool(b) => Some(b.to_string()),
                    other => as_symbol(other),
                });
                if tag.is_some() && tag == spec.bid_tag {
                    bids.push((p, s));
                } else if tag.is_some() && tag == spec.ask_tag {
                    asks.push((p, s));
                }
            }
        }
    } else {
        let asks_path = spec.asks.as_deref().unwrap_or("");
        let b = cpath(root, &spec.bids).ok_or_else(|| side_err("bids", "not found"))?;
        let a = cpath(root, asks_path).ok_or_else(|| side_err("asks", "not found"))?;
        bids =
            read_levels(b, spec.level_shape, &bid_pk, &bid_sk).map_err(|w| side_err("bids", w))?;
        asks =
            read_levels(a, spec.level_shape, &ask_pk, &ask_sk).map_err(|w| side_err("asks", w))?;
    }
    bids.retain(|l| l.1 > 0.0);
    asks.retain(|l| l.1 > 0.0);
    if bids.is_empty() && asks.is_empty() {
        return Err(Error::Shape(format!(
            "book has no readable level; check the paths; body: {}",
            snippet(body)
        )));
    }
    let sizing = spec.sizing(symbol);
    for (price, size) in bids.iter_mut().chain(asks.iter_mut()) {
        *size = sizing.parsed(*size, *price);
    }
    bids.sort_by(|x, y| y.0.total_cmp(&x.0));
    asks.sort_by(|x, y| x.0.total_cmp(&y.0));
    let ts_us = match spec.ts.as_deref() {
        Some(p) => cpath(root, p)
            .and_then(|v| parse_ts(v, spec.ts_unit, 0))
            .unwrap_or(now_us),
        None => now_us,
    };
    Ok(Book { ts_us, bids, asks })
}

// ---------------------------------------------------------------- fetching

fn pct_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// One HTTP call with "{symbol}" substituted (percent-encoded in the URL except "/", raw in body and headers).
async fn call(
    client: &reqwest::Client,
    url: &str,
    method: &Option<String>,
    body: &Option<String>,
    headers: &BTreeMap<String, String>,
    symbol: &str,
) -> Result<(Vec<u8>, i64, u64)> {
    let method = match method.as_deref().map(str::to_ascii_uppercase).as_deref() {
        None | Some("GET") => reqwest::Method::GET,
        Some("POST") => reqwest::Method::POST,
        Some(m) => return Err(Error::Spec(format!("unsupported method {m}"))),
    };
    let url = url.replace("{symbol}", &pct_encode(symbol));
    let mut req = client.request(method, &url);
    let mut has_content_type = false;
    for (k, v) in headers {
        has_content_type |= k.eq_ignore_ascii_case("content-type");
        req = req.header(k.as_str(), v.replace("{symbol}", symbol));
    }
    if let Some(b) = body {
        if !has_content_type {
            req = req.header("Content-Type", "application/json");
        }
        req = req.body(b.replace("{symbol}", symbol));
    }
    let started = Instant::now();
    let resp = req.send().await?;
    let status = resp.status();
    let bytes = resp.bytes().await?.to_vec();
    let latency_us = started.elapsed().as_micros() as u64;
    let ts_us = now_us();
    if !status.is_success() {
        return Err(Error::Status {
            status: status.as_u16(),
            snippet: snippet(&bytes),
        });
    }
    Ok((bytes, ts_us, latency_us))
}

/// Fetches the recent trades of one instrument. `symbol` is the string the ticker spec returned.
pub async fn fetch_trades(
    client: &reqwest::Client,
    market: &CaptureMarket,
    symbol: &str,
) -> Result<TradesFetched> {
    let spec = market
        .trades
        .as_ref()
        .ok_or_else(|| Error::Spec("capture market has no trades spec".into()))?;
    let sym = market.transform_symbol(symbol);
    let (bytes, ts_us, latency_us) = call(
        client,
        &spec.url,
        &spec.method,
        &spec.body,
        &spec.headers,
        &sym,
    )
    .await?;
    let (trades, skipped_rows) = parse_trades(spec, symbol, &bytes)?;
    Ok(TradesFetched {
        trades,
        skipped_rows,
        size_unit: spec.sizing(symbol).parsed_unit(),
        latency_us,
        ts_us,
    })
}

/// Fetches the order book of one instrument. `symbol` is the string the ticker spec returned.
pub async fn fetch_book(
    client: &reqwest::Client,
    market: &CaptureMarket,
    symbol: &str,
) -> Result<BookFetched> {
    let spec = market
        .book
        .as_ref()
        .ok_or_else(|| Error::Spec("capture market has no book spec".into()))?;
    let sym = market.transform_symbol(symbol);
    let (bytes, ts_us, latency_us) = call(
        client,
        &spec.url,
        &spec.method,
        &spec.body,
        &spec.headers,
        &sym,
    )
    .await?;
    let book = parse_book(spec, symbol, &bytes, ts_us)?;
    Ok(BookFetched {
        book,
        size_unit: spec.sizing(symbol).parsed_unit(),
        latency_us,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tspec(text: &str) -> TradesSpec {
        serde_json::from_str(text).expect("trades spec json")
    }

    fn bspec(text: &str) -> BookSpec {
        serde_json::from_str(text).expect("book spec json")
    }

    /// A symbol no rule names.
    const SYM: &str = "BTCUSDT";
    const NOW: i64 = 1_700_000_000_123_456;
    /// 2026-01-02T03:04:05Z in microseconds.
    const T2026: i64 = 1_767_323_045_000_000;

    #[test]
    fn trades_objects_with_buyer_maker_bool_come_out_oldest_first() {
        // Binance style, newest first
        let s = tspec(
            r#"{"url":"u/{symbol}","shape":"objects","id":"id","ts":"time","ts_unit":"ms","price":"price",
            "size":"qty","side":"isBuyerMaker","buyer_maker_bool":true}"#,
        );
        let body = br#"[
            {"id":3,"price":"101.5","qty":"2.5","quoteQty":"253.75","time":1700000000300,"isBuyerMaker":false},
            {"id":2,"price":"101.0","qty":"1","quoteQty":"101","time":1700000000200,"isBuyerMaker":true},
            {"id":1,"price":"100.5","qty":"0.5","quoteQty":"50.25","time":1700000000100,"isBuyerMaker":true}]"#;
        let (t, skipped) = parse_trades(&s, SYM, body).unwrap();
        assert_eq!(skipped, 0);
        let ids: Vec<_> = t.iter().map(|x| x.id.as_str()).collect();
        assert_eq!(ids, ["1", "2", "3"]);
        assert_eq!(t[0].ts_us, 1_700_000_000_100_000);
        assert_eq!(t[0].price, 100.5);
        assert_eq!(t[0].size, 0.5);
        // isBuyerMaker true: the taker sold
        assert_eq!(t[0].side, Side::Sell);
        assert_eq!(t[2].side, Side::Buy);
        assert_eq!(s.sizing(SYM).parsed_unit(), SizeUnit::Base);
    }

    #[test]
    fn trades_arrays_with_wildcard_root_and_fractional_seconds() {
        // Kraken style: the pair name changes, next to a "last" cursor
        let s = tspec(
            r#"{"url":"u/{symbol}","root":"result.*","shape":"arrays","id":"6","ts":"2","ts_unit":"s",
            "price":"0","size":"1","side":"3","side_map":{"b":"buy","s":"sell"}}"#,
        );
        let body = br#"{"error":[],"result":{"XXBTZUSD":[
            ["60000.1","0.5",1700000000.25,"b","l","",11],
            ["60001.0","0.25",1700000001.5,"s","m","",12]],"last":"1700000001500000000"}}"#;
        let (t, _) = parse_trades(&s, SYM, body).unwrap();
        assert_eq!(t.len(), 2);
        assert_eq!(t[0].ts_us, 1_700_000_000_250_000);
        assert_eq!(t[1].ts_us, 1_700_000_001_500_000);
        assert_eq!(t[0].side, Side::Buy);
        assert_eq!(t[1].side, Side::Sell);
        assert_eq!(t[1].id, "12");
    }

    #[test]
    fn trades_flatten_groups_like_htx() {
        let s = tspec(
            r#"{"url":"u/{symbol}","root":"data","shape":"objects","flatten":"data","id":"trade-id",
            "ts":"ts","price":"price","size":"amount","side":"direction"}"#,
        );
        let body = br#"{"status":"ok","data":[
            {"id":9,"ts":1700000000300,"data":[
                {"trade-id":103,"price":10.5,"amount":0.2,"direction":"buy","ts":1700000000300},
                {"trade-id":102,"price":10.4,"amount":0.1,"direction":"sell","ts":1700000000300}]},
            {"id":8,"ts":1700000000100,"data":[
                {"trade-id":101,"price":10.3,"amount":1.5,"direction":"BUY","ts":1700000000100}]}]}"#;
        let (t, skipped) = parse_trades(&s, SYM, body).unwrap();
        assert_eq!(skipped, 0);
        assert_eq!(t.len(), 3);
        // the first group is the newest, so the order is reversed
        assert_eq!(t[0].id, "101");
        assert_eq!(t[0].side, Side::Buy);
        assert_eq!(t.last().unwrap().ts_us, 1_700_000_000_300_000);
    }

    /// HTX counts a contract trade for its buyer and its seller, and lists cancelled orders between the trades.
    #[test]
    fn htx_contract_trades_count_once_and_leave_out_cancels() {
        let trades = builtin_swap("htx", "hbdm.com").trades.unwrap();
        let body = br#"{"status":"ok","data":[{"id":9,"ts":1700000000300,"data":[
            {"id":93,"price":50000.5,"amount":4,"quantity":0.004,"direction":"cancel","ts":1700000000300},
            {"id":92,"price":50000.0,"amount":2,"quantity":0.002,"direction":"sell","ts":1700000000200},
            {"id":91,"price":50000.0,"amount":6,"quantity":0.006,"direction":"buy","ts":1700000000100}]}]}"#;
        let (t, skipped) = parse_trades(&trades, "BTC-USDT", body).unwrap();
        assert_eq!(skipped, 0, "a cancel is left out, not unreadable");
        let got: Vec<_> = t.iter().map(|x| (x.size, x.side)).collect();
        assert_eq!(got, [(0.003, Side::Buy), (0.001, Side::Sell)]);
    }

    #[test]
    fn trades_side_from_the_sign_of_the_size() {
        // Bitfinex style: [id, ms, amount, price], negative amount = taker sell
        let s = tspec(
            r#"{"url":"u/{symbol}","shape":"arrays","id":"0","ts":"1","price":"3","size":"2",
            "side_from_size_sign":true}"#,
        );
        let body = br#"[[2,1700000000200,0.25,101.0],[1,1700000000100,-0.5,100.0],[0,1700000000050,0,99.0]]"#;
        let (t, _) = parse_trades(&s, SYM, body).unwrap();
        assert_eq!(t[1].side, Side::Sell);
        assert_eq!(t[1].size, 0.5);
        assert_eq!(t[2].side, Side::Buy);
        assert_eq!(t[2].size, 0.25);
        assert_eq!(t[0].side, Side::Unknown);
    }

    #[test]
    fn trades_size_units_are_normalised_or_flagged() {
        let quote =
            tspec(r#"{"url":"u/{symbol}","ts":"t","price":"p","size":"q","size_unit":"quote"}"#);
        let body = br#"[{"t":1700000000000,"p":"50000","q":"1000"}]"#;
        let (t, _) = parse_trades(&quote, SYM, body).unwrap();
        assert!(
            (t[0].size - 0.02).abs() < 1e-12,
            "quote 1000 at 50000 is 0.02 base"
        );
        assert_eq!(quote.sizing(SYM).parsed_unit(), SizeUnit::Base);

        let sized = tspec(
            r#"{"url":"u/{symbol}","ts":"t","price":"p","size":"q","size_unit":"contracts","contract_size":0.01}"#,
        );
        let (t, _) = parse_trades(&sized, SYM, body).unwrap();
        assert!((t[0].size - 10.0).abs() < 1e-9, "1000 contracts of 0.01");
        assert_eq!(sized.sizing(SYM).parsed_unit(), SizeUnit::Base);

        let flagged = tspec(
            r#"{"url":"u/{symbol}","ts":"t","price":"p","size":"q","size_unit":"contracts"}"#,
        );
        let (t, _) = parse_trades(&flagged, SYM, body).unwrap();
        assert_eq!(t[0].size, 1000.0, "without contract_size the size is kept");
        assert_eq!(flagged.sizing(SYM).parsed_unit(), SizeUnit::Contracts);
    }

    #[test]
    fn a_contract_can_be_worth_quote_units() {
        // 3 contracts of 100 USD at 50000
        let sizing = Sizing {
            unit: SizeUnit::Quote,
            contract_size: Some(100.0),
        };
        assert!((sizing.parsed(3.0, 50_000.0) - 0.006).abs() < 1e-12);
        assert_eq!(sizing.parsed_unit(), SizeUnit::Base);
    }

    #[test]
    fn the_first_size_rule_that_matches_wins() {
        let s = tspec(
            r#"{"url":"u/{symbol}","ts":"t","price":"p","size":"q","size_unit":"contracts","size_rules":[
            {"equals":["BTC_USD"],"size_unit":"quote","contract_size":100},
            {"suffix":["_USD"],"size_unit":"quote","contract_size":10},
            {"prefix":["PF_"],"size_unit":"base"}]}"#,
        );
        let body = br#"[{"t":1700000000000,"p":"50000","q":"1000"}]"#;
        let size = |symbol: &str| parse_trades(&s, symbol, body).unwrap().0[0].size;
        assert_eq!(size("BTC_USD"), 2.0);
        assert_eq!(size("ETH_USD"), 0.2);
        assert_eq!(size("PF_XBTUSD"), 1000.0);
        assert_eq!(size("BTC_USDT"), 1000.0, "no rule: contracts, kept");
        assert_eq!(s.sizing("PF_XBTUSD").parsed_unit(), SizeUnit::Base);
        assert_eq!(s.sizing("BTC_USDT").parsed_unit(), SizeUnit::Contracts);
    }

    #[test]
    fn trades_listed_once_per_side_are_counted_once() {
        let s = tspec(
            r#"{"url":"u/{symbol}","id":"i","ts":"t","price":"p","size":"q","both_sides":true}"#,
        );
        let body = br#"[{"i":"2","t":1700000000200,"p":"10","q":"3","side":"sell"},
            {"i":"2","t":1700000000200,"p":"10","q":"3","side":"buy"},
            {"i":"1","t":1700000000100,"p":"11","q":"1","side":"sell"}]"#;
        let (t, skipped) = parse_trades(&s, SYM, body).unwrap();
        assert_eq!(skipped, 0);
        let rows: Vec<_> = t.iter().map(|x| (x.id.as_str(), x.size, x.side)).collect();
        assert_eq!(rows, [("1", 1.0, Side::Unknown), ("2", 3.0, Side::Unknown)]);
    }

    #[test]
    fn trades_without_an_id_are_matched_by_time_price_and_size() {
        let s = tspec(
            r#"{"url":"u/{symbol}","ts":"t","price":"p","size":"q","side":"s","side_map":{"BUY":"buy","SELL":"sell"},"both_sides":true}"#,
        );
        // two equal trades (four rows), one trade of another size, one row without its other side
        let body = br#"[{"t":1700000000300,"p":"10","q":"3","s":"SELL"},
            {"t":1700000000300,"p":"10","q":"3","s":"BUY"},
            {"t":1700000000300,"p":"10","q":"3","s":"BUY"},
            {"t":1700000000300,"p":"10","q":"3","s":"SELL"},
            {"t":1700000000300,"p":"10","q":"1","s":"BUY"},
            {"t":1700000000300,"p":"10","q":"1","s":"SELL"},
            {"t":1700000000100,"p":"11","q":"7","s":"BUY"}]"#;
        let (t, skipped) = parse_trades(&s, SYM, body).unwrap();
        assert_eq!(skipped, 0);
        let sizes: Vec<_> = t.iter().map(|x| x.size).collect();
        assert_eq!(sizes, [7.0, 1.0, 3.0, 3.0]);
        assert!(t.iter().all(|x| x.side == Side::Unknown));
    }

    #[test]
    fn only_the_wanted_trade_rows_are_read() {
        let s = tspec(
            r#"{"url":"u/{symbol}","ts":"t","price":"p","size":"q","side":"s","side_map":{"open_long":"buy","open_short":"sell"},
            "only":{"path":"e","equals":["taker"]}}"#,
        );
        let body = br#"[{"e":"taker","t":1700000000300,"p":"10","q":"3","s":"open_long"},
            {"e":"maker","t":1700000000300,"p":"10","q":"2","s":"open_short"},
            {"e":"maker","t":1700000000300,"p":"10","q":"1","s":"open_short"}]"#;
        let (t, skipped) = parse_trades(&s, SYM, body).unwrap();
        assert_eq!((t.len(), skipped), (1, 0));
        assert_eq!((t[0].size, t[0].side), (3.0, Side::Buy));
    }

    #[test]
    fn book_sizes_are_converted_level_by_level() {
        let s = bspec(
            r#"{"url":"u/{symbol}","bids":"b","asks":"a","size_unit":"contracts","size_rules":[
            {"suffix":["_USD"],"size_unit":"quote","contract_size":10}]}"#,
        );
        let body = br#"{"b":[["50000","100"],["40000","100"]],"a":[["62500","100"]]}"#;
        let inverse = parse_book(&s, "BTC_USD", body, NOW).unwrap();
        assert_eq!(inverse.bids, [(50_000.0, 0.02), (40_000.0, 0.025)]);
        assert_eq!(inverse.asks, [(62_500.0, 0.016)]);
        assert_eq!(s.sizing("BTC_USD").parsed_unit(), SizeUnit::Base);
        let linear = parse_book(&s, "BTC_USDT", body, NOW).unwrap();
        assert_eq!(linear.asks, [(62_500.0, 100.0)]);
        assert_eq!(s.sizing("BTC_USDT").parsed_unit(), SizeUnit::Contracts);

        let sized = bspec(
            r#"{"url":"u/{symbol}","bids":"b","asks":"a","size_unit":"contracts","contract_size":0.01}"#,
        );
        let book = parse_book(&sized, SYM, body, NOW).unwrap();
        assert_eq!(book.asks, [(62_500.0, 1.0)]);
    }

    /// The embedded swap entry of an exchange.
    fn builtin_swap(exchange: &str, url_part: &str) -> CaptureMarket {
        builtin_captures()
            .into_iter()
            .find(|c| c.exchange == exchange)
            .and_then(|c| {
                c.markets.into_iter().find(|m| {
                    m.market == MarketKind::Swap
                        && m.book.as_ref().is_some_and(|b| b.url.contains(url_part))
                })
            })
            .unwrap_or_else(|| panic!("{exchange}: no swap entry with {url_part}"))
    }

    #[test]
    fn kraken_inverse_contracts_are_sized_in_usd() {
        for exchange in ["kraken", "krakenfutures"] {
            let m = builtin_swap(exchange, "futures.kraken.com");
            let (trades, book) = (m.trades.unwrap(), m.book.unwrap());
            let body = br#"{"history":[{"time":"2026-01-02T03:04:05Z","trade_id":1,"price":50000,"size":1000,"side":"buy"}]}"#;
            let size = |symbol: &str| parse_trades(&trades, symbol, body).unwrap().0[0].size;
            assert_eq!(size("PI_XBTUSD"), 0.02);
            assert_eq!(size("PF_XBTUSD"), 1000.0);
            let body = br#"{"orderBook":{"bids":[[50000,1000]],"asks":[[62500,1000]]}}"#;
            let book = |symbol: &str| parse_book(&book, symbol, body, NOW).unwrap();
            assert_eq!(book("PI_XBTUSD").bids, [(50_000.0, 0.02)]);
            assert_eq!(book("PI_XBTUSD").asks, [(62_500.0, 0.016)]);
            assert_eq!(book("PF_XBTUSD").bids, [(50_000.0, 1000.0)]);
        }
    }

    #[test]
    fn builtin_books_are_in_coins_or_say_contracts() {
        // Unit of the book after parsing, and the size of 1000 raw units at a price of 50000.
        let body = br#"{"result":{"b":[["50000","1000"]],"a":[]},"data":[{"bids":[["50000","1000"]],"asks":[]}],
            "bids":[["50000","1000"]],"asks":[]}"#;
        let cases = [
            ("bybit", "category=inverse", "BTCUSD", 0.02, SizeUnit::Base),
            (
                "bybit",
                "category=linear",
                "BTCUSDT",
                1000.0,
                SizeUnit::Base,
            ),
            ("binance", "dapi", "BTCUSD_PERP", 2.0, SizeUnit::Base),
            ("binance", "dapi", "ETHUSD_PERP", 0.2, SizeUnit::Base),
            ("okx", "okx.com", "BTC-USD-SWAP", 2.0, SizeUnit::Base),
            ("okx", "okx.com", "ETH-USD-SWAP", 0.2, SizeUnit::Base),
            (
                "okx",
                "okx.com",
                "BTC-USDT-SWAP",
                1000.0,
                SizeUnit::Contracts,
            ),
        ];
        for (exchange, url_part, symbol, size, unit) in cases {
            let spec = builtin_swap(exchange, url_part).book.unwrap();
            let book = parse_book(&spec, symbol, body, NOW).unwrap();
            assert_eq!(book.bids, [(50_000.0, size)], "{exchange} {symbol}");
            assert_eq!(
                spec.sizing(symbol).parsed_unit(),
                unit,
                "{exchange} {symbol}"
            );
        }
    }

    #[test]
    fn trades_and_book_of_one_contract_can_use_different_units() {
        let m = builtin_swap("deepcoin", "deepcoin.com");
        let (trades, book) = (m.trades.unwrap(), m.book.unwrap());
        let sizing = |unit, contract_size| Sizing {
            unit,
            contract_size,
        };
        assert_eq!(
            trades.sizing("ETH-USD-SWAP"),
            sizing(SizeUnit::Quote, Some(10.0))
        );
        assert_eq!(book.sizing("ETH-USD-SWAP"), sizing(SizeUnit::Quote, None));
        assert_eq!(trades.sizing("BCH-USD-SWAP"), sizing(SizeUnit::Quote, None));
        assert_eq!(
            trades.sizing("BTC-USDT-SWAP"),
            sizing(SizeUnit::Contracts, None)
        );
        assert_eq!(book.sizing("BTC-USDT-SWAP"), sizing(SizeUnit::Base, None));

        let kucoin = builtin_swap("kucoin", "kucoin.com").book.unwrap();
        for (symbol, unit) in [
            ("XBTUSDM", SizeUnit::Base),
            ("XBTMZ26", SizeUnit::Base),
            ("XBTUSDTM", SizeUnit::Contracts),
            ("ETHUSDCM", SizeUnit::Contracts),
        ] {
            assert_eq!(kucoin.sizing(symbol).parsed_unit(), unit, "{symbol}");
        }
    }

    #[test]
    fn trades_map_shape_takes_the_key_as_id() {
        let s = tspec(
            r#"{"url":"u/{symbol}","root":"result","shape":"map","id":"$key","ts":"t","ts_unit":"s",
            "price":"p","size":"q","side":"s"}"#,
        );
        let body = br#"{"result":{"b7":{"p":"2","q":"3","t":1700000002,"s":"sell"},
            "a1":{"p":"1","q":"1","t":1700000001,"s":"buy"},"junk":5}}"#;
        let (t, skipped) = parse_trades(&s, SYM, body).unwrap();
        assert_eq!(skipped, 1, "the non-object entry is counted");
        assert_eq!(
            t.iter().map(|x| x.id.as_str()).collect::<Vec<_>>(),
            ["a1", "b7"]
        );
        assert_eq!(t[1].side, Side::Sell);
    }

    #[test]
    fn trades_side_map_handles_numbers_bools_and_unknowns() {
        let s = tspec(
            r#"{"url":"u/{symbol}","ts":"t","price":"p","size":"q","side":"s","side_map":{"1":"buy","2":"sell","true":"buy"}}"#,
        );
        let body = br#"[{"t":1,"p":"1","q":"1","s":1},{"t":2,"p":"1","q":"1","s":2},
            {"t":3,"p":"1","q":"1","s":true},{"t":4,"p":"1","q":"1","s":9},{"t":5,"p":"1","q":"1"}]"#;
        let (t, _) = parse_trades(&s, SYM, body).unwrap();
        let sides: Vec<_> = t.iter().map(|x| x.side).collect();
        assert_eq!(
            sides,
            [
                Side::Buy,
                Side::Sell,
                Side::Buy,
                Side::Unknown,
                Side::Unknown
            ]
        );
    }

    #[test]
    fn trades_bad_rows_empty_answers_and_errors() {
        let s = tspec(r#"{"url":"u/{symbol}","root":"d","ts":"t","price":"p","size":"q"}"#);
        // one unreadable row is skipped and counted
        let body =
            br#"{"d":[{"t":1700000000000,"p":"1","q":"1"},{"t":1700000000001,"p":"x","q":"1"},
            {"t":1700000000002,"q":"1"},{"t":1700000000003,"p":"0","q":"1"}]}"#;
        let (t, skipped) = parse_trades(&s, SYM, body).unwrap();
        assert_eq!((t.len(), skipped), (1, 3));
        // an idle market is a valid answer
        let (t, skipped) = parse_trades(&s, SYM, br#"{"d":[]}"#).unwrap();
        assert_eq!((t.len(), skipped), (0, 0));
        // rows that all fail mean the spec does not match the API
        assert!(parse_trades(&s, SYM, br#"{"d":[{"t":1,"p":"x","q":"1"}]}"#).is_err());
        assert!(parse_trades(&s, SYM, br#"{"other":[]}"#).is_err());
        assert!(parse_trades(&s, SYM, b"<html>503</html>").is_err());
    }

    #[test]
    fn timestamps_convert_exactly_to_microseconds() {
        assert_eq!(
            parse_ts(&json!(1_700_000_000), TsUnit::S, 0),
            Some(1_700_000_000_000_000)
        );
        assert_eq!(
            parse_ts(&json!(1_700_000_000_123i64), TsUnit::Ms, 0),
            Some(1_700_000_000_123_000)
        );
        assert_eq!(
            parse_ts(&json!(1_700_000_000_123_456i64), TsUnit::Us, 0),
            Some(1_700_000_000_123_456)
        );
        assert_eq!(
            parse_ts(&json!(1_700_000_000_123_456_789i64), TsUnit::Ns, 0),
            Some(1_700_000_000_123_456)
        );
        assert_eq!(
            parse_ts(&json!("1700000000123"), TsUnit::Ms, 0),
            Some(1_700_000_000_123_000)
        );
        assert_eq!(
            parse_ts(&json!(1_700_000_000.5), TsUnit::S, 0),
            Some(1_700_000_000_500_000)
        );
        assert_eq!(parse_ts(&json!(null), TsUnit::Ms, 0), None);
        assert_eq!(parse_ts(&json!("soon"), TsUnit::Ms, 0), None);
    }

    #[test]
    fn iso_timestamps_with_fractions_offsets_and_zone_less_forms() {
        assert_eq!(parse_iso_us("2026-01-02T03:04:05Z", 0), Some(T2026));
        assert_eq!(
            parse_iso_us("2026-01-02T03:04:05.5Z", 0),
            Some(T2026 + 500_000)
        );
        // more than 6 fraction digits are cut, not rounded
        assert_eq!(
            parse_iso_us("2026-01-02T03:04:05.123456789Z", 0),
            Some(T2026 + 123_456)
        );
        assert_eq!(parse_iso_us("2026-01-02T12:04:05+09:00", 0), Some(T2026));
        assert_eq!(parse_iso_us("2026-01-02T12:04:05+0900", 0), Some(T2026));
        assert_eq!(parse_iso_us("2026-01-01T22:04:05-05:00", 0), Some(T2026));
        // zone-less text uses the spec offset (UTC+8 here), a space may replace the T
        assert_eq!(parse_iso_us("2026-01-02 11:04:05", 8 * 3600), Some(T2026));
        assert_eq!(
            parse_iso_us("2026-01-02T03:04:05.1234567", 0),
            Some(T2026 + 123_456)
        );
        assert_eq!(parse_iso_us("2026-13-02T03:04:05Z", 0), None);
        assert_eq!(parse_iso_us("2026-01-02", 0), None);
        assert_eq!(parse_iso_us("garbage in the field!", 0), None);
    }

    #[test]
    fn book_arrays_sorted_zero_sizes_dropped_and_time_read() {
        let s = bspec(
            r#"{"url":"u/{symbol}","root":"result","bids":"b","asks":"a","level_shape":"arrays",
            "ts":"ts","ts_unit":"ms"}"#,
        );
        let body = br#"{"result":{"b":[["99.5","1"],["100","2"],["98","0"]],
            "a":[["101","3"],["100.5","1"]],"ts":1700000000123}}"#;
        let b = parse_book(&s, SYM, body, NOW).unwrap();
        assert_eq!(b.bids, vec![(100.0, 2.0), (99.5, 1.0)]);
        assert_eq!(b.asks, vec![(100.5, 1.0), (101.0, 3.0)]);
        assert_eq!(b.ts_us, 1_700_000_000_123_000);
        assert!(!b.is_crossed());
        let bps = b.spread_bps().unwrap();
        assert!((bps - 0.5 / 100.25 * 1e4).abs() < 1e-9);
    }

    #[test]
    fn book_without_a_time_path_uses_the_fetch_time() {
        let s = bspec(r#"{"url":"u/{symbol}","bids":"bids","asks":"asks"}"#);
        let b = parse_book(&s, SYM, br#"{"bids":[[1,2]],"asks":[[3,4]]}"#, NOW).unwrap();
        assert_eq!(b.ts_us, NOW);
        assert_eq!(b.bids, vec![(1.0, 2.0)]);
    }

    #[test]
    fn book_object_levels_and_flat_levels() {
        let objects = bspec(
            r#"{"url":"u/{symbol}","bids":"bids","asks":"asks","level_shape":"objects","price":"px","size":"sz"}"#,
        );
        let body = br#"{"bids":[{"px":"10","sz":"1","n":3}],"asks":[{"px":"11","sz":"2","n":1}]}"#;
        let b = parse_book(&objects, SYM, body, NOW).unwrap();
        assert_eq!((b.bids[0], b.asks[0]), ((10.0, 1.0), (11.0, 2.0)));

        // Poloniex style: [price, size, price, size, ...]
        let flat =
            bspec(r#"{"url":"u/{symbol}","bids":"bids","asks":"asks","level_shape":"flat"}"#);
        let body = br#"{"bids":["9.5","1","9","2"],"asks":["10","3","10.5","4"]}"#;
        let b = parse_book(&flat, SYM, body, NOW).unwrap();
        assert_eq!(b.bids, vec![(9.5, 1.0), (9.0, 2.0)]);
        assert_eq!(b.asks, vec![(10.0, 3.0), (10.5, 4.0)]);
    }

    #[test]
    fn book_mixed_array_split_by_sign_and_by_field() {
        // Bitfinex: [price, count, amount], positive amount = bid
        let sign = bspec(
            r#"{"url":"u/{symbol}","bids":"","split_by":"sign","level_shape":"arrays","price":"0","size":"2"}"#,
        );
        let b = parse_book(&sign, SYM, br#"[[100,3,2.5],[101,2,-1.0],[99,1,4]]"#, NOW).unwrap();
        assert_eq!(b.bids, vec![(100.0, 2.5), (99.0, 4.0)]);
        assert_eq!(b.asks, vec![(101.0, 1.0)]);

        // Azbit: one array, a bool says the side
        let field = bspec(
            r#"{"url":"u/{symbol}","bids":"","split_by":"isBid","bid_tag":"true","ask_tag":"false",
            "level_shape":"objects","price":"price","size":"amount"}"#,
        );
        let body =
            br#"[{"isBid":true,"price":100,"amount":2},{"isBid":false,"price":101,"amount":3},
            {"isBid":true,"price":99.5,"amount":1}]"#;
        let b = parse_book(&field, SYM, body, NOW).unwrap();
        assert_eq!(b.bids, vec![(100.0, 2.0), (99.5, 1.0)]);
        assert_eq!(b.asks, vec![(101.0, 3.0)]);
    }

    #[test]
    fn book_paired_rows_like_upbit() {
        let s = bspec(
            r#"{"url":"u/{symbol}","root":"0","bids":"orderbook_units","asks":"orderbook_units",
            "level_shape":"objects","bid_price":"bid_price","bid_size":"bid_size","ask_price":"ask_price",
            "ask_size":"ask_size","ts":"timestamp","ts_unit":"ms"}"#,
        );
        let body = br#"[{"market":"KRW-BTC","timestamp":1700000000123,"orderbook_units":[
            {"ask_price":101,"bid_price":100,"ask_size":3,"bid_size":2},
            {"ask_price":102,"bid_price":99,"ask_size":4,"bid_size":1}]}]"#;
        let b = parse_book(&s, SYM, body, NOW).unwrap();
        assert_eq!(b.bids, vec![(100.0, 2.0), (99.0, 1.0)]);
        assert_eq!(b.asks, vec![(101.0, 3.0), (102.0, 4.0)]);
        assert_eq!(b.ts_us, 1_700_000_000_123_000);
    }

    #[test]
    fn book_errors_and_crossed_detection() {
        let s = bspec(r#"{"url":"u/{symbol}","bids":"bids","asks":"asks"}"#);
        assert!(parse_book(&s, SYM, br#"{"bids":[],"asks":[]}"#, NOW).is_err());
        assert!(parse_book(&s, SYM, br#"{"bids":[["1","0"]],"asks":[["2","0"]]}"#, NOW).is_err());
        assert!(parse_book(&s, SYM, br#"{"x":1}"#, NOW).is_err());
        assert!(parse_book(&s, SYM, br#"{"bids":"no","asks":[]}"#, NOW).is_err());
        let crossed = Book {
            ts_us: NOW,
            bids: vec![(101.0, 1.0)],
            asks: vec![(100.0, 1.0)],
        };
        assert!(crossed.is_crossed());
        let one_sided = Book {
            ts_us: NOW,
            bids: vec![(101.0, 1.0)],
            asks: vec![],
        };
        assert!(!one_sided.is_crossed());
        assert_eq!(one_sided.spread_bps(), None);
    }

    fn market(text: &str) -> CaptureMarket {
        serde_json::from_str(text).expect("capture market json")
    }

    #[test]
    fn symbol_transforms_run_in_order() {
        let m = market(
            r#"{"market":"spot","symbol_transform":"lower,strip_separators","book":{"url":"u/{symbol}","bids":"b","asks":"a"}}"#,
        );
        assert_eq!(m.transform_symbol("BTC-USDT"), "btcusdt");
        let m = market(
            r#"{"market":"spot","symbol_transform":"reverse_pair,lower","book":{"url":"u/{symbol}","bids":"b","asks":"a"}}"#,
        );
        assert_eq!(m.transform_symbol("THB_USDT"), "usdt_thb");
        assert_eq!(m.transform_symbol("NOPAIR"), "nopair");
        let m = market(
            r#"{"market":"spot","symbol_transform":"slash_to_underscore,upper","book":{"url":"u/{symbol}","bids":"b","asks":"a"}}"#,
        );
        assert_eq!(m.transform_symbol("btc/usdt"), "BTC_USDT");
        let m = market(
            r#"{"market":"swap","symbol_transform":"lower,strip_slash","book":{"url":"u/{symbol}","bids":"b","asks":"a"}}"#,
        );
        assert_eq!(m.transform_symbol("BTC/USD-PERP"), "btcusd-perp");
        let m = market(r#"{"market":"spot","book":{"url":"u/{symbol}","bids":"b","asks":"a"}}"#);
        assert_eq!(m.transform_symbol("Keep/This"), "Keep/This");
    }

    #[test]
    fn symbols_are_percent_encoded_but_keep_the_slash() {
        assert_eq!(pct_encode("BTC/USDT"), "BTC/USDT");
        assert_eq!(pct_encode("A B&c=d"), "A%20B%26c%3Dd");
        assert_eq!(pct_encode("PERP_ETH-USDC.x~"), "PERP_ETH-USDC.x~");
    }

    #[test]
    fn capture_files_are_validated() {
        let bad = |text: &str| parse_capture_text(text).is_err();
        let ok_trades = r#""trades":{"url":"u/{symbol}","ts":"t","price":"p","size":"q"}"#;
        assert!(!bad(&format!(
            r#"{{"exchange":"x","markets":[{{"market":"spot",{ok_trades}}}]}}"#
        )));
        assert!(bad(r#"{"exchange":"","markets":[]}"#));
        assert!(bad(r#"{"exchange":"x","markets":[]}"#));
        assert!(
            bad(r#"{"exchange":"x","markets":[{"market":"spot"}]}"#),
            "neither trades nor book"
        );
        assert!(
            bad(
                r#"{"exchange":"x","markets":[{"market":"spot","trades":{"url":"u","ts":"t","price":"p","size":"q"}}]}"#
            ),
            "no symbol placeholder"
        );
        assert!(bad(&format!(
            r#"{{"exchange":"x","markets":[{{"market":"spot","symbol_transform":"lower,shout",{ok_trades}}}]}}"#
        )));
        assert!(bad(
            r#"{"exchange":"x","extra":1,"markets":[{"market":"spot","trades":{"url":"u/{symbol}","ts":"t","price":"p","size":"q"}}]}"#
        ));
        assert!(bad(
            r#"{"exchange":"x","markets":[{"market":"spot","trades":{"url":"u/{symbol}","ts":"t","price":"p","size":"q","buyer_maker_bool":true}}]}"#
        ));
        assert!(bad(
            r#"{"exchange":"x","markets":[{"market":"spot","trades":{"url":"u/{symbol}","ts":"t","price":"p","size":"q","size_unit":"contracts","contract_size":0}}]}"#
        ));
        assert!(bad(
            r#"{"exchange":"x","markets":[{"market":"spot","trades":{"url":"u/{symbol}","method":"PUT","ts":"t","price":"p","size":"q"}}]}"#
        ));
        let trades = |extra: &str| {
            format!(
                r#"{{"exchange":"x","markets":[{{"market":"swap","trades":{{"url":"u/{{symbol}}","ts":"t","price":"p","size":"q",{extra}}}}}]}}"#
            )
        };
        let book = |extra: &str| {
            format!(
                r#"{{"exchange":"x","markets":[{{"market":"swap","book":{{"url":"u/{{symbol}}","bids":"b","asks":"a",{extra}}}}}]}}"#
            )
        };
        let rule = r#""size_rules":[{"suffix":["_USD"],"size_unit":"quote","contract_size":10}]"#;
        let no_symbols = r#""size_rules":[{"size_unit":"quote"}]"#;
        let base_with_size = r#""contract_size":10"#;
        let zero_in_rule =
            r#""size_rules":[{"suffix":["_USD"],"size_unit":"quote","contract_size":0}]"#;
        for wrap in [&trades as &dyn Fn(&str) -> String, &book] {
            assert!(!bad(&wrap(rule)));
            assert!(bad(&wrap(no_symbols)), "a rule for no symbol");
            assert!(bad(&wrap(base_with_size)), "base units have no contracts");
            assert!(bad(&wrap(zero_in_rule)));
        }
        assert!(!bad(&trades(r#""id":"i","both_sides":true"#)));
        assert!(!bad(&trades(r#""side":"s","both_sides":true"#)));
        assert!(
            bad(&trades(r#""both_sides":true"#)),
            "nothing to match the rows by"
        );
        assert!(bad(&trades(r#""id":"i","side":"s","both_sides":true"#)));
        assert!(!bad(&trades(r#""only":{"path":"e","equals":["x"]}"#)));
        assert!(bad(&trades(r#""only":{"equals":["x"]}"#)), "no path");
        assert!(bad(&trades(r#""only":{"path":"e"}"#)), "no texts");
        // book: asks needed unless split_by; both together is wrong; a field split needs both tags
        assert!(bad(
            r#"{"exchange":"x","markets":[{"market":"spot","book":{"url":"u/{symbol}","bids":"b"}}]}"#
        ));
        assert!(bad(
            r#"{"exchange":"x","markets":[{"market":"spot","book":{"url":"u/{symbol}","bids":"b","asks":"a","split_by":"sign"}}]}"#
        ));
        assert!(bad(
            r#"{"exchange":"x","markets":[{"market":"spot","book":{"url":"u/{symbol}","bids":"b","split_by":"side","bid_tag":"B"}}]}"#
        ));
        assert!(!bad(
            r#"{"exchange":"x","markets":[{"market":"swap","book":{"url":"u","body":"{\"c\":\"{symbol}\"}","method":"POST","bids":"b","asks":"a"}}]}"#
        ));
    }

    #[test]
    fn builtin_captures_parse() {
        let caps = builtin_captures();
        assert!(caps.len() >= 60, "{} capture files", caps.len());
        let mut names: Vec<_> = caps.iter().map(|c| c.exchange.as_str()).collect();
        let n = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), n, "duplicate exchange in captures/");
        for (file, _) in BUILTIN_CAPTURE_FILES {
            let stem = file.trim_end_matches(".json");
            assert!(
                names.contains(&stem),
                "{file}: the exchange field must equal the file name"
            );
        }
    }

    #[test]
    fn every_capture_market_binds_to_one_ticker_entry() {
        let specs = crate::builtin_specs();
        for c in builtin_captures() {
            let ex = specs
                .iter()
                .find(|s| s.exchange == c.exchange)
                .unwrap_or_else(|| panic!("{}: no ticker spec of that exchange", c.exchange));
            for m in &c.markets {
                let n = ex.markets.iter().filter(|t| m.matches_ticker(t)).count();
                assert!(
                    n >= 1,
                    "{} {}: no ticker spec entry matches",
                    c.exchange,
                    m.market
                );
            }
        }
    }

    #[test]
    fn match_text_picks_the_right_ticker_entry() {
        let specs = crate::builtin_specs();
        let binance = specs.iter().find(|s| s.exchange == "binance").unwrap();
        let caps = builtin_captures();
        let cap = caps.iter().find(|c| c.exchange == "binance").unwrap();
        for m in &cap.markets {
            let hits: Vec<_> = binance
                .markets
                .iter()
                .filter(|t| m.matches_ticker(t))
                .collect();
            assert_eq!(
                hits.len(),
                1,
                "binance {}: one ticker entry per capture market",
                m.market
            );
        }
    }

    #[test]
    fn schema_file_is_valid_json() {
        let text = include_str!("../schemas/capture-spec.schema.json");
        let v: Value = serde_json::from_str(text).unwrap();
        assert_eq!(v["title"], "tradersdk-marketdata capture spec");
    }
}
