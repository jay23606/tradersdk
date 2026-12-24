//! Probes every capture spec: for each capture market takes the symbol with the highest 24h quote volume
//! from the matching ticker spec entry, fetches its recent trades and order book once and prints one line.
//!
//! cargo run --release -p tradersdk-marketdata --example capture_probe [-- [--dir captures_dir] [--specs specs_dir] [--symbol exchange[:market]=SYMBOL ...] [exchange ...]]
//!
//! --symbol replaces the top-volume symbol for that exchange (and market), for a dead or illiquid top; the
//! symbol must be in the ticker list (it supplies the last price used for the sanity checks).
//!
//! Line: exchange market symbol trades=N newest_age_s=.. price_vs_last_bps=.. unit=.. med_notional=.. twins=N% book bids=N asks=N spread_bps=.. book_unit=.. top_notional=.. latency_ms=T/B OK
//!
//! OK means: trades non-empty AND the newest trade price within 5% of the ticker last price, AND the book is
//! not empty and not crossed. A market with only one of the two specs ends in OK_TRADES_ONLY or OK_BOOK_ONLY.
//! Otherwise the line ends in FAIL(reasons). med_notional is the median price*size of the returned trades
//! and top_notional price*size of the best bid (a size sanity check: a value near 1 or 1e9 for a liquid pair
//! hints at a wrong size field or unit). twins is the share of trades with an equal time, price and size on the other
//! side: near 100% means that the exchange lists every trade twice and the spec needs both_sides or only.

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tradersdk_marketdata::{
    builtin_captures, builtin_specs, default_client, fetch_book, fetch_market, fetch_trades,
    load_captures_dir, load_specs_dir, CaptureMarket, Error, ExchangeSpec, Side, Ticker, Trade,
};

const MAX_PRICE_DEV_BPS: f64 = 500.0;

fn short(e: &Error) -> String {
    let s = match e {
        Error::Http(re) if re.is_timeout() => "timeout".to_string(),
        Error::Http(re) if re.is_connect() => format!("connect: {}", re),
        other => other.to_string(),
    };
    s.replace(['\n', '\r'], " ").chars().take(140).collect()
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// Percent of trades that have a trade of the same time, price and size on the other side.
fn twins(trades: &[Trade]) -> f64 {
    let mut groups: HashMap<(i64, u64, u64), [usize; 2]> = HashMap::new();
    for t in trades {
        let g = groups
            .entry((t.ts_us, t.price.to_bits(), t.size.to_bits()))
            .or_default();
        match t.side {
            Side::Buy => g[0] += 1,
            Side::Sell => g[1] += 1,
            Side::Unknown => {}
        }
    }
    let pairs: usize = groups.values().map(|g| g[0].min(g[1])).sum();
    200.0 * pairs as f64 / trades.len().max(1) as f64
}

struct Job {
    exchange: String,
    market: CaptureMarket,
    ticker_key: Option<(String, usize)>,
}

#[tokio::main]
async fn main() {
    let (mut cap_dir, mut spec_dir): (Option<String>, Option<String>) = (None, None);
    let mut only: Vec<String> = Vec::new();
    // --symbol exchange=SYMBOL or exchange:market=SYMBOL replaces the top-volume symbol (for dead or illiquid tops)
    let mut forced: Vec<(String, Option<String>, String)> = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--dir" => cap_dir = args.next(),
            "--specs" => spec_dir = args.next(),
            "--symbol" => {
                if let Some((k, sym)) = args.next().as_deref().and_then(|v| v.split_once('=')) {
                    let (ex, mk) = match k.split_once(':') {
                        Some((e, m)) => (e.to_string(), Some(m.to_string())),
                        None => (k.to_string(), None),
                    };
                    forced.push((ex, mk, sym.to_string()));
                }
            }
            _ => only.push(a),
        }
    }
    let caps = match cap_dir {
        Some(d) => load_captures_dir(&d).unwrap_or_else(|e| {
            eprintln!("cannot load {d}: {e}");
            std::process::exit(2)
        }),
        None => builtin_captures(),
    };
    let specs: Vec<ExchangeSpec> = match spec_dir {
        Some(d) => load_specs_dir(&d).unwrap_or_else(|e| {
            eprintln!("cannot load {d}: {e}");
            std::process::exit(2)
        }),
        None => builtin_specs(),
    };
    let client = default_client(Duration::from_secs(20)).expect("client");

    // Pair each capture market with its ticker spec entry (exchange name, market index).
    let mut jobs: Vec<Job> = Vec::new();
    for c in caps
        .into_iter()
        .filter(|c| only.is_empty() || only.contains(&c.exchange))
    {
        let ex = specs.iter().find(|s| s.exchange == c.exchange);
        for m in c.markets {
            let ticker_key = ex.and_then(|e| {
                e.markets
                    .iter()
                    .position(|t| m.matches_ticker(t))
                    .map(|i| (e.exchange.clone(), i))
            });
            jobs.push(Job {
                exchange: c.exchange.clone(),
                market: m,
                ticker_key,
            });
        }
    }

    // Phase 1: each needed ticker entry once.
    let mut set = tokio::task::JoinSet::new();
    let mut seen: HashMap<(String, usize), ()> = HashMap::new();
    for j in &jobs {
        if let Some(k) = &j.ticker_key {
            if seen.insert(k.clone(), ()).is_none() {
                let spec = specs
                    .iter()
                    .find(|s| s.exchange == k.0)
                    .map(|s| s.markets[k.1].clone())
                    .expect("ticker spec");
                let (client, key) = (client.clone(), k.clone());
                set.spawn(async move {
                    let r = fetch_market(&client, &key.0, &spec).await;
                    (key, r.map(|f| f.tickers).map_err(|e| short(&e)))
                });
            }
        }
    }
    let mut tickers: HashMap<(String, usize), Result<Vec<Ticker>, String>> = HashMap::new();
    while let Some(j) = set.join_next().await {
        let (k, r) = j.expect("task");
        tickers.insert(k, r);
    }

    // Phase 2: trades and book of the top symbol, one task per capture market.
    let mut set = tokio::task::JoinSet::new();
    for j in jobs {
        let force = forced
            .iter()
            .find(|(e, m, _)| {
                *e == j.exchange && m.as_deref().is_none_or(|m| m == j.market.market.as_str())
            })
            .map(|f| f.2.clone());
        let top = match &j.ticker_key {
            None => Err("no matching ticker spec entry".to_string()),
            Some(k) => match tickers.get(k) {
                Some(Ok(t)) => match &force {
                    Some(sym) => t
                        .iter()
                        .find(|x| x.symbol == *sym && x.last > 0.0)
                        .cloned()
                        .ok_or_else(|| format!("forced symbol {sym} not in the ticker list")),
                    None => t
                        .iter()
                        .filter(|x| x.last > 0.0)
                        .max_by(|a, b| {
                            let quote = |t: &Ticker| t.quote_vol.unwrap_or(0.0);
                            quote(a).total_cmp(&quote(b))
                        })
                        .cloned()
                        .ok_or_else(|| "ticker list empty".to_string()),
                },
                Some(Err(e)) => Err(format!("ticker fetch: {e}")),
                None => Err("ticker missing".to_string()),
            },
        };
        let client = client.clone();
        set.spawn(async move {
            let head = format!("{} {}", j.exchange, j.market.market);
            let t = match top {
                Ok(t) => t,
                Err(e) => return (head.clone(), format!("{head} - FAIL({e})"), false),
            };
            let mut line = format!("{head} {}", t.symbol);
            let mut fails: Vec<String> = Vec::new();
            let (mut trades_ok, mut book_ok) = (None, None);
            let mut lat = (String::from("-"), String::from("-"));

            if j.market.trades.is_some() {
                match fetch_trades(&client, &j.market, &t.symbol).await {
                    Ok(f) => {
                        lat.0 = (f.latency_us / 1000).to_string();
                        let n = f.trades.len();
                        line.push_str(&format!(" trades={n}"));
                        match f.trades.last() {
                            Some(newest) => {
                                let age = (now_us() - newest.ts_us) as f64 / 1e6;
                                let dev = (newest.price - t.last).abs() / t.last * 1e4;
                                let mut notional: Vec<f64> =
                                    f.trades.iter().map(|x| x.price * x.size).collect();
                                notional.sort_by(|a, b| a.total_cmp(b));
                                line.push_str(&format!(
                                    " newest_age_s={age:.1} price_vs_last_bps={dev:.1} unit={} med_notional={:.2} twins={:.0}%",
                                    f.size_unit.as_str(),
                                    notional[notional.len() / 2],
                                    twins(&f.trades)
                                ));
                                let ok = dev <= MAX_PRICE_DEV_BPS;
                                if !ok {
                                    fails.push(format!("trade price {dev:.0} bps from last"));
                                }
                                trades_ok = Some(ok);
                            }
                            None => {
                                fails.push("no trades".into());
                                trades_ok = Some(false);
                            }
                        }
                    }
                    Err(e) => {
                        line.push_str(" trades=ERR");
                        fails.push(format!("trades: {}", short(&e)));
                        trades_ok = Some(false);
                    }
                }
            } else {
                line.push_str(" trades=n/a");
            }

            if j.market.book.is_some() {
                match fetch_book(&client, &j.market, &t.symbol).await {
                    Ok(f) => {
                        lat.1 = (f.latency_us / 1000).to_string();
                        let b = &f.book;
                        let spread = b
                            .spread_bps()
                            .map(|s| format!("{s:.2}"))
                            .unwrap_or_else(|| "-".into());
                        line.push_str(&format!(
                            " book bids={} asks={} spread_bps={spread} book_unit={} top_notional={:.2}",
                            b.bids.len(),
                            b.asks.len(),
                            f.size_unit.as_str(),
                            b.bids.first().map_or(0.0, |l| l.0 * l.1)
                        ));
                        let mut ok = !b.bids.is_empty() && !b.asks.is_empty() && !b.is_crossed();
                        if b.bids.is_empty() || b.asks.is_empty() {
                            fails.push("book side empty".into());
                        } else if b.is_crossed() {
                            fails.push("book crossed".into());
                        } else if let Some(mid) = b.best_bid().zip(b.best_ask()).map(|(x, y)| (x + y) / 2.0) {
                            let dev = (mid - t.last).abs() / t.last * 1e4;
                            if dev > MAX_PRICE_DEV_BPS {
                                ok = false;
                                fails.push(format!("book mid {dev:.0} bps from last"));
                            }
                        }
                        book_ok = Some(ok);
                    }
                    Err(e) => {
                        line.push_str(" book ERR");
                        fails.push(format!("book: {}", short(&e)));
                        book_ok = Some(false);
                    }
                }
            } else {
                line.push_str(" book n/a");
            }
            line.push_str(&format!(" latency_ms={}/{}", lat.0, lat.1));

            let verdict = match (trades_ok, book_ok) {
                (Some(true), Some(true)) => "OK".to_string(),
                (Some(true), None) => "OK_TRADES_ONLY".to_string(),
                (None, Some(true)) => "OK_BOOK_ONLY".to_string(),
                _ => format!("FAIL({})", fails.join("; ")),
            };
            let good = verdict.starts_with("OK");
            line.push_str(&format!(" {verdict}"));
            (head, line, good)
        });
    }

    let mut lines: Vec<(String, String)> = Vec::new();
    let (mut ok, mut bad) = (0usize, 0usize);
    while let Some(j) = set.join_next().await {
        let (head, line, good) = j.expect("task");
        if good {
            ok += 1
        } else {
            bad += 1
        }
        lines.push((head, line));
    }
    lines.sort();
    for (_, l) in &lines {
        println!("{l}");
    }
    eprintln!("ok={ok} fail={bad}");
}
