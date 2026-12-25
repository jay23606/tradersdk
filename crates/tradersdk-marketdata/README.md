# tradersdk-marketdata

All tickers of an exchange market with ONE HTTP call, driven by declarative JSON specs. Per instrument:
symbol, last price, 24h base volume, 24h quote volume, fetch time in integer microseconds (`ts_us`).
Volumes are in coins and in the quote currency, also for inverse contracts, and `None` when the answer has none.
Built for whole-market scans (volume anomalies) over 100+ exchanges without writing an adapter each.

## Use

```rust
let client = tradersdk_marketdata::default_client(std::time::Duration::from_secs(15))?;
for ex in tradersdk_marketdata::builtin_specs() {
    for m in &ex.markets {
        let tickers = tradersdk_marketdata::fetch_all_tickers(&client, &ex.exchange, m).await?;
    }
}
```

* `parse_tickers(spec, exchange, body, ts_us)` is pure (bytes in, `(Vec<Ticker>, skipped_rows)` out).
* `fetch_market` is the same call with `skipped_rows` and `latency_us`.
* `Ticker::quote_derived` is true when the exchange gives no turnover: `quote_vol` is then `base_vol * last` and moves with
  the price alone, without trades.
* `builtin_specs()` embeds `specs/*.json` at compile time (`build.rs`); `load_specs_dir(path)` reads a folder.
* Probe every spec from this machine: `cargo run --release -p tradersdk-marketdata --example probe`
  (options: `--dir <specs dir>`, exchange names as filters).

## Spec file (one per exchange, schema: `schemas/market-spec.schema.json`)

```json
{ "exchange": "bybit", "cmc": "bybit",
  "markets": [ {
    "market": "swap", "url": "https://api.bybit.com/v5/market/tickers?category=linear",
    "root": "result.list", "shape": "objects",
    "symbol": "symbol", "last": "lastPrice", "base_vol": "volume24h", "quote_vol": "turnover24h",
    "poll_s": 30 } ] }
```

| field | meaning |
|---|---|
| `market` | `spot` or `swap` |
| `url`, `method`, `body`, `headers` | the call; `method` default `GET`; `body` is a JSON string (POST) |
| `root` | dot path to the rows; default: the whole document |
| `shape` | `objects` array of objects; `map` object, key = symbol (path `$key`), non-object entries ignored; `arrays` array of arrays (paths are column indexes, "7"); `hl_ctx` Hyperliquid `metaAndAssetCtxs` (symbol read from `universe[i]`, numbers from `ctx[i]`) |
| `symbol`, `last` | paths; a row without a readable value is skipped and counted (`skipped_rows`) |
| `base_vol`, `quote_vol` | optional paths, in coins and in the quote currency of the row. Only one given: the other is derived with `last` (`quote = base * last`, `base = quote / last`). Leave out a field in contracts, or in USD for every pair |
| `inverse` | other volume paths for the inverse contracts of a mixed list: `{"when": {"suffix": ["_USD"]}, "base_vol": "amount24"}`. The path that is left out is derived |
| `counted_twice` | `true` when the exchange counts every trade for its buyer and for its seller, so its volume is twice the sum of the trades. Both volumes are halved, those of `inverse` too |
| `volume_since_utc_hour` | set when the volumes do not cover the last 24 hours but the time since this hour of the day in UTC, 0 to 23. They fall to zero then, so leave them out of a comparison with other exchanges. Deepcoin: 16 |
| `only` | the rows to keep when the list also holds other instruments: `{"path": "contract_type", "equals": ["perpetual_futures"]}`. The rest is left out and not counted in `skipped_rows` |
| `except` | the rows to leave out, of those that `only` keeps: test pairs, or perpetuals in a spot list, `{"suffix": ["_PERP"]}`. Not counted either |
| `poll_s` | suggested polling period, default 30 |
| `note` | free text (quirks, blocks); also allowed at exchange level |

`inverse.when`, `only` and `except` take a `path` (default: the symbol) and lists of texts `equals`, `prefix`, `suffix` and `contains`; one match is enough.
When an exchange has one list for spot and perpetuals, the file has two entries with the same `url`. Each entry is a request of its own.
Paths are dot-separated; a numeric segment indexes an array (`c.0`). Numbers may be JSON numbers or numeric
strings. An answer with no readable row is an error (the spec does not match the API).

Adding an exchange: write `specs/<exchange>.json`, curl the URL, check the paths, run the probe.
Check too that the volume counts a trade once: in a quiet market the trades of the last 24 hours must add up to `base_vol`. When they add up to half of it, set `counted_twice`. When the volume is that of the hourly candles since a fixed hour, set `volume_since_utc_hour`.
Out of scope on purpose: endpoints that need a signature, two calls (list plus prices) or a login.


## Capture: recent trades and order book of one instrument (stage 2)

After a ticker scan flags an instrument, a collector grabs its recent TRADES and its ORDER BOOK over public REST,
about once per second for a few minutes. Same idea as the ticker specs: one JSON file per exchange, one generic
fetcher, no adapter code. Schema: `schemas/capture-spec.schema.json`; files: `captures/<exchange>.json`.

```rust
let client = tradersdk_marketdata::default_client(std::time::Duration::from_secs(10))?;
let caps = tradersdk_marketdata::builtin_captures();
let bybit = caps.iter().find(|c| c.exchange == "bybit").unwrap();
let swap = bybit.markets.iter().find(|m| m.market == MarketKind::Swap).unwrap();
// the symbol is the string the ticker spec returned for that instrument
let t = tradersdk_marketdata::fetch_trades(&client, swap, "BTCUSDT").await?;   // t.trades: oldest first
let b = tradersdk_marketdata::fetch_book(&client, swap, "BTCUSDT").await?;     // b.book.bids / asks: best first
```

* `Trade { id: String, ts_us: i64, price: f64, size: f64, side: Side }` and `Book { ts_us, bids: Vec<(f64, f64)>, asks }`.
  Time is integer microseconds. `Book::ts_us` is the exchange time when the endpoint has one, else the fetch time.
* `parse_trades(spec, symbol, body)` and `parse_book(spec, symbol, body, now_us)` are pure and unit tested on embedded fixtures.
  `fetch_trades` / `fetch_book` add the HTTP call, `latency_us`, `size_unit` and (trades) `skipped_rows`.
* `builtin_captures()` embeds `captures/*.json` at compile time (rebuild after editing one); `load_captures_dir(path)` reads a folder.
* `CaptureMarket::matches_ticker(&MarketSpec)` tells which ticker spec entry a capture market belongs to
  (same market kind, plus `match.ticker_url_contains` when an exchange has several entries of one kind).

Meaning of the output, the same for every exchange:

* **Side** is the TAKER (aggressor) side: `buy` hit the asks, `sell` hit the bids. `side_map` maps the exchange value,
  `buyer_maker_bool` handles a Binance-style isBuyerMaker bool (true = the taker sold), `side_from_size_sign` a signed size.
  An unreadable side is `Unknown` (never guessed). `both_sides` is for an exchange that lists every trade twice, as a buy and as a sell:
  one row is kept, its side is `Unknown`. The two rows are found by `id` (Deepcoin), or by time, price and size when there is no id (GMO Coin).
  When the rows say which one is the taker, `only` keeps that one, and the side is known (Pacifica). Maker-side fields (Bitso, Coinone) are flipped in the map.
* **Size** is base units, in trades and in book levels. `size_unit: quote` is divided by the price; with a `contract_size` the size is
  first multiplied by it (an inverse contract of 100 USD). `size_unit: contracts` is multiplied by `contract_size` when the spec has one;
  otherwise the size is kept and `size_unit` of the result (`TradesFetched`, `BookFetched`) is `Contracts`: the caller must flag it and never
  mix it with coins. `size_rules` give some symbols another unit, for inverse contracts next to linear ones. Trades and book of one
  contract can differ in unit (HTX, Deepcoin).
* **Order** is fixed: trades oldest first, bids highest first, asks lowest first; levels with a size of 0 or less are dropped.
* **Limit** (field `limit`) is how many rows the endpoint gives per call; a busy pair can trade more than that between two calls,
  so the collector must dedupe on `id` (or on time, price, size when the endpoint has no id) and treat a full page as a possible gap.

### Capture file

```json
{ "exchange": "binance",
  "markets": [ {
    "market": "spot",
    "trades": { "url": "https://api.binance.com/api/v3/trades?symbol={symbol}&limit=1000",
                "shape": "objects", "id": "id", "ts": "time", "ts_unit": "ms", "price": "price", "size": "qty",
                "side": "isBuyerMaker", "buyer_maker_bool": true, "limit": 1000 },
    "book":   { "url": "https://api.binance.com/api/v3/depth?symbol={symbol}&limit=100",
                "bids": "bids", "asks": "asks", "level_shape": "arrays", "limit": 100 } } ] }
```

| field | meaning |
|---|---|
| `market` | `spot` or `swap`; at least one of `trades` and `book` must be given (some venues have only one side) |
| `match.ticker_url_contains` | binds the entry to one ticker spec entry when an exchange has several of one kind |
| `symbol_transform` | comma separated steps on the ticker symbol before it goes into `{symbol}`: `lower`, `upper`, `strip_separators`, `dash_to_underscore`, `underscore_to_dash`, `slash_to_underscore`, `strip_slash`, `reverse_pair` (THB_USDT becomes USDT_THB). Keep it tiny |
| `trades.url`, `method`, `body`, `headers` | the call; `{symbol}` is percent-encoded in the URL (the slash stays) and raw in body and headers; POST allowed (Hyperliquid) |
| `trades.root`, `shape` | rows path; `objects` / `arrays` (column indexes) / `map` (entry key via `$key`). A path segment `*` takes the first array or object entry (a key that changes per request, Kraken) |
| `trades.flatten` | root rows are groups (HTX): path to the real trades inside each |
| `id`, `ts`, `price`, `size` | field paths; `id` optional |
| `ts_unit` | `s`, `ms`, `us`, `ns`, `iso` (default `ms`); `iso` takes T or a space, up to 9 fraction digits, Z or an offset, or no zone (then `ts_utc_offset_s`, for example 28800) |
| `size_unit`, `contract_size`, `size_rules` | see Size above; the same three fields exist in `book`. A rule has `equals`, `prefix` or `suffix` lists for the ticker symbol, a `size_unit` and an optional `contract_size`; the first match wins: `{"suffix": ["-USD-SWAP"], "size_unit": "quote", "contract_size": 10}` |
| `side`, `side_map`, `buyer_maker_bool`, `side_from_size_sign`, `both_sides` | see Side above; a map key matches numbers and bools as text ("1", "true"). `both_sides` needs either `id` or a side |
| `trades.counted_twice` | `true` when the size of a row counts the buyer and the seller. The size is halved |
| `trades.only` | the rows to read when the answer also holds others: `{"path": "event_type", "equals": ["fulfill_taker"]}`. The `path` is required |
| `book.root`, `bids`, `asks` | the side arrays |
| `book.level_shape` | `arrays` ([price, size, ...]; `price`, `size` are indexes, default "0" and "1"), `objects` (keys), `flat` ([p1, s1, p2, s2, ...]) |
| `book.bid_price`, `bid_size`, `ask_price`, `ask_size` | rows that carry both sides (Upbit, Bithumb) |
| `book.split_by` | one mixed array instead of `asks`: `sign` (positive size = bid, Bitfinex) or a side field compared with `bid_tag` / `ask_tag` (bools as "true"/"false", Azbit) |
| `book.ts`, `ts_unit` | book time path; absent: the fetch time |
| `limit`, `note` | endpoint row cap; free text (quirks, one-sided venues, why a field is chosen) |

Adding an exchange: write `captures/<exchange>.json`, curl both URLs for a liquid symbol, check the paths against the answers, rebuild,
run the probe. `cargo test` checks that every capture file parses, that its name is the exchange, and that every capture market has a matching
ticker spec entry.

### Probe

```
cargo run --release -p tradersdk-marketdata --example capture_probe [-- [--symbol exchange[:market]=SYMBOL ...] [--dir captures_dir] [--specs specs_dir] [exchange ...]]
```

For every capture market it takes the symbol with the highest 24h quote volume from the matching ticker spec entry, fetches trades and book once and prints one line:

```
exchange market symbol trades=N newest_age_s=.. price_vs_last_bps=.. unit=.. med_notional=.. book bids=N asks=N spread_bps=.. book_unit=.. top_notional=.. latency_ms=T/B OK
```

`OK` needs non-empty trades, the newest trade price within 5% of the ticker last price, and a non-empty, uncrossed book. A venue with one spec ends in
`OK_TRADES_ONLY` or `OK_BOOK_ONLY`; anything else ends in `FAIL(reasons)`. `unit=contracts` (trades) and `book_unit=contracts` mark sizes in contracts without a known contract size.
`med_notional` is the median value of a trade and `top_notional` the value of the best bid, in the quote currency: a check of the unit.
`--symbol` replaces the top-volume symbol for a venue (a dead or illiquid top pair, for example `--symbol btcturk=ETH_USDT`); the symbol must be in the ticker list.
