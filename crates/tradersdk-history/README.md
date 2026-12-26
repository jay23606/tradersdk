# tradersdk-history

Historical public trades from exchange REST APIs, as a library and a CLI. Built for backtests that need the tape of a few minutes around an event (a listing, a delisting) on venues that keep trade history.

Time is integer microseconds (`ts_us`). Quantity is in coins: OKX swap contracts are multiplied by `ctVal`, Gate futures contracts by `quanto_multiplier`.

| Venue | Market | Reach | Page |
|---|---|---|---|
| `binance_spot` | BASEUSDT | about 2 years | 1000, by aggregate id |
| `okx_spot` | BASE-USDT | 3 months | 100, by time then trade id |
| `okx_swap` | BASE-USDT-SWAP | 3 months | 100, by time then trade id |
| `bitget_spot` | BASEUSDT | 90 days | 1000, by trade id |
| `bitget_futures` | BASEUSDT (USDT-FUTURES) | 90 days | 1000, by trade id |
| `gate_spot` | BASE_USDT | 30 days | 1000, by page number |
| `gate_futures` | BASE_USDT (USDT-margined) | 180 days | 1000, by offset |
| `kraken_spot` | BASEUSD, then BASEUSDT | full history | 500, forward |
| `bitfinex_spot` | tBASEUSD, then tBASEUST | full history | 5000, forward |

Bybit, KuCoin and HTX: no public trade history over REST was found, so they are not here.

MEXC spot is not here either. It serves about one day of trades (checked 2026-12-26: 24 hours back works, 30 hours back is empty), without trade ids and with times in whole seconds. Trades of one second could not be put in order, and a repeated trade could not be told from a second one.

## How it reads

- Requests are paced per venue (Binance, OKX, Bitget, Gate 120 ms; Kraken 1.1 s; Bitfinex 2.1 s) and retried after a rate limit, a 5xx or a network error (2 s, 5 s, 15 s). A longer `Retry-After` from the venue is respected, by later calls too; when it is over 2 minutes, calls return a rate limit error at once instead of waiting. An HTTP 418 from Binance stops the run.
- A window older than the venue keeps is refused without a request (`out_of_range`).
- OKX, Bitget and Gate windows are read in chunks, oldest first. A chunk is as long as about three pages of trades; a quiet market takes one request (Bitget: one per 7 days, the longest range it accepts). When the request cap (`--max-requests`, default 60) runs out, the partial chunk is dropped: the tape is gap-free from the start of the window up to `complete_to_us`, and `truncated` is set.
- A trade that cannot be read is a `decode` error, not a silent gap in the tape.
- Each venue's market list is read once per run; a base the venue does not list is answered `no_symbol` without a trades request. Delisted markets that still serve trades stay in these lists (Binance keeps them, OKX and Bitget drop both). Gate's lists are long and are not read: its first answer says that a market does not exist. `TRADERSDK_HISTORY_MARKET_LISTS=0` turns the lists off. A market a venue does not have is remembered for the rest of the run.
- Gate futures keep the trades of a delisted contract (checked with contracts that were delisted a day before). A spot pair is gone as soon as Gate delists the coin.
- The trade ids of a Gate futures contract have rare gaps (7 of 44,851 in a fast market). Gate does not return these trades for any request.
- Gate futures answers are not compressed: a full page is up to 130 KB. The other venues stay near 20 KB per page.
- Kraken gets a new connection per request with 500-trade pages (about 9 KB gzip): some networks freeze a TLS connection to api.kraken.com after about 20 KB.

## CLI

```
tradersdk-history venues
tradersdk-history trades --venue binance_spot --base ETH --from-us F --to-us T [--max-requests N]
tradersdk-history batch --out-dir DIR [--max-requests N] < jobs.ndjson
```

`trades` prints one trade per line: `{"ts_us":..,"price":..,"qty":..,"side":"buy","id":".."}`.

`batch` reads one job per line and tries its venues in order. The first tape with a trade within `near_tol_us` of every moment in `near_us` wins; it is written to `DIR/<id>.ndjson` and one result line is printed:

```
{"id":"123","base":"ETH","from_us":F,"to_us":T,"venues":["binance_spot","okx_swap"],"near_us":[E,X],"near_tol_us":60000000}
{"id":"123","found":true,"venue":"binance_spot","symbol":"ETHUSDT","count":812,"truncated":false,"file":"DIR/123.ndjson","final_miss":false,"attempts":[...]}
```

`final_miss` is true when every venue answered no market, no trades, no trades near the moments or out of reach: a retry will not change it. Errors are not final. An attempt with the status `truncated` is not final either: the request cap ended the read before one of the moments. Retry it with a larger `--max-requests` or a shorter window. Exit code 2 means a venue banned the client.

`TRADERSDK_HISTORY_DEBUG=1` prints each request URL on stderr.

## Build for a Linux server

```
cargo zigbuild --release --target x86_64-unknown-linux-musl -p tradersdk-history
```

A static binary with rustls, no OpenSSL.
