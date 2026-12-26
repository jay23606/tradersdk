# How an adapter is written

An adapter is one crate, `crates/tradersdk-<exchange>`, with one type that implements `tradersdk_core::exchange::Exchange`. `crates/tradersdk-bybit` is the reference: when this page and your exchange leave a question open, do what Bybit does. `crates/tradersdk-binance` shows what Bybit does not have: conditional orders that live apart from the others, exits placed after the entry, and an order book that starts with a request.

The core does the work that is the same everywhere: rounding, checks of an order, exits, closing, retries, rate limits, reconnects. The adapter translates. If you are about to round a size, sleep before a retry or generate an order id, the core has it already.

## The crate

| File | Holds |
|---|---|
| `config.rs` | `NAME` (lowercase, as in the factory), hosts of the live and the test environment |
| `api.rs` | Requests: signing, reading the envelope of an answer, codes to `ErrorKind`, pages |
| `wire.rs` | Rows of the answers as the exchange sends them, and their conversion to the types of the core |
| `trader.rs` | The type, its capabilities and order rules, `impl Exchange` |
| `history.rs` | Calls that read the past, when they need pages or windows |
| `orders.rs` | The order connection, an `OrderProtocol`, when the exchange takes orders over a WebSocket |
| `account.rs` | The private stream, an `AccountFeed` |
| `market_stream.rs` | `MarketDataStream`, the public stream |

The type has `with_config(ExchangeConfig) -> ExchangeResult<Self>` and keeps its old `new(..) -> Self`. The place for the instruments comes from the config, `config.instrument_cache(NAME)`: adapters and streams made from clones of one config then load the list once. What the adapter keeps besides the list lives in `cache.beside()`, because an adapter that finds the list loaded does not run `load_instruments`. The type implements `Exchange` and **not** `ExchangeTrader`: the core provides the old trait for it. Remove the code that this replaces; do not leave a second client beside the new one. Then add the adapter to `create_exchange` in `tradersdk-providers`, and its stream to `create_market_stream`.

## Rules

**Numbers and time.** Prices and sizes are `Decimal`, read from the text of the exchange with `num::dec` and written with `num::plain`. No `f64` on the way. Times are microseconds (`num::ms` and `num::secs` convert); never invent a time or a value the exchange did not send. A field that is absent or empty is `None`, not zero.

**Instruments.** `load_instruments` returns every active instrument of the market with its tick, step, limits and contract size. Use unified symbols: `BTC/USDT`, `BTC/USDT:USDT`, `BTC/USD:BTC`. Dated futures and options are left out. A contract that the exchange is about to delist stays in the list with `active: false`: the core then sends only orders that reduce a position in it. A row that cannot be read is skipped with a warning, so that one new listing does not stop trading. All other calls take the symbol through `self.instrument(symbol)` and send `instrument.native`. An instrument in an answer that is not in the list keeps its native name.

**Units.** The public size is in base coins, for inverse contracts in the quote currency. If the exchange counts contracts, send `order.contracts()` and convert each size that comes back with `from_contracts`: orders, positions, fills, books, trades, candles, open interest.

**Volumes and open interest are counted once.** Some exchanges add the buyer and the seller, or the longs and the shorts, on spot too. The number is then twice the real one, and nothing in the answer says so. Two checks show it. Add up the candles of 24 hours and compare them with the volume of the ticker. Look at many trades and at the open interest of many contracts, all counted in contracts: when not a single number is odd, both sides are in it.

**Ticker.**

- `open_24h`, `high_24h`, `low_24h` and the volumes cover the last 24 hours. Compare them with candles: HTX sends an open, high and low of a calendar day, and WEEX covers a longer time for some pairs. Numbers of another time are not passed on. Work them out from candles (`Candle::join`) or leave them `None`.
- When the exchange gives the change of 24 hours and not the price before it, use `Instrument::price_before`.
- `mark` and `index` of a contract are set when the exchange has them, also when this takes another request.
- `best_prices` takes one request, because a market order waits for it. An adapter whose ticker needs more than one has its own; it may leave out everything but the bid and the ask.

**Orders.**

- `order_rules()` says what the exchange takes. The core checks an order against it, rounds it and refuses what does not fit; `submit_order` gets a `PreparedOrder` and sends all of it. A field that you cannot send is an error, never left out.
- Send the client order id always. Choose the `ClientIdRule` by the documentation. `client_id: None` is for an exchange whose orders have no field for an id: the core then refuses an order that names one, `order.client_order_id` is `None`, and calls with `OrderId::Client` return `Unsupported` without a request. With a rule, `order.client_id()` is the id as text.
- A market order on spot has its unit in `order.amount`. Tell the exchange which one it is.
- `position_side` is `Some` on a hedged account only.
- `OrderRules::leverage` lists the kinds of contracts whose orders have a field for the leverage. Send `order.leverage` there; when it is `None`, send what `set_leverage` has kept or what the account has. Leave the list empty where the leverage is a setting only: the core then refuses an order that names one.
- With `attached_exits: true` take profit and stop loss travel with the order. With `false` the core places them as separate reduce-only orders after a market entry, and refuses them on a limit entry.
- `edit_order` returns an `EditAck`: the ids that name the order from now on. `EditAck::kept` is for an exchange that keeps the ids; what its answer left out is filled in with the id the order was asked for by. `EditAck::replaced` is for one that puts a new order in the place of the old one.

**Orders over a WebSocket.** When the exchange takes orders over a WebSocket, new orders, changes and cancellations go over it. REST carries them only while the connection is not open. `orders.rs` says how the exchange signs in and what a message is; `OrderSocket` of the core opens the connection in advance, keeps it alive, brings it back and matches answers with requests.

- `connect_orders` calls `OrderSocket::open`, and the capabilities list `ConnectOrders`. The connection opens with that call or with the first order, never for a program that only reads.
- Every order call asks the socket first: `match self.orders.call(build, decode).await { Some(answer) => answer, None => self.post(path, body).await }`. `None` means that the exchange has not got the request. After `Some` nothing is sent again, whatever the error says.
- One function builds the body and one table turns codes into errors, for the socket and for REST.
- `OrderProtocol::open` returns after the exchange has confirmed the sign-in. A refused key is `Authentication` there: the core then waits five minutes, because some exchanges count the attempts.
- `OrderProtocol::read` gives the id of the request that a message answers. When the exchange answers twice, first that it has the request and then what became of it, the first answer is `Incoming::Other`. When it says that it is about to stop, that is `Incoming::Leaving`. An exchange that closes connections of a certain age has `renew_after`.
- What the exchange has no message for stays on REST. Say in the documentation of the type what that is. Where the messages do not reach trigger orders, an order to cancel that the socket does not find is looked for over REST.
- An environment without such a connection, for example a demo account, does not list `ConnectOrders`.
- What became of an order comes from the private stream. Do not ask for it again and again.

**Answers to orders.** `HttpClient::send` with `Mode::Write` and `OrderSocket::call` never repeat a request and turn a lost or unreadable answer into `OutcomeUnknown` with the client id. Do not catch it. An answer that is accepted but has no order id is unknown as well; the core sees to that.

**Statuses.** Map every status of the documentation. One that is not there is `OrderStatus::Unknown` and keeps its text in `raw_status`. An order that was filled in part and then cancelled is `Cancelled` with the filled size. `Expired` is for an exchange that has its own status for an order ended by its own terms: the rest of an `IOC`, a `FOK` that does not fit.

**Errors.** The HTTP status and the code of the exchange are checked in one place, `api.rs`. Every code that the documentation lists for the calls you use gets its `ErrorKind`; the rest is `Exchange`. Keep the code (`with_code`) and the message. Pay attention to these:

- `RateLimited` with `retry_after` holds back the next requests of the same kind for that time: reads after a read, writes after a write. With HTTP 429 this goes for all clients of the host, and HTTP 418 stops reads and writes.
- `InvalidResponse` for an answer that cannot be read. Never a default: a balance that cannot be read is an error, not zero.
- `OrderNotFound` when an order to cancel is not open, `SymbolNotFound`, `InsufficientFunds`, `Authentication`, `PermissionDenied`: callers act on them.
- A setting that has the wanted value already (leverage, margin mode, position mode) is a success, also when the exchange calls it an error.

**Capabilities.** `capabilities()` lists exactly the calls that work on this market. All others return `Unsupported`, before a request is sent. Implement every call that the exchange has. `ServerTime` is one of them: leave it out where the exchange tells no time, and `ping` then reads the list of instruments. Where the time comes over a WebSocket, override `ping` with a small HTTP request. When the exchange gives a list for one symbol only (`order_history`, `fills`), the call works, and without a symbol it is `Unsupported` with that reason.

**Lists.**

- Oldest first, at most `limit` entries, as many pages as this takes.
- With `since_us`: the first `limit` entries from that moment on. Most exchanges answer with the newest entries of a period; `history_from` finds the oldest ones. In the `Part` it asks for, `complete` is `false` as soon as anything was left out, also what you cut off yourself.
- Candles go through `candles_from`. It asks only for windows that hold no more candles than an answer, and finds the first candle of a market when the start lies years before it. Every window has at least one whole second in it. Check with the live exchange what it answers to a start long before the listing: some send candles of another time.
- Measure the page size of candles live, with a start, with an end only, with neither and with a start of zero. The answers can differ: KuCoin gives 1500 candles with a start and 100 without, and MEXC ignores an end without a start. Then ask for more of the newest candles than fit on one page and look for holes, repeated candles and candles with a volume of 0. Compare the last candle of a page with the same one in the middle of a longer page: Gate sends the candle that opens exactly at the end of a contract's window without its trades.
- An interval that the exchange lacks is `Unsupported`; nothing is built from smaller candles. Find out at which hour candles of 6 hours, 12 hours, a day and a week open, and use the parameter for UTC where there is one. When two calls are joined, both must open at the same hours: the archive of BingX counts from another hour than its other call. Name an hour other than 00:00 UTC in the documentation of the crate.
- The newest candle is the one still open. Phemex and Gemini leave it out; the adapter does not make one up.
- Without `since_us`: the newest `limit` entries of the period that the exchange looks back by default.
- An order, position or fill that cannot be read is an error. A missing one is money that nobody watches.
- When a list exists by settlement coin or kind of order only, ask for each and join them.
- A row of public trades that is no trade is left out. HTX sends cancelled trades with the direction `cancel` among the others, and one such row must not make the whole answer fail.

**Packed messages.** When the exchange sends its text as gzip or deflate, give the connection `WsConfig::packed`. The messages then arrive as `Frame::Text`, on the order connection too.

**Compressed connections.** Some exchanges refuse a WebSocket without the extension `permessage-deflate`: the handshake gets HTTP 426. `WsConfig::compressed` offers it. The messages arrive unpacked, also from an exchange that does not compress. This is not the packing above: there the exchange itself packs the text into binary messages.

**Private stream.** Implement `AccountFeed` and return `run_account_feed(feed, buffer).await`. `open` connects, signs in, subscribes and **waits for the answers**: a refused key is `Authentication`, a refused subscription is `PermissionDenied`. Payments of funding and other rows that are not trades are not fills. A row that cannot be read becomes `Unreadable`; the rows after it still arrive.

**Public stream.** Keep the type and the events of `MarketDataStream`. Take depths and names from the documentation. A refused subscription is an error, a silent connection is left, and after a gap the book starts from a new snapshot. Subscribe to a symbol that does not exist on the live exchange: some accept it and stay silent, and then the adapter has to compare the symbols with a list first. The stream has `with_config` too, which refuses a test network that does not exist. A stream that needs the list keeps an adapter made from the same config, and takes each symbol through `instrument(symbol)`: a market that was listed after the list was loaded is then found.

**Secrets.** Keys come from `config.require_credentials(NAME)` and are opened with `expose()` only where a request is signed. No request, header or sign-in frame goes to the log.

## What the core does for you

- `place_order` rounds the size down and never up. Below the minimum it is an error before sending. A limit price goes to the passive side, a trigger price to the nearest tick.
- `open_position` checks the order first, then sets the leverage, and stops if that fails. On a hedged account it names the side. An adapter without `SetLeverage` says that the exchange has no such setting: the leverage is then only in the size of the order. An exchange that has the setting must have the call.
- `close_position` closes both sides of a hedged account with reduce-only orders, in parts of the largest market size. Where `OrderRules::reduce_only` is `false`, it is `Unsupported`: a plain order could open the opposite position.
- A size in coins on a spot market that buys by value only is converted at the best price. Market orders and entries take their price from `best_prices`.
- `GTX` is `PostOnly`. A trailing stop is `Unsupported`.
- The instrument list is an hour old at most. An unknown symbol is looked up again every 10 seconds at most.
- Reads are repeated twice after network errors and signed again each time. Requests of one host share the limit from `RateLimit`. An order goes ahead of the reads: it borrows from the limit when they have used it up. One `HttpClient` for an account is enough, reads need none of their own.
- After an order is answered with a limit that was reached, neither the order connection nor REST sends another one for that account until the time is over. Reads have a time of their own.

## Tests

| File | Holds |
|---|---|
| `tests/data/*.json` | Answers of the public endpoints, recorded from the live exchange and cut to one or two rows |
| `tests/common/mod.rs` | The server with instruments, ticker and clock; rows of orders, positions and fills; a check of the signature |
| `tests/adapter.rs` | A `Subject` for spot and one for contracts, and `check(&subject).await` for each |
| `tests/market_data.rs`, `trading.rs`, `account.rs` | What is special about this exchange |
| `tests/live.rs` | `live::check_public` against the real exchange, `#[ignore]`; `live::check_public_within` with `Limits::quiet()` for a market with few trades |

- Write the functions of the `Subject` that read a request (`read_order`, `signature`) from the documentation of the exchange, not from your code. Otherwise both make the same mistake.
- `Subject::socket` describes the order connection: how to read a sign-in and an order from a message, and how the exchange answers. With it the kit runs its checks of orders twice, over REST and over the WebSocket, and adds those of the connection: answers in another order than the requests, a connection lost before the answer, a refused sign-in, and reads that open no connection.
- `Subject::hedged` is an account that holds a long and a short of one market at once. It is there exactly when `OrderRules::position_side` is set. `mount` answers the request for the mode of the account, and `named` says whether an order names its position. Where it does not, the kit checks the side and `reduce_only` instead.
- A stream that needs the list of instruments has a test with `shares_instruments`: the stream and an adapter are made from clones of one config, and the list is loaded once.
- `Subject::edit` answers a change. The kit changes an order and then cancels it by the id it was given back.
- When the path of a request holds the id of an order, end the path in `*`: `/orders/*`.
- Check the signature against an example of the documentation, or a vector from the [static tests of ccxt](https://github.com/ccxt/ccxt/tree/master/ts/src/test/static) (MIT, name the source in a comment).
- Test paging with `MockHttp::on_fn` and a list longer than one page, given out as the exchange does it: its page size, order, longest period and cursor. Compare the whole result, because a gap in the middle is easy to miss. A test of the newest entries takes its times from the clock: recorded ones get too old, and the test fails some day without a change in the code.
- `MockWs::push` sends to every connection. When the exchange splits its streams between addresses, use `push_to`, and `disconnect_from` to lose one of the connections: every book has to come again as a snapshot. `MockWs::saying` closes a connection from the reply, as an exchange does after a refused sign-in.
- After an answer that a limit was reached the client holds the next requests of that kind. Test what a refusal does with another code.
- Follow live order books, one busy and one of a small coin, for ten minutes. Feed them to a `LocalBook`, as a reader does: it has to take every update. Compare them with requests. A book has to be equal to the answer with the same number. An answer between two updates proves nothing: a level can change twice in between.
- Test every point of the issues that the change closes.
- Run the live test before you open the pull request: `cargo test -p tradersdk-<exchange> --test live -- --ignored --nocapture`. Compare tick, step, contract size and volume with the site of the exchange.
- Never place an order on a real exchange from a test. No test needs a key.

## Before the pull request

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings -A dead_code
cargo test --workspace
./scripts/check_schemas.sh
cargo check -p tradersdk --no-default-features --features <exchange>
```

- All issues of one exchange go into one pull request, `Closes #N` for each.
- Raise the version of the adapter crate. Write what changes for the user under `## [Unreleased]` in `CHANGELOG.md`.
- Say in the documentation of the type what is special about the exchange: what a setting applies to, how long history is kept, what it does not tell.
- Behavior that you could not check without an account goes into the pull request as a list.
