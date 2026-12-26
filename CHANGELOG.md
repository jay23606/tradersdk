# Changelog

All notable changes to TraderSDK. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions: [SemVer](https://semver.org/), single source `Cargo.toml` of the `tradersdk` package.

## [Unreleased]

## [0.13.0] - 2026-12-26
`tradersdk-history`, the tool that reads past public trades for backtests, now reads Gate too: 30 days of spot and 180 days of USDT-margined futures.

Code that matches on every `Venue` of `tradersdk-history` needs the two new ones.

New crate versions: history 0.3.0.
### Added
- `tradersdk-history`: the venues `gate_spot` and `gate_futures`. Quantities of futures are in coins, decimal contract sizes included. The trades of a delisted futures contract can still be read; those of a delisted spot pair are gone at once. (#170)
### Fixed
- `tradersdk-history`: the README said that Gate and MEXC have no trade history over REST. Both have. MEXC spot is still not offered: it keeps about one day, without trade ids and with times in whole seconds, so its trades cannot be put in order. Found and corrected by jay23606. (#170, #174)

## [0.12.0] - 2026-12-25
An order can carry its own leverage on the exchanges that take one with each order: Bitfinex, KuCoin on isolated margin and HTX on coin-margined contracts. Before, a value set with `set_leverage` on Bitfinex and KuCoin was lost when your program restarted, and the next order went out with 10x on Bitfinex and 1x on KuCoin. Orders on KuCoin can also name your broker account.

Code that builds an `OrderRequest`, a `PreparedOrder` or an `OrderRules` field by field needs the new field `leverage`.

New crate versions: core 0.11.0, bitfinex 0.3.0, htx 0.3.0, kucoin 0.4.0, testkit 0.3.3.
### Added
- `OrderRequest::leverage`. `OrderRules::leverage` lists the kinds of contracts whose orders take it. Everywhere else such an order is refused before it is sent, because there the leverage is a setting: use `set_leverage`. KuCoin on cross margin refuses it for the same reason. (#241)
- KuCoin: `ExchangeConfig::partner` names your broker account, and KuCoin counts the orders for it. Every signed request and the order WebSocket carry it. KuCoin does not document the signature for the WebSocket, so the one of the HTTP API is sent there. This is not verified with a real broker account. (#242)
- For authors of adapters: the test kit checks that an order with a leverage is refused where the rules do not allow one. (#241)

## [0.11.1] - 2026-12-25
Orders on MEXC futures did not work in 0.10.0 and 0.11.0: MEXC refused every order, cancellation and change of leverage. If you trade there, update. Spot and reading an account were not affected.

New crate versions: core 0.10.1, testkit 0.3.2.
### Fixed
- MEXC: placing and cancelling futures orders and setting the leverage failed with "Not Found". The request had the header `Content-Type` twice, and MEXC refuses that. Ourbit got the same request, and it is fixed there too. (#239)
- For authors of adapters: `ApiRequest::header` replaces a header of the same name instead of adding a second one, and the mock exchange of the test kit refuses a request with a repeated header. (#239)

## [0.11.0] - 2026-12-25
One call, `create_market_stream`, now gives the live trades and order books of any exchange by its name. The client keeps to the rate limit of an exchange after a pause too. Before, it could go over the limit, and Bitfinex blocked the address for it. Faults in the market data of Gate, HTX and WEEX are fixed.

Before this release every exchange was compared with itself on live public data: the clock, the volume and the range of the day, candles of every interval and trades. Orders and account events are still tested against a local server only.

Code that calls `test_ws_orderbook`, `test_ws_trades` or `test_ws_ticker`, or that builds a `MarketSpec` of `tradersdk-marketdata` by hand, needs a change.

New crate versions: core 0.10.0, bingx 0.2.1, bitfinex 0.2.1, bitget 0.3.1, bybit 0.3.1, cryptocom 0.1.1, deribit 0.2.1, gate 0.3.1, gemini 0.1.1, htx 0.2.1, kraken 0.2.1, lbank 0.2.1, weex 0.2.1, whitebit 0.1.1, marketdata 0.4.0, providers 0.4.1, testkit 0.3.1.
### Added
- `create_market_stream` makes the stream of live trades and order books of any exchange by its name, as `create_exchange` does for the exchange itself. (#230)
- `MarketStreamService::with_config` of Bybit, BingX, Bitfinex, Bitget, Crypto.com, Deribit, Gemini, Kraken, LBank, WEEX and WhiteBIT. The stream of every exchange can now be made from an `ExchangeConfig`. (#230)
- `tradersdk-marketdata`: a spec says with `volume_since_utc_hour` that the volumes of an exchange do not cover the last 24 hours but the time since a fixed hour. Deepcoin counts from 16:00 UTC, so leave its volume out of a comparison with other exchanges. (#220)
- For authors of adapters: a check that reads the first book of every stream from the real exchanges, `cargo test -p tradersdk-providers --features full --test live_streams -- --ignored --nocapture`. (#230)
- For authors of adapters: `live::check_public` of the test kit also checks the clock, the volume and the range of the day against the candles, the pages of candles and trades, and every interval of candles. `check_public_within` takes the `Limits` for a quiet market. (#229)
### Changed
- `tradersdk-api`: `test_ws_orderbook` and `test_ws_trades` read the first book and the first trade of the live stream. Before, they failed on every exchange. (#230)
- `tradersdk-api`: the time of a test is `duration_us`, in microseconds, instead of `duration_ms`. (#230)
### Removed
- `ExchangeTrader::test_ws_orderbook`, `test_ws_trades` and `test_ws_ticker`, the model `WsTestResult` with its JSON schema, and the test `test_ws_ticker` of `tradersdk-api`. They worked on no exchange. Use `create_market_stream`. (#230)
### Fixed
- After a pause, reads could send almost twice the rate limit of an exchange within one period. Bitfinex then blocked the address for minutes. Now no period has more reads than the limit, and a read waits for its turn up to 10 seconds instead of 2. If it would take longer, the error is `RateLimited` with the time to wait. (#235)
- Gate: the volume of coin-margined perpetuals in a ticker was twice too high. (#233)
- HTX: candles of perpetuals since a moment long before the listing took hundreds of requests and could end in a rate limit. (#232)
- WEEX: a ticker had a time up to 15 minutes old. It has none now, because WEEX does not send the time of a ticker. (#234)

## [0.10.0] - 2026-12-25
Every exchange has the `Exchange` interface now, 24 in all. Six are new: Upbit, WhiteBIT, Bithumb, Crypto.com, Gemini and bitFlyer. BitMart is gone, because the exchange has closed. Where an exchange takes orders over a WebSocket, they go over it, on a connection that is opened before the first order.

If you trade on LBank, update before January 1, 2027: on that day it switches off the API that older versions use. Orders on USDT perpetuals of HTX already need this version.

Orders and account events are tested against a local server and have not run on a real account yet, so begin on a test network or with the smallest size. Public data and live streams are checked on the real exchanges. Code that uses `create_trader` keeps working, with the changes under Changed and Removed.

New crate versions: core 0.9.0, binance 0.3.0, bingx 0.2.0, bitfinex 0.2.0, bitget 0.3.0, bitflyer 0.1.0, bithumb 0.1.0, bybit 0.3.0, cryptocom 0.1.0, deribit 0.2.0, gate 0.3.0, gemini 0.1.0, htx 0.2.0, hyperliquid 0.2.0, kraken 0.2.0, kucoin 0.3.0, lbank 0.2.0, mexc 0.2.0, okx 0.3.0, ourbit 0.2.0, phemex 0.2.0, upbit 0.1.0, weex 0.2.0, whitebit 0.1.0, xt 0.2.0, marketdata 0.3.0, providers 0.4.0, testkit 0.3.0, trading 0.4.0, warming 0.3.0.
### Added
- Binance, Bitfinex, Bitget, Bybit, Crypto.com, Deribit, Gate, Gemini, HTX, Hyperliquid, Kraken, KuCoin, OKX and WhiteBIT: orders, changes and cancellations go over the WebSocket of the exchange. `Exchange::connect_orders` opens the connection in advance; it stays open and comes back by itself. While it is closed, orders go over REST, except on perpetuals of Kraken and for market orders on Gemini, where they are refused. An order whose answer is lost is `OutcomeUnknown` and is never sent again. (#38, #46, #47, #50, #53, #75, #79, #82, #113, #114, #119, #127, #129)
- `Warmer` has the adapters open their order connections. (#113)
- For authors of adapters: `OrderSocket` and `OrderProtocol` in `tradersdk-core`, and checks of the order connection in the test kit. (#113)
- `ExchangeError::is_no_credentials` tells a client without an API key from one whose key the exchange refuses. (#121)
- For authors of adapters: `WsConfig::packed` unpacks the messages of an exchange that sends gzip or deflate, and `MockWs::push_bytes` sends bytes in a test. (#141)
- For authors of adapters: `MockWs::disconnect_from` closes the connections of one path, and with `MockWs::saying` a reply closes its own connection. (#157)
- For authors of adapters: `WsConfig::compressed` offers the WebSocket extension `permessage-deflate` and unpacks what comes. XT refuses connections without it since December 10, 2026. (#152)
- For authors of adapters: `Subject::hedged` in the test kit describes an account with a long and a short at once, and the live check knows contracts whose size is in the quote currency. (#120)
- For authors of adapters: `first_filled` finds where the history of a market begins, for an exchange that answers an earlier start with nothing. (#57)
- For authors of adapters: `candles_from` reads candles since a moment, or the newest ones, in windows that the exchange answers in full. (#169, #183)
- For authors of adapters: `HttpClient::refusing_with` names the status with which an exchange refuses, for one that refuses with HTTP 500. Such an answer is no longer taken for a lost one. (#50)
- For authors of adapters: `close_position` is `Unsupported` where `OrderRules::reduce_only` is `false`, because a plain order could open the opposite position. The test kit checks that such an exchange sends nothing for `close_position` and for a reduce-only order. (#197)
- `Exchange::best_prices` reads the best bid and ask of a market with one request. Market orders and entries take their price from it, so they no longer wait for the rest of a ticker that needs several requests. (#214)
- `Exchange::ping` reaches an exchange with a small public request, and `Capability::ServerTime` says whether it tells its time. Bithumb does not. `test_connection` and `Warmer` use the ping, so they work there too. (#227)
- `Candle::join` makes one candle out of several in a row. (#209)
- `Interval` has candles of 3 minutes and of 2, 6 and 12 hours: `M3`, `H2`, `H6` and `H12`. An exchange that lacks one answers `Unsupported`: MEXC and Ourbit have none of them; Bithumb and Upbit only 3 minutes; Gemini only 6 hours; Bitfinex only 6 and 12 hours; Kraken only 12 hours, on perpetuals. 3 minutes are missing on Crypto.com and WEEX, 2 hours on Bitget spot, 6 hours on Hyperliquid and on perpetuals of KuCoin, and perpetuals of WEEX have only 12 hours. Candles of 6 and 12 hours are counted from 00:00 UTC, except on HTX and LBank spot (16:00 UTC) and Deribit (08:00 UTC). (#222)
- Exchanges and market streams made from clones of one `ExchangeConfig` share one list of instruments. A program that trades several accounts, or trades and reads a stream, loads the list once an hour and not once for each of them. (#215)
- `MarketStreamService::with_config` of Gate, HTX, Hyperliquid, Phemex and bitFlyer. Every stream that needs the list of instruments can now be made from an `ExchangeConfig`. (#215)
- For authors of adapters: `Instrument::price_before` gives the price before a change, for an exchange that says only by how much a price changed in 24 hours. (#213)
- For authors of adapters: the test kit checks that `best_prices` takes one request and has a price for both sides. (#214)
- For authors of adapters: `ExchangeConfig::instrument_cache` gives the place of the list, and `InstrumentCache::beside` keeps what an adapter reads together with it. The test kit checks that a second adapter of the same config loads no list, and `shares_instruments` checks it for a market stream. (#215)
- `tradersdk-marketdata`: a spec says with `counted_twice` that an exchange counts every trade for its buyer and for its seller. The volume, or the size of a trade, is then halved. (#216)
- `create_exchange("bingx", ..)`: spot pairs, perpetuals in USDT and USDC, and coin-margined perpetuals, with candles, public trades, balances per coin, positions, fills, open orders, order history, trigger orders, order edits, funding, open interest, leverage, margin mode, position mode and an account stream with orders and fills. Orders go over REST, because BingX takes none over a WebSocket. Sizes of coin-margined perpetuals are in dollars, and BingX has no public trades and no funding history for them. Not run on a real account yet: #162. (#56, #57, #58)
- BingX: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#58)
- `create_exchange("bitfinex", ..)`: spot pairs and perpetuals settled in USDT or Bitcoin, with candles, public trades, balances per coin, positions, fills, open orders, order history, stop orders, order edits, funding, open interest, leverage and an account stream with orders and fills. There are no take-profit orders and no candles of four hours. Not run on a real account yet: #164. (#50, #51, #52)
- Bitfinex: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update or a wrong checksum gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#52)
- bitFlyer, a new exchange: `create_exchange("bitflyer", ..)` and `create_trader("bitflyer", ..)`, feature `bitflyer`. Spot pairs and the contract `BTC/JPY:JPY` with public trades, balances, positions, fills, open orders, order history, funding and an account stream with orders and fills. Orders go over REST, because bitFlyer takes none over a WebSocket. It has no client order ids and no reduce-only orders, so an entry with a take profit or a stop loss is refused, and so is `close_position`. Orders cannot be changed, leverage cannot be set, and there are no candles. An answer to an order says only that bitFlyer took it: a later refusal comes in the account stream. Fills come without a fee. Not run on a real account yet: #199. (#78)
- bitFlyer: `MarketStreamService` is a `MarketDataStream` with live trades and order books. bitFlyer numbers no updates, so a lost one stays unseen until the next full book, about 5 seconds later. (#78)
- `tradersdk-trading`: symbol names of bitFlyer, such as `BTC_JPY` and `FX_BTC_JPY`. (#78)
- `create_exchange("bitget", ..)`: spot pairs and perpetuals in USDT and USDC, with candles, public trades, balances per coin, positions, fills, open orders, order history, trigger orders, order edits, leverage, margin mode, position mode and an account stream with orders and fills. It needs a classic account. Not run on a real account yet: #115. (#29, #30)
- Bitget: `MarketStreamService` is a `MarketDataStream` with live trades and order books of up to 500 levels. A lost update gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#85)
- Bitget: `testnet: true` sends every request to demo trading. Before, `create_trader` refused it. (#29)
- Bithumb, a new exchange: `create_exchange("bithumb", ..)` and `create_trader("bithumb", ..)`, feature `bithumb`. Spot pairs in KRW and BTC with candles, public trades, balances, fills, open orders, order history and an account stream with orders and fills. Orders go over REST, because Bithumb takes none over a WebSocket, and an order cannot be changed. Fills are read order by order and come without a fee; those of orders made more than a week before the start are missing. Not run on a real account yet: #192. (#77)
- Bithumb: `MarketStreamService` is a `MarketDataStream` with live trades and order books of up to 15 levels. (#77)
- `tradersdk-trading`: symbol names of Bithumb, such as `KRW-BTC`. (#77)
- Crypto.com, a new exchange: `create_exchange("cryptocom", ..)` and `create_trader("cryptocom", ..)`, feature `cryptocom`. Spot pairs and perpetuals in USD with candles, public trades, balances, positions, fills, open orders, order history, stop orders, order edits, funding, open interest and an account stream with orders and fills. `testnet: true` uses its test network. Positions come without an entry, mark and liquidation price, because Crypto.com does not send them. Leverage and margin mode cannot be set: the setting of the exchange changes the whole account. Not run on a real account yet: #194. (#75)
- Crypto.com: `MarketStreamService` is a `MarketDataStream` with live trades and order books of 10 or 50 levels. A lost update gives a `Gap` and then a new book. (#75)
- `tradersdk-trading`: symbol names of Crypto.com, such as `BTC_USDT` and `BTCUSD-PERP`. (#75)
- `create_exchange("deribit", ..)`: spot pairs and perpetuals settled in USDC, USDT or the coin, with candles, public trades, balances per coin, positions, fills, open orders, order history, trigger orders, order edits, funding, open interest and an account stream with orders and fills. Sizes of coin-settled perpetuals are in dollars. Not run on a real account yet: #160. (#53, #54, #55)
- Deribit: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#55)
- `create_exchange("gate", ..)`: spot pairs and perpetuals settled in USDT, BTC and USD1, with candles, public trades, balances per coin, positions, fills, open orders, order history, order edits, leverage, margin mode, position mode and an account stream with orders and fills. Trigger orders are not offered: at Gate they carry no client order id, so one whose answer is lost could not be found again. Not run on a real account yet: #128. (#26, #27)
- Gate: `testnet: true` sends every request to the test network. Before, `create_trader` refused it. (#28)
- Gemini, a new exchange: `create_exchange("gemini", ..)` and `create_trader("gemini", ..)`, feature `gemini`. Spot pairs and perpetuals settled in GUSD with candles, public trades, balances, positions, fills, open orders, order history, stop-limit orders, open interest and an account stream with orders and fills. `testnet: true` uses its test network. The API key needs a time-based nonce, and one of a master account does not work. A market order goes over the WebSocket only. Gemini has no reduce-only orders, so an entry with a take profit or a stop loss is refused, and so is `close_position`. Orders cannot be changed, and leverage cannot be set. Candles are the newest stretch only, a day of one-minute candles for example. Not run on a real account yet: #196. (#82)
- Gemini: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update gives a `Gap` and then a new book. (#82)
- `tradersdk-trading`: symbol names of Gemini, such as `BTCUSD` and `BTCGUSDPERP`. (#82)
- `create_exchange("htx", ..)`: spot pairs and perpetuals margined in USDT or in the coin, with candles, public trades, balances per coin, positions, fills, open orders, order history, funding, open interest, leverage, margin mode, position mode and an account stream with orders and fills. Trigger orders work on spot only, and orders cannot be changed. Sizes of coin-margined perpetuals are in the quote currency. Not run on a real account yet: #153. (#38, #39, #40)
- HTX: `MarketStreamService` is a `MarketDataStream` with live trades and order books of up to 150 levels. A lost update gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#88)
- `create_exchange("hyperliquid", ..)`: spot pairs and perpetuals settled in USDC, with candles, public trades, balances per coin, positions, fills, open orders, order history, order edits, funding, open interest, leverage, margin mode and an account stream with orders and fills. Not run on a real account yet: #147. (#44, #45, #46)
- Hyperliquid: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A book has 5 levels about twice a second. With a `book_depth` above 5 it has 20 levels, and Hyperliquid sends it only every 5 to 18 seconds. (#46)
- `create_exchange("kraken", ..)`: spot pairs and the linear perpetuals (`PF_`), with candles, public trades, balances per coin, fills, open orders, trigger orders, order edits and an account stream with orders and fills. Spot has the order history, perpetuals have positions, leverage, margin mode, funding and open interest. The key needs the permission "Access WebSocket API". Not run on a real account yet: #165. (#47, #48, #49)
- Kraken: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update or a wrong checksum gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#49)
- `create_exchange("kucoin", ..)`: spot pairs and perpetual futures in USDT, USDC and coins, with candles, public trades, balances per coin, positions, fills, open orders, order history, trigger orders, order edits on spot, leverage, margin mode, position mode and an account stream with orders and fills. Not run on a real account yet: #118. (#32, #33)
- KuCoin: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update gives a `Gap` and then a new book, and an unknown symbol ends the stream. Without keys a spot book starts from the best 100 levels, because KuCoin gives the full one to signed requests only. (#86)
- `create_exchange("lbank", ..)`: spot pairs and perpetuals in USDT, with candles, public trades, balances per coin, positions, fills, open orders, order history, trigger orders on perpetuals, order edits, funding, open interest, leverage, margin mode, position mode and an account stream with orders and fills. Orders go over REST, because LBank takes none over a WebSocket. LBank calls orders over its V3 API a beta and may refuse an account without access. Not run on a real account yet: #172. (#62, #63, #64)
- LBank: `MarketStreamService` is a `MarketDataStream` with live trades and order books, and an unknown symbol ends the stream. (#64)
- `create_exchange("mexc", ..)`: spot pairs and linear and inverse perpetuals, with candles, public trades, balances per coin, positions, fills, open orders, order history, order edits on perpetuals, funding, open interest, leverage, position mode and an account stream with orders and fills. Orders go over REST, because MEXC takes none over a WebSocket. Not run on a real account yet: #144. (#35, #36, #37)
- MEXC: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#87)
- `create_exchange("okx", ..)`: spot pairs and linear and inverse perpetuals, with candles, public trades, balances per coin, positions, fills, open orders, order history, trigger orders, order edits, leverage, margin mode, position mode and an account stream with orders and fills. The account stream has no trigger orders. Not run on a real account yet: #130. (#23, #24, #25)
- OKX: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#84)
- `create_exchange("ourbit", ..)`: spot pairs, perpetuals in USDT and USDC, and inverse perpetuals, with candles, public trades, balances per coin, positions, fills, open orders, order history, funding, open interest, leverage, position mode and an account stream with orders and fills. Orders go over REST, because Ourbit takes none over a WebSocket. On spot Ourbit takes orders over the API for a few pairs only. Not run on a real account yet: #177. (#71, #72, #73)
- Ourbit: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update gives a `Gap` and then a new book. (#73)
- `tradersdk-trading`: symbol names of spot pairs and of inverse perpetuals of Ourbit. (#71)
- `create_exchange("phemex", ..)`: spot pairs, perpetuals in USDT and USDC, and inverse perpetuals, with candles, public trades, balances per coin, positions, fills, open orders, order history, order edits, funding, open interest, leverage, margin mode, position mode and an account stream with orders and fills. Orders go over REST, because Phemex takes none over a WebSocket. Sizes of inverse perpetuals are in the quote currency. Not run on a real account yet: #150. (#41, #42, #43)
- Phemex: `MarketStreamService` is a `MarketDataStream` with live trades and order books. Books of spot pairs and of inverse perpetuals have 30 levels at most. A book out of order gives a `Gap` and then a new book. (#89)
- Upbit, a new exchange: `create_exchange("upbit", ..)` and `create_trader("upbit", ..)`, feature `upbit`. Spot pairs with candles, public trades, balances, open orders, order history, order edits and an account stream with orders and fills. Orders go over REST, because Upbit takes none over a WebSocket. An edit cancels the order and places a new one, with a new id. Upbit has no list of fills, so `fills` is `Unsupported`: they come from the account stream. The adapter talks to Upbit Korea unless `http_host` and `ws_host` name another region. Not run on a real account yet: #188. (#76)
- Upbit: `MarketStreamService` is a `MarketDataStream` with live trades and order books of up to 30 levels. (#76)
- `tradersdk-trading`: symbol names of Upbit, such as `KRW-BTC`. (#76)
- `create_exchange("weex", ..)`: spot pairs and perpetuals in USDT, with candles, public trades, balances per coin, positions, fills, open orders, order history, trigger orders on perpetuals, order edits on spot, funding, open interest, leverage, margin mode and an account stream with orders and fills. Orders go over REST, because WEEX takes none over a WebSocket. Not run on a real account yet: #176. (#68, #69, #70)
- WEEX: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update gives a `Gap` and then a new book. (#70)
- WhiteBIT, a new exchange: `create_exchange("whitebit", ..)` and `create_trader("whitebit", ..)`, feature `whitebit`. Spot pairs and perpetuals in USDT with candles, public trades, balances, positions, fills, open orders, order history, stop orders, order edits, funding, open interest, position mode and an account stream with orders and fills. An edit gives the order a new id and keeps the client id. Leverage and margin mode cannot be set: WhiteBIT has one leverage for the whole account and cross margin only. Not run on a real account yet: #190. (#79)
- WhiteBIT: `MarketStreamService` is a `MarketDataStream` with live trades and order books of up to 100 levels. A lost update gives a `Gap` and then a new book. (#79)
- `tradersdk-trading`: symbol names of WhiteBIT, such as `BTC_USDT` and `BTC_PERP`. (#79)
- `create_exchange("xt", ..)`: spot pairs and perpetuals in USDT, with candles, public trades, balances per coin, positions, fills, open orders, order history, order edits, funding, open interest, leverage, margin mode and an account stream with orders and fills. Orders go over REST, because XT takes none over a WebSocket. Not run on a real account yet: #181. (#65, #66, #67)
- XT: `MarketStreamService` is a `MarketDataStream` with live trades and order books. A lost update gives a `Gap` and then a new book. (#67)
### Changed
- Answers over HTTP come packed with gzip where the exchange can. The list of contracts of XT is 116 KB instead of 2.9 MB. (#184)
- A `match` over `Interval` without a `_` arm needs the four new lengths. (#222)
- `Exchange::edit_order` returns an `EditAck` with the ids that name the order from now on. Some exchanges put a new order in the place of the old one, and then the old id no longer cancels it. (#117)
- `ExitTrigger::trigger_by` and `OrderRequest::trigger_by` are an `Option`. `None`, the default, takes the price the exchange watches first: the last price, on Hyperliquid the mark price. A price you name and the exchange does not have is still refused. In code that sets the field, write `Some(TriggerBy::Mark)`. (#148)
- `open_position` works on an exchange that has no setting of leverage: there the leverage is only in the size of the order. For authors of adapters: an exchange that has the setting must have `set_leverage` and its capability. (#53)
- For authors of adapters: the exits in `PreparedOrder` are `PreparedExit`, which always names its trigger price. (#148)
- `OrderAck::client_order_id` is an `Option`. It is `None` on bitFlyer, whose orders have no field for one; an order that names an id is refused there. (#159)
- For authors of adapters: `OrderRules::client_id` and `PreparedOrder::client_order_id` are an `Option`, and `PreparedOrder::client_id()` gives the id as text. The test kit checks that an id of the caller arrives unchanged. (#159)
- `test_connection` of the exchanges behind the new `Exchange` trait tries the API key with one signed read. Before, it asked for the time only, so a wrong key passed. Without a key it still checks the connection alone. (#121)
- `ExchangeConfig` has a private field now, so make it with `ExchangeConfig::new` and its methods, not as a struct literal. (#215)
- BingX: a take profit and a stop loss travel with the entry on perpetuals and follow the last price. Before, both were ignored. On spot an entry with one of them is refused. (#56)
- BingX: an entry is not sent when the leverage cannot be set, or when the direction is not one of `long`, `buy`, `short` and `sell`. Before, any word but `long` opened a short. (#56)
- BingX: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#56)
- BingX: client order ids of perpetuals are in lowercase, because BingX keeps them so. (#56)
- Bitfinex: the stop loss of an entry is a reduce-only order right after it, and it follows the last price. An entry with a take profit is refused. Before, both were ignored. (#50)
- Bitfinex: `testnet: true` trades the paper trading pairs only, such as `TESTBTC:TESTUSD`, and a market without such a pair is refused. Before, live pairs were traded. (#50)
- Bitfinex: leverage is a field of every order. `set_leverage` keeps it in the client, so set it again after a restart: an order without it gets 10 from Bitfinex. (#50)
- Bitfinex: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#50)
- Bitfinex: client order ids are numbers of at most 13 digits, unique for a day. (#50)
- Bitget: a take profit and a stop loss travel with the entry order. Before, both were ignored. (#29)
- Bitget: an entry is not sent when the leverage cannot be set. (#29)
- Bitget: an order size is rounded down to the step of the instrument, and an order below the minimum is refused before sending. (#29)
- Bitget: only regular orders and their cancellation go over the WebSocket, on spot and on perpetuals in USDT, because Bitget documents no more than that for it. Trigger orders, changes of an order, `cancel_all_orders`, spot orders with a take profit or a stop loss, perpetuals in USDC and demo trading go over REST. (#114)
- Deribit: a take profit and a stop loss travel with the entry on perpetuals. Before, both were ignored. On spot an entry with one of them is refused. (#53)
- Deribit: `set_leverage` returns `Unsupported`, because Deribit has no such setting. Before, it did nothing and reported success. The leverage of an entry sets its size, and the whole account is its margin. (#53)
- Deribit: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#53)
- Deribit: options and dated futures cannot be traded through this adapter. (#53)
- Gate: an entry with a take profit or a stop loss is refused. Before, both were ignored, and the position stayed without a stop. (#26)
- Gate: an entry is not sent when the leverage cannot be set. (#26)
- Gate: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#26)
- Gate: every settlement currency of the perpetuals has its own order connection. `connect_orders` opens the one for USDT. Those for BTC and USD1 open with the first order in such a contract, which itself goes over REST. `cancel_all_orders` goes over REST too. (#127)
- Gate: `MarketStreamService` starts a book from the WebSocket and not from a REST request. A lost update gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#28)
- HTX: orders and account reads on USDT perpetuals use the V5 interface. HTX closed the older ones on September 19, 2026, so orders of tradersdk 0.9.1 and older no longer work there. (#38)
- HTX: orders on USDT perpetuals use cross margin unless `set_margin_mode` changed it. Before, they used isolated margin, while the positions and the balance were read from the cross account. (#38)
- HTX: a take profit and a stop loss travel with the entry on perpetuals and follow the last price. Before, both were ignored. On spot an entry with one of them is refused. (#38)
- HTX: an entry is not sent when the leverage cannot be set, or when the direction is not one of `long`, `buy`, `short` and `sell`. Before, any other word opened a short, and every order asked for a leverage of 10. (#38)
- HTX: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#38)
- HTX: the order history and the fills need a symbol, because HTX lists them by symbol. (#40)
- Hyperliquid: the crate no longer depends on `ethers`, and signing is always built in. The `signing` feature is still there and does nothing. (#44)
- Hyperliquid: `api_key` is the address of the account, and `api_secret` is the private key of the account or of an API wallet. (#44)
- Hyperliquid: a take profit and a stop loss are sent together with the entry and follow the mark price, the only one Hyperliquid has. Before, both were ignored. (#44, #148)
- Hyperliquid: an entry is not sent when the leverage cannot be set. (#44)
- Hyperliquid: an order that was changed has a new id, which `edit_order` returns. (#44)
- Kraken: `testnet: true` is refused on both markets, because Kraken has no public test network. Before, spot orders went to the real market. (#47)
- Kraken: call `connect_orders` before you trade perpetuals. They take orders over the WebSocket only, and an order is not sent while the connection is closed. (#47)
- Kraken: the take profit and the stop loss of an entry are two reduce-only orders right after it. Before, they were ignored and the entry was reported as successful. On spot Kraken may refuse the second one, because both sell the same coins, and the result then says so. (#47)
- Kraken: an entry is not sent when the leverage cannot be set. Before, `set_leverage` did nothing and returned `true`. (#47)
- Kraken: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#47)
- Kraken: perpetuals have no order history, and only the last 50 fills. A read of older fills is an error, not an empty list. (#47)
- Kraken: spot candles reach back 720 intervals, because Kraken keeps no more. (#48)
- KuCoin: a take profit and a stop loss travel with the futures entry. Before, both were ignored. (#32)
- KuCoin: an entry is not sent when the leverage cannot be applied. (#32)
- KuCoin: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#32)
- KuCoin: a cancellation that failed is an error. Before, it was `Ok(false)`. (#32)
- KuCoin: trigger orders, entries with a take profit or a stop loss, changes of an order and `cancel_all_orders` go over REST, because KuCoin does not document them for the WebSocket. An order to cancel that the WebSocket does not find is looked for over REST as well, because it may be a trigger order. (#119)
- KuCoin: requests are signed for API keys of version 3. For an older key use `KucoinTrader::with_key_version("2")`. (#34)
- LBank: the adapter uses the V3 API and needs a key made for it. LBank switches the V2 API off on January 1, 2027, so tradersdk 0.9.1 and older stop working there on that day. (#62)
- LBank: `MarketType::Swap` trades perpetuals. Before, such orders went to the spot market, with the leverage multiplied into the size. (#62)
- LBank: `testnet: true` is refused, because LBank has no test network. (#62)
- LBank: a take profit and a stop loss travel with the entry on perpetuals. They belong to the whole position. Before, both were ignored. On spot an entry with one of them is refused. (#62)
- LBank: an entry is not sent when the leverage cannot be set, or when the direction is not one of `long`, `buy`, `short` and `sell`. Before, any word but `long` sold. (#62)
- LBank: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#62)
- MEXC: a take profit and a stop loss travel with the entry on perpetuals. Before, both were ignored. (#35)
- MEXC: an entry is not sent when the leverage cannot be set. (#35)
- MEXC: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#36)
- MEXC: every order on perpetuals reads the leverage or the open positions first, because MEXC wants the margin mode in the order. (#145)
- OKX: sizes are in coins, as the documentation of the trait says. Before, they were sent as a number of contracts. If you converted them yourself, stop doing it. (#23)
- OKX: a take profit and a stop loss travel with the entry order. Before, both were ignored. (#23)
- OKX: an entry is not sent when the leverage cannot be set, or when the direction is not one of `long`, `buy`, `short` and `sell`. (#23)
- OKX: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#23)
- OKX: trigger orders and entries with a take profit or a stop loss go over REST, because OKX does not document them for the WebSocket. `cancel_all_orders` goes over REST too. (#129)
- OKX: an order that closes a position in a perpetual leaves at once when the order connection is open and the position is in the margin mode of the next orders, which is cross unless `set_margin_mode` changed it. In every other case the positions are read over REST first. With isolated positions, call `set_margin_mode` at the start. (#134)
- Ourbit: `testnet: true` is refused, because Ourbit has no test network. (#71)
- Ourbit: a take profit and a stop loss travel with the entry on perpetuals. Before, both were ignored. On spot an entry with one of them is refused. (#71)
- Ourbit: an entry is not sent when the leverage cannot be set, or when the direction is not one of `long`, `buy`, `short` and `sell`. Before, any word but `long` sold. (#71)
- Ourbit: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#71)
- Phemex: a take profit and a stop loss travel with the entry on perpetuals. Before, they were sent after it, and a refused one was only written to the log. On spot an entry with one of them is refused. (#41)
- Phemex: an entry is not sent when the leverage cannot be set, or when the direction is not one of `long`, `buy`, `short` and `sell`. Before, any other word opened a short. (#41)
- Phemex: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#41)
- Phemex: open orders, the order history, the fills and `cancel_all_orders` need a symbol, because Phemex lists them by symbol. (#41)
- WEEX: `MarketType::Spot` trades spot pairs. Before, such orders went to perpetuals. (#68)
- WEEX: `testnet: true` goes to the test network, which has perpetuals and no streams. On spot it is refused. Before, it meant the real market. (#68)
- WEEX: a take profit and a stop loss travel with the entry on perpetuals. Before, both were ignored. On spot an entry with one of them is refused. (#68)
- WEEX: an entry is not sent when the leverage cannot be set, or when the direction is not one of `long`, `buy`, `short` and `sell`. Before, any word but `long` sold. (#68)
- WEEX: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#68)
- XT: `testnet: true` is refused, because XT has no test network. Before, it meant the real market. (#67)
- XT: a take profit and a stop loss travel with the entry on perpetuals. Before, both were ignored. On spot an entry with one of them is refused. (#65)
- XT: an entry is not sent when the leverage cannot be set, or when the direction is not one of `long`, `buy`, `short` and `sell`. Before, any word but `long` sold. (#65)
- XT: an order size is rounded down to the step of the market, and an order below the minimum is refused before sending. (#65)
- XT: a spot market buy goes out with an amount of quote money, as XT asks. (#65)
### Removed
- BitMart: the exchange stopped trading on 2026-08-26 and its REST hosts no longer exist. The `tradersdk-bitmart` crate, the `bitmart` feature, the factory entry, `Exchange::Bitmart` and the ticker spec are gone. (#180)
- The features `integration` and `live` of the `tradersdk` package, with test files that did not compile. (#205)
- `tradersdk-marketdata`: AscendEX, BitMEX, EXMO and LATOKEN. The first three have closed, and LATOKEN shows prices that have not moved since its last trade two months ago. (#219)
- `tradersdk-bingx`: `RestService`, `UserDataService` and the helper and model modules. Use `BingxTrader` and `MarketStreamService`.
- `tradersdk-bitget`: the client and model modules. Use `BitgetTrader` and `MarketStreamService`.
- `tradersdk-deribit`: the client and model modules. Use `DeribitTrader` and `MarketStreamService`.
- `tradersdk-gate`: `GateTraderLegacy`, `RestService`, `UserDataService`, `WsTradingService` and the config, helper and model modules. Use `GateTrader` and `MarketStreamService`.
- `tradersdk-hyperliquid`: `HyperliquidTraderLegacy`, `RestService`, `UserDataService` and the config, helper and model modules. Use `HyperliquidTrader` and `MarketStreamService`.
- `tradersdk-kucoin`: the client module. Use `KucoinTrader` and `MarketStreamService`.
- `tradersdk-mexc`: `MexcTraderLegacy`, `RestService`, `UserDataService` and the config, helper and model modules. Use `MexcTrader` and `MarketStreamService`.
- `tradersdk-okx`: the client and model modules. Use `OkxTrader` and `MarketStreamService`.
- `tradersdk-ourbit`: `RestService` and the config, helper and model modules. Use `OurbitTrader` and `MarketStreamService`.
- `tradersdk-phemex`: the `models` module. Use `PhemexTrader` and `MarketStreamService`.
- `tradersdk-xt`: the `models` module. Use `XtTrader` and `MarketStreamService`.
### Fixed
- A position in a contract that the exchange is about to delist can be closed. Before, the order was refused before sending, because the contract no longer trades normally. Orders that open a position in it are still refused. (#124)
- `LocalBook` takes the updates of an exchange that names the update before each one and leaves holes between the numbers, as Bitget does. Before, it refused all of them, and the book stayed as it was in its first snapshot. (#123)
- A rate limit that a read runs into no longer holds back orders and cancellations, on any exchange, and an order goes ahead of the reads in the budget of requests. Before, a burst of market data could stop orders for as long as the exchange blocked the reads. Only HTTP 418, a ban of the address, stops both. (#166)
- A rate limit keeps the code and the message of the exchange, and the longer of the two times to wait. Before, only the HTTP status was left. (#121)
- `tradersdk-marketdata`: the volumes of KuCoin, KuCoin Futures, HTX perpetuals, BitoPro, Extended and GMO Coin count a trade once, and so do the trade sizes of HTX perpetuals. Before, they were twice as large, because these exchanges count the buyer and the seller. A stored history of these volumes falls by half at the update. (#216)
- `tradersdk-marketdata`: the trades of HTX perpetuals no longer hold cancelled orders. (#216)
- BingX: orders on perpetuals have their real status, side and filled size, and a placed order has its id. Before, a filled order looked new and empty, and the id was missing. (#56)
- BingX: reduce-only and the side of a hedged account are sent, so a closing order cannot open a position. (#56)
- BingX: `close_position` reports a position that was not closed. Before, it was reported as done. (#56)
- BingX: spot orders can be cancelled. (#56)
- BingX: an order whose answer is lost is `OutcomeUnknown` with its client id and is not sent again. (#56)
- BingX: the price and the ticker of a spot pair are read, the best ask of a spot book comes first, and a book of any depth can be asked for. (#57)
- BingX: open interest is in coins. Before, an amount of USDT was reported as coins. (#57)
- BingX: long candle histories have no holes. Older spot candles come from the archive of BingX, and spot days begin at 00:00 UTC. (#57)
- BingX: symbols with other quotes than USDT are read correctly, and an unknown one is an error. (#57)
- BingX: order updates arrive, on spot and on perpetuals. Before, one stream went to the wrong host and the other was never asked for. (#58)
- BingX: refusals and rate limits are typed, and requests have a time limit. (#58)
- BingX: the listen key and the signature no longer go to logs and errors. (#58)
- BingX: a long history of the newest candles no longer ends with an error about the start time. (#201)
- BingX: the ticker of a perpetual has the mark price and the index price. (#214)
- Bitfinex: an order that was placed is no longer reported as failed. The sign-in left out the messages that confirm orders. (#50)
- Bitfinex: an order whose answer is lost is `OutcomeUnknown` with its client id and is not sent again. Before, it was reported as refused. (#50)
- Bitfinex: the answer to another order or cancellation is no longer taken for the answer to this one. (#50)
- Bitfinex: orders on perpetuals go to the perpetual, with the leverage in the order. Before, they were spot orders of a size multiplied by the leverage. (#50)
- Bitfinex: reduce-only is sent. (#50)
- Bitfinex: an entry with a direction that is not one of `long`, `buy`, `short` and `sell` is refused. Before, any other word opened a short. (#50)
- Bitfinex: `close_position` closes the position. Before, it did nothing. (#50)
- Bitfinex: open orders are found, and an order has its real type, status and filled size. Before, an unknown status was read as a new order. (#50, #51)
- Bitfinex: coins with more than three letters and pairs in USDC are found. (#51)
- Bitfinex: errors are errors. Before, they were read as a zero price or an empty book. (#51)
- Bitfinex: an order book of any depth can be asked for. (#51)
- Bitfinex: the balance is that of the wallet of the market, and an unknown free balance is no longer read as all of it. (#51)
- Bitfinex: requests and sign-ins with one key no longer refuse each other because of their nonces. (#52)
- Bitfinex: the order stream comes back by itself after a lost or silent connection, and says so. (#52)
- Bitfinex: refusals and rate limits are typed, and requests have a time limit. (#52)
- Bitfinex: the key and the signature no longer go to the debug log. (#52)
- Bitfinex: the ticker of a perpetual has the mark price. (#214)
- Bitget: orders, cancellations and closing. Bitget refused all of them, because they were sent in the format of another exchange. (#29)
- Bitget: reduce-only and the side of a hedged account are sent, so a closing order cannot open a position. (#29)
- Bitget: a spot market buy is sent in the quote currency, as Bitget reads it. (#29)
- Bitget: order updates have the size, the price and the fill. Before, they were zero. (#29)
- Bitget: the total and the free balance were swapped, and an error was read as zero. (#30)
- Bitget: the sign-in message with the key and the passphrase no longer goes to the debug log. (#31)
- Deribit: the size of a perpetual in USDC or USDT is in coins. Before, it was the amount of money: 100 USDC at a leverage of 10 asked for 1000 BTC. (#53)
- Deribit: `close_position` closes such a position by its size in coins, and a failed request is no longer read as "no position". (#53)
- Deribit: an entry with a direction that is not one of `long`, `buy`, `short` and `sell` is refused. Before, any other word opened a short. (#53)
- Deribit: symbols in USDC and USDT and spot pairs are no longer turned into the coin-settled perpetual. (#53)
- Deribit: an order whose answer is lost is `OutcomeUnknown` with its client id and is not sent again. (#53)
- Deribit: the total and the free balance were swapped, and only the balance in BTC was read. (#54)
- Deribit: trigger orders without a price are read, and a partly filled order or one with an unknown status is no longer reported as new. (#54)
- Deribit: the order stream comes back by itself after a lost connection and says so, and a refused subscription is an error. (#55)
- Deribit: the ticker has the price of 24 hours ago. (#213)
- Gate: orders, changes and cancellations. Gate refused all of them, because they were sent without a sign-in and in a wrong format. (#26)
- Gate: a contract size in coins is converted to contracts. Before, 5 BTC was sent as 5 contracts, which is 0.0005 BTC. (#26)
- Gate: a spot market buy is sent in the quote currency, as Gate reads it. (#26)
- Gate: orders have their real status and filled size, both when asked for and in the order stream. Before, every order looked new. (#26, #28)
- Gate: `close_position` closes the side of a hedged account that is open, and a close that was not filled is no longer reported as done. (#26)
- Gate: private requests are signed as Gate asks. Before, the balance, the order status and the leverage were refused. (#28)
- Gate: futures balances, order books, the ticker and the open interest are read, with sizes in coins. (#27)
- Gate: symbols with other quotes than USDT are read correctly. (#27)
- Gate: a missing price is an error. Before, it was zero, and an entry was sized with it. (#27)
- Gate: the key and the signature of an order no longer go to the debug log. (#28)
- Gate: the ticker has the price of 24 hours ago. (#213)
- Gate: the open interest counts a contract once. Before, it was twice the real one, because Gate adds the longs and the shorts. (#211)
- HTX: a size in coins is converted to contracts. Before, 1000 DOGE was sent as 1000 contracts, which is 100,000 DOGE. (#38)
- HTX: a spot market buy is sent in the quote currency, as HTX reads it. (#38)
- HTX: a market order on perpetuals fills at once, and what does not fill is cancelled. Before, it could stay in the book. (#38)
- HTX: `place_limit_order` sends reduce-only. Before, it always opened a position. (#38)
- HTX: `close_position` closes every open side of the market. (#38)
- HTX: a cancellation that HTX refused is an error, and an order cancelled after a partial fill is no longer reported as filled. (#38)
- HTX: an order whose answer is lost is `OutcomeUnknown` with its client id and is not sent again. (#38)
- HTX: the price, the ticker and the order book. Before, every request for them failed. Sizes on perpetuals are in coins. (#39)
- HTX: the free balance of perpetuals and the locked amounts on spot are no longer zero. (#39)
- HTX: the histories of the funding rate and of the open interest are read. (#39)
- HTX: order updates arrive on spot and on perpetuals, and the stream says when it had to connect again. Before, no update came. (#40)
- HTX: the key and the signature no longer go to logs and error messages. (#40)
- HTX: a request has a time limit, and a rate limit says how long to wait. (#40)
- HTX: the volume of a trade, of a candle and of 24 hours on perpetuals counts a contract once. Before, it was twice the real one, because HTX adds the buyer and the seller. (#207)
- HTX: public trades of perpetuals are read. Before, one cancelled trade among them made the call fail. (#208)
- HTX: the open, high and low of a perpetual are those of the last 24 hours. Before, they were those of a day that starts at 16:00 UTC. The ticker has the mark price and the index price too. (#209, #214)
- HTX: a wrong API key on perpetuals is an `Authentication` error, as it is on spot. Before, it was a general exchange error. (#228)
- Hyperliquid: orders, cancellations and leverage. Hyperliquid refused all of them, because they were signed in a wrong way. (#44)
- Hyperliquid: a spot order goes to the spot market. Before, it was sent to a perpetual. (#44)
- Hyperliquid: a cancellation and a leverage change that were refused are errors. Before, they were reported as done. (#44)
- Hyperliquid: prices have at most five significant figures and sizes the decimals of the coin, as Hyperliquid asks. (#44)
- Hyperliquid: an order whose answer is lost is `OutcomeUnknown` with its client id and is not sent again. (#44)
- Hyperliquid: the balance of an account with one collateral for spot and perpetuals is read from the right place, and the free balance is the one Hyperliquid names. (#45)
- Hyperliquid: the ticker has the best bid and ask and the volume in coins. A missing price is an error. Before, it was zero. (#45)
- Hyperliquid: errors are errors. Before, a failed request was read as a zero balance or as no position. (#46)
- Hyperliquid: the open interest counts a contract once. Before, it was twice the real one, because Hyperliquid adds the longs and the shorts. (#211)
- Kraken: an entry with a direction that is not one of `long`, `buy`, `short` and `sell` is refused. Before, every word but `long` opened a short. (#47)
- Kraken: a cancellation that found no open order is an error. Before, on perpetuals it was reported as done. (#47)
- Kraken: an order that filled at once is no longer reported as failed. (#47)
- Kraken: the status of an order on perpetuals has its real side, size and filled part. Before, every order looked like a new buy of zero. (#47)
- Kraken: reduce-only on a spot order is no longer ignored in silence: the order is refused. (#47)
- Kraken: perpetuals are found under their present names, such as `PF_XBTUSD`. Before, prices, orders and `close_position` asked for retired contracts. (#48)
- Kraken: the order book of perpetuals starts with the best bid, and an error is no longer read as an empty book. (#48)
- Kraken: spot pairs in USDC, EUR and Bitcoin are found. (#48)
- Kraken: the free balance on spot leaves out what open orders hold, and balances of different coins are no longer added up as dollars. (#48)
- Kraken: the funding rate is the rate for the period, not an amount of money per contract. (#48)
- Kraken: a missing price or server time is an error, not zero or the local clock. (#48)
- Kraken: private calls and the order stream of perpetuals work. Before, they were signed in a wrong way and sent in a wrong form. (#49)
- Kraken: a change of an open spot order keeps its side, type and size in the order stream. Before, it arrived as a market buy of zero. (#49)
- Kraken: the order stream signs in again with a fresh token after a lost or silent connection, says that it reconnected, and a refused subscription is an error. (#49)
- Kraken: every order has a client id, requests have a time limit, refusals and rate limits are typed, and requests sent at the same moment no longer refuse each other. (#49)
- KuCoin: a futures size in coins is converted to contracts. Before, 1000 DOGE was sent as 1000 contracts, which is 100,000 DOGE. (#32)
- KuCoin: `testnet: true` no longer sends orders to the real market. KuCoin has no test environment, so every call is refused. (#32)
- KuCoin: `set_leverage` sets the leverage. Before, it changed the risk limit. (#32)
- KuCoin: open, cancelled and partly filled futures orders are no longer reported as filled, neither by `get_order_status` nor by the order stream. (#32, #34)
- KuCoin: Bitcoin futures are found as `XBTUSDTM`, and coins that end with M, such as ATOM, are read correctly. (#33)
- KuCoin: a missing price is an error. Before, it was zero, and an entry was sized with it. (#33)
- KuCoin: the futures ticker has the right time and the statistics of the day. (#33)
- KuCoin: more than 100 of the newest spot candles can be asked for, and a start of zero gives the first candles of the pair. Before, both gave the newest 100. (#203)
- KuCoin: the volume and the turnover of 24 hours count a trade once, on spot and on futures. Before, they were twice the real ones. (#210)
- LBank: requests are signed as LBank asks. Before, LBank refused the private ones. (#62)
- LBank: an order has its id, and its real side, type, status and filled size. Before, an accepted order looked refused. (#62)
- LBank: an order whose answer is lost is `OutcomeUnknown` with its client id and is not sent again. (#62)
- LBank: the price, the ticker and the order book are read. Before, the price was always zero and the book empty. (#63)
- LBank: the balance has every coin with its total and free amount, and symbols with other quotes than USDT are read correctly. (#63)
- LBank: errors are errors. Before, they were read as a zero price or an empty book. (#63)
- LBank: order updates arrive, and the stream comes back by itself after a lost connection. Before, it never got past the sign-in. (#64)
- LBank: refusals and rate limits are typed, and requests have a time limit. (#64)
- LBank: a long history of the newest candles no longer ends with an error about the start time. (#201)
- MEXC: orders on perpetuals. Before, MEXC refused them, because they were sent in a wrong format, and the codes for opening and closing were mixed up. (#35)
- MEXC: a size in coins is converted to contracts. (#35)
- MEXC: a cancellation that MEXC refused is an error. Before, it was reported as done. (#35)
- MEXC: an order that MEXC accepted is no longer reported as an error. (#35)
- MEXC: requests are signed as MEXC asks, and prices and sizes keep the precision of the market. (#36)
- MEXC: `close_position` closes every position of the market, each in its own margin mode. (#36)
- MEXC: trades, books and account events come from the streams MEXC runs now. The old ones are switched off. (#37)
- MEXC: more than 500 of the newest spot candles can be asked for. Before, 500 came back without an error. (#202)
- MEXC: the ticker of a perpetual has the price of 24 hours ago. (#213)
- OKX: a size in coins is converted to contracts. Before, 5000 DOGE was sent as 5000 contracts, which is 5,000,000 DOGE. (#23)
- OKX: a spot market buy names the unit of its size. Before, a size in coins was read as an amount of USDT. (#23)
- OKX: closing one side of a hedged account closes it. Before, it opened a position on the other side, and an account with one position per market could not trade at all. (#23)
- OKX: an order whose answer is lost is `OutcomeUnknown` with its client id. Before, it was reported as refused. (#23)
- OKX: a refused order says why. (#23)
- OKX: an unknown order is an error. Before, it was a new market buy. The filled size is the whole of it, not the last fill. (#23)
- OKX: `close_position` closes every position of the market, and a failed request is no longer read as "no position". (#23)
- OKX: a symbol with another quote than USDT is no longer turned into the USDT market. (#23)
- OKX: errors are errors. Before, they were read as a zero balance, a zero price or an empty book. (#24)
- OKX: the volume, the open interest and the order book of a perpetual are in coins, the next funding time is the nearest one, and the balance has every coin with its total and free amount. (#24)
- OKX: the sign-in message with the key and the passphrase no longer goes to the debug log. (#25)
- OKX: the ticker of a perpetual has the mark price and the index price. (#214)
- Ourbit works again. Before, every call failed, because the adapter asked a host that does not exist. (#73)
- Ourbit: the size of an order on perpetuals is sent in contracts. Before, it was sent in coins, so the order had a wrong size. (#71)
- Ourbit: a sent order has its id, and its real side, type, status and filled size. Before, an accepted order looked like an error. (#71, #72)
- Ourbit: an order whose answer is lost is `OutcomeUnknown` with its client id and is not sent again. (#71)
- Ourbit: a refused cancellation is an error. Before, it was reported as done. (#71)
- Ourbit: `close_position` closes every open side by its exact size. Before, it read positions that were closed already, and closed one side only. (#71)
- Ourbit: the price, the ticker, the order book and the balance are read. Before, they failed or were empty. (#72)
- Ourbit: contracts that settle in USD are found by their symbols. (#72)
- Ourbit: refusals and rate limits are typed, requests have a time limit, and the log no longer has the key. (#73)
- Ourbit: the ticker of a perpetual has the price of 24 hours ago. (#213)
- Phemex: cancellations, the order status, the leverage, the balance of perpetuals and closing a position. Phemex refused all of them, because they were signed in a wrong way. (#41)
- Phemex: orders on perpetuals in USDT name the side of the position. Phemex refuses them without it. (#41)
- Phemex: `close_position` closes every open side by its exact size, and a failed request is no longer read as "no position". (#41)
- Phemex: spot orders for coins such as SHIB and PEPE have the right size. Before, the size was up to a million times too large. (#41)
- Phemex: the status of an order is read on every market, and an unknown status is no longer read as a new order. (#41)
- Phemex: an order whose answer is lost is `OutcomeUnknown` with its client id and is not sent again. (#41)
- Phemex: the ticker, the order book and the funding rate of perpetuals. Before, every request for them failed. (#42)
- Phemex: the spot order book has prices and sizes. Before, it had the integers Phemex sends. (#42)
- Phemex: the balance has every coin, and the free balance of perpetuals is no longer zero. (#42)
- Phemex: contracts in USDC, inverse contracts and contracts for 1000 coins are found by their symbols. (#42)
- Phemex: order updates arrive on spot and on perpetuals in USDT, and the stream comes back by itself after a lost connection. Before, no update came. (#43)
- Phemex: a request has a time limit, and a rate limit says how long to wait. (#43)
- WEEX works again. Before, every call failed, because the adapter asked hosts that no longer exist. It uses the V3 API now. (#70)
- WEEX: an order is sent once. Before, it was sent a second time over REST when the answer over the WebSocket could not be read. An order whose answer is lost is `OutcomeUnknown` with its client id. (#68)
- WEEX: an order that may only reduce a position says so to the exchange. Before, it could open the opposite position. (#68)
- WEEX: errors are errors. Before, they were read as a zero price, a zero balance or an empty book. (#69)
- WEEX: symbols with other quotes than USDT are read correctly. (#69)
- WEEX: order updates arrive, and the stream comes back by itself after a lost connection. A request has a time limit. (#70)
- WEEX: the log no longer has the key, the passphrase and the signature of the sign-in. (#70)
- WEEX: the numbers of the day in a spot ticker cover 24 hours. For some pairs WEEX sends those of a longer time, and then they are worked out from candles. (#212)
- XT: order sizes on perpetuals are sent in contracts. Before, they were sent in coins. (#65)
- XT: an accepted order on perpetuals is a success and has its id. Before, it looked refused. (#65)
- XT: an order that may only reduce a position names that position. Before, a sell meant to shrink a long opened a short. (#65)
- XT: `close_position` closes the long and the short, and a failed read of the positions is an error. Before, it said there was no position. (#65)
- XT: every status of an order is read, and the filled size of a market buy is in coins. (#65)
- XT: an order whose answer is lost is `OutcomeUnknown` with its client id and is not sent again. (#65)
- XT: prices, tickers, funding rates and balances are read. Before, most of these calls failed or gave zero. Volumes and book sizes on perpetuals are in coins, and the total and the free amount of a balance are no longer swapped. (#66)
- XT: symbols of perpetuals such as `BTC/USDT:USDT` and coins whose name ends in `btc` are read correctly. (#66)
- XT: order updates arrive, and the streams come back by themselves after a lost connection. Requests have a time limit, and refusals and rate limits are typed. (#67)

## [0.9.1] - 2026-12-24
### Fixed
- `tradersdk::exchanges` has a module for every exchange whose feature is on. Before, it had `bybit` and `bingx` only, so the public streams of Binance and Gate needed a second dependency. The trait of these streams, `MarketDataStream`, is at the root of the crate. (#111)
### Changed
- The README says what has not run on a real account yet: orders and account events of Binance and Bybit. (#107, #109)

## [0.9.0] - 2026-12-24
Binance has the `Exchange` interface, as Bybit does. Its old adapter could not place an order: Binance refused every request. Code that uses Binance through `create_trader` keeps working, with the changes listed below.

New crate versions: binance 0.2.0, providers 0.3.1, testkit 0.2.1.
### Added
- `create_exchange("binance", ..)`: spot pairs and USD-margined perpetuals in USDT and USDC. (#17, #18)
- Binance: candles, public trades, balances per coin, positions, fills, open orders, order history, conditional orders, order edits on contracts, margin mode, position mode and an account stream with orders and fills. (#17, #18, #19)
- Binance: `MarketStreamService` is a `MarketDataStream` with live trades and full order books. A lost update gives a `Gap` and then a new book, and an unknown symbol ends the stream. (#83)
- [docs/ADAPTERS.md](docs/ADAPTERS.md): what an adapter does when the exchange gives a list for one symbol only, accepts a subscription to an unknown symbol or splits its streams between addresses.
### Changed
- Binance sends orders over REST, each with a client id. The WebSocket for orders is gone: Binance refused every request on it because of a dot in the request id. (#17)
- Binance: `execute_fast_entry` places the take profit and the stop loss as reduce-only orders after the entry and reports it when one is refused. Before, both were ignored. (#17)
- Binance: an entry is not sent when the leverage cannot be set. Before, the failure was reported as a success. (#17)
- Binance: a take profit or stop loss on spot is refused before sending. (#17)
- Binance: an order size is rounded down to the step of the instrument, and an order below the minimum is refused before sending. (#17)
### Removed
- `tradersdk-binance`: the client, service, model and helper modules. Use `BinanceTrader` and `MarketStreamService`.
### Fixed
- Binance: a lost answer to an order is `OutcomeUnknown` with the client order id, and a refused order carries the code and message of Binance. (#17)
- Binance: closing works on a hedged account and closes each side that is open. (#17)
- Binance: account updates arrive again. Spot used an address that Binance has removed, and contracts one that it has retired. A refused sign-in is an error at once. (#19)
- Binance: trades of contracts and the spot test network arrive in the public stream. (#19)
- Binance: a request that is refused is an error with the code of Binance. Before, it gave a zero balance, a zero price or an empty book. (#19)
- Binance: the balance has all coins and counts what is locked in orders. Before, it was the free USDT only. (#18)
- Binance: an order has its real type, time in force, client id and average price, also on spot. An unknown status is `Unknown`, not new. (#18)
- Binance: an order book of a contract works for every depth up to 1000. Before, a depth such as 25 gave an empty book. (#18)

## [0.8.2] - 2026-12-24
### Added
- The `tradersdk` crate exports `Symbol` and `SymbolError`. (#105)

## [0.8.1] - 2026-12-24
Do not use it: the tag was put on the code of 0.8.0 by mistake. Take 0.8.2.

## [0.8.0] - 2026-12-24
The helper crates (symbols, PnL, caches, signals, streams, history, connections, market lists) give right numbers and report what they could not do. Several of them have a new interface: see Changed. The adapters are as in 0.7.0.

New crate versions: core 0.8.0, stream and trading 0.3.0, history, leverage-cache, marketdata, monitoring, price-cache, proxy, signal, storage and warming 0.2.0.
### Added

- The `tradersdk` crate exports `trading`, `signal`, `price_cache`, `leverage_cache`, `monitoring`, `proxy` and `warming`. Their features existed but gave no way to use the crates. (#11)
- `Symbol` in the core reads a pair in the common spellings: `BTCUSDT`, `BTC-USDT`, `BTC-USDT-SWAP`, `BTC/USDT:USDT`. The other crates use it instead of their own parsers. (#9)
- `tradersdk-signal`: `SignalProcessor::open` keeps the processed messages in a file, so a signal that comes again after a restart is a duplicate. `SignalConfig::max_age` refuses signals published too long ago, and `DedupKey` says whether messages are compared by text, by source and text, or by message id. (#11)
- `tradersdk-price-cache`: `get_price_within`, `is_stale` and `refresh_prices`. (#10)
- `timestamp_us`, `file::write_atomic` and `file::write_atomic_sync` in the core.
- `tradersdk-warming`: `Warmer::keep_alive` pings exchanges on a schedule, and `warm_all` pings all of them at the same time. `warm_all_concurrent`, which the documentation named, never existed. (#16)
- `tradersdk-marketdata`: specs name the inverse contracts of a mixed list (`inverse`), the rows to keep (`only`), the size unit of single symbols (`size_rules`) and lists that show a trade once per side (`both_sides`). `BookFetched` has the `size_unit` of its levels, and `Ticker::quote_derived` marks a quote volume that was made from the price. (#14, #99)
- `tradersdk-marketdata`: perpetuals of Bitstamp, Crypto.com, Backpack, WhiteBIT, iCrypex, VALR, Bitfinex and GMO Coin (leverage trading), the spot pair of Pacifica, and trades of Pacifica. Specs name the rows to leave out (`except`), match a part of a symbol (`contains`) and pick the trade rows to read (`only`). (#101)
### Security
- `tradersdk-proxy`: the login and the password of a proxy written as a URL no longer get into the log. (#16)
### Changed
- `tradersdk-warming`: `Warmer` replaces `ServerTimeWarmer` and takes the adapters themselves. `Ping` replaces `ServerTimeResponse`, times are in microseconds, and the list of server time addresses is gone. (#16)
- `tradersdk-proxy`: intervals and cooldowns are `Duration` values, and times in statistics are in microseconds. `RequestScheduler::start` returns `None` when it is running already; before, it returned a receiver that never had a result. `queue_size`, which was always zero, is gone. (#16)
- `tradersdk-monitoring`: `MarketChange::timestamp_us` replaces the time in milliseconds. (#16)
- `tradersdk-signal`: `SignalResponse` has an `outcome` (`New`, `Duplicate` or `TooOld`) instead of `success`, `message` and `deduplicated`. Times are in microseconds: `published_at_us`, `detected_at_us`, `server_time_us`, `uptime_us`. `SignalProcessor::new` takes a `SignalConfig`. (#11)
- `tradersdk-price-cache`: `get_price` and `get_all_prices` leave out prices older than the maximum age, which `PriceCache::new` takes as a `Duration`. `get_price_data` still returns any price. Times are in microseconds, and a cache file of an older version is not read: the prices are fetched again. (#10)
- `tradersdk-storage`: `PriceCache` takes the time of a price in microseconds and refuses a price older than the stored one. `TradeRecord` has a `PositionSide` and times in microseconds; `realized_pnl` is before fees and `net_pnl()` after them; `profit_factor` is `None` without losses. (#9, #10)
- `tradersdk-trading`: `calculate_limit_orders_grid` works in decimals, follows the rules of the instrument and returns an error for a grid that cannot be placed. `format_symbol_for_exchange` and `extract_base_symbol` return an error for a text that is not a pair, an unknown exchange and a market the exchange does not have. (#9)
- `tradersdk-leverage-cache`: `last_refresh_us` replaces the time in seconds. (#10)
- Stream: a `Gap` without numbers says that a book is out of date for now, because the broker is not connected or nobody serves snapshots of the symbol. `Reconnected` says that the broker is back; a snapshot of every book follows. (#13)
- `tradersdk-history`: a read that the request cap ended before the wanted moments has the status `truncated` and is not a final miss. Before, it was `empty` or `not_near`, and callers never asked again for trades that exist. (#15)
- `tradersdk-history`: OKX and Bitget take fewer requests. Chunks follow the number of trades, and no page is read twice. A day of a quiet OKX market that did not fit in 120 requests now takes 70. (#15)
- `tradersdk-marketdata`: `Ticker::base_vol` and `quote_vol` are `Option`: a row without volume fields has `None`, not zero. `parse_trades` and `parse_book` take the symbol, because the size unit can depend on it. (#14)
### Fixed
- `tradersdk-marketdata`: volumes of inverse contracts are in coins and USD on KuCoin, MEXC, Ourbit, Bitunix, BloFin, Deepcoin and Kraken. They were swapped or multiplied by the price. (#14)
- `tradersdk-marketdata`: book sizes of inverse contracts are in coins, and books in contracts say so. Trade sizes of inverse contracts are in coins on OKX, MEXC, Ourbit, KuCoin, BloFin, Deepcoin and Kraken. (#14)
- `tradersdk-marketdata`: Delta and Paradex return perpetuals only. Options were in the list too. (#14)
- `tradersdk-marketdata`: a Deepcoin trade is counted once. Deepcoin lists it as a buy and as a sell. (#99)
- `tradersdk-marketdata`: the quote volume of BTC and EUR pairs on Crypto.com, CEX.IO and XBO is in the quote currency, not in USD. (#100)
- `tradersdk-marketdata`: spot lists hold spot pairs only on Bitstamp, Crypto.com, Backpack, WhiteBIT, iCrypex, VALR, Bitfinex and GMO Coin. Perpetuals were in them, and on Bitfinex also funding currencies and paper trading pairs. (#101)
- `tradersdk-marketdata`: demo and test contracts of Toobit and prediction market tokens of Aster are left out. The top contract of Toobit by volume was a demo one. (#101)
- `tradersdk-marketdata`: a GMO Coin trade is counted once. GMO Coin lists it as a buy and as a sell. (#101)
- `tradersdk-warming`: pings go over the connections that orders use. They kept a separate connection open, so an order gained nothing. (#16)
- `tradersdk-warming`: the circuit breaker blocks requests for its whole open time and again after a failed probe. It let one through after 5 seconds of 30, and all of them after a failed probe. (#16)
- `tradersdk-monitoring`: an empty snapshot no longer reports that every market was removed. (#16)
- `tradersdk-proxy`: a stop and a start at once no longer double the number of requests. Requests end when the receiver is dropped, and a request that panics no longer takes its worker away for good. (#16)
- `tradersdk-history`: Bitget windows longer than 7 days are read in parts. They were refused. (#15)
- `tradersdk-history`: a retry waits at least as long as `Retry-After` says, and so do later calls to the same server. A wait over 2 minutes is an error at once. (#15)
- `tradersdk-history`: a trade that cannot be read is an error. It was left out of the tape without a word. (#15)
- Stream: a book no longer goes on from a snapshot that is too old. Changes that arrive before the snapshot are held and applied after it, so none is missed. (#13)
- Stream: a symbol without a snapshot no longer stops the trades and books of the other symbols. (#13)
- Signals: a full cache no longer forgets a message when a known one comes again, and its work per message no longer grows with its size. (#11)
- `tradersdk-price-cache`: updating one price no longer makes the day-old price of another coin look fresh. Saves at the same time no longer damage the file, and a price that is not a number no longer makes it unreadable. (#10)
- `tradersdk-storage`: a full `MemoryCache` drops the oldest entry, not a random one. `FileStorage` replaces a file in one step, and a key cannot name a file outside its directory. (#10)
- `tradersdk-leverage-cache`: a pair is never answered with the leverage of another pair with a similar name, and a changed file is read again. (#9, #10)
- README: `execute_fast_entry` attaches the take profit and the stop loss only on Bybit and Phemex. The other adapters ignore them. The caching example compiles.

## [0.7.0] - 2026-12-24
Bybit is the first adapter with the `Exchange` interface. Code that uses it through `create_trader` keeps working, with the changes listed below.
### Added
- `create_exchange(name, ExchangeConfig)` returns an exchange with the new interface. It works for Bybit; the other names return `Unsupported` until their adapters move.
- Bybit: candles, public trades, balances per coin, positions, fills, open orders, order history, order edits, margin mode, position mode and an account stream with orders and fills. USDC perpetuals (`BTC/USDC:USDC`) work in every call. (#20, #21)
- [docs/ADAPTERS.md](docs/ADAPTERS.md): how an adapter is written, with Bybit as the reference.
- `history_from` in the core reads the first entries of a history since a moment from exchanges that answer with the newest ones.
- `tradersdk-testkit`, a test-only crate: a mock HTTP and WebSocket server and one list of checks for all adapters, among them what an order looks like to the exchange, lost answers, signatures and leaked secrets. The request signers are checked against RFC 4231. (#8)
### Changed
- `Exchange::position_mode` and `set_position_mode` take a symbol: on some exchanges each instrument has its own mode. `open_position` names the side on a hedged account.
- Bybit sends orders over REST. The WebSocket for orders is gone: it signed in again for each order and could lose the answer. (#20, #22)
- Bybit: an entry is not sent when the leverage cannot be set. Before, the failure was ignored and the order went out with the old leverage. (#20)
- Bybit: a take profit or stop loss on spot is refused before sending. Before, it was dropped without a word. (#20)
- Bybit: an order size is rounded down to the step of the instrument, and an order below the minimum is refused before sending. (#20)
- Bybit: the public stream takes a symbol, not a bare coin (`BTCUSDT`, not `BTC`), and ends with an error when Bybit refuses a subscription. Order book depths are 1, 50, 200 and 1000. (#21, #22)
### Removed
- `tradersdk-bybit`: the client, service and model modules. Use `BybitTrader` and `MarketStreamService`.
### Fixed
- Bybit: a lost answer to an order is `OutcomeUnknown` with the client order id, and a refused order carries the code and message of Bybit. (#20)
- Bybit: closing a hedged account closes the side that is open. The first row of the position list was used, also when it was empty. (#20)
- Bybit: an order that was filled in part and then cancelled is `Cancelled` and keeps its filled size. An unknown status is `Unknown`, not new. (#20)
- Bybit: the balance is an error when it cannot be read, not zero, and accounts with isolated margin are read. (#21)
- Bybit: HTTP errors and refusals are typed, rate limits make all requests wait, and requests have a time limit. (#22)
- Bybit: a public or private stream that goes silent is connected again. (#22)
- `WsConnection` sends its ping on time also when the exchange never stops sending.

## [0.6.0] - 2026-12-24
This release prepares every adapter for a new trait. The adapters themselves have not moved yet: their open problems are listed in the issues.
### Added
- `Exchange`, the trait that replaces `ExchangeTrader`: decimal sizes and prices, microseconds, typed errors, a client id on every order. An adapter that implements it gets `ExchangeTrader` for free. New calls: balances, positions, fills, open orders, order history, candles, order edits, margin and position mode, account events. (#2, #7)
- `Instrument`: tick, step, limits and contract size of a market, cached for an hour. Orders are rounded to them, converted from coins to contracts, and refused before sending when they break a rule. (#3)
- `HttpClient` and `WsConnection` for the adapters: time limits, a check of the HTTP status, pauses after 429 and 418 that all clients of the host respect, repeats for reads only, reconnects with growing pauses, no secrets in errors and logs. (#5)
- `OrderStatus::Unknown` for a status the adapter does not know. It used to be read as a new order. (#6)
- The new types are exported from the `tradersdk` crate: `exchange`, `ErrorKind`, `ExchangeResult`, `Credentials`, `Secret`.
### Security
- `tradersdk-api`: every route except the health check needs `Authorization: Bearer <token>` (`TRADERSDK_API_TOKEN`, at least 16 characters; the server does not start without it). Before, anyone who could reach the port could read the balance and change the leverage of a configured account. The server listens on `127.0.0.1` instead of `0.0.0.0` unless `HOST` says otherwise, and sends no CORS headers. (#1)
- `tradersdk-notifications`: the Telegram bot token and webhook URLs no longer appear in errors, results and logs. `Debug` of `TelegramConfig`, `WebhookConfig`, `ExchangeCredentials` and `BotAccountInfo` hides the secrets. (#12)
### Changed
- **`testnet: true` is an error where the adapter has no test environment:** Gate, KuCoin, MEXC, HTX, Bitget, XT, LBank, WEEX, Bitfinex, BitMart, Ourbit, and spot on BingX and Kraken. Before, the flag was ignored and test orders went to the real market. (#4)
- `OrderSide`, `PositionSide` and `MarketType` are parsed with `"buy".parse()` and return an error for an unknown word. `From<&str>` is gone: it read any unknown word as a sell, a long or spot. (#6)
- `ExchangeError` is a struct with a `kind()`, the code of the exchange and the time to wait, not an enum. (#5)
- `tradersdk-trading`: the PnL and exit grid functions take a `PositionSide` instead of a string. An unknown string counted as a long. (#6)
- `retry_with_backoff` asks a function what to do with each error. `Retry::for_exchange` repeats only errors after which nothing happened on the exchange, and never an order with an unknown outcome. (#5)
- `TimeInForce` is written to JSON as `gtc`, `ioc`, `fok` and `gtx`. The old `g_t_c` form is still read. CI now checks that `schemas/` matches the code; the files were out of date and the check itself did not run.
- `ApiServer::new` takes the access token and returns a `Result`. (#1)
- `tradersdk-api` tests only bots with `"enabled": true`, answers 400 to an unknown test method or market type, and no longer offers `set_leverage`: a test never changes an account. The health check reports the SDK version. (#1)
- Notification channels are served at the same time, so a slow one does not delay the others. (#12)
### Removed
- CoinEx: the exchange closed on 2026-12-22 and its API no longer answers. The `tradersdk-coinex` crate, the `coinex` feature, the factory entry, `Exchange::Coinex` and the ticker spec are gone. (#74)
### Fixed
- `format_quantity` rounds down in decimals: 0.29 with 2 digits gave "0.28". (#3)
- `format_symbol` keeps the quote currency: `BTCUSDC` became `BTCUSDCUSDT`. (#3)
- Telegram alerts with `<`, `>` or `&` arrive instead of being rejected. HTML tags inside the title or body of a `NotificationMessage` are now shown as text; use `send_text` for markup. (#12)
- Telegram requests time out after 10 seconds instead of waiting forever. (#12)

## [0.5.0] - 2026-12-15
### Added
- `tradersdk-history` 0.1.0, a library and CLI that read historical public trades from exchange REST APIs: Binance spot (about 2 years back), OKX spot and swap and Bitget spot and futures (3 months), Kraken and Bitfinex spot (full history). A backtest gets the tape of the minutes around an event for venues that have no daily archive. Requests are paced per venue and retried after rate limits; a capped read stays gap-free from the start of the window and says where it stops (`complete_to_us`). OKX swap sizes are converted from contracts to coins.
- `batch` mode: tries venues in order and keeps the first tape that has trades near given moments (entry and exit), and marks misses that a retry will not change.
- Each venue's market list is read once per run, so a coin the venue does not list costs no trades request (`TRADERSDK_HISTORY_MARKET_LISTS=0` turns it off). On server1 this cut a miss from minutes to under a second.
- Kraken gets a new connection per request and 500-trade pages: some networks freeze a TLS connection to api.kraken.com after about 20 KB.

## [0.4.1] - 2026-12-08
### Changed
- `Stream::connect` uses the key's own inbox prefix (`tradersdk_stream::inbox_prefix`: `_INBOX.` plus 16 hex characters of sha256 of the key). The Stream broker lets a connection subscribe only to its key's inbox, so one customer cannot read another's snapshot replies. Plain NATS clients set the same prefix.

## [0.4.0] - 2026-12-08
### Added
- `account::Account::usage(month)`: a bot reads its Stream usage for a UTC month from the marketmaker.cc account: events, sessions, active subscription time in microseconds and the MM charged per operation (trade, ticker, book).
### Changed
- `account::Account` works with an API key (`mk_live_`), not only a session token (auth-service 1.13.0). A key scoped to `stream` sees the balance and only Stream charges; it cannot move money.

## [0.3.0] - 2026-12-08
### Added
- `tradersdk-stream` (feature `stream`): Stream (stream.marketmaker.cc) as a `MarketDataStream`. A bot switches from a direct exchange socket to Stream by changing one constructor; events, the snapshot-first book and gap handling stay the same. Lost messages are detected by per-subject sequence numbers and the book is rebuilt from a snapshot requested from the edge.
- Live bill in the SDK: `Stream::bill()` shows the open channels, the cost per hour, the amount accrued this month and the projected month, using the published price version `PRICE_V1`. `account::Account` reads the marketmaker.cc balance and Stream charges.
- Stream wire format v1 (`tradersdk_stream::envelope`): one definition used by both the Stream edge and the client.
- End to end test against a real NATS server (`STREAM_TEST_NATS_URL`) and the `read_stream` example.

## [0.2.0] - 2026-12-07
### Added
- `MarketDataStream` trait in `tradersdk-core`: continuous public trades and L2 book with reconnect, gap marking and resync from a snapshot; event types `MarketDataEvent`, `MarketDataSubscription`, `LocalBook`.
- Continuous trade and L2 book streams for Bybit and Gate.io (`services::market_stream`), with examples and reconnect and resync tests.
- Opt-in ordered transport observations (`ObservedMarketDataEvent`, `StreamObservation`) for Bybit, with bounded channel stalls and validated trade rows. Recorders and Stream use them to keep the exact order and timing of what the socket delivered.
### Changed
- The private sdktrader-rs line is merged here; this repository is now the only TraderSDK line.
- `cargo fmt` applied to `tradersdk-marketdata`.

## [0.1.0] - 2026-11-28
### Added
- `tradersdk-marketdata`: declarative all-tickers specs (118 markets) and trades and book capture specs, generic fetchers, probes.
### Changed
- Project renamed SDKTrader -> TraderSDK (2026-11-09).
- First public release (2026-07-27): twenty exchange crates behind one `ExchangeTrader` trait, Python bindings, fmt, clippy and tests in CI.
