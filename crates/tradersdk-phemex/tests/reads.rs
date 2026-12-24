//! What is read from Phemex: market data, orders, the account and long lists.
//! Public answers are recordings of the real endpoints.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_testkit::{credentials, Answer, MockHttp, Signature};

const HOUR_MS: i64 = 3_600_000;

fn number(query: &str, name: &str) -> i64 {
    let value = query
        .split('&')
        .find_map(|part| part.strip_prefix(name)?.strip_prefix('='));
    value.expect(name).parse().expect(name)
}

fn public(server: &MockHttp) {
    server.on(
        "GET",
        "/contract-biz/public/real-funding-rates",
        Answer::json(recorded("funding_rate")),
    );
    for (path, name) in [
        ("/md/v2/orderbook", "linear_book"),
        ("/md/orderbook", "spot_book"),
    ] {
        server.on("GET", path, Answer::json(recorded(name)));
    }
}

/// The symbols that people write all find their instrument.
#[tokio::test]
async fn symbols_resolve_to_the_names_of_the_exchange() {
    let (_server, phemex_swap) = phemex(MarketType::Swap).await;
    for (symbol, native) in [
        ("BTCUSDC", "BTCUSDC"),
        ("BTCUSD", "BTCUSD"),
        ("BTC/USDT:USDT", "BTCUSDT"),
        ("u1000PEPEUSDT", "u1000PEPEUSDT"),
    ] {
        let found = phemex_swap.instrument(symbol).await.expect(symbol);
        assert_eq!(found.native, native, "{symbol}");
    }
    let (_server, spot) = phemex(MarketType::Spot).await;
    assert_eq!(
        spot.instrument("BTC/USDT").await.unwrap().native,
        "sBTCUSDT"
    );
}

#[tokio::test]
async fn a_delisted_contract_is_listed_as_inactive() {
    let (_server, phemex) = phemex(MarketType::Swap).await;
    let book = phemex.instruments().await.unwrap();
    let gone = book.all().iter().find(|one| one.native == "HOOKUSDT");
    assert!(!gone.expect("the delisted contract").active);
}

#[tokio::test]
async fn the_ticker_of_a_contract_is_read_from_its_recording() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let ticker = phemex.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.last, Some(d("49505.3")));
    assert_eq!(ticker.ask, Some(d("49511.1")));
    assert_eq!(ticker.volume_24h, Some(d("1835.2393")));
    let sent = &server.requests_to("GET", "/md/v3/ticker/24hr")[0];
    assert_eq!(sent.query, "symbol=BTCUSDT");
    let at = recorded("linear_ticker")["result"]["timestamp"].as_i64();
    assert_eq!(ticker.ts_us, at.map(|at| at / 1_000));

    let interest = phemex.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("2655.4898834"));
}

#[tokio::test]
async fn the_book_and_the_funding_rate_are_read_from_their_recordings() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    public(&server);
    let book = phemex.order_book(SWAP, 5).await.unwrap();
    assert_eq!(
        (book.asks[0].price, book.asks[0].quantity),
        (d("49472.1"), d("1.866"))
    );
    assert_eq!(book.bids[0].price, d("49472"));

    let rate = phemex.funding_rate(SWAP).await.unwrap();
    assert_eq!(rate.rate, d("0.0000704"));
    assert_eq!(rate.funding_us, 1_798_156_800_000_000);
    assert_eq!(rate.interval_us, Some(28_800_000_000));
}

/// Spot counts prices and sizes in integers. Depth cuts the answer.
#[tokio::test]
async fn a_spot_book_is_scaled_and_cut() {
    let (server, phemex) = phemex(MarketType::Spot).await;
    public(&server);
    let book = phemex.order_book(SPOT, 2).await.unwrap();
    assert_eq!((book.asks.len(), book.bids.len()), (2, 2));
    assert_eq!(
        (book.asks[0].price, book.asks[0].quantity),
        (d("49495.83"), d("0.101792"))
    );
    assert_eq!(book.ts_us, Some(1_798_126_594_562_634));
}

#[tokio::test]
async fn a_missing_book_or_rate_is_an_error() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let empty = Answer::json(json!({"error": null, "id": 0, "result": {"symbol": "BTCUSDT"}}));
    server.on("GET", "/md/v2/orderbook", empty);
    server.on(
        "GET",
        "/contract-biz/public/real-funding-rates",
        ok(json!({"rows": []})),
    );
    assert!(phemex.order_book(SWAP, 5).await.is_err());
    assert!(phemex.funding_rate(SWAP).await.is_err());
}

#[tokio::test]
async fn swap_balances_leave_out_what_is_used() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    server.on_fn("GET", "/g-accounts/accountPositions", |request| {
        let (total, used) = match request.query.as_str() {
            "currency=USDT" => ("1000.5", "200.25"),
            _ => ("0", "0"),
        };
        let account = json!({"accountBalanceRv": total, "totalUsedBalanceRv": used});
        ok(json!({"account": account, "positions": []}))
    });
    server.on_fn("GET", "/accounts/accountPositions", |request| {
        let total = match request.query.as_str() {
            "currency=BTC" => 50_000_000,
            _ => 0,
        };
        let account = json!({"accountBalanceEv": total, "totalUsedBalanceEv": 0});
        ok(json!({"account": account, "positions": []}))
    });
    let balances = phemex.balances().await.unwrap();
    let assets: Vec<_> = balances
        .assets
        .iter()
        .map(|one| (one.asset.as_str(), one.total, one.available))
        .collect();
    assert_eq!(
        assets,
        [
            ("USDT", d("1000.5"), d("800.25")),
            ("BTC", d("0.5"), d("0.5"))
        ]
    );
}

/// An amount that is not there must not pass for zero.
#[tokio::test]
async fn an_unreadable_balance_is_an_error() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    for account in [
        json!({"accountBalanceRv": "1000"}),
        json!({"totalUsedBalanceRv": "1"}),
        json!({"accountBalanceRv": "many", "totalUsedBalanceRv": "1"}),
    ] {
        let data = json!({"account": account, "positions": []});
        server.on("GET", "/g-accounts/accountPositions", ok(data));
        let error = phemex.balances().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse);
    }
}

/// Every wallet of a spot account, each in its own number of places.
#[tokio::test]
async fn spot_balances_are_scaled_by_their_coin() {
    let (server, phemex) = phemex(MarketType::Spot).await;
    let wallets = json!([
        {"currency": "USDT", "balanceEv": 150_000_000_000_i64,
         "lockedTradingBalanceEv": 50_000_000_000_i64, "lockedWithdrawEv": 0},
        {"currency": "SHIB", "balanceEv": 100_000_000,
         "lockedTradingBalanceEv": 0, "lockedWithdrawEv": 0},
    ]);
    server.on("GET", "/spot/wallets", ok(wallets));
    let balances = phemex.balances().await.unwrap();
    let assets: Vec<_> = balances
        .assets
        .iter()
        .map(|one| (one.asset.as_str(), one.total, one.available))
        .collect();
    assert_eq!(
        assets,
        [
            ("USDT", d("1500"), d("1000")),
            ("SHIB", d("1000000"), d("1000000"))
        ]
    );
}

/// The older connection test proves the key with a signed read.
#[tokio::test]
async fn a_connection_test_signs_a_read() {
    let (server, phemex) = phemex(MarketType::Spot).await;
    server.on(
        "GET",
        "/public/time",
        ok(json!({"serverTime": 1_798_127_996_244_i64})),
    );
    server.on(
        "GET",
        "/spot/wallets",
        refused(401, "401 Request unauthorized"),
    );
    let trader: &dyn tradersdk_core::ExchangeTrader = &phemex;
    assert!(trader.test_connection().await.is_err());
    let read = &server.requests_to("GET", "/spot/wallets")[0];
    assert_eq!(signature(read, &credentials()), Signature::Valid);
}

#[tokio::test]
async fn what_the_exchange_does_not_have_is_not_claimed() {
    let (_server, phemex) = phemex(MarketType::Swap).await;
    let can = phemex.capabilities();
    assert!(!can.has(Capability::OpenInterestHistory));
    assert!(!can.has(Capability::ConnectOrders));
    let error = phemex.open_interest_history(SWAP, Interval::H1, None, 10);
    assert_eq!(error.await.unwrap_err().kind(), ErrorKind::Unsupported);
}

/// Open orders may come as a bare list, with either spelling of the ids.
#[tokio::test]
async fn an_order_is_read_from_a_bare_list() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let open = json!([{
        "orderId": "a1", "clOrdId": "mine", "symbol": "BTCUSDT", "side": "Sell",
        "orderType": "Limit", "ordStatus": "PartiallyFilled", "posSide": "Merged",
        "priceRp": "50000", "orderQtyRq": "0.02", "cumQtyRq": "0.01",
        "cumValueRv": "500", "timeInForce": "PostOnly", "reduceOnly": true,
        "actionTimeNs": 1_700_000_000_000_000_000_i64,
    }]);
    server.on("GET", "/g-orders/activeList", ok(open));
    let order = phemex
        .order(SWAP, &OrderId::Client("mine".into()))
        .await
        .unwrap();
    assert_eq!(order.order_id, "a1");
    assert_eq!(order.time_in_force, Some(TimeInForce::PostOnly));
    assert!(order.reduce_only);
    assert_eq!(order.created_us, Some(1_700_000_000_000_000));
    assert_eq!(order.avg_price, Some(d("50000")));
}

/// An order that has ended is asked for by its id.
#[tokio::test]
async fn an_ended_spot_order_is_found_by_its_id() {
    let (server, phemex) = phemex(MarketType::Spot).await;
    server.on(
        "GET",
        "/spot/orders/active",
        refused(10002, "OM_ORDER_NOT_FOUND"),
    );
    let ended = json!([{
        "orderID": "a1", "ordStatus": "Filled", "side": "Buy", "ordType": "Market",
        "qtyType": "ByQuote", "quoteQtyEv": 10_000_000_000_i64,
        "cumBaseQtyEv": 200_000, "cumQuoteQtyEv": 9_900_000_000_i64,
        "createTimeNs": 1_700_000_000_000_000_000_i64,
    }]);
    server.on("GET", "/api-data/spots/orders/by-order-id", ok(ended));
    let order = phemex
        .order(SPOT, &OrderId::Exchange("a1".into()))
        .await
        .unwrap();
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!(order.quote_quantity, Some(d("100")));
    assert_eq!(order.filled, d("0.002"));
    assert_eq!(order.avg_price, Some(d("49500")));
    let asked = &server.requests_to("GET", "/api-data/spots/orders/by-order-id")[0];
    assert_eq!(asked.query, "symbol=sBTCUSDT&orderID=a1");
}

/// A fill a minute, given out newest first and by offset, as Phemex does.
fn serve_fills(server: &MockHttp, now: i64, count: i64) {
    server.on_fn("GET", "/api-data/g-futures/trades", move |request| {
        let query = &request.query;
        let (start, end) = (number(query, "start"), number(query, "end"));
        let (offset, limit) = (number(query, "offset"), number(query, "limit"));
        assert!(limit <= 200, "{query}");
        let found: Vec<Value> = (0..count)
            .map(|n| (n, now - 60_000 - n * 60_000))
            .filter(|(_, at)| (start..=end).contains(at))
            .skip(offset as usize)
            .take(limit as usize)
            .map(|(n, at)| {
                json!({
                    "execID": format!("f{n}"), "orderID": "a1", "symbol": "BTCUSDT",
                    "side": "Buy", "execPriceRp": "47000", "execQtyRq": "0.001",
                    "execFeeRv": "0.01", "currency": "USDT", "tradeType": "Trade",
                    "execStatus": "TakerFill", "transactTimeNs": at * 1_000_000,
                })
            })
            .collect();
        rows(Value::Array(found))
    });
}

#[tokio::test]
async fn fills_are_read_over_more_than_one_page() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let now = timestamp_ms();
    serve_fills(&server, now, 450);

    let since = (now - 10 * HOUR_MS) * 1_000;
    let all = phemex.fills(Some(SWAP), Some(since), 1_000).await.unwrap();
    assert_eq!(all.len(), 450);
    assert_eq!(
        (all[0].fill_id.as_str(), all[449].fill_id.as_str()),
        ("f449", "f0")
    );

    let last = phemex.fills(Some(SWAP), None, 300).await.unwrap();
    assert_eq!(last.len(), 300);
    assert_eq!(
        (last[0].fill_id.as_str(), last[299].fill_id.as_str()),
        ("f299", "f0")
    );

    let first = phemex.fills(Some(SWAP), Some(since), 5).await.unwrap();
    assert_eq!(first[0].fill_id, "f449");
}

/// Candles for longer than one request covers.
#[tokio::test]
async fn candles_are_read_in_more_than_one_request() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let path = "/exchange/public/md/v2/kline/list";
    server.on_fn("GET", path, |request| {
        let (from, to) = (number(&request.query, "from"), number(&request.query, "to"));
        // As the exchange does, refuse a window that ends in the future.
        if to > timestamp_ms() / 1_000 + 60 {
            return refused(30000, "Please double check input arguments");
        }
        let first = from + (60 - from % 60) % 60;
        let found: Vec<Value> = (first..=to)
            .step_by(60)
            .map(|at| json!([at, 60, "1", "1", "2", "1", "2", "3", "4", "BTCUSDT"]))
            .collect();
        rows(Value::Array(found))
    });
    let now = timestamp_ms() / 1_000;
    for since in [Some((now - 200_000) * 1_000_000), None] {
        let found = phemex
            .candles(SWAP, Interval::M1, since, 2_500)
            .await
            .unwrap();
        assert_eq!(found.len(), 2_500);
        let steps = found
            .windows(2)
            .all(|two| two[1].open_us - two[0].open_us == 60_000_000);
        assert!(steps, "a candle is missing or twice");
    }
    assert!(server.requests_to("GET", path).len() >= 6);
}

/// Funding rates come in hundreds, oldest first from a moment.
#[tokio::test]
async fn funding_history_is_read_over_more_than_one_page() {
    let (server, phemex) = phemex(MarketType::Swap).await;
    let now = timestamp_ms();
    let step = 8 * HOUR_MS;
    let path = "/api-data/public/data/funding-rate-history";
    server.on_fn("GET", path, move |request| {
        let query = &request.query;
        let bound = |name: &str| {
            let key = format!("&{name}=");
            query.contains(&key).then(|| number(query, name))
        };
        let (start, end) = (bound("start"), bound("end"));
        let mut times: Vec<i64> = (1..=250)
            .map(|n| now - n * step)
            .rev()
            .filter(|at| start.is_none_or(|start| *at >= start))
            .filter(|at| end.is_none_or(|end| *at <= end))
            .collect();
        match start {
            Some(_) => times.truncate(100),
            None => times = times.split_off(times.len().saturating_sub(100)),
        }
        let found = times
            .iter()
            .map(|at| json!({"symbol": ".BTCUSDTFR8H", "fundingRate": "0.0001", "fundingTime": at}))
            .collect();
        rows(Value::Array(found))
    });
    for since in [Some((now - 260 * step) * 1_000), None] {
        let found = phemex.funding_history(SWAP, since, 220).await.unwrap();
        assert_eq!(found.len(), 220);
        let steps = found
            .windows(2)
            .all(|two| two[1].funding_us - two[0].funding_us == step * 1_000);
        assert!(steps, "a rate is missing or twice");
    }
    let asked = &server.requests_to("GET", path)[0];
    assert!(
        asked.query.starts_with("symbol=.BTCUSDTFR8H&limit=100"),
        "{}",
        asked.query
    );
}
