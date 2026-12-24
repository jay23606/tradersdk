//! The checks against a small invented exchange: the correct adapter passes, and
//! each planted bug is found by the check made for it.

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::*;
use tradersdk_core::http::{percent_encode, query, ApiRequest, HttpClient, Method, Mode, Reply};
use tradersdk_core::num;
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_testkit::{
    check, credentials, failures, Answer, MockHttp, Request, Signature, Subject, WireAmount,
    WireOrder,
};

const NAME: &str = "toy";

/// What is wrong with the adapter.
#[derive(Debug, Clone, Copy, PartialEq)]
#[repr(u8)]
enum Bug {
    None,
    /// Not a bug: a spot market that buys by coins only.
    BuysByCoins,
    QuoteSentAsCoins,
    HiddenCall,
    MissingCall,
    CoinsAsContracts,
    ReduceOnlyDropped,
    WrongSideInHedge,
    RefusalAccepted,
    LostOrderRepeated,
    LostOrderIsAFailure,
    AnyCancelIsFine,
    CancelByWrongId,
    UnknownStatusIsNew,
    BadSignature,
    UnsignedRead,
    KeylessOrder,
    TestnetIgnored,
    SecretInLog,
}

struct Toy {
    bug: Bug,
    config: ExchangeConfig,
    http: HttpClient,
    base: String,
    cache: InstrumentCache,
}

#[derive(Deserialize)]
struct Listed {
    id: String,
    base: String,
    quote: String,
    #[serde(with = "num::dec")]
    size: Decimal,
    #[serde(with = "num::dec")]
    step: Decimal,
    #[serde(with = "num::dec")]
    tick: Decimal,
}

#[derive(Deserialize)]
struct Placed {
    id: String,
}

#[derive(Deserialize)]
struct Found {
    id: String,
    side: String,
    status: String,
}

/// The answer is an object with a code when something is wrong.
fn read<T: serde::de::DeserializeOwned>(reply: &Reply) -> ExchangeResult<T> {
    #[derive(Deserialize)]
    struct Problem {
        code: String,
        error: String,
    }
    if let Ok(problem) = reply.json::<Problem>() {
        let kind = match problem.code.as_str() {
            "1001" => ErrorKind::InsufficientFunds,
            "1404" => ErrorKind::OrderNotFound,
            _ => ErrorKind::Exchange,
        };
        return Err(ExchangeError::new(kind, NAME, problem.error).with_code(problem.code));
    }
    reply.json()
}

impl Toy {
    fn build(config: ExchangeConfig, bug: Bug) -> ExchangeResult<Arc<dyn Exchange>> {
        let base = if bug == Bug::TestnetIgnored {
            "https://api.toy.example"
        } else {
            config.choose(NAME, "https://api.toy.example", None)?
        };
        Ok(Arc::new(Self {
            bug,
            http: HttpClient::new(NAME, config.credentials.clone(), None)?,
            base: config.http_url(base),
            config,
            cache: InstrumentCache::new(),
        }))
    }

    async fn public<T: serde::de::DeserializeOwned>(&self, path: &str) -> ExchangeResult<T> {
        let request = || Ok(ApiRequest::new(Method::Get, format!("{}{path}", self.base)));
        self.http.send(Mode::Read, request, read).await
    }

    async fn signed<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> ExchangeResult<T> {
        let anonymous = Credentials::new("", "");
        let credentials = match self.config.require_credentials(NAME) {
            Err(_) if self.bug == Bug::KeylessOrder => &anonymous,
            other => other?,
        };
        if self.bug == Bug::SecretInLog {
            tracing::trace!("signing with {}", credentials.api_secret.expose());
        }
        let mode = match method {
            Method::Get => Mode::Read,
            _ if self.bug == Bug::LostOrderRepeated => Mode::Read,
            _ => Mode::Write,
        };
        let request = || {
            let body = body.as_ref().map(Value::to_string).unwrap_or_default();
            let mut text = format!("{} {path} {body}", method.as_str());
            if self.bug == Bug::BadSignature {
                text = text.to_lowercase();
            }
            let request = ApiRequest::new(method, format!("{}{path}", self.base)).json(body);
            if self.bug == Bug::UnsignedRead && method == Method::Get {
                return Ok(request);
            }
            Ok(request
                .header("x-key", credentials.api_key.expose())
                .header("x-sign", hmac_sign(credentials.api_secret.expose(), &text)))
        };
        self.http.send(mode, request, read).await
    }
}

#[async_trait]
impl Exchange for Toy {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.config.market_type
    }

    fn capabilities(&self) -> Capabilities {
        let listed = Capabilities::of(&[
            Capability::Ticker,
            Capability::Balances,
            Capability::PlaceOrder,
            Capability::CancelOrder,
            Capability::GetOrder,
        ]);
        match self.bug {
            Bug::MissingCall => listed.with(&[Capability::Fills]),
            Bug::HiddenCall => Capabilities::of(&[Capability::PlaceOrder]),
            _ => listed,
        }
    }

    fn order_rules(&self) -> OrderRules {
        let swap = self.market_type() == MarketType::Swap;
        OrderRules {
            order_types: &[OrderType::Market, OrderType::Limit],
            spot_market_buy: match self.bug {
                Bug::BuysByCoins => MarketUnit::Base,
                _ => MarketUnit::Either,
            },
            reduce_only: swap,
            position_side: swap,
            ..OrderRules::BASIC
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let listed: Vec<Listed> = self.public("/v1/instruments").await?;
        Ok(listed
            .into_iter()
            .map(|item| {
                let instrument = match self.market_type() {
                    MarketType::Spot => Instrument::spot(item.id, &item.base, &item.quote),
                    MarketType::Swap => {
                        Instrument::perp(item.id, &item.base, &item.quote, &item.quote)
                    }
                };
                instrument
                    .with_contract_size(item.size)
                    .with_lots(item.step, Some(item.step), None)
                    .with_tick(item.tick)
            })
            .collect())
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        self.public("/v1/time").await
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        #[derive(Deserialize)]
        struct Quote {
            #[serde(with = "num::dec")]
            bid: Decimal,
            #[serde(with = "num::dec")]
            ask: Decimal,
        }
        let instrument = self.instrument(symbol).await?;
        let path = format!("/v1/ticker/{}", instrument.native);
        let quote: Quote = self.public(&path).await?;
        Ok(Ticker {
            symbol: instrument.symbol.clone(),
            bid: Some(quote.bid),
            ask: Some(quote.ask),
            ..Ticker::default()
        })
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        let _: Value = self.signed(Method::Get, "/v1/balances", None).await?;
        Ok(Balances::default())
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let (size, quote) = match (self.bug, order.amount) {
            (Bug::CoinsAsContracts, _) => (order.quantity(), None),
            (Bug::QuoteSentAsCoins, Amount::Quote(value)) => (Some(value), None),
            (_, Amount::Quote(value)) => (None, Some(value)),
            _ => (order.contracts(), None),
        };
        let mut side = order.side;
        if self.bug == Bug::WrongSideInHedge && order.position_side == Some(PositionSide::Short) {
            side = side.opposite();
        }
        let body = json!({
            "symbol": order.instrument.native,
            "side": side.to_string().to_lowercase(),
            "type": if order.price.is_some() { "limit" } else { "market" },
            "contracts": size.map(num::plain),
            "quote": quote.map(num::plain),
            "price": order.price.map(num::plain),
            "reduce_only": order.reduce_only && self.bug != Bug::ReduceOnlyDropped,
            "position": order.position_side.map(|side| side.to_string()),
            "client_id": order.client_order_id,
        });
        let answer: ExchangeResult<Placed> =
            self.signed(Method::Post, "/v1/orders", Some(body)).await;
        match answer {
            Ok(placed) => Ok(OrderAck::new(order, placed.id)),
            Err(error) if self.bug == Bug::RefusalAccepted && error.code() == Some("1001") => {
                Ok(OrderAck::new(order, "0"))
            }
            Err(error) if self.bug == Bug::LostOrderIsAFailure => {
                Err(error.with_kind(ErrorKind::Network))
            }
            Err(error) => Err(error),
        }
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let key = match id {
            OrderId::Exchange(_) => "id",
            OrderId::Client(_) => "client_id",
        };
        let value = match self.bug {
            Bug::CancelByWrongId => "0",
            _ => id.as_str(),
        };
        let query = query([("symbol", instrument.native.as_str()), (key, value)]);
        let path = format!("/v1/orders?{query}");
        let answer: ExchangeResult<Value> = self.signed(Method::Delete, &path, None).await;
        match answer {
            Err(_) if self.bug == Bug::AnyCancelIsFine => Ok(()),
            other => other.map(|_| ()),
        }
    }

    async fn order(&self, _symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let path = format!("/v1/orders?id={}", percent_encode(id.as_str()));
        let found: Found = self.signed(Method::Get, &path, None).await?;
        let status = match found.status.as_str() {
            "open" => OrderStatus::New,
            "done" => OrderStatus::Filled,
            _ if self.bug == Bug::UnknownStatusIsNew => OrderStatus::New,
            _ => OrderStatus::Unknown,
        };
        let side = found
            .side
            .parse()
            .map_err(|_| ExchangeError::invalid_response(NAME, "a strange side"))?;
        Ok(Order::new(
            found.id,
            "BTC/USDT:USDT",
            side,
            status,
            found.status,
        ))
    }
}

fn subject(build: fn(ExchangeConfig) -> ExchangeResult<Arc<dyn Exchange>>) -> Subject {
    Subject {
        market: MarketType::Swap,
        build,
        testnet: false,
        credentials,
        mount: |server| {
            mount(server, "BTC-PERP", "0.01", "1");
        },
        symbol: "BTC/USDT:USDT",
        native: "BTC-PERP",
        quantity: "0.05",
        price: "50000.5",
        order: ("POST", "/v1/orders"),
        read_order: |request| {
            let body = request.json();
            let decimal = |name: &str| body[name].as_str().and_then(|text| text.parse().ok());
            Ok(WireOrder {
                symbol: body["symbol"].as_str().ok_or("no symbol")?.into(),
                side: match body["side"].as_str() {
                    Some("buy") => OrderSide::Buy,
                    Some("sell") => OrderSide::Sell,
                    other => return Err(format!("the side is {other:?}")),
                },
                market: body["type"] == "market",
                amount: match (decimal("contracts"), decimal("quote")) {
                    (Some(size), None) => WireAmount::Contracts(size),
                    (None, Some(value)) => WireAmount::Quote(value),
                    other => return Err(format!("the size is {other:?}")),
                },
                price: decimal("price"),
                reduce_only: body["reduce_only"] == true,
                position: match body["position"].as_str() {
                    Some("long") => Some(PositionSide::Long),
                    Some("short") => Some(PositionSide::Short),
                    _ => None,
                },
                client_order_id: request.field("client_id"),
            })
        },
        accepted: |_| Answer::json(json!({"id": "7310042"})),
        refused: (
            || Answer::json(json!({"code": "1001", "error": "not enough margin"})),
            ErrorKind::InsufficientFunds,
            "1001",
        ),
        cancel: ("DELETE", "/v1/orders"),
        cancel_unknown: || Answer::json(json!({"code": "1404", "error": "no such order"})),
        cancel_requests: 1,
        mount_order: |server, status| {
            let order = json!({"id": "7310042", "side": "buy", "status": status});
            server.on("GET", "/v1/orders", Answer::json(order));
        },
        statuses: &[
            ("open", OrderStatus::New),
            ("done", OrderStatus::Filled),
            ("melted", OrderStatus::Unknown),
        ],
        signature,
    }
}

fn spot(build: fn(ExchangeConfig) -> ExchangeResult<Arc<dyn Exchange>>) -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| mount(server, "BTC-USDT", "1", "0.0001"),
        symbol: "BTC/USDT",
        native: "BTC-USDT",
        ..subject(build)
    }
}

fn mount(server: &MockHttp, id: &str, size: &str, step: &str) {
    let list = json!([{
        "id": id, "base": "BTC", "quote": "USDT",
        "size": size, "step": step, "tick": "0.5",
    }]);
    server.on("GET", "/v1/instruments", Answer::json(list));
    let quote = json!({"bid": "49990", "ask": "50010"});
    server.on("GET", &format!("/v1/ticker/{id}"), Answer::json(quote));
}

fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let Some(sent) = request.header("x-sign") else {
        return Signature::Missing;
    };
    let target = match request.query.as_str() {
        "" => request.path.clone(),
        query => format!("{}?{query}", request.path),
    };
    let text = format!("{} {target} {}", request.method, request.body);
    if request.header("x-key") != Some(credentials.api_key.expose()) {
        Signature::Wrong("another key".into())
    } else if sent != hmac_sign(credentials.api_secret.expose(), &text) {
        Signature::Wrong("the signature does not match".into())
    } else {
        Signature::Valid
    }
}

#[tokio::test]
async fn a_correct_adapter_passes() {
    check(&subject(|config| Toy::build(config, Bug::None))).await;
    check(&spot(|config| Toy::build(config, Bug::None))).await;
    check(&spot(|config| Toy::build(config, Bug::BuysByCoins))).await;
}

#[tokio::test]
async fn a_quote_amount_sent_as_coins_is_found() {
    let found = failures(&spot(|config| Toy::build(config, Bug::QuoteSentAsCoins))).await;
    assert_eq!(found.len(), 1, "{found:#?}");
    assert!(found[0].starts_with("a_spot_buy_can_be_sized_in_quote: the size in base coins"));
}

/// Each bug is found by the named check, and the other checks stay quiet unless
/// the bug concerns them too.
macro_rules! planted {
    ($($bug:ident: $($check:literal)+;)*) => {
        #[tokio::test]
        async fn every_planted_bug_is_found() {
            $(
                let found = failures(&subject(|config| Toy::build(config, Bug::$bug))).await;
                let names: Vec<_> = found
                    .iter()
                    .filter_map(|line| line.split_once(':').map(|(name, _)| name))
                    .collect();
                assert_eq!(names, [$($check),+], "{:?}: {found:#?}", Bug::$bug);
            )*
        }
    };
}

planted! {
    HiddenCall: "capabilities_are_honest";
    MissingCall: "capabilities_are_honest";
    CoinsAsContracts: "market_orders_arrive_as_asked" "limit_orders_arrive_as_asked"
        "sizes_and_prices_are_rounded";
    ReduceOnlyDropped: "reducing_orders_say_so";
    WrongSideInHedge: "both_sides_of_a_hedged_account_are_named";
    RefusalAccepted: "a_refusal_is_reported" "nothing_secret_is_logged";
    LostOrderRepeated: "a_lost_order_is_unknown_and_not_repeated";
    LostOrderIsAFailure: "a_refusal_is_reported" "a_lost_order_is_unknown_and_not_repeated"
        "a_rate_limit_is_reported" "a_private_call_needs_a_key";
    AnyCancelIsFine: "cancels_name_the_order" "a_private_call_needs_a_key";
    CancelByWrongId: "cancels_name_the_order";
    UnknownStatusIsNew: "statuses_are_understood";
    BadSignature: "requests_are_signed";
    UnsignedRead: "requests_are_signed";
    KeylessOrder: "a_private_call_needs_a_key";
    TestnetIgnored: "the_test_environment_is_not_the_real_market";
    SecretInLog: "nothing_secret_is_logged";
}

/// A request to a path the subject did not mount is visible to a test.
#[tokio::test]
async fn an_unmounted_path_is_reported() {
    let server = MockHttp::start().await;
    let config = ExchangeConfig::new(MarketType::Swap).http_host(server.url());
    let toy = Toy::build(config, Bug::None).unwrap();
    assert!(toy.server_time_us().await.is_err());
    assert_eq!(server.unexpected()[0].path, "/v1/time");
}
