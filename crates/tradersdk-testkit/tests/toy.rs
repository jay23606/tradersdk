//! The checks against a small invented exchange: the correct adapter passes, and
//! each planted bug is found by the check made for it.

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tradersdk_core::exchange::*;
use tradersdk_core::http::{percent_encode, query, ApiRequest, HttpClient, Method, Mode, Reply};
use tradersdk_core::num;
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::ws::{Frame, WsConfig, WsConnection};
use tradersdk_core::Credentials;
use tradersdk_testkit::{
    check, credentials, failures, Answer, EditSubject, Heard, HedgeSubject, MockHttp, Request,
    Signature, SocketSubject, Subject, WireAmount, WireOrder,
};

const NAME: &str = "toy";

/// What is wrong with the adapter.
#[derive(Debug, Clone, Copy, PartialEq)]
#[repr(u8)]
enum Bug {
    None,
    /// Not a bug: a spot market that buys by coins only.
    BuysByCoins,
    /// Not a bug: an exchange whose orders have no field for a client id.
    NoClientIds,
    /// Such an exchange, with an adapter that asks for orders by a client id.
    ClientIdsAssumed,
    /// Not a bug: an exchange with one position per contract and no reduce-only
    /// orders.
    NoReduceOnly,
    /// An id of the crate is sent instead of that of the caller.
    ClientIdReplaced,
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
    ListOfItsOwn,
    TestnetIgnored,
    SecretInLog,
    /// The change of an order returns the id it had before.
    EditKeepsTheId,
    /// The order WebSocket is there, orders go over HTTP all the same.
    SocketIgnored,
    /// An order lost by the WebSocket is sent again over HTTP.
    LostBySocketRepeated,
    /// Answers are given to the orders in the order they were sent.
    AnswersByTurn,
    /// Without the WebSocket there are no orders.
    RefusedSignInIsFinal,
    /// The WebSocket is opened with the adapter.
    SocketOpenedAtOnce,
    BadSignIn,
}

struct Toy {
    bug: Bug,
    config: ExchangeConfig,
    http: HttpClient,
    orders: OrderSocket,
    /// Ids of the requests over the WebSocket, for [`Bug::AnswersByTurn`].
    sent: Arc<Mutex<VecDeque<String>>>,
    base: String,
    cache: Arc<InstrumentCache>,
}

/// The order WebSocket: an HTTP request in a frame, after a sign-in.
struct Protocol {
    bug: Bug,
    url: String,
    credentials: Credentials,
    sent: Arc<Mutex<VecDeque<String>>>,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let mut connection = WsConnection::connect(WsConfig::new(NAME, &self.url)).await?;
        let text = match self.bug {
            Bug::BadSignIn => "log in",
            _ => "login",
        };
        let sign_in = json!({
            "login": self.credentials.api_key.expose(),
            "sign": hmac_sign(self.credentials.api_secret.expose(), text),
        });
        connection.send(&sign_in.to_string()).await?;
        match connection.next().await? {
            Frame::Text(text) if text.contains("welcome") => Ok(connection),
            other => Err(ExchangeError::new(
                ErrorKind::Authentication,
                NAME,
                format!("{other:?}"),
            )),
        }
    }

    fn read(&self, text: &str) -> Incoming {
        let id = serde_json::from_str::<Value>(text)
            .ok()
            .and_then(|frame| Some(frame.get("id")?.as_str()?.to_string()));
        let Some(id) = id else {
            return Incoming::Other;
        };
        let oldest = self.sent.lock().unwrap().pop_front();
        Incoming::Answer(match self.bug {
            Bug::AnswersByTurn => oldest.unwrap_or(id),
            _ => id,
        })
    }
}

/// The answer to a request over the WebSocket.
fn read_frame<T: serde::de::DeserializeOwned>(text: &str) -> ExchangeResult<T> {
    #[derive(Deserialize)]
    struct Framed {
        status: u16,
        #[serde(default)]
        retry_after: Option<u64>,
        #[serde(default)]
        body: Value,
    }
    let framed: Framed = serde_json::from_str(text)
        .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))?;
    if framed.status == 429 {
        let pause = framed.retry_after.map(Duration::from_secs);
        return Err(ExchangeError::rate_limited(NAME, pause));
    }
    read(&Reply::new(NAME, framed.status, framed.body.to_string()))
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
        let http = HttpClient::new(NAME, config.credentials.clone(), None)?;
        let sent = Arc::<Mutex<VecDeque<String>>>::default();
        let protocol = Protocol {
            bug,
            url: config.ws_url("wss://ws.toy.example/orders"),
            credentials: config.credentials.clone().unwrap_or_default(),
            sent: sent.clone(),
        };
        let orders = OrderSocket::new(&http, protocol);
        if bug == Bug::SocketOpenedAtOnce {
            let orders = orders.clone();
            tokio::spawn(async move { orders.open().await });
        }
        Ok(Arc::new(Self {
            bug,
            http,
            orders,
            sent,
            base: config.http_url(base),
            cache: match bug {
                Bug::ListOfItsOwn => Arc::default(),
                _ => config.instrument_cache(NAME),
            },
            config,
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

    /// Place, change or cancel: over the WebSocket when it is ready.
    async fn write<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        fields: &[(&str, Value)],
    ) -> ExchangeResult<T> {
        let body: Value = fields
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect::<serde_json::Map<_, _>>()
            .into();
        if self.bug == Bug::RefusedSignInIsFinal {
            if let Err(error) = self.orders.open().await {
                if error.kind() == ErrorKind::Authentication {
                    return Err(error);
                }
            }
        }
        let build = |id: &str| {
            self.sent.lock().unwrap().push_back(id.into());
            let frame = json!({"id": id, "method": method.as_str(), "body": body});
            Ok(frame.to_string())
        };
        if self.bug != Bug::SocketIgnored {
            match self.orders.call(build, read_frame).await {
                Some(Err(error))
                    if self.bug == Bug::LostBySocketRepeated
                        && error.kind() == ErrorKind::OutcomeUnknown => {}
                Some(answer) => return answer,
                None => {}
            }
        }
        if method == Method::Delete {
            let text = |value: &Value| value.as_str().unwrap_or_default().to_string();
            let query = query(fields.iter().map(|(name, value)| (*name, text(value))));
            return self
                .signed(method, &format!("/v1/orders?{query}"), None)
                .await;
        }
        self.signed(method, "/v1/orders", Some(body)).await
    }

    fn id_field(&self, id: &OrderId) -> ExchangeResult<(&'static str, Value)> {
        match id {
            OrderId::Exchange(id) => Ok(("id", json!(id))),
            OrderId::Client(_) if self.bug == Bug::NoClientIds => {
                Err(ExchangeError::unsupported(NAME, "client order ids"))
            }
            OrderId::Client(id) => Ok(("client_id", json!(id))),
        }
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
            Capability::ServerTime,
            Capability::Ticker,
            Capability::Balances,
            Capability::ConnectOrders,
            Capability::PlaceOrder,
            Capability::EditOrder,
            Capability::CancelOrder,
            Capability::GetOrder,
        ]);
        match self.bug {
            Bug::MissingCall => listed.with(&[Capability::Fills]),
            Bug::HiddenCall => Capabilities::of(&[
                Capability::ConnectOrders,
                Capability::PlaceOrder,
                Capability::EditOrder,
            ]),
            _ => listed,
        }
    }

    fn order_rules(&self) -> OrderRules {
        let reduces = self.market_type() == MarketType::Swap && self.bug != Bug::NoReduceOnly;
        OrderRules {
            order_types: &[OrderType::Market, OrderType::Limit],
            spot_market_buy: match self.bug {
                Bug::BuysByCoins => MarketUnit::Base,
                _ => MarketUnit::Either,
            },
            reduce_only: reduces,
            position_side: reduces,
            client_id: match self.bug {
                Bug::NoClientIds | Bug::ClientIdsAssumed => None,
                _ => OrderRules::BASIC.client_id,
            },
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

    async fn connect_orders(&self) -> ExchangeResult<()> {
        self.orders.open().await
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
        let kind = if order.price.is_some() {
            "limit"
        } else {
            "market"
        };
        let reduce_only = order.reduce_only && self.bug != Bug::ReduceOnlyDropped;
        let client_id = match self.bug {
            Bug::ClientIdReplaced => Some("mine"),
            _ => order.client_order_id.as_deref(),
        };
        let fields = [
            ("symbol", json!(order.instrument.native)),
            ("side", json!(side.to_string().to_lowercase())),
            ("type", json!(kind)),
            ("contracts", json!(size.map(num::plain))),
            ("quote", json!(quote.map(num::plain))),
            ("price", json!(order.price.map(num::plain))),
            ("reduce_only", json!(reduce_only)),
            (
                "position",
                json!(order.position_side.map(|side| side.to_string())),
            ),
            ("client_id", json!(client_id)),
        ];
        let answer: ExchangeResult<Placed> = self.write(Method::Post, &fields).await;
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

    /// A change makes a new order, as on several exchanges.
    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        amount: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        let instrument = self.instrument(symbol).await?;
        let size = amount.map(|amount| num::plain(instrument.to_contracts(amount)));
        let fields = [
            ("symbol", json!(instrument.native)),
            self.id_field(id)?,
            ("contracts", json!(size)),
            ("price", json!(price.map(num::plain))),
        ];
        let made: Placed = self.write(Method::Put, &fields).await?;
        let client = match id {
            OrderId::Client(id) => Some(id.clone()),
            OrderId::Exchange(_) => None,
        };
        if self.bug == Bug::EditKeepsTheId {
            return EditAck::kept(NAME, id, None, client);
        }
        EditAck::replaced(NAME, Some(made.id), client)
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let mut named = self.id_field(id)?;
        if self.bug == Bug::CancelByWrongId {
            named.1 = json!("0");
        }
        let fields = [("symbol", json!(instrument.native)), named];
        let answer: ExchangeResult<Value> = self.write(Method::Delete, &fields).await;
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
        edit: Some(EditSubject {
            mount: |server| {
                let made = Answer::json(json!({"id": "7310099"}));
                server.on("PUT", "/v1/orders", made);
            },
            id: "7310099",
        }),
        hedged: Some(HedgeSubject {
            mount: |_| {},
            named: true,
        }),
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
        socket: Some(SocketSubject {
            greeting: None,
            read: read_socket,
            answer: |frame, status, body| {
                vec![json!({"id": frame["id"], "status": status, "body": body})]
            },
            rate_limited: |frame| vec![json!({"id": frame["id"], "status": 429, "retry_after": 7})],
            edits: true,
        }),
    }
}

fn read_socket(frame: &Value, credentials: &Credentials) -> Result<Heard, String> {
    if let Some(key) = frame["login"].as_str() {
        if frame["sign"] != hmac_sign(credentials.api_secret.expose(), "login") {
            return Err("the signature does not match".into());
        }
        return Ok(Heard::SignIn {
            accepted: json!("welcome"),
            refused: json!(format!("no such key: {key}")),
        });
    }
    let method = frame["method"].as_str().ok_or("no method")?;
    let request = Request::from_socket(method, "/v1/orders", &frame["body"]);
    Ok(Heard::Order(request))
}

fn spot(build: fn(ExchangeConfig) -> ExchangeResult<Arc<dyn Exchange>>) -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| mount(server, "BTC-USDT", "1", "0.0001"),
        symbol: "BTC/USDT",
        native: "BTC-USDT",
        hedged: None,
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

/// An exchange whose orders do not name the position.
fn unnamed(build: fn(ExchangeConfig) -> ExchangeResult<Arc<dyn Exchange>>) -> Subject {
    Subject {
        hedged: Some(HedgeSubject {
            mount: |_| {},
            named: false,
        }),
        read_order: |request| {
            let order = (subject(|config| Toy::build(config, Bug::None)).read_order)(request)?;
            Ok(WireOrder {
                position: None,
                ..order
            })
        },
        ..subject(build)
    }
}

#[tokio::test]
async fn an_order_can_choose_its_position_by_the_side() {
    const CHECK: &str = "both_sides_of_a_hedged_account_are_named";
    check(&unnamed(|config| Toy::build(config, Bug::None))).await;
    let found = failures(&unnamed(|config| {
        Toy::build(config, Bug::ReduceOnlyDropped)
    }))
    .await;
    assert!(
        found.iter().any(|line| line.starts_with(CHECK)),
        "{found:#?}"
    );
}

#[tokio::test]
async fn the_rules_and_the_subject_agree_on_hedged_accounts() {
    let silent = Subject {
        hedged: None,
        ..subject(|config| Toy::build(config, Bug::None))
    };
    let found = failures(&silent).await;
    assert_eq!(found.len(), 2, "{found:#?}");
    assert!(found[0].contains("Subject::hedged"), "{found:#?}");
}

#[tokio::test]
async fn a_correct_adapter_passes() {
    check(&subject(|config| Toy::build(config, Bug::None))).await;
    check(&spot(|config| Toy::build(config, Bug::None))).await;
    check(&spot(|config| Toy::build(config, Bug::BuysByCoins))).await;
    check(&subject(|config| Toy::build(config, Bug::NoClientIds))).await;
    check(&Subject {
        hedged: None,
        ..subject(|config| Toy::build(config, Bug::NoReduceOnly))
    })
    .await;
}

#[tokio::test]
async fn a_quote_amount_sent_as_coins_is_found() {
    let found = failures(&spot(|config| Toy::build(config, Bug::QuoteSentAsCoins))).await;
    let expected = [
        "a_spot_buy_can_be_sized_in_quote: the size in base coins",
        "a_spot_buy_can_be_sized_in_quote over WebSocket: the size in base coins",
    ];
    assert_eq!(found.len(), expected.len(), "{found:#?}");
    for (line, expected) in found.iter().zip(expected) {
        assert!(line.starts_with(expected), "{line}");
    }
}

/// Every check that sends an order needs the WebSocket, so all of them name
/// the reason.
#[tokio::test]
async fn an_order_socket_that_is_not_used_is_found() {
    for (adapter, reason) in [
        (
            subject(|config| Toy::build(config, Bug::BadSignIn)),
            "the order WebSocket did not open: the signature does not match",
        ),
        (
            subject(|config| Toy::build(config, Bug::SocketIgnored)),
            "went over HTTP although the order WebSocket is open",
        ),
    ] {
        let found = failures(&adapter).await;
        assert!(found.len() > 10, "{found:#?}");
        for line in found {
            assert!(line.contains(" over WebSocket: "), "{line}");
            assert!(line.contains(reason), "{line}");
        }
    }
}

/// Each bug is found by the named checks, first of the orders over HTTP, then
/// of those over the WebSocket. The other checks stay quiet.
macro_rules! planted {
    ($($bug:ident $test:ident: [$($http:ident)*] [$($socket:ident)*];)*) => { $(
        #[tokio::test]
        async fn $test() {
            let found = failures(&subject(|config| Toy::build(config, Bug::$bug))).await;
            let names: Vec<_> = found
                .iter()
                .filter_map(|line| line.split_once(':').map(|(name, _)| name))
                .collect();
            let expected: &[&str] = &[
                $(stringify!($http),)*
                $(concat!(stringify!($socket), " over WebSocket"),)*
            ];
            assert_eq!(names, expected, "{found:#?}");
        }
    )* };
}

planted! {
    HiddenCall hidden_call: [capabilities_are_honest] [];
    MissingCall missing_call: [capabilities_are_honest] [];
    CoinsAsContracts coins_as_contracts:
        [market_orders_arrive_as_asked limit_orders_arrive_as_asked sizes_and_prices_are_rounded]
        [market_orders_arrive_as_asked limit_orders_arrive_as_asked sizes_and_prices_are_rounded];
    ReduceOnlyDropped reduce_only_dropped: [reducing_orders_say_so] [reducing_orders_say_so];
    WrongSideInHedge wrong_side_in_hedge:
        [both_sides_of_a_hedged_account_are_named]
        [both_sides_of_a_hedged_account_are_named];
    RefusalAccepted refusal_accepted:
        [a_refusal_is_reported nothing_secret_is_logged]
        [a_refusal_is_reported nothing_secret_is_logged answers_find_their_orders];
    LostOrderRepeated lost_order_repeated: [a_lost_order_is_unknown_and_not_repeated] [];
    LostOrderIsAFailure lost_order_is_a_failure:
        [a_refusal_is_reported a_lost_order_is_unknown_and_not_repeated
         a_rate_limit_is_reported a_private_call_needs_a_key]
        [a_refusal_is_reported a_lost_order_is_unknown_and_not_repeated
         a_rate_limit_is_reported answers_find_their_orders];
    ClientIdReplaced client_id_replaced:
        [market_orders_arrive_as_asked a_lost_order_is_unknown_and_not_repeated
         a_given_client_id_is_sent_or_refused]
        [market_orders_arrive_as_asked a_lost_order_is_unknown_and_not_repeated
         a_given_client_id_is_sent_or_refused answers_find_their_orders];
    ClientIdsAssumed client_ids_assumed: [cancels_name_the_order] [cancels_name_the_order];
    AnyCancelIsFine any_cancel_is_fine:
        [cancels_name_the_order a_private_call_needs_a_key]
        [cancels_name_the_order];
    CancelByWrongId cancel_by_wrong_id:
        [cancels_name_the_order an_edited_order_can_be_cancelled]
        [cancels_name_the_order an_edited_order_can_be_cancelled];
    EditKeepsTheId edit_keeps_the_id:
        [an_edited_order_can_be_cancelled]
        [an_edited_order_can_be_cancelled];
    UnknownStatusIsNew unknown_status_is_new: [statuses_are_understood] [];
    BadSignature bad_signature: [requests_are_signed] [];
    UnsignedRead unsigned_read: [requests_are_signed] [];
    KeylessOrder keyless_order: [a_private_call_needs_a_key] [];
    ListOfItsOwn list_of_its_own: [clones_of_a_config_share_the_instruments] [];
    TestnetIgnored testnet_ignored: [the_test_environment_is_not_the_real_market] [];
    SecretInLog secret_in_log: [nothing_secret_is_logged] [nothing_secret_is_logged];
    LostBySocketRepeated lost_by_socket_repeated: [] [a_lost_order_is_unknown_and_not_repeated];
    AnswersByTurn answers_by_turn: [] [answers_find_their_orders];
    RefusedSignInIsFinal refused_sign_in_is_final: [] [a_refused_sign_in_stops_no_order];
    SocketOpenedAtOnce socket_opened_at_once: [] [reads_open_no_order_socket];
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
