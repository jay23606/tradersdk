//! The [`Exchange`] of MEXC.

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::{Method, Mode};
use tradersdk_core::num;
use tradersdk_core::Credentials;

use crate::api::{futures_kind, Access, Api};
use crate::config::{HTTP, NAME};
use crate::wire::*;
use crate::{account, history};

const SPOT: Capabilities = Capabilities::of(&[
    Capability::ServerTime,
    Capability::Ticker,
    Capability::OrderBook,
    Capability::Candles,
    Capability::PublicTrades,
    Capability::Balances,
    Capability::PlaceOrder,
    Capability::CancelOrder,
    Capability::CancelAllOrders,
    Capability::GetOrder,
    Capability::OpenOrders,
    Capability::OrderHistory,
    Capability::Fills,
    Capability::AccountEvents,
]);

const SWAP: Capabilities = SPOT.with(&[
    Capability::FundingRate,
    Capability::FundingHistory,
    Capability::OpenInterest,
    Capability::Positions,
    Capability::SetLeverage,
    Capability::PositionMode,
    Capability::EditOrder,
]);

const SPOT_RULES: OrderRules = OrderRules {
    spot_market_buy: MarketUnit::Either,
    reduce_only: false,
    position_side: false,
    ..OrderRules::BASIC
};

const SWAP_RULES: OrderRules = OrderRules {
    trigger_by: &[TriggerBy::Last, TriggerBy::Mark, TriggerBy::Index],
    attached_exits: true,
    ..OrderRules::BASIC
};

/// Rows of one page of open orders.
const OPEN_PAGE: usize = 100;

/// MEXC spot or perpetual contracts.
#[derive(Clone)]
pub struct MexcTrader {
    api: Api,
    cache: Arc<InstrumentCache>,
}

impl MexcTrader {
    /// MEXC has no test environment: a config that asks for one is refused.
    pub fn with_config(config: ExchangeConfig) -> ExchangeResult<Self> {
        config.choose(NAME, HTTP, None)?;
        Self::build(config)
    }

    /// A trader with API keys. Empty keys leave it public only. With
    /// `testnet` every call fails, because MEXC has no test environment.
    ///
    /// # Panics
    ///
    /// When the HTTP client cannot start.
    pub fn new(api_key: &str, api_secret: &str, testnet: bool, market_type: MarketType) -> Self {
        let mut config = ExchangeConfig::new(market_type).testnet(testnet);
        if !api_key.is_empty() && !api_secret.is_empty() {
            config = config.credentials(Credentials::new(api_key, api_secret));
        }
        Self::build(config).expect("the HTTP client starts")
    }

    fn build(config: ExchangeConfig) -> ExchangeResult<Self> {
        Ok(Self {
            cache: config.instrument_cache(NAME),
            api: Api::new(config)?,
        })
    }

    pub(crate) fn api(&self) -> &Api {
        &self.api
    }

    fn is_spot(&self) -> bool {
        self.api.config().market_type == MarketType::Spot
    }

    fn contracts_only(&self, call: &str) -> ExchangeResult<()> {
        match self.is_spot() {
            true => Err(self.unsupported(call)),
            false => Ok(()),
        }
    }

    /// The instrument of `symbol`, when a call takes one.
    pub(crate) async fn scope(
        &self,
        symbol: Option<&str>,
    ) -> ExchangeResult<Option<Arc<Instrument>>> {
        match symbol {
            Some(symbol) => Ok(Some(self.instrument(symbol).await?)),
            None => Ok(None),
        }
    }

    /// Parameters of a spot call about one symbol.
    fn of(instrument: &Instrument) -> Vec<(&'static str, String)> {
        vec![("symbol", instrument.native.clone())]
    }

    async fn contract_ticker(&self, instrument: &Instrument) -> ExchangeResult<FuturesTicker> {
        self.api
            .get(
                Access::Public,
                "/api/v1/contract/ticker",
                &Self::of(instrument),
            )
            .await
    }

    pub(crate) async fn open_rows(
        &self,
        instrument: Option<&Instrument>,
    ) -> ExchangeResult<Vec<PositionRow>> {
        let params = instrument.map(Self::of).unwrap_or_default();
        let rows: Vec<PositionRow> = self
            .api
            .get(
                Access::Signed,
                "/api/v1/private/position/open_positions",
                &params,
            )
            .await?;
        Ok(rows
            .into_iter()
            .filter(|row| row.hold_vol > Decimal::ZERO)
            .collect())
    }

    async fn leverage_rows(&self, instrument: &Instrument) -> ExchangeResult<Vec<LeverageRow>> {
        self.api
            .get(
                Access::Signed,
                "/api/v1/private/position/leverage",
                &Self::of(instrument),
            )
            .await
    }

    async fn current_position_mode(&self) -> ExchangeResult<PositionMode> {
        #[derive(Deserialize)]
        struct Mode(#[serde(with = "num::int")] i64);
        let mode: Mode = self
            .api
            .get(
                Access::Signed,
                "/api/v1/private/position/position_mode",
                &[],
            )
            .await?;
        match mode.0 {
            1 => Ok(PositionMode::Hedge),
            2 => Ok(PositionMode::OneWay),
            other => Err(ExchangeError::invalid_response(
                NAME,
                format!("position mode {other}"),
            )),
        }
    }

    async fn submit_spot(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let kind = match (order.order_type, order.time_in_force) {
            (OrderType::Market, _) => "MARKET",
            (OrderType::Limit, TimeInForce::GTC) => "LIMIT",
            (OrderType::Limit, TimeInForce::IOC) => "IMMEDIATE_OR_CANCEL",
            (OrderType::Limit, TimeInForce::FOK) => "FILL_OR_KILL",
            (OrderType::Limit, TimeInForce::PostOnly | TimeInForce::GTX) => "LIMIT_MAKER",
            _ => return Err(self.unsupported("this order type")),
        };
        let mut params = Self::of(&order.instrument);
        params.push((
            "side",
            match order.side {
                OrderSide::Buy => "BUY",
                OrderSide::Sell => "SELL",
            }
            .to_owned(),
        ));
        params.push(("type", kind.to_owned()));
        match order.amount {
            Amount::Base(quantity) => params.push(("quantity", num::plain(quantity))),
            Amount::Quote(amount) => params.push(("quoteOrderQty", num::plain(amount))),
        }
        if let Some(price) = order.price {
            params.push(("price", num::plain(price)));
        }
        params.push(("newClientOrderId", order.client_id().to_owned()));

        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Created {
            #[serde(with = "num::text")]
            order_id: String,
            #[serde(default, with = "num::ms_opt")]
            transact_time: Option<i64>,
        }
        let created: Created = self
            .api
            .spot(
                Method::Post,
                Mode::Write,
                Access::Signed,
                "/api/v3/order",
                &params,
            )
            .await?;
        let mut ack = OrderAck::new(order, created.order_id);
        ack.ts_us = created.transact_time;
        Ok(ack)
    }

    async fn submit_contract(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let instrument = &order.instrument;
        let Some(contracts) = order.contracts() else {
            return Err(ExchangeError::invalid_order(
                NAME,
                "a contract order needs a size in coins",
            ));
        };
        let kind = match (order.order_type, order.time_in_force) {
            (OrderType::Market, _) => 5,
            (OrderType::Limit, TimeInForce::GTC) => 1,
            (OrderType::Limit, TimeInForce::PostOnly | TimeInForce::GTX) => 2,
            (OrderType::Limit, TimeInForce::IOC) => 3,
            (OrderType::Limit, TimeInForce::FOK) => 4,
            _ => return Err(self.unsupported("this order type")),
        };
        let mut body = Map::new();
        body.insert("symbol".into(), json!(instrument.native));
        body.insert("type".into(), json!(kind));
        body.insert("vol".into(), number(contracts)?);
        if let Some(price) = order.price {
            body.insert("price".into(), number(price)?);
        }
        for (exit, price_field, trend_field) in [
            (&order.take_profit, "takeProfitPrice", "profitTrend"),
            (&order.stop_loss, "stopLossPrice", "lossTrend"),
        ] {
            let Some(exit) = exit else { continue };
            // An exit that travels with the order leaves at the market price.
            if exit.order_price.is_some() {
                return Err(ExchangeError::invalid_order(
                    NAME,
                    "a take profit or stop loss of an order cannot have a limit price",
                ));
            }
            body.insert(price_field.into(), number(exit.trigger_price)?);
            let trend = match exit.trigger_by {
                TriggerBy::Last => 1,
                TriggerBy::Mark => 2,
                TriggerBy::Index => 3,
            };
            body.insert(trend_field.into(), json!(trend));
        }
        body.insert("externalOid".into(), json!(order.client_order_id));

        // Sides are 1 open long, 2 close short, 3 open short, 4 close long.
        let closing = order.closes_position();
        let buy = order.side == OrderSide::Buy;
        let side = match (buy, closing) {
            (true, false) => 1,
            (true, true) => 2,
            (false, false) => 3,
            (false, true) => 4,
        };
        body.insert("side".into(), json!(side));
        match order.position_side {
            Some(_) => {
                body.insert("positionMode".into(), json!(1));
            }
            None if order.reduce_only => {
                body.insert("reduceOnly".into(), json!(true));
            }
            None => {}
        }

        // The margin mode travels with every order, so it is read from the
        // account: from the position that closes, else from the settings.
        let position_type: i64 = match order.position_side {
            Some(PositionSide::Long) => 1,
            Some(PositionSide::Short) => 2,
            None if buy != closing => 1,
            None => 2,
        };
        let cross = 2;
        if closing {
            let position = self
                .open_rows(Some(instrument))
                .await?
                .into_iter()
                .find(|row| row.symbol == instrument.native && row.position_type == position_type);
            match position {
                Some(position) => {
                    body.insert("openType".into(), json!(position.open_type));
                    let id = position.position_id.parse::<i64>().map_err(|_| {
                        ExchangeError::invalid_response(NAME, "a position id that is no number")
                    })?;
                    body.insert("positionId".into(), json!(id));
                }
                None => {
                    body.insert("openType".into(), json!(cross));
                }
            }
        } else {
            let settings = self
                .leverage_rows(instrument)
                .await?
                .into_iter()
                .find(|row| row.position_type == position_type);
            match settings {
                Some(settings) => {
                    body.insert("openType".into(), json!(settings.open_type));
                    body.insert("leverage".into(), json!(settings.leverage));
                }
                None => {
                    body.insert("openType".into(), json!(cross));
                }
            }
        }

        let created: Value = self
            .api
            .post("/api/v1/private/order/create", &Value::Object(body))
            .await?;
        // The id comes alone, or with the time of the order.
        let (id, time) = match &created {
            Value::Object(fields) => (
                fields.get("orderId"),
                fields.get("ts").and_then(Value::as_i64),
            ),
            other => (Some(other), None),
        };
        let id = match id {
            Some(Value::String(id)) if !id.is_empty() => id.clone(),
            Some(Value::Number(id)) => id.to_string(),
            // The order was taken, but nothing names it.
            _ => {
                return Err(ExchangeError::new(
                    ErrorKind::OutcomeUnknown,
                    NAME,
                    "the order was accepted without an id",
                ))
            }
        };
        let mut ack = OrderAck::new(order, id);
        ack.ts_us = time.map(|ms| ms * 1_000);
        Ok(ack)
    }

    async fn contract_order(
        &self,
        instrument: &Instrument,
        id: &OrderId,
    ) -> ExchangeResult<FuturesOrder> {
        let path = match id {
            OrderId::Exchange(id) => format!(
                "/api/v1/private/order/get/{}",
                tradersdk_core::http::percent_encode(id)
            ),
            OrderId::Client(id) => format!(
                "/api/v1/private/order/external/{}/{}",
                instrument.native,
                tradersdk_core::http::percent_encode(id)
            ),
        };
        let found: Option<FuturesOrder> = self.api.get(Access::Signed, &path, &[]).await?;
        found
            .filter(|order| order.symbol == instrument.native)
            .ok_or_else(|| {
                ExchangeError::new(
                    ErrorKind::OrderNotFound,
                    NAME,
                    format!("no order {} on {}", id.as_str(), instrument.symbol),
                )
            })
    }

    async fn cancel_contract(&self, instrument: &Instrument, id: &OrderId) -> ExchangeResult<()> {
        let (path, body) = match id {
            OrderId::Exchange(id) => ("/api/v1/private/order/cancel", json!([id])),
            OrderId::Client(id) => (
                "/api/v1/private/order/cancel_with_external",
                json!({"symbol": instrument.native, "externalOid": id}),
            ),
        };
        let answer: Value = self.api.post(path, &body).await?;
        // The request succeeds even when the order was not cancelled: each row
        // says what happened.
        let row = match &answer {
            Value::Array(rows) => rows.first(),
            other => Some(other),
        };
        let code = row
            .and_then(|row| row.get("errorCode"))
            .and_then(Value::as_i64);
        match code {
            Some(0) => Ok(()),
            Some(code) => {
                let message = row
                    .and_then(|row| row.get("errorMsg"))
                    .and_then(Value::as_str)
                    .unwrap_or("the order was not cancelled");
                let kind = futures_kind(code, path).unwrap_or(ErrorKind::Exchange);
                Err(ExchangeError::new(kind, NAME, message).with_code(code.to_string()))
            }
            None => Err(ExchangeError::new(
                ErrorKind::OutcomeUnknown,
                NAME,
                "the answer does not say whether the order was cancelled",
            )),
        }
    }
}

/// A decimal as a JSON number, which the futures API takes.
fn number(value: Decimal) -> ExchangeResult<Value> {
    serde_json::from_str(&num::plain(value))
        .map_err(|_| ExchangeError::invalid_order(NAME, format!("{value} is not a number")))
}

#[async_trait]
impl Exchange for MexcTrader {
    fn name(&self) -> &'static str {
        NAME
    }

    fn market_type(&self) -> MarketType {
        self.api.config().market_type
    }

    fn capabilities(&self) -> Capabilities {
        match self.is_spot() {
            true => SPOT,
            false => SWAP,
        }
    }

    fn order_rules(&self) -> OrderRules {
        match self.is_spot() {
            true => SPOT_RULES,
            false => SWAP_RULES,
        }
    }

    fn instrument_cache(&self) -> &InstrumentCache {
        &self.cache
    }

    async fn load_instruments(&self) -> ExchangeResult<Vec<Instrument>> {
        let mut instruments = Vec::new();
        if self.is_spot() {
            let info: SpotInfo = self
                .api
                .spot(
                    Method::Get,
                    Mode::Read,
                    Access::Public,
                    "/api/v3/exchangeInfo",
                    &[],
                )
                .await?;
            for row in info.symbols {
                let name = row["symbol"].as_str().unwrap_or("?").to_owned();
                let read = serde_json::from_value::<SpotSymbol>(row)
                    .map_err(|error| ExchangeError::invalid_response(NAME, error.to_string()))
                    .and_then(SpotSymbol::instrument);
                match read {
                    Ok(instrument) => instruments.push(instrument),
                    Err(error) => tracing::warn!("mexc: {name} is left out: {error}"),
                }
            }
        } else {
            let rows: Vec<Value> = self
                .api
                .get(Access::Public, "/api/v1/contract/detail", &[])
                .await?;
            for row in rows {
                let name = row["symbol"].as_str().unwrap_or("?").to_owned();
                match serde_json::from_value::<Contract>(row) {
                    Ok(contract) if contract.is_perpetual() => {
                        instruments.push(contract.instrument());
                    }
                    Ok(_) => {}
                    Err(error) => tracing::warn!("mexc: {name} is left out: {error}"),
                }
            }
        }
        Ok(instruments)
    }

    async fn server_time_us(&self) -> ExchangeResult<i64> {
        if self.is_spot() {
            let time: ServerTime = self
                .api
                .spot(Method::Get, Mode::Read, Access::Public, "/api/v3/time", &[])
                .await?;
            return Ok(time.server_time);
        }
        #[derive(Deserialize)]
        struct Time(#[serde(with = "num::ms")] i64);
        let time: Time = self
            .api
            .get(Access::Public, "/api/v1/contract/ping", &[])
            .await?;
        Ok(time.0)
    }

    async fn ticker(&self, symbol: &str) -> ExchangeResult<Ticker> {
        let instrument = self.instrument(symbol).await?;
        if !self.is_spot() {
            let ticker = self.contract_ticker(&instrument).await?;
            return Ok(ticker.ticker(&instrument));
        }
        let ticker: SpotTicker = self
            .api
            .spot(
                Method::Get,
                Mode::Read,
                Access::Public,
                "/api/v3/ticker/24hr",
                &Self::of(&instrument),
            )
            .await?;
        Ok(ticker.ticker(&instrument.symbol))
    }

    async fn order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBook> {
        let instrument = self.instrument(symbol).await?;
        if self.is_spot() {
            let mut params = Self::of(&instrument);
            params.push(("limit", depth.clamp(1, 5000).to_string()));
            let book: SpotDepth = self
                .api
                .spot(
                    Method::Get,
                    Mode::Read,
                    Access::Public,
                    "/api/v3/depth",
                    &params,
                )
                .await?;
            return Ok(book.book(&instrument.symbol));
        }
        let depth = depth.max(1);
        let path = format!("/api/v1/contract/depth/{}", instrument.native);
        let book: FuturesDepth = self
            .api
            .get(Access::Public, &path, &[("limit", depth.to_string())])
            .await?;
        Ok(book.book(&instrument, depth as usize))
    }

    async fn candles(
        &self,
        symbol: &str,
        interval: Interval,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Candle>> {
        let instrument = self.instrument(symbol).await?;
        history::candles(self, &instrument, interval, since_us, limit).await
    }

    async fn public_trades(&self, symbol: &str, limit: u32) -> ExchangeResult<Vec<PublicTrade>> {
        let instrument = self.instrument(symbol).await?;
        let mut trades: Vec<PublicTrade> = if self.is_spot() {
            let mut params = Self::of(&instrument);
            params.push(("limit", limit.clamp(1, 1000).to_string()));
            let rows: Vec<SpotTrade> = self
                .api
                .spot(
                    Method::Get,
                    Mode::Read,
                    Access::Public,
                    "/api/v3/trades",
                    &params,
                )
                .await?;
            rows.into_iter()
                .map(|row| row.trade(&instrument.symbol))
                .collect()
        } else {
            let path = format!("/api/v1/contract/deals/{}", instrument.native);
            let params = [("limit", limit.clamp(1, 100).to_string())];
            let rows: Vec<FuturesDeal> = self.api.get(Access::Public, &path, &params).await?;
            rows.into_iter()
                .map(|row| row.trade(&instrument))
                .collect::<ExchangeResult<Vec<_>>>()?
        };
        trades.sort_by_key(|trade| trade.ts_us);
        history::newest(&mut trades, limit);
        Ok(trades)
    }

    async fn funding_rate(&self, symbol: &str) -> ExchangeResult<FundingRate> {
        self.contracts_only("funding_rate")?;
        let instrument = self.instrument(symbol).await?;
        let path = format!("/api/v1/contract/funding_rate/{}", instrument.native);
        let funding: Funding = self.api.get(Access::Public, &path, &[]).await?;
        funding.rate(&instrument.symbol)
    }

    async fn funding_history(
        &self,
        symbol: &str,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<FundingRate>> {
        self.contracts_only("funding_history")?;
        let instrument = self.instrument(symbol).await?;
        history::funding(self, &instrument, since_us, limit).await
    }

    async fn open_interest(&self, symbol: &str) -> ExchangeResult<OpenInterest> {
        self.contracts_only("open_interest")?;
        let instrument = self.instrument(symbol).await?;
        self.contract_ticker(&instrument)
            .await?
            .open_interest(&instrument)
    }

    async fn balances(&self) -> ExchangeResult<Balances> {
        if self.is_spot() {
            let account: SpotAccount = self
                .api
                .spot(
                    Method::Get,
                    Mode::Read,
                    Access::Signed,
                    "/api/v3/account",
                    &[],
                )
                .await?;
            let assets = account
                .balances
                .into_iter()
                .map(|row| {
                    let free = row.free.unwrap_or_default();
                    AssetBalance {
                        total: free + row.locked.unwrap_or_default(),
                        available: free,
                        asset: row.asset,
                    }
                })
                .filter(|asset| !asset.total.is_zero())
                .collect();
            return Ok(Balances {
                assets,
                equity: None,
                available: None,
                currency: None,
            });
        }
        let rows: Vec<FuturesAsset> = self
            .api
            .get(Access::Signed, "/api/v1/private/account/assets", &[])
            .await?;
        let usdt = rows.iter().find(|row| row.currency == "USDT");
        let (equity, available) = (
            usdt.map(|row| row.equity),
            usdt.map(|row| row.available_balance),
        );
        let currency = usdt.map(|row| row.currency.clone());
        let assets = rows
            .into_iter()
            .filter(|row| !row.equity.is_zero() || !row.available_balance.is_zero())
            .map(|row| AssetBalance {
                asset: row.currency,
                total: row.equity,
                available: row.available_balance,
            })
            .collect();
        Ok(Balances {
            assets,
            equity,
            available,
            currency,
        })
    }

    async fn positions(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Position>> {
        self.contracts_only("positions")?;
        let instrument = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let names = Names(&book);
        let rows = self.open_rows(instrument.as_deref()).await?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let hedged = self.current_position_mode().await? == PositionMode::Hedge;
        rows.into_iter()
            .filter(|row| {
                instrument
                    .as_ref()
                    .is_none_or(|instrument| row.symbol == instrument.native)
            })
            .map(|row| row.position(&names, hedged))
            .collect()
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        self.contracts_only("set_leverage")?;
        let instrument = self.instrument(symbol).await?;
        let positions = self.open_rows(Some(&instrument)).await?;
        let settings = self.leverage_rows(&instrument).await?;
        const PATH: &str = "/api/v1/private/position/change_leverage";
        // Longs and shorts have a leverage each. A side with a position is
        // changed by its id, one without by its name.
        for position_type in [1, 2] {
            let current = settings
                .iter()
                .find(|row| row.position_type == position_type);
            if current.is_some_and(|row| row.leverage == i64::from(leverage)) {
                continue;
            }
            let position = positions
                .iter()
                .find(|row| row.symbol == instrument.native && row.position_type == position_type);
            let body = match position {
                Some(position) => {
                    let id = position.position_id.parse::<i64>().map_err(|_| {
                        ExchangeError::invalid_response(NAME, "a position id that is no number")
                    })?;
                    json!({"positionId": id, "leverage": leverage})
                }
                None => json!({
                    "symbol": instrument.native,
                    "leverage": leverage,
                    "openType": current.map_or(2, |row| row.open_type),
                    "positionType": position_type,
                }),
            };
            let _: Value = self.api.post(PATH, &body).await?;
        }
        Ok(())
    }

    async fn position_mode(&self, symbol: &str) -> ExchangeResult<PositionMode> {
        self.contracts_only("position_mode")?;
        self.instrument(symbol).await?;
        self.current_position_mode().await
    }

    async fn set_position_mode(&self, symbol: &str, mode: PositionMode) -> ExchangeResult<()> {
        self.contracts_only("set_position_mode")?;
        self.instrument(symbol).await?;
        if self.current_position_mode().await? == mode {
            return Ok(());
        }
        let value = match mode {
            PositionMode::Hedge => 1,
            PositionMode::OneWay => 2,
        };
        let _: Value = self
            .api
            .post(
                "/api/v1/private/position/change_position_mode",
                &json!({"positionMode": value}),
            )
            .await?;
        Ok(())
    }

    async fn submit_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        match self.is_spot() {
            true => self.submit_spot(order).await,
            false => self.submit_contract(order).await,
        }
    }

    async fn edit_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        self.contracts_only("edit_order")?;
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let instrument = self.instrument(symbol).await?;
        let quantity = quantity.map(|size| instrument.round_qty(size));
        let price = price.map(|price| instrument.nearest_price(price));
        for (field, value) in [("size", quantity), ("price", price)] {
            if value.is_some_and(|value| value <= Decimal::ZERO) {
                let message = format!("the new {field} is too small for {}", instrument.symbol);
                return Err(ExchangeError::invalid_order(NAME, message));
            }
        }
        // MEXC wants the id of the exchange, the size and the price every
        // time: what was not given is read from the order.
        let order = match (id, quantity, price) {
            (OrderId::Exchange(_), Some(_), Some(_)) => None,
            _ => Some(self.contract_order(&instrument, id).await?),
        };
        let order_id = match (&order, id) {
            (Some(order), _) => order.order_id.clone(),
            (None, id) => id.as_str().to_owned(),
        };
        let vol = match quantity {
            Some(quantity) => Some(instrument.to_contracts(quantity)),
            None => order.as_ref().and_then(FuturesOrder::vol),
        };
        let price = price.or_else(|| order.as_ref().and_then(FuturesOrder::price));
        let (Some(vol), Some(price)) = (vol, price) else {
            return Err(ExchangeError::invalid_response(
                NAME,
                "an order without size or price",
            ));
        };
        let order_id = order_id
            .parse::<i64>()
            .map_err(|_| ExchangeError::invalid_order(NAME, "MEXC order ids are numbers"))?;
        let body = json!({"orderId": order_id, "price": number(price)?, "vol": number(vol)?});
        let answer: Value = self
            .api
            .post("/api/v1/private/order/change_limit_order", &body)
            .await?;
        let new_id = match answer {
            Value::String(id) => Some(id),
            Value::Number(id) => Some(id.to_string()),
            _ => None,
        };
        EditAck::kept(NAME, id, new_id.or(Some(order_id.to_string())), None)
    }

    async fn cancel_order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        if !self.is_spot() {
            return self.cancel_contract(&instrument, id).await;
        }
        let mut params = Self::of(&instrument);
        params.push(spot_id(id));
        let _: Value = self
            .api
            .spot(
                Method::Delete,
                Mode::Write,
                Access::Signed,
                "/api/v3/order",
                &params,
            )
            .await?;
        Ok(())
    }

    async fn cancel_all_orders(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let instrument = self.scope(symbol).await?;
        if !self.is_spot() {
            // An empty symbol means every contract.
            let body = match &instrument {
                Some(instrument) => json!({"symbol": instrument.native}),
                None => json!({}),
            };
            let _: Value = self
                .api
                .post("/api/v1/private/order/cancel_all", &body)
                .await?;
            return Ok(());
        }
        let (path, params) = match &instrument {
            Some(instrument) => ("/api/v3/openOrders", Self::of(instrument)),
            None => ("/api/v3/order/all", Vec::new()),
        };
        let _: Value = self
            .api
            .spot(Method::Delete, Mode::Write, Access::Signed, path, &params)
            .await?;
        Ok(())
    }

    async fn order(&self, symbol: &str, id: &OrderId) -> ExchangeResult<Order> {
        let instrument = self.instrument(symbol).await?;
        let book = self.instruments().await?;
        if !self.is_spot() {
            let order = self.contract_order(&instrument, id).await?;
            return order.order(&Names(&book));
        }
        let mut params = Self::of(&instrument);
        params.push(spot_id(id));
        let order: SpotOrder = self
            .api
            .spot(
                Method::Get,
                Mode::Read,
                Access::Signed,
                "/api/v3/order",
                &params,
            )
            .await?;
        order.order(&Names(&book))
    }

    async fn open_orders(&self, symbol: Option<&str>) -> ExchangeResult<Vec<Order>> {
        let instrument = self.scope(symbol).await?;
        let book = self.instruments().await?;
        let names = Names(&book);
        let mut orders = Vec::new();
        if self.is_spot() {
            let params = instrument.as_deref().map(Self::of).unwrap_or_default();
            let rows: Vec<SpotOrder> = self
                .api
                .spot(
                    Method::Get,
                    Mode::Read,
                    Access::Signed,
                    "/api/v3/openOrders",
                    &params,
                )
                .await?;
            for row in rows {
                orders.push(row.order(&names)?);
            }
        } else {
            for page in 1.. {
                let params = [
                    ("page_num", page.to_string()),
                    ("page_size", OPEN_PAGE.to_string()),
                ];
                let rows: Page<FuturesOrder> = self
                    .api
                    .get(
                        Access::Signed,
                        "/api/v1/private/order/list/open_orders",
                        &params,
                    )
                    .await?;
                let rows = rows.rows();
                let full = rows.len() == OPEN_PAGE;
                for row in rows {
                    let wanted = instrument
                        .as_ref()
                        .is_none_or(|instrument| row.symbol == instrument.native);
                    if wanted {
                        orders.push(row.order(&names)?);
                    }
                }
                if !full {
                    break;
                }
            }
        }
        orders.sort_by_key(|order| order.created_us);
        Ok(orders)
    }

    async fn order_history(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Order>> {
        let Some(symbol) = symbol else {
            return Err(self.unsupported("order_history of all symbols at once"));
        };
        let instrument = self.instrument(symbol).await?;
        history::orders(self, &instrument, since_us, limit).await
    }

    async fn fills(
        &self,
        symbol: Option<&str>,
        since_us: Option<i64>,
        limit: u32,
    ) -> ExchangeResult<Vec<Fill>> {
        let Some(symbol) = symbol else {
            return Err(self.unsupported("fills of all symbols at once"));
        };
        let instrument = self.instrument(symbol).await?;
        history::fills(self, &instrument, since_us, limit).await
    }

    async fn account_events(&self, buffer: usize) -> ExchangeResult<AccountStream> {
        run_account_feed(account::Feed::new(self.clone()), buffer).await
    }
}

/// The parameter that names a spot order.
fn spot_id(id: &OrderId) -> (&'static str, String) {
    match id {
        OrderId::Exchange(id) => ("orderId", id.clone()),
        OrderId::Client(id) => ("origClientOrderId", id.clone()),
    }
}
