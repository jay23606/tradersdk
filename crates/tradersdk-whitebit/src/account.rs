//! The private stream: orders and trades of the account.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::ws::{Frame, WsConnection};

use crate::config::NAME;
use crate::orders::{answer_to, signed_in};
use crate::trader::WhitebitTrader;
use crate::wire::{is_of, DealRow, Listing, OrderRow};

/// How often the list of markets to watch is read again.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// The number of the event that ends an order.
const FINISHED: u64 = 3;

pub(crate) struct Feed {
    trader: WhitebitTrader,
    book: Arc<InstrumentBook>,
    /// The markets the order subscription names.
    watched: Vec<String>,
    /// Markets were listed since the subscription was sent.
    stale: bool,
}

impl Feed {
    pub(crate) fn new(trader: WhitebitTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            watched: Vec::new(),
            stale: false,
        }
    }

    fn markets(&self) -> Vec<String> {
        let mut markets: Vec<String> = self
            .book
            .all()
            .iter()
            .map(|instrument| instrument.native.clone())
            .collect();
        markets.sort();
        markets
    }

    /// The order subscription takes a list of markets, with no "all".
    fn subscription(&self, id: u64) -> String {
        json!({ "id": id, "method": "ordersPending_subscribe", "params": self.watched }).to_string()
    }

    fn order(&self, params: &[Value]) -> ExchangeResult<Option<AccountEvent>> {
        let [event, row, ..] = params else {
            let message = "account stream: an order without its event";
            return Err(ExchangeError::invalid_response(NAME, message));
        };
        let row: OrderRow = serde_json::from_value(row.clone()).map_err(|error| {
            let message = format!("account stream, order: {error}");
            ExchangeError::invalid_response(NAME, message)
        })?;
        let market = row.market.as_deref();
        if market.is_some_and(|market| !is_of(market, self.trader.market_type())) {
            return Ok(None);
        }
        let finished = event.as_u64() == Some(FINISHED);
        let listing = match finished {
            true => Listing::Done,
            false => Listing::Open,
        };
        let mut order = row.order(self.trader.names(&self.book), None, listing)?;
        // The last event of an order can still carry a live status.
        if finished
            && matches!(
                order.status,
                OrderStatus::New | OrderStatus::PartiallyFilled
            )
        {
            let short = order.quantity.is_some_and(|size| order.filled < size);
            order.status = match short || order.filled.is_zero() {
                true => OrderStatus::Cancelled,
                false => OrderStatus::Filled,
            };
        }
        Ok(Some(AccountEvent::Order(order)))
    }

    fn fill(&self, params: &[Value]) -> ExchangeResult<Option<AccountEvent>> {
        let row = DealRow::pushed(params)?;
        let market = params.get(2).and_then(Value::as_str);
        if market.is_some_and(|market| !is_of(market, self.trader.market_type())) {
            return Ok(None);
        }
        let fill = row.fill(self.trader.names(&self.book), market)?;
        Ok(Some(AccountEvent::Fill(fill)))
    }
}

async fn subscribe(socket: &mut WsConnection, id: u64, request: String) -> ExchangeResult<()> {
    socket.send(request).await?;
    answer_to(socket, id)
        .await
        .map_err(|error| match error.kind() {
            // Whatever code it has, the key is not let in.
            ErrorKind::Exchange | ErrorKind::InvalidOrder | ErrorKind::OrderNotFound => {
                error.with_kind(ErrorKind::PermissionDenied)
            }
            _ => error,
        })
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        self.trader.api().config().require_credentials(NAME)?;
        self.book = self.trader.instruments().await?;
        self.watched = self.markets();
        self.stale = false;
        let mut socket = signed_in(self.trader.api().rest()).await?;
        let orders = self.subscription(1);
        subscribe(&mut socket, 1, orders).await?;
        // An empty list stands for every market.
        let deals = json!({ "id": 2, "method": "deals_subscribe", "params": [[]] });
        subscribe(&mut socket, 2, deals.to_string()).await?;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        // A newer list replaces the old one. It goes out with the next frame,
        // at the latest the answer to a ping.
        if std::mem::take(&mut self.stale) {
            out.replies.push(self.subscription(3));
        }
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message: Value = serde_json::from_str(&text).map_err(|error| {
            ExchangeError::invalid_response(NAME, format!("account stream: {error}"))
        })?;
        if let Some(error) = crate::orders::refused(&message) {
            // The stream would go on without a part of the orders.
            return Err(ExchangeError::new(
                ErrorKind::Unavailable,
                NAME,
                format!("account stream: {error}"),
            ));
        }
        let Some(params) = message["params"].as_array() else {
            return Ok(());
        };
        let event = match message["method"].as_str() {
            Some("ordersPending_update") => self.order(params),
            Some("deals_update") => self.fill(params),
            _ => return Ok(()),
        };
        out.events
            .extend(event.unwrap_or_else(|error| Some(AccountEvent::Unreadable(error))));
        Ok(())
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(NEW_LISTINGS)
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        if let Ok(book) = self.trader.instruments().await {
            self.book = book;
            let markets = self.markets();
            if markets != self.watched {
                self.watched = markets;
                self.stale = true;
            }
        }
        Ok(())
    }
}
