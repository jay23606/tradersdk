//! The private stream of orders and fills.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::json;
use tradersdk_core::exchange::*;
use tradersdk_core::ws::{Frame, WsConnection};

use crate::api::refusal;
use crate::private::{connect, next, read, subscribe, within, Execution};
use crate::trader::KrakenTrader;
use crate::wire::{self, invalid};

const NEW_LISTINGS: Duration = Duration::from_secs(3_600);
/// Orders that ended are remembered this long: a message about one may follow.
const ENDED: usize = 1_000;

pub(crate) struct Feed {
    trader: KrakenTrader,
    book: Arc<InstrumentBook>,
    /// Later messages of an order carry only what changed.
    orders: HashMap<String, Execution>,
    ended: VecDeque<String>,
}

impl Feed {
    pub fn new(trader: KrakenTrader) -> Self {
        Self {
            trader,
            book: Arc::new(InstrumentBook::new(Vec::new())),
            orders: HashMap::new(),
            ended: VecDeque::new(),
        }
    }

    fn take(&mut self, row: Execution, out: &mut FeedOutput) -> ExchangeResult<()> {
        if row.order_id.is_empty() {
            return Err(invalid("an update without an order id"));
        }
        let id = row.order_id.clone();
        if row.is_trade() {
            let fill = row.fill(self.orders.get(&id), &self.book)?;
            out.events.push(AccountEvent::Fill(fill));
        }
        // Says that Kraken holds the order for a moment, nothing about it.
        if row.exec_type.as_deref() == Some("status") && !self.orders.contains_key(&id) {
            return Ok(());
        }
        let known = self.orders.entry(id.clone()).or_default();
        known.merge(row);
        let order = known.order(&self.book);
        let order = match order {
            Ok(order) => order,
            Err(error) => {
                self.orders.remove(&id);
                return Err(error);
            }
        };
        if order.status.is_final() {
            self.ended.push_back(id);
            while self.ended.len() > ENDED {
                if let Some(oldest) = self.ended.pop_front() {
                    self.orders.remove(&oldest);
                }
            }
        }
        out.events.push(AccountEvent::Order(order));
        Ok(())
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        self.book = self.trader.instruments().await?;
        let (mut socket, token) = connect(self.trader.api()).await?;
        let mut params = json!({ "snap_orders": true, "snap_trades": false });
        if self.trader.market_type() == MarketType::Swap {
            params["asset_class"] = json!("derivatives");
        }
        subscribe(&mut socket, &token, "executions", params).await?;
        // The answer to the subscription comes before the first data.
        within(async {
            loop {
                let message = next(&mut socket).await?;
                if message.method.as_deref() == Some("subscribe") {
                    return match message.success {
                        Some(true) => Ok(()),
                        _ => Err(refusal(message.error.as_deref().unwrap_or_default())),
                    };
                }
            }
        })
        .await?;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message = read(&text)?;
        if message.channel.as_deref() != Some("executions") {
            return Ok(());
        }
        if let Some(error) = message.error.as_deref() {
            return Err(refusal(error));
        }
        let Some(data) = message.data else {
            return Ok(());
        };
        let rows: Vec<Execution> = wire::row(&data)?;
        for row in rows {
            // One unreadable row does not hide the others.
            if let Err(error) = self.take(row, out) {
                out.events.push(AccountEvent::Unreadable(error));
            }
        }
        Ok(())
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(NEW_LISTINGS)
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        match self.trader.instruments().await {
            Ok(book) => self.book = book,
            Err(error) => tracing::warn!("kraken: instruments not refreshed: {error}"),
        }
        Ok(())
    }
}
