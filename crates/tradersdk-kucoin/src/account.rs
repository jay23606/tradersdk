//! Orders and fills of the account as they happen.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::ws::{Frame, WsConnection};

use crate::api::{refusal, Access};
use crate::config::NAME;
use crate::trader::KucoinTrader;
use crate::wire::{Names, StreamOrder, StreamStop};

/// How long to wait for the answer to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

pub(crate) struct Feed {
    trader: KucoinTrader,
    book: Arc<InstrumentBook>,
    // Rows that arrived while a subscription was waited for.
    early: VecDeque<String>,
}

impl Feed {
    pub(crate) fn new(trader: KucoinTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            early: VecDeque::new(),
        }
    }

    fn topics(&self) -> [&'static str; 2] {
        match self.trader.market_type() {
            MarketType::Spot => ["/spotMarket/tradeOrdersV2", "/spotMarket/advancedOrders"],
            MarketType::Swap => [
                "/contractMarket/tradeOrders",
                "/contractMarket/advancedOrders",
            ],
        }
    }

    async fn subscribe(&mut self, socket: &mut WsConnection, topic: &str) -> ExchangeResult<()> {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let request = json!({
            "id": id,
            "type": "subscribe",
            "topic": topic,
            "privateChannel": true,
            "response": true,
        });
        socket.send(request.to_string()).await?;
        let answer = async {
            loop {
                let Frame::Text(text) = socket.next().await? else {
                    continue;
                };
                let message = read(&text)?;
                match message["type"].as_str() {
                    Some("ack") if message["id"] == id.as_str() => return Ok(()),
                    Some("error") => return Err(refusal(&message)),
                    Some("message") => self.early.push_back(text),
                    _ => {}
                }
            }
        };
        tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
            ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer for {topic}"))
        })?
    }

    fn events(&self, message: &Value, events: &mut Vec<AccountEvent>) {
        let topic = message["topic"].as_str().unwrap_or_default();
        // A futures topic can name the symbol after a colon.
        let topic = topic.split(':').next().unwrap_or_default();
        let [orders, stops] = self.topics();
        let names = Names(&self.book);
        let data = message["data"].clone();
        let unreadable = |error: serde_json::Error| {
            ExchangeError::invalid_response(NAME, format!("account stream, {topic}: {error}"))
        };
        let read = if topic == orders {
            serde_json::from_value::<StreamOrder>(data)
                .map_err(unreadable)
                .and_then(|row| {
                    let fill = row.fill(names)?;
                    events.push(AccountEvent::Order(row.order(names)?));
                    events.extend(fill.map(AccountEvent::Fill));
                    Ok(())
                })
        } else if topic == stops {
            serde_json::from_value::<StreamStop>(data)
                .map_err(unreadable)
                .and_then(|row| {
                    events.push(AccountEvent::Order(row.order(names)?));
                    Ok(())
                })
        } else {
            Ok(())
        };
        if let Err(error) = read {
            events.push(AccountEvent::Unreadable(error));
        }
    }
}

fn read(text: &str) -> ExchangeResult<Value> {
    serde_json::from_str(text)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("account stream: {error}")))
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        self.trader.api().config().require_credentials(NAME)?;
        self.book = self.trader.instruments().await?;
        self.early.clear();
        let mut socket = self
            .trader
            .api()
            .connect(Access::Private, self.trader.host())
            .await?;
        for topic in self.topics() {
            self.subscribe(&mut socket, topic).await?;
        }
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        for text in self.early.split_off(0) {
            self.events(&read(&text)?, &mut out.events);
        }
        let message = read(&text)?;
        match message["type"].as_str() {
            Some("message") => self.events(&message, &mut out.events),
            // Whatever it is about, the subscriptions cannot be trusted now.
            Some("error") => return Err(refusal(&message)),
            _ => {}
        }
        Ok(())
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(NEW_LISTINGS)
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        // The old list serves until the next time.
        if let Ok(book) = self.trader.instruments().await {
            self.book = book;
        }
        Ok(())
    }
}
