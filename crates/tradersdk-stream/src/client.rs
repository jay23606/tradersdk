//! Live client on the regional Stream broker.

use crate::book::{Book, Step};
use crate::envelope::{self, Envelope, Kind};
use crate::pricing::{Bill, Channel, Meter, PRICE_V1};
use crate::sequencer::{Sequencer, Verdict};
use async_nats::connection::State;
use async_trait::async_trait;
use futures_util::future::BoxFuture;
use futures_util::stream::{select_all, FuturesUnordered, SelectAll};
use futures_util::StreamExt;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tradersdk_core::models::{
    now_ns, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
};
use tradersdk_core::MarketDataStream;

/// Snapshot requests under way at the same time; the rest wait their turn.
const MAX_REQUESTS: usize = 16;
/// Pause before a failed snapshot request is repeated. It doubles up to `MAX_RETRY`.
const FIRST_RETRY: Duration = Duration::from_millis(250);
const MAX_RETRY: Duration = Duration::from_secs(30);
/// How often the connection to the broker is looked at when no messages arrive.
const CONNECTION_CHECK: Duration = Duration::from_millis(250);

/// Inbox prefix of an API key: `_INBOX.` plus the first 16 hex characters of
/// sha256(key). A plain NATS client must set the same prefix
/// (`custom_inbox_prefix`, `inbox_prefix` in nats.go/nats.py) to receive snapshot replies.
pub fn inbox_prefix(token: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(token.as_bytes());
    let hex: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("_INBOX.{hex}")
}

/// Connection to one Stream region.
///
/// ```no_run
/// use tradersdk_core::{MarketDataStream, models::{MarketDataSubscription, MarketType}};
/// # async fn run() -> anyhow::Result<()> {
/// let stream = tradersdk_stream::Stream::connect("tls://broker.example:4222", "mk_live_...").await?;
/// let binance = stream.market("binance", MarketType::Spot);
/// let (mut rx, _task) = binance
///     .subscribe(MarketDataSubscription::trades_and_book(&["BTCUSDT"]), 4096)
///     .await?;
/// while let Some(event) = rx.recv().await {
///     println!("{event:?}");
/// }
/// println!("this month so far: ${:.4}", stream.bill().accrued_usd);
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Stream {
    client: async_nats::Client,
    meter: Arc<Meter>,
}

impl Stream {
    /// Connect with an auth.marketmaker.cc API key or session token. The broker checks it
    /// and allows exactly the channels of the account's grant.
    ///
    /// Replies to snapshot requests arrive under the key's own inbox prefix
    /// ([`inbox_prefix`]); the broker lets a connection subscribe only there.
    pub async fn connect(url: &str, token: &str) -> anyhow::Result<Self> {
        let client = async_nats::ConnectOptions::with_token(token.to_string())
            .custom_inbox_prefix(inbox_prefix(token))
            .name(concat!("tradersdk-stream/", env!("CARGO_PKG_VERSION")))
            .connect(url)
            .await?;
        Ok(Self::from_client(client))
    }

    /// Use an existing NATS client (tests, custom TLS or options).
    pub fn from_client(client: async_nats::Client) -> Self {
        Self {
            client,
            meter: Arc::new(Meter::new(PRICE_V1)),
        }
    }

    /// One venue and market of this region, as a TraderSDK `MarketDataStream`.
    pub fn market(&self, venue: &str, market: MarketType) -> StreamMarket {
        StreamMarket {
            client: self.client.clone(),
            meter: self.meter.clone(),
            venue: venue.to_string(),
            market,
            snapshot_timeout: Duration::from_secs(5),
        }
    }

    /// What the channels opened through this connection cost this month.
    pub fn bill(&self) -> Bill {
        self.meter.bill()
    }

    pub fn meter(&self) -> Arc<Meter> {
        self.meter.clone()
    }
}

/// One venue and market on Stream. Implements the same trait as a direct exchange
/// stream, with the same contract: the book starts with a `Snapshot`, a lost message is
/// reported as `MarketDataEvent::Gap` (expected and got are Stream sequence numbers), and
/// after a `Gap` no delta of that book comes before a new `Snapshot`.
///
/// * A `Gap` without numbers means the book cannot be kept up to date for now: the broker
///   is not connected, or nobody answers the snapshot request of this symbol. The client
///   goes on trying, the other symbols are not held up.
/// * `Reconnected` means the connection to the broker was lost and is back. Trades in
///   between may be missing. A fresh snapshot of every book follows.
///
/// `book_depth` is ignored: Stream carries one book depth per instrument.
pub struct StreamMarket {
    client: async_nats::Client,
    meter: Arc<Meter>,
    venue: String,
    market: MarketType,
    snapshot_timeout: Duration,
}

impl StreamMarket {
    pub fn with_snapshot_timeout(mut self, t: Duration) -> Self {
        self.snapshot_timeout = t;
        self
    }
}

/// Closes the metered channels when the task ends or is aborted.
struct Metered {
    meter: Arc<Meter>,
    channels: Vec<Channel>,
}

impl Drop for Metered {
    fn drop(&mut self) {
        for c in &self.channels {
            self.meter.close(c);
        }
    }
}

/// The book of one symbol and the request for its snapshot.
struct Feed {
    book: Book,
    book_subject: String,
    snapshot_subject: String,
    /// The reader knows that its book is not valid.
    told: bool,
    /// The request whose answer is awaited. Answers to older ones are ignored.
    request: Option<u64>,
    /// Pause before the next request if this one fails.
    retry: Duration,
}

impl Feed {
    fn new(book_subject: String, snapshot_subject: String) -> Self {
        Self {
            book: Book::default(),
            book_subject,
            snapshot_subject,
            told: false,
            request: None,
            retry: FIRST_RETRY,
        }
    }

    /// The reader has a valid book again.
    fn restored(&mut self) {
        self.told = false;
        self.request = None;
        self.retry = FIRST_RETRY;
    }
}

/// Symbol, number of the request, the answer if one came.
type Reply = (String, u64, Option<Envelope>);

struct Task {
    client: async_nats::Client,
    venue: String,
    snapshot_timeout: Duration,
    books: BTreeMap<String, Feed>,
    /// Trade and status channels. Books keep their own sequence.
    seq: Sequencer,
    requests: FuturesUnordered<BoxFuture<'static, Reply>>,
    slots: Arc<Semaphore>,
    last_request: u64,
    /// Connections made so far, by the count of the NATS client.
    connects: u64,
    down: bool,
    /// Events to send, in order.
    out: Vec<MarketDataEvent>,
    _metered: Metered,
}

#[async_trait]
impl MarketDataStream for StreamMarket {
    fn exchange_name(&self) -> &str {
        &self.venue
    }

    fn market_type(&self) -> MarketType {
        self.market
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> anyhow::Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let market = self.market.to_string();
        let symbols: BTreeSet<String> = subscription.symbols.iter().cloned().collect();
        if symbols.is_empty() || !(subscription.trades || subscription.book) {
            anyhow::bail!("nothing to subscribe to");
        }
        let mut channels = Vec::new();
        let mut subjects = Vec::new();
        let mut books = BTreeMap::new();
        for s in &symbols {
            for (on, kind) in [
                (subscription.trades, Kind::Trade),
                (subscription.book, Kind::Book),
            ] {
                if on {
                    channels.push(Channel::new(&self.venue, &market, s, kind));
                    subjects.push(envelope::subject(&self.venue, &market, s, kind)?);
                }
            }
            // Edge notices (exchange gaps, reconnects): free.
            subjects.push(envelope::subject(&self.venue, &market, s, Kind::Status)?);
            if subscription.book {
                let feed = Feed::new(
                    envelope::subject(&self.venue, &market, s, Kind::Book)?,
                    envelope::snapshot_subject(&self.venue, &market, s)?,
                );
                books.insert(s.clone(), feed);
            }
        }
        // Read before subscribing: a connection lost from here on is noticed.
        let connects = self.client.statistics().connects.load(Ordering::Relaxed);
        // Subscribe to everything before asking for book snapshots, so no delta
        // published in between is missed.
        let mut subs = Vec::with_capacity(subjects.len());
        for s in subjects {
            subs.push(self.client.subscribe(s).await?);
        }
        self.client.flush().await?;
        for c in &channels {
            self.meter.open(c);
        }
        let task = Task {
            client: self.client.clone(),
            venue: self.venue.clone(),
            snapshot_timeout: self.snapshot_timeout,
            books,
            seq: Sequencer::new(),
            requests: FuturesUnordered::new(),
            slots: Arc::new(Semaphore::new(MAX_REQUESTS)),
            last_request: 0,
            connects,
            down: false,
            out: Vec::new(),
            _metered: Metered {
                meter: self.meter.clone(),
                channels,
            },
        };
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let handle = tokio::spawn(task.run(select_all(subs), tx));
        Ok((rx, handle))
    }
}

impl Task {
    async fn run(
        mut self,
        mut msgs: SelectAll<async_nats::Subscriber>,
        tx: mpsc::Sender<MarketDataEvent>,
    ) {
        for symbol in self.symbols() {
            self.request(&symbol, Duration::ZERO);
        }
        let mut check = tokio::time::interval(CONNECTION_CHECK);
        check.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = tx.closed() => return,
                msg = msgs.next() => match msg {
                    Some(msg) => self.on_message(&msg),
                    None => return,
                },
                Some(reply) = self.requests.next() => self.on_reply(reply),
                _ = check.tick() => self.on_connection(),
            }
            for event in self.out.drain(..) {
                if tx.send(event).await.is_err() {
                    return;
                }
            }
        }
    }

    fn symbols(&self) -> Vec<String> {
        self.books.keys().cloned().collect()
    }

    /// Notice a lost and a restored connection. The broker keeps nothing for a client that
    /// is away, so every book starts again from a snapshot.
    fn on_connection(&mut self) {
        let up = self.client.connection_state() == State::Connected;
        let connects = self.client.statistics().connects.load(Ordering::Relaxed);
        let reconnected = connects != self.connects;
        if !reconnected && up != self.down {
            return;
        }
        if reconnected && self.connects > 0 {
            self.out.push(MarketDataEvent::Reconnected {
                exchange: self.venue.clone(),
                ts_local_ns: now_ns(),
            });
            // Trades lost in between are covered by this event.
            self.seq = Sequencer::new();
        }
        self.connects = connects;
        self.down = !up && !reconnected;
        self.requests.clear();
        for symbol in self.symbols() {
            self.invalidate(&symbol);
            if let Some(feed) = self.books.get_mut(&symbol) {
                feed.request = None;
                feed.retry = FIRST_RETRY;
            }
            if !self.down {
                self.request(&symbol, Duration::ZERO);
            }
        }
    }

    fn on_message(&mut self, msg: &async_nats::Message) {
        // First the connection: a message that came after an outage must not be shown
        // before the outage is.
        self.on_connection();
        let Ok(env) = Envelope::decode(&msg.payload) else {
            return;
        };
        if env.subject().ok().as_deref() != Some(msg.subject.as_str()) {
            return;
        }
        // A message that cannot be read is not counted, so the next one shows the hole.
        let (Ok(seq), Ok(Some(event))) = (env.seq(), env.to_event(now_ns())) else {
            return;
        };
        if let MarketDataEvent::Book(update) = &event {
            let snapshot = update.kind == BookUpdateKind::Snapshot;
            return self.on_book(&env, seq, snapshot, event);
        }
        match self.seq.check(msg.subject.as_str(), &env.epoch, seq) {
            Verdict::Skip => return,
            Verdict::Accept => {}
            Verdict::Gap { expected, got } => self.lost(&env.symbol, expected, Some(got)),
        }
        match event {
            // The edge lost messages of the exchange.
            MarketDataEvent::Gap { expected, got, .. } => self.lost(&env.symbol, expected, got),
            event => self.out.push(event),
        }
    }

    fn on_book(&mut self, env: &Envelope, seq: u64, snapshot: bool, event: MarketDataEvent) {
        let Some(feed) = self.books.get_mut(&env.symbol) else {
            return;
        };
        if snapshot {
            if let Some(events) = feed.book.snapshot(&env.epoch, seq, event) {
                feed.restored();
                self.out.extend(events);
            }
            return;
        }
        match feed.book.delta(&env.epoch, seq, event) {
            Step::Show(events) => self.out.extend(events),
            Step::Quiet => {}
            Step::Lost { expected } => self.lost(&env.symbol, expected, Some(seq)),
        }
    }

    fn on_reply(&mut self, (symbol, id, env): Reply) {
        let Some(feed) = self.books.get_mut(&symbol) else {
            return;
        };
        if feed.request != Some(id) {
            return;
        }
        feed.request = None;
        let events = env.and_then(|env| {
            if env.subject().ok()? != feed.book_subject {
                return None;
            }
            let (Ok(seq), Ok(Some(event))) = (env.seq(), env.to_event(now_ns())) else {
                return None;
            };
            match &event {
                MarketDataEvent::Book(b) if b.kind == BookUpdateKind::Snapshot => {
                    feed.book.snapshot(&env.epoch, seq, event)
                }
                _ => None,
            }
        });
        if let Some(events) = events {
            feed.restored();
            self.out.extend(events);
            return;
        }
        let wait = feed.retry;
        feed.retry = (wait * 2).min(MAX_RETRY);
        self.invalidate(&symbol);
        self.request(&symbol, wait);
    }

    /// Report lost messages of a symbol. Its book, if it has one, starts again.
    fn lost(&mut self, symbol: &str, expected: Option<u64>, got: Option<u64>) {
        self.out.push(MarketDataEvent::Gap {
            exchange: self.venue.clone(),
            symbol: symbol.to_string(),
            expected,
            got,
        });
        if let Some(feed) = self.books.get_mut(symbol) {
            feed.told = true;
            feed.book.stop();
            if feed.request.is_none() && !self.down {
                self.request(symbol, Duration::ZERO);
            }
        }
    }

    /// The book of a symbol cannot be continued. Tell the reader once.
    fn invalidate(&mut self, symbol: &str) {
        let Some(feed) = self.books.get_mut(symbol) else {
            return;
        };
        feed.book.stop();
        if !std::mem::replace(&mut feed.told, true) {
            self.out.push(MarketDataEvent::Gap {
                exchange: self.venue.clone(),
                symbol: symbol.to_string(),
                expected: None,
                got: None,
            });
        }
    }

    /// Ask for a snapshot after a pause. The answer comes to `on_reply`.
    fn request(&mut self, symbol: &str, pause: Duration) {
        let Some(feed) = self.books.get_mut(symbol) else {
            return;
        };
        self.last_request += 1;
        let id = self.last_request;
        feed.request = Some(id);
        let (client, slots) = (self.client.clone(), self.slots.clone());
        let (symbol, subject) = (symbol.to_string(), feed.snapshot_subject.clone());
        let timeout = self.snapshot_timeout;
        self.requests.push(Box::pin(async move {
            tokio::time::sleep(pause).await;
            let _slot = slots.acquire_owned().await;
            let answer = client.request(subject, bytes::Bytes::new());
            let env = match tokio::time::timeout(timeout, answer).await {
                Ok(Ok(msg)) => Envelope::decode(&msg.payload).ok(),
                _ => None,
            };
            (symbol, id, env)
        }));
    }
}

#[cfg(test)]
mod inbox_tests {
    #[test]
    fn inbox_prefix_is_sha256_of_the_key() {
        // The broker (stream-gate) grants _INBOX.<first 16 hex of sha256(key)>.>
        let p = super::inbox_prefix("mk_live_abc");
        assert_eq!(p, "_INBOX.d62daefb50662cf2");
        assert_eq!(p, super::inbox_prefix("mk_live_abc"));
        assert_ne!(p, super::inbox_prefix("mk_live_abd"));
    }
}
