//! Orders over a WebSocket.
//!
//! An adapter says how its exchange signs in and what a message is
//! ([`OrderProtocol`]). [`OrderSocket`] does the rest, once for all exchanges:
//!
//! - One connection is opened in advance, kept alive and opened again when it
//!   is lost. No order waits for a connection.
//! - Answers are matched with requests by their id, in any order.
//! - A request that was not sent can go over HTTP: [`OrderSocket::call`] returns
//!   `None`. A request that was sent never goes a second time. If its answer is
//!   lost, the error is [`ErrorKind::OutcomeUnknown`].

#[cfg(test)]
mod tests;

use crate::error::{ErrorKind, ExchangeError, ExchangeResult};
use crate::http::{lock, HttpClient, Mode};
use crate::ws::{Backoff, Frame, WsConnection};
use async_trait::async_trait;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

/// How long an answer may take.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a connection may take to open, with the sign-in.
const OPEN_TIMEOUT: Duration = Duration::from_secs(20);
/// The pause after a refused key. Trying more often changes nothing, and some
/// exchanges count the attempts.
const REFUSED_PAUSE: Duration = Duration::from_secs(300);
/// A connection that lived this long was a good one: the pauses start anew.
const STABLE: Duration = Duration::from_secs(60);

/// What one exchange does its own way.
///
/// It must not hold the [`OrderSocket`] it is used by: the connection closes
/// when the last clone of the socket is dropped.
#[async_trait]
pub trait OrderProtocol: Send + Sync + 'static {
    /// Connect and sign in. Return only after the exchange confirmed the
    /// sign-in: a refused key must be an error.
    async fn open(&self) -> ExchangeResult<WsConnection>;

    /// Say what a message is.
    fn read(&self, text: &str) -> Incoming;

    /// How long a connection is used before a new one replaces it, for an
    /// exchange that closes connections of a certain age.
    fn renew_after(&self) -> Option<Duration> {
        None
    }
}

/// A message on an order connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Incoming {
    /// Nothing to act on. Also the first of two answers, when the second one
    /// says what became of the order.
    Other,
    /// A ping of the exchange. The text is the pong to send.
    Ping(String),
    /// The answer to the request with this id.
    Answer(String),
    /// The exchange is about to close the connection. It still answers the
    /// requests it took.
    Leaving {
        /// A request that it has not taken for this reason.
        refused: Option<String>,
    },
}

/// The order connection of one account. Cheap to clone.
///
/// Making one connects nothing. The connection opens with
/// [`OrderSocket::open`] or with the first [`OrderSocket::call`], so a program
/// that only reads public data has none.
#[derive(Clone)]
pub struct OrderSocket {
    shared: Arc<Shared>,
}

struct Shared {
    http: HttpClient,
    protocol: Arc<dyn OrderProtocol>,
    task: Mutex<Option<Task>>,
}

/// The two ends of the task that holds the connection.
#[derive(Clone)]
struct Task {
    requests: mpsc::UnboundedSender<Request>,
    state: watch::Receiver<State>,
}

#[derive(Clone)]
enum State {
    /// Not ready: opening, or about to be replaced.
    Opening,
    Ready,
    /// The last attempt failed. The next one follows by itself.
    Failed(ExchangeError),
}

struct Request {
    id: String,
    text: String,
    answer: oneshot::Sender<Outcome>,
}

enum Outcome {
    /// The exchange has not got the request.
    NotSent,
    Answer(String),
    /// The request was sent, and nothing more is known.
    Lost(String),
}

/// A request that was sent.
struct Waiting {
    answer: oneshot::Sender<Outcome>,
    until: Instant,
}

/// Why a connection is no longer used.
enum End {
    /// Nobody holds the socket any more.
    Unused,
    /// It is replaced by a new one. No request waits on it.
    Replaced,
    Lost(ExchangeError),
}

impl fmt::Debug for OrderSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OrderSocket({})", self.shared.http.exchange())
    }
}

impl OrderSocket {
    /// The order connection of the account that `http` signs for. Both share
    /// the limit of the account: after a rate limit neither sends.
    pub fn new(http: &HttpClient, protocol: impl OrderProtocol) -> Self {
        Self {
            shared: Arc::new(Shared {
                http: http.clone(),
                protocol: Arc::new(protocol),
                task: Mutex::new(None),
            }),
        }
    }

    /// Open the connection and wait until it takes orders.
    ///
    /// An error means that it is not open yet. It is tried again by itself, and
    /// [`OrderSocket::call`] returns `None` until then.
    pub async fn open(&self) -> ExchangeResult<()> {
        self.shared.http.require_credentials()?;
        let mut state = self.task().state;
        loop {
            let now = state.borrow_and_update().clone();
            match now {
                State::Ready => return Ok(()),
                State::Failed(error) => return Err(error),
                State::Opening => {}
            }
            if state.changed().await.is_err() {
                return Err(self.error(ErrorKind::WebSocket, "the order socket stopped"));
            }
        }
    }

    /// Send a request and wait for its answer.
    ///
    /// `build` gets the id of the request, 32 letters and digits, and returns
    /// the message. `decode` gets the answer and returns the typed error of the
    /// exchange when it holds one. Errors mean the same as those of a write in
    /// [`HttpClient::send`].
    ///
    /// `None` means that the exchange has not got the request, because the
    /// connection is not open. Send the order over HTTP then.
    pub async fn call<T>(
        &self,
        build: impl FnOnce(&str) -> ExchangeResult<String>,
        decode: impl FnOnce(&str) -> ExchangeResult<T>,
    ) -> Option<ExchangeResult<T>> {
        let http = &self.shared.http;
        http.require_credentials().ok()?;
        let task = self.task();
        if !matches!(*task.state.borrow(), State::Ready) {
            return None;
        }
        if let Err(error) = http.wait_for_account(Mode::Write).await {
            return Some(Err(error));
        }
        let id = uuid::Uuid::new_v4().simple().to_string();
        let text = match build(&id) {
            Ok(text) => text,
            Err(error) => return Some(Err(error)),
        };
        let started = Instant::now();
        let (answer, outcome) = oneshot::channel();
        task.requests.send(Request { id, text, answer }).ok()?;
        let outcome = tokio::time::timeout(ANSWER_TIMEOUT, outcome).await;
        let elapsed_us = started.elapsed().as_micros() as u64;
        let lost = |message: &str| Some(Err(self.error(ErrorKind::OutcomeUnknown, message)));
        let (what, result) = match outcome {
            Ok(Ok(Outcome::NotSent)) => ("not sent", None),
            Ok(Ok(Outcome::Answer(text))) => {
                let result = decode(&text).map_err(|error| http.settle(Mode::Write, error));
                ("answered", Some(result))
            }
            Ok(Ok(Outcome::Lost(message))) => ("lost", lost(&message)),
            Ok(Err(_)) => ("lost", lost("the order socket stopped")),
            Err(_) => ("lost", lost(&no_answer())),
        };
        tracing::debug!(
            exchange = http.exchange(),
            what,
            elapsed_us,
            "order request over the WebSocket"
        );
        result
    }

    fn error(&self, kind: ErrorKind, message: &str) -> ExchangeError {
        ExchangeError::new(kind, self.shared.http.exchange(), message)
    }

    /// The running task. It is started when there is none, and again when it
    /// ended together with the runtime it was started on.
    fn task(&self) -> Task {
        let mut slot = lock(&self.shared.task);
        if let Some(task) = slot.as_ref().filter(|task| !task.requests.is_closed()) {
            return task.clone();
        }
        let (requests, receiver) = mpsc::unbounded_channel();
        let (sender, state) = watch::channel(State::Opening);
        let (http, protocol) = (self.shared.http.clone(), self.shared.protocol.clone());
        tokio::spawn(async move { keep_open(&http, &*protocol, receiver, &sender).await });
        slot.insert(Task { requests, state }).clone()
    }
}

fn no_answer() -> String {
    format!("no answer in {} s", ANSWER_TIMEOUT.as_secs())
}

/// Hold a connection until nobody needs it.
async fn keep_open(
    http: &HttpClient,
    protocol: &dyn OrderProtocol,
    mut requests: mpsc::UnboundedReceiver<Request>,
    state: &watch::Sender<State>,
) {
    let exchange = http.exchange();
    let mut backoff = Backoff::default();
    loop {
        let opening = async {
            let opened = tokio::time::timeout(OPEN_TIMEOUT, protocol.open()).await;
            opened.unwrap_or_else(|_| {
                let message = "the order socket did not open in time";
                Err(ExchangeError::new(ErrorKind::WebSocket, exchange, message))
            })
        };
        let Some(opened) = turn_away(&mut requests, opening).await else {
            return;
        };
        let pause = match opened {
            Ok(mut connection) => {
                state.send_replace(State::Ready);
                let since = Instant::now();
                let end = serve(protocol, &mut connection, &mut requests, state).await;
                state.send_replace(State::Opening);
                let stable = since.elapsed() > STABLE;
                if stable {
                    backoff = Backoff::default();
                }
                match end {
                    End::Unused => return,
                    End::Replaced if stable => Duration::ZERO,
                    End::Replaced => backoff.next_pause(),
                    End::Lost(error) => {
                        tracing::warn!(%error, "order socket lost, connecting again");
                        backoff.next_pause()
                    }
                }
            }
            Err(error) => {
                let error = http.scrub(error);
                tracing::warn!(%error, "order socket not open, orders go over HTTP");
                let refused = matches!(
                    error.kind(),
                    ErrorKind::Authentication | ErrorKind::PermissionDenied
                );
                let pause = if refused {
                    REFUSED_PAUSE
                } else {
                    let asked = error.retry_after().unwrap_or_default();
                    backoff.next_pause().max(asked)
                };
                state.send_replace(State::Failed(error));
                pause
            }
        };
        let waited = turn_away(&mut requests, tokio::time::sleep(pause)).await;
        if waited.is_none() {
            return;
        }
    }
}

/// Do `work` while there is no connection. A request that comes meanwhile is
/// told that it was not sent. `None` when nobody can send one any more.
async fn turn_away<T>(
    requests: &mut mpsc::UnboundedReceiver<Request>,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::pin!(work);
    loop {
        tokio::select! {
            done = &mut work => return Some(done),
            request = requests.recv() => {
                let _ = request?.answer.send(Outcome::NotSent);
            }
        }
    }
}

/// Carry requests and answers over one connection.
async fn serve(
    protocol: &dyn OrderProtocol,
    connection: &mut WsConnection,
    requests: &mut mpsc::UnboundedReceiver<Request>,
    state: &watch::Sender<State>,
) -> End {
    let renew_at = protocol.renew_after().map(|age| Instant::now() + age);
    let mut waiting: HashMap<String, Waiting> = HashMap::new();
    let mut leaving = false;
    let error = loop {
        if leaving {
            if waiting.is_empty() {
                return End::Replaced;
            }
            state.send_replace(State::Opening);
        }
        let late = waiting.values().map(|request| request.until).min();
        tokio::select! {
            // What the exchange said comes first: nothing is sent on a
            // connection that is known to be closed.
            biased;
            frame = connection.next() => {
                let text = match frame {
                    Ok(Frame::Text(text)) => text,
                    Ok(Frame::Binary(_)) => continue,
                    Err(error) => break error,
                };
                match protocol.read(&text) {
                    Incoming::Other => {}
                    Incoming::Ping(pong) => {
                        if let Err(error) = connection.send(pong).await {
                            break error;
                        }
                    }
                    Incoming::Answer(id) => {
                        if let Some(request) = waiting.remove(&id) {
                            let _ = request.answer.send(Outcome::Answer(text));
                        }
                    }
                    Incoming::Leaving { refused } => {
                        leaving = true;
                        if let Some(request) = refused.and_then(|id| waiting.remove(&id)) {
                            let _ = request.answer.send(Outcome::NotSent);
                        }
                    }
                }
            }
            request = requests.recv() => {
                let Some(request) = request else {
                    return End::Unused;
                };
                if leaving {
                    let _ = request.answer.send(Outcome::NotSent);
                    continue;
                }
                // The caller gave up before it was sent.
                if request.answer.is_closed() {
                    continue;
                }
                let sent = connection.send(request.text).await;
                let until = Instant::now() + ANSWER_TIMEOUT;
                let answer = request.answer;
                waiting.insert(request.id, Waiting { answer, until });
                if let Err(error) = sent {
                    break error;
                }
            }
            // A connection that leaves a request without an answer is not
            // trusted with the next one.
            () = at(late) => {
                leaving = true;
                let now = Instant::now();
                let (late, rest) = waiting
                    .into_iter()
                    .partition::<HashMap<_, _>, _>(|(_, request)| request.until <= now);
                waiting = rest;
                for request in late.into_values() {
                    let _ = request.answer.send(Outcome::Lost(no_answer()));
                }
            }
            () = at(renew_at), if !leaving => leaving = true,
        }
    };
    for request in waiting.into_values() {
        let lost = format!(
            "the connection was lost before the answer: {}",
            error.message()
        );
        let _ = request.answer.send(Outcome::Lost(lost));
    }
    End::Lost(error)
}

/// Wait until `time`, or for ever.
async fn at(time: Option<Instant>) {
    match time {
        Some(time) => tokio::time::sleep_until(time).await,
        None => std::future::pending().await,
    }
}
