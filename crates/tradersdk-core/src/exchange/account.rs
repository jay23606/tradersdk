//! The private stream of an account: orders and executions as they happen.

use super::types::AccountEvent;
use crate::error::{ErrorKind, ExchangeResult};
use crate::ws::{Backoff, Frame, WsConnection};
use async_trait::async_trait;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Events of an account. Dropping it closes the connection.
#[derive(Debug)]
pub struct AccountStream {
    events: mpsc::Receiver<AccountEvent>,
}

impl AccountStream {
    /// Wrap a channel. Adapters use [`run_account_feed`] instead.
    pub fn new(events: mpsc::Receiver<AccountEvent>) -> Self {
        Self { events }
    }

    /// The next event. `None` after [`AccountEvent::Closed`].
    pub async fn recv(&mut self) -> Option<AccountEvent> {
        self.events.recv().await
    }
}

/// What a message of the exchange turns into.
#[derive(Debug, Default)]
pub struct FeedOutput {
    /// Events for the reader.
    pub events: Vec<AccountEvent>,
    /// Text messages to send back, for example a pong.
    pub replies: Vec<String>,
}

/// The part of a private stream that differs between exchanges.
#[async_trait]
pub trait AccountFeed: Send + 'static {
    /// Connect, log in and subscribe. Return only after the exchange confirmed
    /// both: a refused login must be an error, not a silent stream.
    async fn open(&mut self) -> ExchangeResult<WsConnection>;

    /// Read one message. An [`ErrorKind::InvalidResponse`] is passed to the
    /// reader and the stream goes on; another error reconnects.
    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()>;

    /// How often [`AccountFeed::refresh`] is called.
    fn refresh_every(&self) -> Option<Duration> {
        None
    }

    /// Prolong a listen key or a token. An error reconnects.
    async fn refresh(&mut self) -> ExchangeResult<()> {
        Ok(())
    }
}

/// Open a private stream and keep it open.
///
/// The first connection is made before this returns, so a wrong key is an error
/// here. A lost connection comes back with growing pauses and the reader gets
/// [`AccountEvent::Reconnected`]. A key refused later ends the stream.
pub async fn run_account_feed(
    mut feed: impl AccountFeed,
    buffer: usize,
) -> ExchangeResult<AccountStream> {
    let connection = feed.open().await?;
    let (events, receiver) = mpsc::channel(buffer.max(16));
    tokio::spawn(async move {
        tokio::select! {
            () = events.closed() => {}
            () = keep_open(&mut feed, connection, &events) => {}
        }
    });
    Ok(AccountStream::new(receiver))
}

async fn keep_open(
    feed: &mut impl AccountFeed,
    mut connection: WsConnection,
    events: &mpsc::Sender<AccountEvent>,
) {
    let mut backoff = Backoff::default();
    loop {
        let opened = Instant::now();
        let lost = read(feed, &mut connection, events).await;
        tracing::warn!(error = %lost, "account stream lost, connecting again");
        if opened.elapsed() > Duration::from_secs(60) {
            backoff = Backoff::default();
        }
        connection = loop {
            tokio::time::sleep(backoff.next_pause()).await;
            match feed.open().await {
                Ok(connection) => break connection,
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::Authentication | ErrorKind::PermissionDenied
                    ) =>
                {
                    let _ = events.send(AccountEvent::Closed(error)).await;
                    return;
                }
                Err(error) => {
                    if let Some(wait) = error.retry_after() {
                        tokio::time::sleep(wait).await;
                    }
                    tracing::warn!(%error, "account stream not open yet");
                }
            }
        };
        if events.send(AccountEvent::Reconnected).await.is_err() {
            return;
        }
    }
}

/// Read until the connection is lost and return why.
async fn read(
    feed: &mut impl AccountFeed,
    connection: &mut WsConnection,
    events: &mpsc::Sender<AccountEvent>,
) -> crate::error::ExchangeError {
    let period = feed.refresh_every();
    let mut refresh_at = period.map(|period| tokio::time::Instant::now() + period);
    loop {
        let refresh = async {
            match refresh_at {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        let frame = tokio::select! {
            frame = connection.next() => match frame {
                Ok(frame) => frame,
                Err(error) => return error,
            },
            () = refresh => {
                if let Err(error) = feed.refresh().await {
                    return error;
                }
                refresh_at = period.map(|period| tokio::time::Instant::now() + period);
                continue;
            }
        };
        let mut out = FeedOutput::default();
        match feed.on_frame(frame, &mut out) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::InvalidResponse => {
                out.events.push(AccountEvent::Unreadable(error));
            }
            Err(error) => return error,
        }
        for reply in out.replies {
            if let Err(error) = connection.send(reply).await {
                return error;
            }
        }
        for event in out.events {
            if events.send(event).await.is_err() {
                // The reader is gone; the caller of `keep_open` stops the task.
                std::future::pending::<()>().await;
            }
        }
    }
}
