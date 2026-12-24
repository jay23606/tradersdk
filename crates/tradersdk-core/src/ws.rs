//! WebSocket connections of the adapters.

use crate::error::{ErrorKind, ExchangeError, ExchangeResult};
use flate2::read::{DeflateDecoder, GzDecoder};
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::ServerName;
use std::fmt;
use std::io::Read;
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::error::UrlError;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::header::SEC_WEBSOCKET_EXTENSIONS;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

mod inflated;
use inflated::Inflated;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// The largest text a packed message may hold. A few bytes can unpack to
/// gigabytes.
const MAX_UNPACKED: u64 = 64 << 20;

/// How the client shows that it is alive.
#[derive(Clone, Copy)]
pub enum Ping {
    /// It does not.
    None,
    /// A ping frame every so often.
    Frame(Duration),
    /// A text message every so often, for example `{"op":"ping"}`.
    Text(Duration, fn() -> String),
}

impl Ping {
    fn period(self) -> Option<Duration> {
        match self {
            Self::None => None,
            Self::Frame(period) | Self::Text(period, _) => Some(period),
        }
    }
}

/// How an exchange packs the text it sends in binary messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Packing {
    /// gzip.
    Gzip,
    /// Deflate without a header.
    Deflate,
}

impl Packing {
    fn unpack(self, bytes: &[u8]) -> std::io::Result<String> {
        match self {
            Self::Gzip => read_text(GzDecoder::new(bytes)),
            Self::Deflate => read_text(DeflateDecoder::new(bytes)),
        }
    }
}

fn read_text(packed: impl Read) -> std::io::Result<String> {
    let mut text = String::new();
    let size = packed.take(MAX_UNPACKED + 1).read_to_string(&mut text)?;
    if size as u64 > MAX_UNPACKED {
        return Err(std::io::Error::other("larger than 64 MiB"));
    }
    Ok(text)
}

/// Where and how to connect.
#[derive(Clone)]
pub struct WsConfig {
    exchange: &'static str,
    url: String,
    headers: Vec<(&'static str, String)>,
    ping: Ping,
    packing: Option<Packing>,
    compressed: bool,
    idle_timeout: Duration,
}

impl WsConfig {
    /// Connect to `url`. A connection silent for 60 seconds counts as lost.
    pub fn new(exchange: &'static str, url: impl Into<String>) -> Self {
        Self {
            exchange,
            url: url.into(),
            headers: Vec::new(),
            ping: Ping::Frame(Duration::from_secs(20)),
            packing: None,
            compressed: false,
            idle_timeout: Duration::from_secs(60),
        }
    }

    /// Add a header to the handshake.
    pub fn header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }

    /// Choose the ping.
    pub fn ping(mut self, ping: Ping) -> Self {
        self.ping = ping;
        self
    }

    /// The exchange packs its text. Binary messages are unpacked and arrive as
    /// [`Frame::Text`]; text messages stay what they are.
    pub fn packed(mut self, packing: Packing) -> Self {
        self.packing = Some(packing);
        self
    }

    /// Offer the exchange to compress its messages with the WebSocket extension
    /// `permessage-deflate`. Some exchanges refuse a client that does not. The
    /// messages arrive unpacked, also from an exchange that does not compress.
    pub fn compressed(mut self) -> Self {
        self.compressed = true;
        self
    }

    /// Choose how long the connection may be silent.
    pub fn idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = timeout;
        self
    }
}

impl fmt::Debug for WsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The query and the headers can hold a token.
        let place = self.url.split('?').next().unwrap_or("");
        write!(f, "WsConfig({} {place})", self.exchange)
    }
}

/// A message of the exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// Text, usually JSON.
    Text(String),
    /// Bytes. Packed text arrives as [`Frame::Text`] when the connection knows
    /// the packing, see [`WsConfig::packed`].
    Binary(Vec<u8>),
}

type Socket = WebSocketStream<Inflated<MaybeTlsStream<TcpStream>>>;

/// An open WebSocket that answers pings and notices silence.
pub struct WsConnection {
    exchange: &'static str,
    socket: Socket,
    ping: Ping,
    packing: Option<Packing>,
    ping_at: Option<Instant>,
    idle_timeout: Duration,
    heard_at: Instant,
}

impl fmt::Debug for WsConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WsConnection({})", self.exchange)
    }
}

/// One TLS setup for all connections. The provider is named, because a process
/// that links two of them has no default.
static TLS: LazyLock<Arc<rustls::ClientConfig>> = LazyLock::new(|| {
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    // Named here because a program that also links aws-lc-rs has no default
    // provider, and rustls panics then. ring is the one reqwest uses.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(config)
});

impl WsConnection {
    /// Connect.
    pub async fn connect(config: WsConfig) -> ExchangeResult<Self> {
        let exchange = config.exchange;
        let failed = |message: String| ExchangeError::new(ErrorKind::WebSocket, exchange, message);
        let mut request = config
            .url
            .as_str()
            .into_client_request()
            .map_err(|error| failed(describe(&error)))?;
        for (name, value) in &config.headers {
            let value = HeaderValue::from_str(value)
                .map_err(|_| failed(format!("the header {name} has a wrong character")))?;
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| failed(format!("{name:?} is not a header")))?;
            request.headers_mut().insert(name, value);
        }
        if config.compressed {
            let offer = HeaderValue::from_static(inflated::OFFER);
            request
                .headers_mut()
                .insert(SEC_WEBSOCKET_EXTENSIONS, offer);
        }
        let socket = tokio::time::timeout(CONNECT_TIMEOUT, open(request, config.compressed))
            .await
            .map_err(|_| failed("no connection in time".into()))?
            .map_err(|error| failed(describe(&error)))?;
        let now = Instant::now();
        Ok(Self {
            exchange,
            socket,
            ping: config.ping,
            packing: config.packing,
            ping_at: config.ping.period().map(|period| now + period),
            idle_timeout: config.idle_timeout,
            heard_at: now,
        })
    }

    /// Send a text message.
    pub async fn send(&mut self, text: impl Into<String>) -> ExchangeResult<()> {
        self.write(Message::text(text.into())).await
    }

    /// The next message. Pings are answered here and are not returned. An error
    /// means that the connection is gone.
    ///
    /// Dropping the future before it ends loses nothing.
    pub async fn next(&mut self) -> ExchangeResult<Frame> {
        loop {
            let now = Instant::now();
            if self.ping_at.is_some_and(|ping| now >= ping) {
                self.send_ping(now).await?;
            }
            let silent_at = self.heard_at + self.idle_timeout;
            let wake_at = self.ping_at.map_or(silent_at, |ping| ping.min(silent_at));
            let message = tokio::select! {
                // What has arrived comes first: after a long pause of the
                // caller the silence is not the exchange's.
                biased;
                message = self.socket.next() => message,
                () = tokio::time::sleep_until(wake_at) => {
                    if Instant::now() >= silent_at {
                        return Err(self.lost(format!(
                            "no message in {} s",
                            self.idle_timeout.as_secs()
                        )));
                    }
                    continue;
                }
            };
            self.heard_at = Instant::now();
            match message {
                Some(Ok(Message::Text(text))) => return Ok(Frame::Text(text.as_str().to_owned())),
                Some(Ok(Message::Binary(bytes))) => {
                    let Some(packing) = self.packing else {
                        return Ok(Frame::Binary(bytes.to_vec()));
                    };
                    // What it said is lost, so the reader has to start anew.
                    return match packing.unpack(&bytes) {
                        Ok(text) => Ok(Frame::Text(text)),
                        Err(error) => Err(self.lost(format!("cannot unpack a message: {error}"))),
                    };
                }
                Some(Ok(Message::Close(frame))) => {
                    let why = frame.map_or(String::new(), |frame| {
                        format!(" ({} {})", frame.code, frame.reason)
                    });
                    return Err(self.lost(format!("closed by the exchange{why}")));
                }
                // The library answers a ping by itself.
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(self.lost(describe(&error))),
                None => return Err(self.lost("closed".into())),
            }
        }
    }

    /// The next message, or an error after `timeout`. For the answer to a login
    /// or a subscription.
    pub async fn next_within(&mut self, timeout: Duration) -> ExchangeResult<Frame> {
        match tokio::time::timeout(timeout, self.next()).await {
            Ok(result) => result,
            Err(_) => Err(self.lost("no answer in time".into())),
        }
    }

    async fn send_ping(&mut self, now: Instant) -> ExchangeResult<()> {
        self.ping_at = self.ping.period().map(|period| now + period);
        match self.ping {
            Ping::None => Ok(()),
            Ping::Frame(_) => self.write(Message::Ping(Vec::new().into())).await,
            Ping::Text(_, text) => self.write(Message::text(text())).await,
        }
    }

    async fn write(&mut self, message: Message) -> ExchangeResult<()> {
        let sent = tokio::time::timeout(CONNECT_TIMEOUT, self.socket.send(message)).await;
        match sent {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(self.lost(describe(&error))),
            Err(_) => Err(self.lost("a message was not sent in time".into())),
        }
    }

    fn lost(&self, message: String) -> ExchangeError {
        ExchangeError::new(ErrorKind::WebSocket, self.exchange, message)
    }
}

async fn open(request: Request, compressed: bool) -> Result<Socket, WsError> {
    let uri = request.uri();
    let host = uri.host().ok_or(WsError::Url(UrlError::NoHostName))?;
    let (tls, usual_port) = match uri.scheme_str() {
        Some("wss") => (true, 443),
        Some("ws") => (false, 80),
        _ => return Err(WsError::Url(UrlError::UnsupportedUrlScheme)),
    };
    let port = uri.port_u16().unwrap_or(usual_port);
    let stream = TcpStream::connect(format!("{host}:{port}")).await?;
    stream.set_nodelay(true)?;
    let stream = if tls {
        // An IPv6 address stands in brackets, but not in a certificate.
        let name = host.trim_matches(['[', ']']).to_owned();
        let name = ServerName::try_from(name).map_err(std::io::Error::other)?;
        let connector = TlsConnector::from(TLS.clone());
        MaybeTlsStream::Rustls(connector.connect(name, stream).await?)
    } else {
        MaybeTlsStream::Plain(stream)
    };
    let stream = Inflated::new(stream, compressed);
    // An unpacked message comes as one frame.
    let limits = WebSocketConfig::default().max_frame_size(Some(MAX_UNPACKED as usize));
    let (socket, _) =
        tokio_tungstenite::client_async_with_config(request, stream, Some(limits)).await?;
    Ok(socket)
}

/// An error without the address, which can hold a token.
fn describe(error: &WsError) -> String {
    match error {
        WsError::Http(response) => format!("the handshake got HTTP {}", response.status()),
        WsError::Url(_) => "the address is wrong".into(),
        other => other.to_string(),
    }
}

/// Growing pauses between attempts: 1, 2, 4 and so on up to 30 seconds, each
/// shortened by up to a half so that clients do not return all at once.
#[derive(Debug, Clone)]
pub struct Backoff {
    next: Duration,
    most: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self::new(Duration::from_secs(1), Duration::from_secs(30))
    }
}

impl Backoff {
    /// Pauses from `first` to `most`.
    pub fn new(first: Duration, most: Duration) -> Self {
        Self { next: first, most }
    }

    /// The pause before the next attempt.
    pub fn next_pause(&mut self) -> Duration {
        let pause = self.next;
        self.next = (pause * 2).min(self.most);
        let random = uuid::Uuid::new_v4().as_bytes()[0];
        pause.mul_f64(1.0 - f64::from(random) / 512.0)
    }
}

#[cfg(test)]
mod tests;
