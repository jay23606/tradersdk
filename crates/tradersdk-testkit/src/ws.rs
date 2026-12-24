//! A local WebSocket server.

use crate::lock;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as Upgrade, Response,
};
use tokio_tungstenite::tungstenite::Message;

/// What the server does after a frame, for [`MockWs::saying`].
pub enum Say {
    /// Send this.
    Frame(Value),
    /// Close the connection that sent the frame. What follows is not sent.
    Close,
}

type Reply = dyn Fn(&Value) -> Vec<Say> + Send + Sync;

#[derive(Default)]
struct State {
    connections: Vec<String>,
    frames: Vec<Value>,
    /// Path and query of each open connection, and the way to it.
    clients: Vec<(String, mpsc::UnboundedSender<Message>)>,
}

/// A local WebSocket server. Clones share one server.
///
/// It answers a frame with what the reply function returns, remembers every
/// frame, and sends more on request.
#[derive(Clone)]
pub struct MockWs {
    url: String,
    state: Arc<Mutex<State>>,
}

impl MockWs {
    /// Longest wait in [`MockWs::until`].
    pub const PATIENCE: Duration = Duration::from_secs(5);

    /// Start a server on a free port. `reply` gets each text frame: parsed, or
    /// as a string when it is not JSON.
    pub async fn start(reply: impl Fn(&Value) -> Vec<Value> + Send + Sync + 'static) -> Self {
        let reply = move |frame: &Value| reply(frame).into_iter().map(Say::Frame).collect();
        Self::saying(None, reply).await
    }

    /// Start a server that speaks first: it sends `greeting` to every client that
    /// connects.
    pub async fn greeting(
        greeting: Value,
        reply: impl Fn(&Value) -> Vec<Value> + Send + Sync + 'static,
    ) -> Self {
        let reply = move |frame: &Value| reply(frame).into_iter().map(Say::Frame).collect();
        Self::saying(Some(greeting), reply).await
    }

    /// Start a server whose reply can also close the connection, as an exchange
    /// does that refuses a sign-in. It speaks first when there is a `greeting`.
    pub async fn saying(
        greeting: Option<Value>,
        reply: impl Fn(&Value) -> Vec<Say> + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
        let url = format!("ws://{}", listener.local_addr().expect("an address"));
        let state = Arc::new(Mutex::new(State::default()));
        let shared = state.clone();
        let reply: Arc<Reply> = Arc::new(reply);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let greeting = greeting.clone();
                tokio::spawn(serve(stream, shared.clone(), greeting, reply.clone()));
            }
        });
        Self { url, state }
    }

    /// Address for `ExchangeConfig::ws_host`.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Path and query of every connection so far.
    pub fn connections(&self) -> Vec<String> {
        lock(&self.state).connections.clone()
    }

    /// Every text frame received so far.
    pub fn frames(&self) -> Vec<Value> {
        lock(&self.state).frames.clone()
    }

    /// Send a frame to all clients.
    pub fn push(&self, frame: Value) {
        self.push_to("", frame);
    }

    /// Send a frame to the clients whose path begins with `path`, for an
    /// exchange that has several kinds of data on several addresses.
    pub fn push_to(&self, path: &str, frame: Value) {
        self.send(path, &Message::text(as_text(&frame)));
    }

    /// Send bytes to the clients whose path begins with `path`, for an exchange
    /// that packs its messages or does not write them as text.
    pub fn push_bytes(&self, path: &str, bytes: impl Into<Vec<u8>>) {
        self.send(path, &Message::binary(bytes.into()));
    }

    /// Close all connections. Clients may connect again.
    pub fn disconnect(&self) {
        self.disconnect_from("");
    }

    /// Close the connections whose path begins with `path`; the others stay
    /// open. An adapter that holds several connections must bring every book
    /// again after one of them is lost.
    pub fn disconnect_from(&self, path: &str) {
        self.send(path, &Message::Close(None));
        let clients = &mut lock(&self.state).clients;
        clients.retain(|(target, _)| !target.starts_with(path));
    }

    /// Wait until something has happened on the server.
    ///
    /// # Panics
    ///
    /// When it does not happen within [`MockWs::PATIENCE`].
    pub async fn until(&self, what: &str, happened: impl Fn(&Self) -> bool) {
        let started = Instant::now();
        while !happened(self) {
            assert!(
                started.elapsed() < Self::PATIENCE,
                "waited in vain for {what}; connections {:?}, frames {:?}",
                self.connections(),
                self.frames()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn send(&self, path: &str, message: &Message) {
        for (target, client) in &lock(&self.state).clients {
            if target.starts_with(path) {
                // A client that has left is not an error here.
                let _ = client.send(message.clone());
            }
        }
    }
}

fn as_text(frame: &Value) -> String {
    match frame {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

async fn serve(
    stream: TcpStream,
    state: Arc<Mutex<State>>,
    greeting: Option<Value>,
    reply: Arc<Reply>,
) {
    let mut target = String::new();
    #[allow(clippy::result_large_err)] // The type belongs to tungstenite.
    let upgrade = |request: &Upgrade, response: Response| -> Result<Response, ErrorResponse> {
        target = request.uri().to_string();
        Ok(response)
    };
    let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(stream, upgrade).await else {
        return;
    };
    let (sender, mut outgoing) = mpsc::unbounded_channel();
    {
        let mut state = lock(&state);
        state.connections.push(target.clone());
        state.clients.push((target, sender));
    }
    if let Some(greeting) = greeting {
        if socket
            .send(Message::text(as_text(&greeting)))
            .await
            .is_err()
        {
            return;
        }
    }
    loop {
        tokio::select! {
            message = outgoing.recv() => {
                let last = matches!(message, None | Some(Message::Close(_)));
                let sent = match message {
                    Some(message) => socket.send(message).await,
                    None => Ok(()),
                };
                if last || sent.is_err() {
                    return;
                }
            }
            message = socket.next() => {
                let Some(Ok(message)) = message else {
                    return;
                };
                let Message::Text(text) = message else {
                    continue;
                };
                let frame = serde_json::from_str(text.as_str())
                    .unwrap_or_else(|_| Value::String(text.to_string()));
                lock(&state).frames.push(frame.clone());
                for answer in reply(&frame) {
                    let Say::Frame(answer) = answer else {
                        let _ = socket.close(None).await;
                        return;
                    };
                    if socket.send(Message::text(as_text(&answer))).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tradersdk_core::ws::{Frame, WsConfig, WsConnection};

    async fn text(connection: &mut WsConnection) -> String {
        match connection.next().await.unwrap() {
            Frame::Text(text) => text,
            Frame::Binary(_) => panic!("a binary frame"),
        }
    }

    #[tokio::test]
    async fn it_replies_pushes_and_disconnects() {
        let server = MockWs::start(|frame| match frame["op"].as_str() {
            Some("subscribe") => vec![json!({"ok": true})],
            _ => Vec::new(),
        })
        .await;
        let config = WsConfig::new("test", format!("{}/v1?token=t", server.url()));
        let mut connection = WsConnection::connect(config).await.unwrap();
        connection.send(r#"{"op":"subscribe"}"#).await.unwrap();
        assert_eq!(text(&mut connection).await, r#"{"ok":true}"#);
        connection.send("ping").await.unwrap();
        server
            .until("the ping", |server| server.frames().len() == 2)
            .await;
        assert_eq!(server.frames()[1], json!("ping"));
        assert_eq!(server.connections(), ["/v1?token=t"]);

        server.push_to("/v2", json!("for another address"));
        server.push(json!("pong"));
        assert_eq!(text(&mut connection).await, "pong");
        server.push_to("/v1", json!("for this address"));
        assert_eq!(text(&mut connection).await, "for this address");
        server.push_bytes("/v1", [8, 1]);
        assert_eq!(connection.next().await.unwrap(), Frame::Binary(vec![8, 1]));
        server.disconnect();
        assert!(connection.next().await.is_err());
    }

    #[tokio::test]
    async fn it_can_close_one_connection_of_several() {
        let reply = |frame: &Value| match frame.as_str() {
            Some("bad key") => vec![Say::Frame(json!("refused")), Say::Close],
            _ => vec![Say::Frame(json!("pong"))],
        };
        let server = MockWs::saying(None, reply).await;
        let connect = |path: &str| {
            WsConnection::connect(WsConfig::new("test", format!("{}{path}", server.url())))
        };
        let mut public = connect("/public").await.unwrap();
        let mut private = connect("/private").await.unwrap();
        private.send("bad key").await.unwrap();
        assert_eq!(text(&mut private).await, "refused");
        assert!(private.next().await.is_err());

        let mut private = connect("/private").await.unwrap();
        server.disconnect_from("/private");
        assert!(private.next().await.is_err());
        public.send("ping").await.unwrap();
        assert_eq!(text(&mut public).await, "pong");
    }

    #[tokio::test]
    async fn it_can_speak_first() {
        let server = MockWs::greeting(json!({"session": 7}), |_| vec![json!("welcome")]).await;
        let config = WsConfig::new("test", server.url());
        let mut connection = WsConnection::connect(config).await.unwrap();
        assert_eq!(text(&mut connection).await, r#"{"session":7}"#);
        connection.send("7, signed").await.unwrap();
        assert_eq!(text(&mut connection).await, "welcome");
    }
}
