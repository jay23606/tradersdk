//! The order socket against a local server.

use super::*;
use crate::secret::Credentials;
use crate::ws::WsConfig;
use futures_util::{SinkExt, StreamExt};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

/// The first word of a message says what it is, the second one is an id.
struct Words {
    url: String,
    renew_after: Option<Duration>,
    opened: Arc<AtomicUsize>,
}

#[async_trait]
impl OrderProtocol for Words {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        self.opened.fetch_add(1, Ordering::SeqCst);
        let mut connection = WsConnection::connect(WsConfig::new("test", self.url.clone())).await?;
        connection.send("login key-1234").await?;
        match connection.next().await? {
            Frame::Text(text) if text == "welcome" => Ok(connection),
            _ => Err(ExchangeError::new(
                ErrorKind::Authentication,
                "test",
                "key-1234 is unknown",
            )),
        }
    }

    fn read(&self, text: &str) -> Incoming {
        let mut words = text.split(' ');
        let (kind, id) = (words.next().unwrap(), words.next().map(String::from));
        match kind {
            "done" | "refused" | "slower" | "busy" => Incoming::Answer(id.unwrap()),
            "ping" => Incoming::Ping("pong".into()),
            "leaving" => Incoming::Leaving { refused: id },
            _ => Incoming::Other,
        }
    }

    fn renew_after(&self) -> Option<Duration> {
        self.renew_after
    }
}

struct Server {
    listener: TcpListener,
}

struct Client(WebSocketStream<TcpStream>);

impl Server {
    /// The next WebSocket client. Some desktop tools ask every open local port
    /// who it is with a plain request: they are passed over.
    async fn accept(&self) -> Client {
        loop {
            let (stream, _) = self.listener.accept().await.unwrap();
            if let Ok(socket) = tokio_tungstenite::accept_async(stream).await {
                return Client(socket);
            }
        }
    }

    /// The next client, signed in.
    async fn welcome(&self) -> Client {
        let mut client = self.accept().await;
        assert_eq!(client.read().await, "login key-1234");
        client.say("welcome").await;
        client
    }
}

impl Client {
    async fn read(&mut self) -> String {
        loop {
            match self.0.next().await.unwrap().unwrap() {
                Message::Text(text) => return text.to_string(),
                Message::Ping(_) => {}
                other => panic!("{other:?}"),
            }
        }
    }

    async fn say(&mut self, text: &str) {
        self.0.send(Message::text(text)).await.unwrap();
    }

    /// The id and the text of the next request.
    async fn request(&mut self) -> (String, String) {
        let text = self.read().await;
        let (id, order) = text.split_once(' ').unwrap();
        (id.into(), order.into())
    }

    /// Whether the client goes away without another word.
    async fn is_left(&mut self) -> bool {
        loop {
            match self.0.next().await {
                Some(Ok(Message::Ping(_))) => {}
                Some(Ok(Message::Close(_)) | Err(_)) | None => return true,
                Some(Ok(_)) => return false,
            }
        }
    }
}

async fn start(renew_after: Option<Duration>) -> (Server, OrderSocket, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/trade", listener.local_addr().unwrap());
    let opened = Arc::new(AtomicUsize::new(0));
    let http = http(Some(Credentials::new("key-1234", "secret-1234")));
    let words = Words {
        url,
        renew_after,
        opened: opened.clone(),
    };
    (Server { listener }, OrderSocket::new(&http, words), opened)
}

fn http(credentials: Option<Credentials>) -> HttpClient {
    HttpClient::new("test", credentials, None).unwrap()
}

/// A socket that is ready, and its server side.
async fn ready() -> (Server, OrderSocket, Client) {
    let (server, socket, _) = start(None).await;
    let (opened, client) = tokio::join!(socket.open(), server.welcome());
    opened.unwrap();
    (server, socket, client)
}

/// Send `order` and return the words after the id.
async fn send(socket: &OrderSocket, order: &str) -> Option<ExchangeResult<String>> {
    let build = |id: &str| Ok(format!("{id} {order}"));
    let decode = |text: &str| {
        let (kind, rest) = text.split_once(' ').unwrap();
        let said = rest
            .split_once(' ')
            .map_or("", |(_, said)| said)
            .to_string();
        let failed = |kind| Err(ExchangeError::new(kind, "test", said.clone()));
        match kind {
            "refused" => failed(ErrorKind::InsufficientFunds),
            "slower" => failed(ErrorKind::RateLimited)
                .map_err(|error| error.with_retry_after(Duration::from_secs(5))),
            "busy" => failed(ErrorKind::Unavailable),
            _ => Ok(said),
        }
    };
    socket.call(build, decode).await
}

/// Wait until the socket takes orders again.
async fn until_ready(socket: &OrderSocket) {
    while socket.open().await.is_err() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn kind<T: fmt::Debug>(result: Option<ExchangeResult<T>>) -> ErrorKind {
    result.unwrap().unwrap_err().kind()
}

#[tokio::test]
async fn an_answer_finds_its_request_in_any_order() {
    let (_server, socket, mut client) = ready().await;
    let server = async {
        let mut requests = Vec::new();
        for _ in 0..3 {
            requests.push(client.request().await);
        }
        client.say("done 0 of nobody").await;
        for (id, order) in requests.iter().rev() {
            client.say(&format!("taken {id}")).await;
            client.say(&format!("done {id} {order}")).await;
        }
        requests
    };
    let (one, two, three, requests) = tokio::join!(
        send(&socket, "one"),
        send(&socket, "two"),
        send(&socket, "three"),
        server
    );
    assert_eq!(one, Some(Ok("one".into())));
    assert_eq!(two, Some(Ok("two".into())));
    assert_eq!(three, Some(Ok("three".into())));
    for (id, _) in requests {
        assert_eq!(id.len(), 32, "{id}");
        assert!(id.bytes().all(|byte| byte.is_ascii_alphanumeric()), "{id}");
    }
}

#[tokio::test]
async fn the_first_order_does_not_wait_for_the_connection() {
    let (server, socket, opened) = start(None).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(opened.load(Ordering::SeqCst), 0, "opened without a need");

    assert_eq!(send(&socket, "early").await, None);
    let mut client = server.accept().await;
    assert_eq!(client.read().await, "login key-1234");
    assert_eq!(send(&socket, "still early").await, None);
    client.say("welcome").await;
    socket.open().await.unwrap();
    let (answer, ()) = tokio::join!(send(&socket, "now"), async {
        let (id, order) = client.request().await;
        assert_eq!(order, "now", "an order that was turned away was sent");
        client.say(&format!("done {id} ok")).await;
    });
    assert_eq!(answer, Some(Ok("ok".into())));
    assert_eq!(opened.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn no_connection_without_a_key() {
    let opened = Arc::new(AtomicUsize::new(0));
    let words = Words {
        url: String::new(),
        renew_after: None,
        opened: opened.clone(),
    };
    let socket = OrderSocket::new(&http(None), words);
    assert_eq!(send(&socket, "order").await, None);
    let error = socket.open().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
    assert_eq!(opened.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_refusal_keeps_its_kind_and_hides_the_key() {
    let (_server, socket, mut client) = ready().await;
    let (answer, ()) = tokio::join!(send(&socket, "order"), async {
        let (id, _) = client.request().await;
        client.say(&format!("refused {id} key-1234 is poor")).await;
    });
    let error = answer.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InsufficientFunds);
    assert!(!error.message().contains("key-1234"), "{error}");

    // The exchange took it and does not say what became of it.
    let (answer, ()) = tokio::join!(send(&socket, "order"), async {
        let (id, _) = client.request().await;
        client.say(&format!("busy {id} later")).await;
    });
    assert_eq!(kind(answer), ErrorKind::OutcomeUnknown);
}

#[tokio::test]
async fn a_rate_limit_stops_the_next_order() {
    let (_server, socket, mut client) = ready().await;
    let (answer, ()) = tokio::join!(send(&socket, "order"), async {
        let (id, _) = client.request().await;
        client.say(&format!("slower {id} please")).await;
    });
    assert_eq!(kind(answer), ErrorKind::RateLimited);
    // Not `None`: the same order over HTTP would count against the same limit.
    let error = send(&socket, "again").await.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);
    assert!(error.retry_after().unwrap() > Duration::from_secs(4));
    let quiet = tokio::time::timeout(Duration::from_millis(100), client.request()).await;
    assert!(quiet.is_err(), "sent in spite of the limit");
}

#[tokio::test]
async fn a_connection_lost_before_the_answer_leaves_the_outcome_unknown() {
    let (server, socket, mut client) = ready().await;
    let (answer, ()) = tokio::join!(send(&socket, "order"), async {
        client.request().await;
        drop(client);
    });
    assert_eq!(kind(answer), ErrorKind::OutcomeUnknown);

    // It comes back by itself, and the lost order is not sent again.
    let mut client = server.welcome().await;
    until_ready(&socket).await;
    let (answer, ()) = tokio::join!(send(&socket, "next"), async {
        let (id, order) = client.request().await;
        assert_eq!(order, "next");
        client.say(&format!("done {id} ok")).await;
    });
    assert_eq!(answer, Some(Ok("ok".into())));
}

#[tokio::test]
async fn a_refused_sign_in_is_an_error_and_sends_no_order() {
    let (server, socket, opened) = start(None).await;
    let (result, ()) = tokio::join!(socket.open(), async {
        let mut client = server.accept().await;
        client.read().await;
        client.say("go away").await;
    });
    let error = result.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
    assert!(!error.message().contains("key-1234"), "{error}");
    assert_eq!(send(&socket, "order").await, None);
    // A refused key is not tried again and again.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(opened.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_answer_that_does_not_come_leaves_the_outcome_unknown() {
    let (_server, socket, mut client) = ready().await;
    let (answer, ()) = tokio::join!(send(&socket, "order"), async {
        client.request().await;
        // From here on the time jumps to the next timer.
        tokio::time::pause();
    });
    tokio::time::resume();
    let error = answer.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(error.message(), "no answer in 10 s");
    // The next order does not go over a connection that lost this one.
    assert!(client.is_left().await);
}

#[tokio::test]
async fn an_exchange_that_restarts_answers_what_it_took() {
    let (server, socket, mut client) = ready().await;
    let server = async {
        let (taken, _) = client.request().await;
        let (refused, _) = client.request().await;
        client.say(&format!("leaving {refused}")).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        // While it leaves, nothing new is sent there.
        assert_eq!(send(&socket, "third").await, None);
        client.say(&format!("done {taken} ok")).await;
        assert!(client.is_left().await);
        server.welcome().await
    };
    let (first, second, client) =
        tokio::join!(send(&socket, "first"), send(&socket, "second"), server);
    assert_eq!(first, Some(Ok("ok".into())));
    assert_eq!(second, None, "it was not taken, so it can go over HTTP");
    until_ready(&socket).await;
    drop(client);
}

#[tokio::test]
async fn an_old_connection_is_replaced() {
    let (server, socket, opened) = start(Some(Duration::from_millis(30))).await;
    let (result, mut client) = tokio::join!(socket.open(), server.welcome());
    result.unwrap();
    assert!(client.is_left().await);
    server.welcome().await;
    assert_eq!(opened.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_ping_of_the_exchange_is_answered() {
    let (_server, _socket, mut client) = ready().await;
    client.say("ping").await;
    assert_eq!(client.read().await, "pong");
}

#[tokio::test]
async fn the_connection_closes_with_the_last_clone() {
    let (_server, socket, mut client) = ready().await;
    let clone = socket.clone();
    drop(socket);
    let still = tokio::time::timeout(Duration::from_millis(100), client.is_left()).await;
    assert!(still.is_err(), "closed while a clone is in use");
    drop(clone);
    assert!(client.is_left().await);
}
