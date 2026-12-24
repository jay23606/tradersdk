//! The connection and the account feed against a local server.

use super::*;
use crate::exchange::{run_account_feed, AccountEvent, AccountFeed, FeedOutput, Order};
use crate::models::{OrderSide, OrderStatus};
use async_trait::async_trait;
use flate2::write::{DeflateEncoder, GzEncoder};
use flate2::Compression;
use std::io::Write;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

type Socket = WebSocketStream<TcpStream>;

async fn listen() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws?token=secret", listener.local_addr().unwrap());
    (listener, url)
}

/// The next WebSocket client. Some desktop tools ask every open local port who it
/// is with a plain request: they are passed over.
async fn accept(listener: &TcpListener) -> Socket {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        if let Ok(socket) = tokio_tungstenite::accept_async(stream).await {
            return socket;
        }
    }
}

#[tokio::test]
async fn frames_come_and_the_end_is_an_error() {
    let (listener, url) = listen().await;
    let server = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        let hello = socket.next().await.unwrap().unwrap();
        socket.send(hello).await.unwrap();
        socket.send(Message::binary(vec![1, 2])).await.unwrap();
        socket.close(None).await.unwrap();
    });
    let config = WsConfig::new("test", url).header("X-Token", "abc");
    assert!(!format!("{config:?}").contains("secret"));
    let mut connection = WsConnection::connect(config).await.unwrap();
    connection.send("hello").await.unwrap();
    assert!(matches!(connection.next().await.unwrap(), Frame::Text(text) if text == "hello"));
    assert!(matches!(connection.next().await.unwrap(), Frame::Binary(bytes) if bytes == [1, 2]));
    let error = connection.next().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WebSocket);
    server.await.unwrap();
}

fn gzip(text: &[u8]) -> Vec<u8> {
    let mut packed = GzEncoder::new(Vec::new(), Compression::fast());
    packed.write_all(text).unwrap();
    packed.finish().unwrap()
}

fn deflate(text: &[u8]) -> Vec<u8> {
    let mut packed = DeflateEncoder::new(Vec::new(), Compression::fast());
    packed.write_all(text).unwrap();
    packed.finish().unwrap()
}

#[tokio::test]
async fn packed_text_arrives_as_text() {
    for (packing, packed) in [
        (Packing::Gzip, gzip(b"{\"ping\":1}")),
        (Packing::Deflate, deflate(b"{\"ping\":1}")),
    ] {
        let (listener, url) = listen().await;
        tokio::spawn(async move {
            let mut socket = accept(&listener).await;
            socket.send(Message::binary(packed)).await.unwrap();
            socket.send(Message::text("plain")).await.unwrap();
            socket.send(Message::binary(vec![1, 2])).await.unwrap();
            std::future::pending::<()>().await;
        });
        let config = WsConfig::new("test", url).packed(packing);
        let mut connection = WsConnection::connect(config).await.unwrap();
        for text in ["{\"ping\":1}", "plain"] {
            assert_eq!(connection.next().await.unwrap(), Frame::Text(text.into()));
        }
        let error = connection.next().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::WebSocket);
        assert!(error.message().contains("cannot unpack"), "{error}");
    }
}

#[test]
fn a_message_that_unpacks_to_too_much_is_refused() {
    let zeros = vec![b'0'; MAX_UNPACKED as usize];
    assert!(Packing::Gzip.unpack(&gzip(&zeros)).is_ok());
    let more = [zeros, vec![b'0']].concat();
    assert!(Packing::Gzip.unpack(&gzip(&more)).is_err());
}

/// The key of a handshake. It is the only header whose case matters, so the
/// request is not in lower case.
fn key(request: &str) -> &str {
    let (_, rest) = request.split_once("Sec-WebSocket-Key: ").unwrap();
    rest.split("\r\n").next().unwrap()
}

/// The next client that asks for a WebSocket, answered by hand: the library of
/// the other tests cannot compress.
async fn accept_by_hand(listener: &TcpListener) -> (TcpStream, String) {
    loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            match stream.read_u8().await {
                Ok(byte) => request.push(byte),
                Err(_) => break,
            }
        }
        let request = String::from_utf8(request).unwrap();
        if request.starts_with("GET ") {
            return (stream, request);
        }
    }
}

#[tokio::test]
async fn compressed_messages_arrive_unpacked() {
    let (listener, url) = listen().await;
    let server = tokio::spawn(async move {
        let (mut stream, request) = accept_by_hand(&listener).await;
        assert!(request
            .to_ascii_lowercase()
            .contains("sec-websocket-extensions: permessage-deflate\r\n"));
        let answer = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\
            Upgrade: websocket\r\nSec-WebSocket-Extensions: permessage-deflate\r\n";
        let accept = derive_accept_key(key(&request).as_bytes());
        let answer = format!("{answer}Sec-WebSocket-Accept: {accept}\r\n\r\n");
        // The first message comes together with the answer; the second one
        // refers to its text.
        let hello = [0xc1, 0x07, 0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00];
        let first = [answer.as_bytes(), &hello].concat();
        stream.write_all(&first).await.unwrap();
        let mut sent = [0; 8];
        stream.read_exact(&mut sent).await.unwrap();
        // A broken message right behind a good one does not take it away.
        let again = [0xc1, 0x05, 0xf2, 0x00, 0x11, 0x00, 0x00, 0xc1, 0x01, 0xff];
        stream.write_all(&again).await.unwrap();
        sent
    });
    let config = WsConfig::new("test", url).compressed();
    let mut connection = WsConnection::connect(config).await.unwrap();
    let hello = Frame::Text("Hello".into());
    assert_eq!(connection.next().await.unwrap(), hello);
    connection.send("hi").await.unwrap();
    assert_eq!(connection.next().await.unwrap(), hello);
    let error = connection.next().await.unwrap_err();
    assert!(error.message().contains("cannot unpack"), "{error}");
    // One masked text frame of two bytes that is not marked as compressed.
    assert_eq!(server.await.unwrap()[..2], [0x81, 0x82]);
}

#[tokio::test]
async fn an_exchange_that_does_not_compress_is_read_as_well() {
    let (listener, url) = listen().await;
    tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        socket.send(Message::text("plain")).await.unwrap();
        // More than the library takes in one frame by default.
        let large = "a".repeat(17 << 20);
        socket.send(Message::text(large)).await.unwrap();
        std::future::pending::<()>().await;
    });
    let config = WsConfig::new("test", url).compressed();
    let mut connection = WsConnection::connect(config).await.unwrap();
    assert_eq!(
        connection.next().await.unwrap(),
        Frame::Text("plain".into())
    );
    assert!(
        matches!(connection.next().await.unwrap(), Frame::Text(text) if text.len() == 17 << 20)
    );
}

#[tokio::test]
async fn a_text_ping_is_sent_while_waiting() {
    let (listener, url) = listen().await;
    let server = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        let ping = socket.next().await.unwrap().unwrap();
        socket.send(Message::text("done")).await.unwrap();
        ping.into_text().unwrap().to_string()
    });
    let ping = Ping::Text(Duration::from_millis(50), || "{\"op\":\"ping\"}".into());
    let config = WsConfig::new("test", url).ping(ping);
    let mut connection = WsConnection::connect(config).await.unwrap();
    connection.next().await.unwrap();
    assert_eq!(server.await.unwrap(), "{\"op\":\"ping\"}");
}

#[tokio::test]
async fn a_silent_connection_is_given_up() {
    let (listener, url) = listen().await;
    tokio::spawn(async move {
        let _socket = accept(&listener).await;
        std::future::pending::<()>().await;
    });
    let config = WsConfig::new("test", url)
        .ping(Ping::Text(Duration::from_millis(40), String::new))
        .idle_timeout(Duration::from_millis(150));
    let mut connection = WsConnection::connect(config).await.unwrap();
    let error = connection.next().await.unwrap_err();
    assert!(error.message().starts_with("no message in"), "{error}");
}

#[tokio::test]
async fn a_wrong_address_does_not_show_the_token() {
    let (listener, url) = listen().await;
    drop(listener);
    let error = WsConnection::connect(WsConfig::new("test", url))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WebSocket);
    assert!(!error.to_string().contains("secret"), "{error}");
}

#[test]
fn pauses_grow_to_the_limit() {
    let mut backoff = Backoff::new(Duration::from_secs(1), Duration::from_secs(4));
    for most in [1, 2, 4, 4] {
        let most = Duration::from_secs(most);
        let pause = backoff.next_pause();
        assert!(pause <= most && pause >= most / 2, "{pause:?}");
    }
}

/// Every text is the id of an order; "bad" cannot be read.
struct Feed {
    url: String,
    opened: usize,
    refuse_after: usize,
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        self.opened += 1;
        if self.opened > self.refuse_after {
            return Err(ExchangeError::new(
                ErrorKind::Authentication,
                "test",
                "expired",
            ));
        }
        WsConnection::connect(WsConfig::new("test", self.url.clone())).await
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(id) = frame else {
            return Ok(());
        };
        if id == "bad" {
            return Err(ExchangeError::invalid_response("test", "bad"));
        }
        out.replies.push(format!("got {id}"));
        let order = Order::new(id, "BTC/USDT", OrderSide::Buy, OrderStatus::New, "NEW");
        out.events.push(AccountEvent::Order(order));
        Ok(())
    }
}

#[tokio::test]
async fn an_account_feed_reconnects_says_so_and_ends_on_a_refused_key() {
    let (listener, url) = listen().await;
    let (replies, mut replied) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        for texts in [&["1", "bad", "2"][..], &["3"][..]] {
            let mut socket = accept(&listener).await;
            for text in texts {
                socket.send(Message::text(*text)).await.unwrap();
                if *text != "bad" {
                    let reply = socket.next().await.unwrap().unwrap();
                    replies
                        .send(reply.into_text().unwrap().to_string())
                        .unwrap();
                }
            }
        }
    });
    let feed = Feed {
        url,
        opened: 0,
        refuse_after: 2,
    };
    let mut stream = run_account_feed(feed, 16).await.unwrap();
    let mut seen = Vec::new();
    while let Some(event) = stream.recv().await {
        seen.push(match event {
            AccountEvent::Order(order) => order.order_id,
            AccountEvent::Fill(_) => "fill".into(),
            AccountEvent::Reconnected => "reconnected".into(),
            AccountEvent::Unreadable(_) => "unreadable".into(),
            AccountEvent::Closed(error) => format!("closed {:?}", error.kind()),
        });
    }
    assert_eq!(
        seen,
        [
            "1",
            "unreadable",
            "2",
            "reconnected",
            "3",
            "closed Authentication"
        ]
    );
    for expected in ["got 1", "got 2", "got 3"] {
        assert_eq!(replied.recv().await.unwrap(), expected);
    }
}

#[tokio::test]
async fn a_refused_key_is_an_error_of_the_first_call() {
    let feed = Feed {
        url: String::new(),
        opened: 0,
        refuse_after: 0,
    };
    let error = run_account_feed(feed, 16).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
}
