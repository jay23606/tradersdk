//! The client against a local server that answers from a list.

use super::*;
use flate2::{write::GzEncoder, Compression};
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// What the server does with the next request.
#[derive(Clone, Copy)]
enum Answer {
    Reply(u16, &'static str, &'static str),
    /// Send the body packed, when the client takes gzip.
    Packed(&'static str),
    /// Read the request and close the connection.
    Drop,
    /// Read the request and say nothing.
    Hang,
}

struct Server {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
}

impl Server {
    /// The last answer is repeated.
    async fn start(answers: &'static [Answer]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let Some(request) = read_request(&mut stream).await else {
                    continue;
                };
                // Some desktop tools ask every open local port who it is.
                if request.starts_with("OPTIONS") {
                    continue;
                }
                let gzip = request.contains("accept-encoding: gzip");
                let number = {
                    let mut seen = lock(&seen);
                    seen.push(request);
                    seen.len()
                };
                match answers[number.min(answers.len()) - 1] {
                    Answer::Drop => {}
                    Answer::Hang => held.push(stream),
                    Answer::Reply(status, headers, body) => {
                        let length = body.len();
                        let reply = format!(
                            "HTTP/1.1 {status} X\r\nconnection: close\r\ncontent-length: {length}\r\n{headers}\r\n{body}"
                        );
                        let _ = stream.write_all(reply.as_bytes()).await;
                    }
                    Answer::Packed(body) => {
                        assert!(gzip, "the client takes no gzip");
                        let mut packed = GzEncoder::new(Vec::new(), Compression::fast());
                        packed.write_all(body.as_bytes()).unwrap();
                        let packed = packed.finish().unwrap();
                        let length = packed.len();
                        let head = format!(
                            "HTTP/1.1 200 X\r\nconnection: close\r\ncontent-encoding: gzip\r\ncontent-length: {length}\r\n\r\n"
                        );
                        let _ = stream.write_all(head.as_bytes()).await;
                        let _ = stream.write_all(&packed).await;
                    }
                }
            }
        });
        Self { url, requests }
    }

    fn requests(&self) -> Vec<String> {
        lock(&self.requests).clone()
    }
}

async fn read_request(stream: &mut TcpStream) -> Option<String> {
    let mut bytes = Vec::new();
    loop {
        let mut chunk = [0; 4096];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        bytes.extend_from_slice(&chunk[..read]);
        let text = String::from_utf8_lossy(&bytes).into_owned();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .find_map(|line| {
                    line.to_lowercase()
                        .strip_prefix("content-length:")?
                        .trim()
                        .parse()
                        .ok()
                })
                .unwrap_or(0);
            if body.len() >= length {
                return Some(text);
            }
        }
    }
}

fn client() -> HttpClient {
    let credentials = Credentials::new("the-key-1234", "the-secret-5678");
    HttpClient::with_timeout("test", Some(credentials), None, Duration::from_millis(300)).unwrap()
}

async fn call(client: &HttpClient, mode: Mode, server: &Server) -> ExchangeResult<String> {
    let method = match mode {
        Mode::Read => Method::Get,
        Mode::Write => Method::Post,
    };
    client
        .send(
            mode,
            || Ok(ApiRequest::new(method, format!("{}/v1/x?signature=s", server.url)).json("{}")),
            |reply| reply.json::<String>(),
        )
        .await
}

const OK: Answer = Answer::Reply(200, "", "\"done\"");

#[tokio::test]
async fn a_header_is_sent_once() {
    let server = Server::start(&[OK]).await;
    let _: String = client()
        .send(
            Mode::Write,
            || {
                Ok(ApiRequest::new(Method::Post, server.url.as_str())
                    .json("{}")
                    .header("X-Time", "1")
                    .header("content-type", "text/plain")
                    .header("X-Time", "2"))
            },
            |reply| reply.json(),
        )
        .await
        .unwrap();
    let request = server.requests()[0].to_lowercase();
    let values = |name: &str| -> Vec<String> {
        let lines = request.lines().filter_map(|line| line.split_once(": "));
        let named = lines.filter(|(key, _)| *key == name);
        named.map(|(_, value)| value.to_string()).collect()
    };
    assert_eq!(values("content-type"), ["text/plain"]);
    assert_eq!(values("x-time"), ["2"]);
}

#[tokio::test]
async fn a_read_is_repeated_and_signed_again() {
    let server = Server::start(&[Answer::Reply(502, "", ""), Answer::Drop, OK]).await;
    let built = AtomicUsize::new(0);
    let done: String = client()
        .send(
            Mode::Read,
            || {
                let number = built.fetch_add(1, Ordering::SeqCst);
                Ok(ApiRequest::new(
                    Method::Get,
                    format!("{}/t?ts={number}", server.url),
                ))
            },
            Reply::json,
        )
        .await
        .unwrap();
    assert_eq!(done, "done");
    let lines: Vec<String> = server
        .requests()
        .iter()
        .map(|request| request.lines().next().unwrap().to_string())
        .collect();
    assert_eq!(
        lines,
        [
            "GET /t?ts=0 HTTP/1.1",
            "GET /t?ts=1 HTTP/1.1",
            "GET /t?ts=2 HTTP/1.1"
        ]
    );
}

#[tokio::test]
async fn a_packed_answer_is_unpacked() {
    let server = Server::start(&[Answer::Packed("\"done\"")]).await;
    let answer = call(&client(), Mode::Read, &server).await.unwrap();
    assert_eq!(answer, "done");
}

#[tokio::test]
async fn a_write_without_a_clear_answer_is_sent_once() {
    const CASES: [&[Answer]; 5] = [
        &[Answer::Reply(502, "", "<html>")],
        &[Answer::Reply(408, "", "")],
        &[Answer::Drop],
        &[Answer::Hang],
        &[Answer::Reply(200, "", "<html>")],
    ];
    for (number, answers) in CASES.into_iter().enumerate() {
        let server = Server::start(answers).await;
        let error = call(&client(), Mode::Write, &server).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "case {number}");
        assert!(!error.is_retryable());
        assert_eq!(server.requests().len(), 1, "case {number}");
    }
}

#[tokio::test]
async fn a_refusal_with_a_server_error_is_known() {
    const REFUSED: &[Answer] = &[Answer::Reply(500, "", "\"no funds\"")];
    const UNCLEAR: [&[Answer]; 3] = [
        &[Answer::Reply(500, "", "\"\"")],
        &[Answer::Reply(500, "", "<html>")],
        &[Answer::Reply(502, "", "\"no funds\"")],
    ];
    // An answer without a text names no reason, so it gets no code.
    let decode = |reply: &Reply| -> ExchangeResult<()> {
        let text = reply.json::<String>()?;
        let error = ExchangeError::new(ErrorKind::InsufficientFunds, "test", text.clone());
        Err(match text.is_empty() {
            true => error,
            false => error.with_code("10001"),
        })
    };
    let ask = async |client: HttpClient, mode, server: &Server| {
        let build = || Ok(ApiRequest::new(Method::Post, &server.url));
        client.send(mode, build, decode).await.unwrap_err().kind()
    };
    for mode in [Mode::Read, Mode::Write] {
        let server = Server::start(REFUSED).await;
        let kind = ask(client().refusing_with(500), mode, &server).await;
        assert_eq!(kind, ErrorKind::InsufficientFunds);
        assert_eq!(server.requests().len(), 1);
    }
    for answers in UNCLEAR {
        let server = Server::start(answers).await;
        let kind = ask(client().refusing_with(500), Mode::Write, &server).await;
        assert_eq!(kind, ErrorKind::OutcomeUnknown);
        assert_eq!(server.requests().len(), 1);
    }
    // Without the setting every server error is a lost answer.
    let server = Server::start(REFUSED).await;
    let kind = ask(client(), Mode::Write, &server).await;
    assert_eq!(kind, ErrorKind::OutcomeUnknown);
}

#[tokio::test]
async fn a_write_that_never_left_is_a_network_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let server = Server {
        url,
        requests: Arc::default(),
    };
    let error = call(&client(), Mode::Write, &server).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Network);
}

#[tokio::test]
async fn a_slow_read_ends_with_a_timeout() {
    let server = Server::start(&[Answer::Hang]).await;
    let error = call(&client(), Mode::Read, &server).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Timeout);
    assert_eq!(server.requests().len(), 3);
}

#[tokio::test]
async fn a_limit_stops_every_client_of_the_host() {
    const LIMIT: &[Answer] = &[Answer::Reply(429, "retry-after: 30\r\n", ""), OK];
    const BAN: &[Answer] = &[Answer::Reply(418, "retry-after: 30\r\n", ""), OK];
    let both = [Mode::Read, Mode::Write];
    for (met_by, other) in [(both[0], both[1]), (both[1], both[0])] {
        for (answers, banned) in [(LIMIT, false), (BAN, true)] {
            let server = Server::start(answers).await;
            let error = call(&client(), met_by, &server).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::RateLimited);
            assert_eq!(error.retry_after(), Some(Duration::from_secs(30)));
            let error = call(&client(), met_by, &server).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::RateLimited);
            assert!(error.retry_after().unwrap() > Duration::from_secs(28));
            assert_eq!(server.requests().len(), 1);
            // An order does not wait for the limit of the reads, nor the other
            // way round. A ban of the address stops both.
            assert_eq!(call(&client(), other, &server).await.is_err(), banned);
            assert_eq!(server.requests().len(), if banned { 1 } else { 2 });
        }
    }
}

#[tokio::test]
async fn a_limit_keeps_what_the_exchange_says_of_it() {
    const BODY: &str = "\"slow down, the-key-1234\"";
    const SHORT: &[Answer] = &[Answer::Reply(429, "retry-after: 2\r\n", BODY)];
    const LONG: &[Answer] = &[Answer::Reply(429, "retry-after: 30\r\n", BODY)];
    // The body says nine seconds. The longer of the two counts.
    for (answers, waits) in [(SHORT, 9), (LONG, 30)] {
        let server = Server::start(answers).await;
        let decode = |reply: &Reply| -> ExchangeResult<()> {
            let error = ExchangeError::new(ErrorKind::Exchange, "test", reply.json::<String>()?);
            Err(error
                .with_code("50011")
                .with_retry_after(Duration::from_secs(9)))
        };
        let build = || Ok(ApiRequest::new(Method::Post, &server.url));
        let error = client().send(Mode::Write, build, decode).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::RateLimited);
        assert_eq!(error.code(), Some("50011"));
        assert_eq!(error.retry_after(), Some(Duration::from_secs(waits)));
        assert!(error.message().starts_with("slow down"), "{error}");
        assert!(!error.to_string().contains("1234"), "{error}");
        assert!(call(&client(), Mode::Write, &server).await.is_err());
        assert_eq!(server.requests().len(), 1);
    }
}

#[tokio::test]
async fn a_limit_of_the_account_stops_only_its_client() {
    let server = Server::start(&[OK]).await;
    let limited = client();
    let decode = |_: &Reply| -> ExchangeResult<()> {
        Err(ExchangeError::rate_limited(
            "test",
            Some(Duration::from_secs(30)),
        ))
    };
    let build = || Ok(ApiRequest::new(Method::Get, &server.url));
    let error = limited.send(Mode::Read, build, decode).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);
    assert!(call(&limited, Mode::Read, &server).await.is_err());
    assert_eq!(server.requests().len(), 1);
    assert!(call(&client(), Mode::Read, &server).await.is_ok());
    assert!(call(&limited, Mode::Write, &server).await.is_ok());
}

#[tokio::test]
async fn the_status_counts_when_the_body_says_nothing() {
    for (answers, kind) in [
        (
            &[Answer::Reply(401, "", "<html>")],
            ErrorKind::Authentication,
        ),
        (
            &[Answer::Reply(403, "", "<html>")],
            ErrorKind::PermissionDenied,
        ),
        (&[Answer::Reply(404, "", "\"fine\"")], ErrorKind::Exchange),
        (
            &[Answer::Reply(302, "location: /v2\r\n", "")],
            ErrorKind::Exchange,
        ),
    ] {
        let server = Server::start(answers).await;
        for mode in [Mode::Read, Mode::Write] {
            let error = call(&client(), mode, &server).await.unwrap_err();
            assert_eq!(error.kind(), kind);
            assert!(error.code().is_some());
        }
        assert_eq!(server.requests().len(), 2);
    }
}

#[tokio::test]
async fn an_error_of_the_exchange_is_kept_and_has_no_secret() {
    let server = Server::start(&[Answer::Reply(400, "", "\"bad key the-key-1234\"")]).await;
    let decode = |reply: &Reply| -> ExchangeResult<()> {
        let text: String = reply.json()?;
        Err(ExchangeError::new(ErrorKind::InsufficientFunds, "test", text).with_code("110007"))
    };
    let build = || Ok(ApiRequest::new(Method::Post, &server.url));
    let error = client().send(Mode::Write, build, decode).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InsufficientFunds);
    assert_eq!(error.code(), Some("110007"));
    assert!(!error.to_string().contains("1234"), "{error}");
}

#[test]
fn requests_and_answers_print_no_secrets() {
    let request = ApiRequest::new(Method::Post, "https://api.test/v1/order?signature=abc")
        .header("X-KEY", "the-key-1234")
        .json("{\"passphrase\":1}");
    assert_eq!(format!("{request:?}"), "POST api.test/v1/order");
    let reply = Reply::new("test", 200, "{\"listenKey\":\"abc\"}");
    assert_eq!(format!("{reply:?}"), "HTTP 200 (19 bytes)");
}

#[test]
fn a_request_waits_until_enough_of_the_limit_is_free() {
    let mut host = HostState::default();
    let limit = Some(RateLimit::per_second(10));
    let start = Instant::now();
    let ms = Duration::from_millis;
    let read = Mode::Read;
    assert_eq!(host.take(start, read, limit, 4), None);
    assert_eq!(host.take(start + ms(300), read, limit, 6), None);
    assert_eq!(host.take(start + ms(500), read, limit, 4), Some(ms(500)));
    assert_eq!(host.take(start + ms(500), read, limit, 5), Some(ms(800)));
    assert_eq!(host.take(start + ms(1000), read, limit, 4), None);
    // A request heavier than the whole limit waits for all of it, not forever.
    let wait = host.take(start + ms(1000), read, limit, 50);
    assert_eq!(wait, Some(ms(1000)));
    assert_eq!(host.take(start + ms(2000), read, limit, 50), None);
    assert_eq!(host.take(start, read, None, 1), None);
}

#[test]
fn no_period_has_more_than_the_limit() {
    let mut host = HostState::default();
    let limit = RateLimit::per_minute(90);
    let start = Instant::now();
    let mut sent: Vec<u64> = Vec::new();
    for ms in (0..300_000).step_by(100) {
        let now = start + Duration::from_millis(ms);
        while host.take(now, Mode::Read, Some(limit), 3).is_none() {
            sent.push(ms);
        }
    }
    for from in &sent {
        let in_period = sent.iter().filter(|at| (*from..from + 60_000).contains(at));
        assert!(in_period.count() <= 30, "from {from} ms");
    }
    assert_eq!(sent.len(), 150);
}

#[test]
fn a_write_goes_ahead_of_the_reads() {
    let mut host = HostState::default();
    let limit = Some(RateLimit::per_second(10));
    let start = Instant::now();
    assert_eq!(host.take(start, Mode::Read, limit, 10), None);
    assert!(host.take(start, Mode::Read, limit, 1).is_some());
    // It borrows one more budget, and the next read waits until it is repaid.
    let later = start + Duration::from_millis(400);
    for _ in 0..10 {
        assert_eq!(host.take(later, Mode::Write, limit, 1), None);
    }
    let wait = host.take(later, Mode::Write, limit, 1);
    assert_eq!(wait, Some(Duration::from_millis(600)));
    let wait = host.take(later, Mode::Read, limit, 1);
    assert_eq!(wait, Some(Duration::from_secs(1)));
}

#[test]
fn a_query_is_encoded() {
    let text = query([("symbol", "BTC/USDT"), ("ids", "[1,2]"), ("n", "a b~")]);
    assert_eq!(text, "symbol=BTC%2FUSDT&ids=%5B1%2C2%5D&n=a%20b~");
}
