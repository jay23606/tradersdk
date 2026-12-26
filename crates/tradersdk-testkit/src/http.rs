//! A local HTTP server that answers from a list and remembers every request.

use crate::lock;
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// One request the server received.
#[derive(Debug, Clone)]
pub struct Request {
    /// `GET`, `POST` and so on.
    pub method: String,
    /// Path without the query.
    pub path: String,
    /// Query as it was sent, without the question mark.
    pub query: String,
    /// Headers with lowercase names.
    pub headers: Vec<(String, String)>,
    /// Body as text.
    pub body: String,
    /// Number of the connection. Two requests with one number came over one
    /// connection, see [`MockHttp::keep_alive`].
    pub connection: usize,
    /// It came over the order WebSocket, see [`SocketSubject`](crate::SocketSubject).
    pub socket: bool,
}

impl Request {
    /// A request from the order WebSocket, as the HTTP API would get it.
    pub fn from_socket(method: &str, path: &str, body: &Value) -> Self {
        Self {
            method: method.to_string(),
            path: path.to_string(),
            query: String::new(),
            headers: Vec::new(),
            body: body.to_string(),
            connection: 0,
            socket: true,
        }
    }

    /// Value of a header, by any case of its name.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// A header that came more than once. Exchanges refuse such a request with
    /// an error that does not name the reason.
    fn repeated_header(&self) -> Option<&str> {
        let mut names: Vec<&str> = self.headers.iter().map(|(name, _)| name.as_str()).collect();
        names.sort_unstable();
        names
            .windows(2)
            .find(|pair| pair[0] == pair[1])
            .map(|pair| pair[0])
    }

    /// The JSON body, or null.
    pub fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_default()
    }

    /// Decoded parameters of the query and of a form body, in their order.
    pub fn params(&self) -> Vec<(String, String)> {
        let form = if self.body.starts_with(['{', '[']) {
            ""
        } else {
            &self.body
        };
        [self.query.as_str(), form]
            .into_iter()
            .flat_map(|part| part.split('&'))
            .filter(|pair| !pair.is_empty())
            .map(|pair| {
                let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
                (decode(name), decode(value))
            })
            .collect()
    }

    /// A parameter of the query, the form or the top level of a JSON body, as
    /// text.
    pub fn field(&self, name: &str) -> Option<String> {
        self.params()
            .into_iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value)
            .or_else(|| match self.json().get(name)? {
                Value::Null => None,
                Value::String(text) => Some(text.clone()),
                other => Some(other.to_string()),
            })
    }

    fn parse(head: &str, body: &str) -> Option<Self> {
        let mut lines = head.lines();
        let mut first = lines.next()?.split(' ');
        let method = first.next()?.to_string();
        let target = first.next()?;
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        Some(Self {
            method,
            path: path.to_string(),
            query: query.to_string(),
            headers: lines
                .filter_map(|line| line.split_once(':'))
                .map(|(name, value)| (name.trim().to_lowercase(), value.trim().to_string()))
                .collect(),
            body: body.to_string(),
            connection: 0,
            socket: false,
        })
    }
}

fn decode(text: &str) -> String {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        let escaped = (byte == b'%')
            .then(|| tail.get(..2))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match escaped {
            Some(value) => {
                bytes.push(value);
                rest = &tail[2..];
            }
            None => {
                bytes.push(if byte == b'+' { b' ' } else { byte });
                rest = tail;
            }
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// What the server does with a request.
#[derive(Debug, Clone)]
pub enum Answer {
    /// Send a response.
    Reply {
        /// HTTP status.
        status: u16,
        /// Headers besides the length and the type.
        headers: Vec<(String, String)>,
        /// Body.
        body: String,
    },
    /// Read the request and close the connection.
    Drop,
}

impl Answer {
    /// Status 200 with a JSON body.
    pub fn json(body: Value) -> Self {
        Self::text(200, body.to_string())
    }

    /// A status with any body.
    pub fn text(status: u16, body: impl Into<String>) -> Self {
        Self::Reply {
            status,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    /// Change the status.
    pub fn with_status(mut self, new: u16) -> Self {
        if let Self::Reply { status, .. } = &mut self {
            *status = new;
        }
        self
    }

    /// Add a header.
    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        if let Self::Reply { headers, .. } = &mut self {
            headers.push((name.to_string(), value.to_string()));
        }
        self
    }
}

type Respond = Box<dyn FnMut(&Request) -> Answer + Send>;

struct Route {
    method: String,
    path: String,
    respond: Respond,
}

#[derive(Default)]
struct State {
    routes: Vec<Route>,
    faults: VecDeque<Answer>,
    requests: Vec<Request>,
    unexpected: Vec<Request>,
    keep_alive: bool,
}

impl State {
    fn answer(&mut self, request: Request) -> Answer {
        self.requests.push(request.clone());
        if let Some(name) = request.repeated_header() {
            return Answer::text(400, format!("the header {name} came twice"));
        }
        if let Some(fault) = self.faults.pop_front() {
            return fault;
        }
        let route = self
            .routes
            .iter_mut()
            .rev()
            .find(|route| route.method == request.method && covers(&route.path, &request.path));
        if let Some(route) = route {
            return (route.respond)(&request);
        }
        self.unexpected.push(request);
        Answer::text(404, "no such path")
    }
}

/// A rule whose path ends in `*` covers every path that starts like it.
fn covers(rule: &str, path: &str) -> bool {
    match rule.strip_suffix('*') {
        Some(start) => path.starts_with(start),
        None => rule == path,
    }
}

/// A local HTTP server. Clones share one server.
///
/// ```
/// use serde_json::json;
/// use tradersdk_testkit::{Answer, MockHttp};
///
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let server = MockHttp::start().await;
/// server.on("GET", "/v1/time", Answer::json(json!({"time": 1})));
/// assert!(server.url().starts_with("http://127.0.0.1:"));
/// assert!(server.requests().is_empty());
/// # });
/// ```
#[derive(Clone)]
pub struct MockHttp {
    host: String,
    state: Arc<Mutex<State>>,
}

impl MockHttp {
    /// Start a server on a free port. It answers 404 until told otherwise.
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
        let host = listener.local_addr().expect("an address").to_string();
        let state = Arc::new(Mutex::new(State::default()));
        let shared = state.clone();
        tokio::spawn(async move {
            let mut connection = 0;
            while let Ok((stream, _)) = listener.accept().await {
                connection += 1;
                tokio::spawn(serve(stream, connection, shared.clone()));
            }
        });
        Self { host, state }
    }

    /// Leave connections open after an answer, as exchanges do. Without this
    /// every request comes over a new connection.
    pub fn keep_alive(self) -> Self {
        lock(&self.state).keep_alive = true;
        self
    }

    /// Address for `ExchangeConfig::http_host`.
    pub fn url(&self) -> String {
        format!("http://{}", self.host)
    }

    /// The same address for `ExchangeConfig::ws_host`. The server refuses the
    /// upgrade and does not count it as a request; use [`MockWs`](crate::MockWs)
    /// to accept it.
    pub fn ws_url(&self) -> String {
        format!("ws://{}", self.host)
    }

    /// Give the same answer to every request to a path. The newest rule for a
    /// path wins. A path that ends in `*` covers all that start like it, for
    /// exchanges that put the id of an order into the path.
    pub fn on(&self, method: &str, path: &str, answer: Answer) {
        self.on_fn(method, path, move |_| answer.clone());
    }

    /// Give the answers one after another. The last one is repeated.
    pub fn on_each(&self, method: &str, path: &str, answers: Vec<Answer>) {
        assert!(!answers.is_empty(), "no answers for {path}");
        let mut answers = VecDeque::from(answers);
        self.on_fn(method, path, move |_| {
            if answers.len() > 1 {
                answers.pop_front().expect("not empty")
            } else {
                answers[0].clone()
            }
        });
    }

    /// Make the answer from the request.
    pub fn on_fn(
        &self,
        method: &str,
        path: &str,
        respond: impl FnMut(&Request) -> Answer + Send + 'static,
    ) {
        lock(&self.state).routes.push(Route {
            method: method.to_string(),
            path: path.to_string(),
            respond: Box::new(respond),
        });
    }

    /// Give this answer to the next request, whatever it asks.
    pub fn fail_next(&self, answer: Answer) {
        lock(&self.state).faults.push_back(answer);
    }

    /// Answer a request that did not come over HTTP, and remember it.
    pub(crate) fn answer(&self, request: Request) -> Answer {
        lock(&self.state).answer(request)
    }

    /// Everything received so far.
    pub fn requests(&self) -> Vec<Request> {
        lock(&self.state).requests.clone()
    }

    /// The requests to one path, or to all that start like one that ends in `*`.
    pub fn requests_to(&self, method: &str, path: &str) -> Vec<Request> {
        let mut requests = self.requests();
        requests.retain(|request| request.method == method && covers(path, &request.path));
        requests
    }

    /// Requests no rule was made for. They were answered with 404.
    pub fn unexpected(&self) -> Vec<Request> {
        lock(&self.state).unexpected.clone()
    }
}

async fn serve(mut stream: TcpStream, connection: usize, state: Arc<Mutex<State>>) {
    while let Some(mut request) = receive(&mut stream).await {
        // Some desktop tools ask every open local port who it is. No exchange
        // uses this method, so such a request is not from the adapter.
        if request.method == "OPTIONS" {
            return;
        }
        // A WebSocket is refused and leaves no trace: an adapter may try to open
        // one at any moment.
        if request.header("upgrade").is_some() {
            let refusal = "HTTP/1.1 404 X\r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
            let _ = stream.write_all(refusal.as_bytes()).await;
            let _ = stream.shutdown().await;
            return;
        }
        request.connection = connection;
        let (answer, keep_alive) = {
            let mut state = lock(&state);
            (state.answer(request), state.keep_alive)
        };
        let Answer::Reply {
            status,
            headers,
            body,
        } = answer
        else {
            return;
        };
        let after = if keep_alive { "keep-alive" } else { "close" };
        let mut head = format!(
            "HTTP/1.1 {status} X\r\nconnection: {after}\r\ncontent-length: {}\r\n",
            body.len()
        );
        if body.starts_with(['{', '[']) {
            head.push_str("content-type: application/json\r\n");
        }
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        let sent = stream
            .write_all(format!("{head}\r\n{body}").as_bytes())
            .await;
        // The client may have gone away: that is its business.
        if sent.is_err() || !keep_alive {
            let _ = stream.shutdown().await;
            return;
        }
    }
}

async fn receive(stream: &mut TcpStream) -> Option<Request> {
    let mut bytes = Vec::new();
    loop {
        let mut chunk = [0; 4096];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        bytes.extend_from_slice(&chunk[..read]);
        let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8_lossy(&bytes[..end]).into_owned();
        let body = &bytes[end + 4..];
        let length = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, value)| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        if body.len() >= length {
            return Request::parse(&head, &String::from_utf8_lossy(body));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    async fn ask(server: &MockHttp, request: &str) -> String {
        let mut stream = TcpStream::connect(&server.host).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        answer
    }

    #[tokio::test]
    async fn a_request_with_a_repeated_header_is_refused() {
        let server = MockHttp::start().await;
        server.on("GET", "/a", Answer::json(json!({})));
        let twice = "GET /a HTTP/1.1\r\nX-Key: k\r\nHost: h\r\nx-key: k\r\n\r\n";
        let answer = ask(&server, twice).await;
        assert!(answer.starts_with("HTTP/1.1 400"), "{answer}");
        assert!(answer.ends_with("the header x-key came twice"), "{answer}");
    }

    #[tokio::test]
    async fn the_newest_rule_wins_and_requests_are_kept() {
        let server = MockHttp::start().await;
        server.on("GET", "/a", Answer::json(json!({"n": 1})));
        server.on_each(
            "GET",
            "/a",
            vec![Answer::text(500, "once"), Answer::json(json!({"n": 2}))],
        );
        let get = "GET /a?x=1%202&y=a+b HTTP/1.1\r\nX-Key: k\r\n\r\n";
        assert!(ask(&server, get).await.starts_with("HTTP/1.1 500"));
        for _ in 0..2 {
            assert!(ask(&server, get).await.ends_with("{\"n\":2}"));
        }
        let request = server.requests_to("GET", "/a").remove(0);
        assert_eq!(request.field("x").as_deref(), Some("1 2"));
        assert_eq!(request.field("y").as_deref(), Some("a b"));
        assert_eq!(request.header("x-KEY"), Some("k"));
        assert!(server.unexpected().is_empty());
    }

    #[tokio::test]
    async fn a_star_covers_every_path_that_starts_so() {
        let server = MockHttp::start().await;
        server.on("GET", "/orders/*", Answer::json(json!({"found": true})));
        for path in ["/orders/1", "/orders/2/fills", "/orders", "/other"] {
            let answer = ask(&server, &format!("GET {path} HTTP/1.1\r\n\r\n")).await;
            assert_eq!(
                answer.contains("found"),
                path.starts_with("/orders/"),
                "{path}"
            );
        }
        assert_eq!(server.requests_to("GET", "/orders/*").len(), 2);
        assert_eq!(server.unexpected().len(), 2);
    }

    #[tokio::test]
    async fn a_body_is_read_as_a_form_or_as_json() {
        let server = MockHttp::start().await;
        for body in ["a=1&b=2", r#"{"a":1,"b":"x"}"#] {
            let length = body.len();
            let post = format!("POST /f HTTP/1.1\r\ncontent-length: {length}\r\n\r\n{body}");
            assert!(ask(&server, &post).await.starts_with("HTTP/1.1 404"));
        }
        let requests = server.unexpected();
        assert_eq!(requests[0].field("b").as_deref(), Some("2"));
        assert_eq!(requests[1].field("a").as_deref(), Some("1"));
        assert_eq!(requests[1].field("b").as_deref(), Some("x"));
        assert_eq!(requests[1].field("c"), None);
    }

    #[tokio::test]
    async fn a_fault_comes_before_the_rules() {
        let server = MockHttp::start().await;
        server.on("GET", "/a", Answer::json(json!([])));
        server.fail_next(Answer::Drop);
        assert_eq!(ask(&server, "OPTIONS * HTTP/1.1\r\n\r\n").await, "");
        assert!(server.requests().is_empty(), "a port scan is not a request");
        assert_eq!(ask(&server, "GET /a HTTP/1.1\r\n\r\n").await, "");
        assert!(ask(&server, "GET /a HTTP/1.1\r\n\r\n")
            .await
            .ends_with("[]"));
    }
}
