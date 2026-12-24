//! The order WebSocket of an exchange in front of its local HTTP server.

use crate::subject::{Heard, SocketSubject};
use crate::ws::Say;
use crate::{lock, Answer, MockHttp, MockWs};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tradersdk_core::Credentials;

#[derive(Default)]
struct State {
    /// What the exchange would not have understood.
    problems: Vec<String>,
    sign_ins: usize,
    refusing: bool,
    /// Number of answers to collect before they go out.
    hold: usize,
    held: Vec<Vec<Value>>,
}

/// A WebSocket that hands every order to a [`MockHttp`] and sends its answer
/// back. One set of rules and one list of requests serve both ways.
pub(crate) struct Bridge {
    ws: MockWs,
    state: Arc<Mutex<State>>,
}

impl Bridge {
    /// With `refusing` it refuses every sign-in.
    pub async fn start(
        server: &MockHttp,
        socket: SocketSubject,
        credentials: Credentials,
        refusing: bool,
    ) -> Self {
        let state = Arc::new(Mutex::new(State {
            refusing,
            ..State::default()
        }));
        let (server, shared) = (server.clone(), state.clone());
        let greeting = socket.greeting.map(|greeting| greeting());
        let reply = move |frame: &Value| lock(&shared).reply(frame, &server, &socket, &credentials);
        let ws = MockWs::saying(greeting, reply).await;
        Self { ws, state }
    }

    /// Address for `ExchangeConfig::ws_host`.
    pub fn url(&self) -> &str {
        self.ws.url()
    }

    /// Number of connections so far.
    pub fn connections(&self) -> usize {
        self.ws.connections().len()
    }

    /// Close the connection. The adapter may connect again.
    pub fn disconnect(&self) {
        self.ws.disconnect();
    }

    /// Frames the exchange would have refused, and why.
    pub fn problems(&self) -> Vec<String> {
        lock(&self.state).problems.clone()
    }

    /// Number of sign-ins so far.
    pub fn sign_ins(&self) -> usize {
        lock(&self.state).sign_ins
    }

    /// Keep the answers back until there are `count` of them, then send the
    /// last one first.
    pub fn reverse(&self, count: usize) {
        lock(&self.state).hold = count;
    }
}

impl State {
    fn reply(
        &mut self,
        frame: &Value,
        server: &MockHttp,
        socket: &SocketSubject,
        credentials: &Credentials,
    ) -> Vec<Say> {
        let request = match (socket.read)(frame, credentials) {
            Err(why) => {
                self.problems.push(format!("{why} in {frame}"));
                return vec![Say::Close];
            }
            Ok(Heard::Other(answer)) => return answer.map(Say::Frame).into_iter().collect(),
            Ok(Heard::SignIn { accepted, refused }) => {
                self.sign_ins += 1;
                let answer = if self.refusing { refused } else { accepted };
                return vec![Say::Frame(answer)];
            }
            Ok(Heard::Order(request)) => request,
        };
        let answer = match server.answer(request) {
            Answer::Drop => return vec![Say::Close],
            Answer::Reply { status: 429, .. } => (socket.rate_limited)(frame),
            Answer::Reply { status, body, .. } => match serde_json::from_str(&body) {
                Ok(body) => (socket.answer)(frame, status, &body),
                // Nobody knows which order it belongs to.
                Err(_) => return vec![Say::Frame(Value::String(body)), Say::Close],
            },
        };
        self.held.push(answer);
        if self.held.len() < self.hold {
            return Vec::new();
        }
        let answers = self.held.drain(..).rev().flatten();
        answers.map(Say::Frame).collect()
    }
}
