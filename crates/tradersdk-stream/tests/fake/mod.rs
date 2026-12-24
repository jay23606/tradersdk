//! A small NATS server for tests: subscriptions with wildcards, publish, request and
//! reply, the "no responders" answer, and an outage on demand. It speaks just enough of
//! the client protocol (https://docs.nats.io/reference/reference-protocols/nats-protocol)
//! for `async-nats`.

// Each test file uses its own part of it.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};
use tokio::task::JoinHandle;

struct Conn {
    id: u64,
    out: UnboundedSender<Vec<u8>>,
    /// (sid, subject)
    subs: Vec<(String, String)>,
    tasks: Vec<JoinHandle<()>>,
}

#[derive(Default)]
struct Shared {
    down: bool,
    last_id: u64,
    conns: Vec<Conn>,
}

pub struct Broker {
    port: u16,
    shared: Arc<Mutex<Shared>>,
}

impl Broker {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = Arc::new(Mutex::new(Shared::default()));
        let state = shared.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                accept(socket, &state);
            }
        });
        Self { port, shared }
    }

    pub fn url(&self) -> String {
        format!("nats://127.0.0.1:{}", self.port)
    }

    /// Close every connection and refuse new ones until `up`.
    pub fn down(&self) {
        let mut shared = self.shared.lock().unwrap();
        shared.down = true;
        for conn in shared.conns.drain(..) {
            for task in conn.tasks {
                task.abort();
            }
        }
    }

    pub fn up(&self) {
        self.shared.lock().unwrap().down = false;
    }
}

fn accept(socket: TcpStream, state: &Arc<Mutex<Shared>>) {
    let mut shared = state.lock().unwrap();
    if shared.down {
        return;
    }
    shared.last_id += 1;
    let id = shared.last_id;
    let (reader, mut writer) = socket.into_split();
    let (out, mut lines) = unbounded_channel::<Vec<u8>>();
    let info = r#"INFO {"server_id":"fake","version":"2.10.0","proto":1,"headers":true,"max_payload":1048576}"#;
    out.send(format!("{info}\r\n").into_bytes()).unwrap();
    let write = tokio::spawn(async move {
        while let Some(line) = lines.recv().await {
            if writer.write_all(&line).await.is_err() {
                return;
            }
        }
    });
    let state = state.clone();
    let read = tokio::spawn(async move {
        read_ops(BufReader::new(reader), id, &state).await;
        state.lock().unwrap().conns.retain(|c| c.id != id);
    });
    shared.conns.push(Conn {
        id,
        out,
        subs: Vec::new(),
        tasks: vec![write, read],
    });
}

async fn read_ops(
    mut reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    id: u64,
    state: &Mutex<Shared>,
) {
    let mut line = String::new();
    loop {
        line.clear();
        if !matches!(reader.read_line(&mut line).await, Ok(n) if n > 0) {
            return;
        }
        let mut words = line.split_whitespace();
        let op = words.next().unwrap_or_default().to_ascii_uppercase();
        let args: Vec<String> = words.map(String::from).collect();
        match op.as_str() {
            "CONNECT" | "PONG" => {}
            "PING" => {
                let mut shared = state.lock().unwrap();
                if let Some(conn) = shared.conns.iter_mut().find(|c| c.id == id) {
                    let _ = conn.out.send(b"PONG\r\n".to_vec());
                }
            }
            "SUB" => {
                let sub = (args[args.len() - 1].clone(), args[0].clone());
                let mut shared = state.lock().unwrap();
                if let Some(conn) = shared.conns.iter_mut().find(|c| c.id == id) {
                    conn.subs.push(sub);
                }
            }
            "UNSUB" => {
                let mut shared = state.lock().unwrap();
                if let Some(conn) = shared.conns.iter_mut().find(|c| c.id == id) {
                    conn.subs.retain(|(sid, _)| *sid != args[0]);
                }
            }
            "PUB" => {
                let size: usize = args[args.len() - 1].parse().unwrap();
                let mut payload = vec![0; size + 2];
                if reader.read_exact(&mut payload).await.is_err() {
                    return;
                }
                let reply = (args.len() == 3).then(|| args[1].as_str());
                publish(&state.lock().unwrap(), &args[0], reply, &payload[..size]);
            }
            // Something else knocked on the port, or an operation this server lacks.
            _ => return,
        }
    }
}

fn publish(shared: &Shared, subject: &str, reply: Option<&str>, payload: &[u8]) {
    let mut heard = false;
    for (conn, sid) in receivers(shared, subject) {
        heard = true;
        let reply = reply.map(|r| format!("{r} ")).unwrap_or_default();
        let mut msg = format!("MSG {subject} {sid} {reply}{}\r\n", payload.len()).into_bytes();
        msg.extend_from_slice(payload);
        msg.extend_from_slice(b"\r\n");
        let _ = conn.out.send(msg);
    }
    if let (false, Some(reply)) = (heard, reply) {
        let status = "NATS/1.0 503\r\n\r\n";
        let n = status.len();
        for (conn, sid) in receivers(shared, reply) {
            let msg = format!("HMSG {reply} {sid} {n} {n}\r\n{status}\r\n");
            let _ = conn.out.send(msg.into_bytes());
        }
    }
}

fn receivers<'a>(
    shared: &'a Shared,
    subject: &'a str,
) -> impl Iterator<Item = (&'a Conn, &'a str)> + 'a {
    shared.conns.iter().flat_map(move |conn| {
        conn.subs
            .iter()
            .filter(move |(_, pattern)| matches_subject(pattern, subject))
            .map(move |(sid, _)| (conn, sid.as_str()))
    })
}

fn matches_subject(pattern: &str, subject: &str) -> bool {
    let (mut p, mut s) = (pattern.split('.'), subject.split('.'));
    loop {
        match (p.next(), s.next()) {
            (Some(">"), Some(_)) | (None, None) => return true,
            (Some("*"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            _ => return false,
        }
    }
}
