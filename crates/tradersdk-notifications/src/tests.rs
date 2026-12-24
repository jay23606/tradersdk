use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::*;

const TOKEN: &str = "123456:AA-secret-token";

/// Answer one request with `answer` and return the JSON body it carried.
/// Without an answer the server stays silent.
async fn server(
    answer: Option<&'static str>,
) -> (String, tokio::task::JoinHandle<serde_json::Value>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut data = Vec::new();
        let body = loop {
            let mut chunk = [0; 4096];
            let n = socket.read(&mut chunk).await.unwrap();
            assert!(n > 0, "the request ended early");
            data.extend_from_slice(&chunk[..n]);
            // Some desktop tools ask every open local port who it is.
            if data.starts_with(b"OPTIONS") {
                (socket, _) = listener.accept().await.unwrap();
                data.clear();
                continue;
            }
            let text = String::from_utf8_lossy(&data);
            if let Some((_, body)) = text.split_once("\r\n\r\n") {
                if let Ok(body) = serde_json::from_str(body) {
                    break body;
                }
            }
        };
        match answer {
            Some(answer) => {
                let reply = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                    answer.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
            None => tokio::time::sleep(Duration::from_secs(60)).await,
        }
        body
    });
    (url, task)
}

/// Address nobody listens on.
async fn closed_port() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

fn telegram(url: &str) -> TelegramConfig {
    TelegramConfig {
        api_url: url.to_string(),
        timeout: Duration::from_millis(500),
        ..TelegramConfig::new(TOKEN, 42)
    }
}

/// Everything logged while the guard lives.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let log = Self::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish();
        (log, tracing::subscriber::set_default(subscriber))
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

#[tokio::test]
async fn telegram_delivers_special_characters() {
    let (url, request) = server(Some(r#"{"ok":true}"#)).await;
    let notifier = TelegramNotifier::from_config(telegram(&url));
    let result = notifier.send_error("a < b", "c & d > e").await.unwrap();
    assert!(result.success);

    let body = request.await.unwrap();
    assert_eq!(body["chat_id"], 42);
    assert_eq!(body["parse_mode"], "HTML");
    let text = body["text"].as_str().unwrap();
    assert!(text.contains("a &lt; b"), "{text}");
    assert!(text.contains("c &amp; d &gt; e"), "{text}");
}

#[tokio::test]
async fn telegram_trade_alert_escapes_values_and_keeps_markup() {
    let (url, request) = server(Some(r#"{"ok":true}"#)).await;
    let notifier = TelegramNotifier::from_config(telegram(&url));
    notifier
        .send_trade_alert("A&B", "<buy>", 1.0, 2.0)
        .await
        .unwrap();
    let body = request.await.unwrap();
    let text = body["text"].as_str().unwrap();
    assert!(text.contains("<code>A&amp;B</code>"), "{text}");
    assert!(text.contains("<b>&lt;buy&gt;</b>"), "{text}");
}

#[tokio::test]
async fn telegram_reports_an_api_error() {
    let (url, _request) = server(Some(r#"{"ok":false,"description":"chat not found"}"#)).await;
    let notifier = TelegramNotifier::from_config(telegram(&url));
    let result = notifier.send_info("t", "b").await.unwrap();
    assert!(!result.success);
    assert_eq!(result.message.as_deref(), Some("chat not found"));
}

#[tokio::test]
async fn telegram_gives_up_on_a_silent_server() {
    let (url, _request) = server(None).await;
    let notifier = TelegramNotifier::from_config(telegram(&url));
    let started = Instant::now();
    assert!(notifier.send_info("t", "b").await.is_err());
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn failures_never_show_the_token_or_the_webhook_url() {
    let (log, _guard) = Log::capture();
    let url = closed_port().await;

    let error = TelegramNotifier::from_config(telegram(&url))
        .send_info("t", "b")
        .await
        .unwrap_err();

    let mut manager = NotificationManager::new();
    manager.add_telegram_from_config("telegram", telegram(&url));
    let mut webhook = WebhookConfig::new(&format!("{url}/hooks/webhook-key"));
    webhook.retry_count = 0;
    manager.add_webhook_from_config("webhook", webhook);
    let results = manager.send_all(&NotificationMessage::info("t", "b")).await;
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|(_, result)| !result.success));

    let shown = format!("{error} {error:?} {results:?} {}", log.text());
    assert!(shown.contains("Webhook request failed"), "{shown}");
    for secret in ["secret-token", "webhook-key"] {
        assert!(!shown.contains(secret), "{shown}");
    }
}

#[test]
fn debug_of_the_configs_hides_the_secrets() {
    let webhook = WebhookConfig::new("https://example.com/hooks/webhook-key")
        .with_secret("signing-secret")
        .with_header("Authorization", "header-secret");
    let shown = format!("{:?} {webhook:?}", TelegramConfig::new(TOKEN, 42));
    assert!(shown.contains("Authorization"), "{shown}");
    for secret in [
        "secret-token",
        "webhook-key",
        "signing-secret",
        "header-secret",
    ] {
        assert!(!shown.contains(secret), "{shown}");
    }
}
