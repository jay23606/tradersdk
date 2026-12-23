//! Telegram notifications.

use crate::{NotificationMessage, NotificationResult};
use anyhow::Result;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::Duration;
use tracing::{debug, error, info};

const API_URL: &str = "https://api.telegram.org";

/// Telegram notifier configuration. `Debug` hides the bot token.
#[derive(Clone)]
pub struct TelegramConfig {
    /// Telegram bot token.
    pub bot_token: String,
    /// Chat ID to send messages to.
    pub chat_id: i64,
    /// Whether to disable link previews.
    pub disable_web_preview: bool,
    /// Whether to disable notifications.
    pub disable_notification: bool,
    /// Request timeout.
    pub timeout: Duration,
    /// Bot API server, for a self-hosted one or for tests.
    pub api_url: String,
}

impl fmt::Debug for TelegramConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TelegramConfig")
            .field("bot_token", &"<hidden>")
            .field("chat_id", &self.chat_id)
            .field("disable_web_preview", &self.disable_web_preview)
            .field("disable_notification", &self.disable_notification)
            .field("timeout", &self.timeout)
            .field("api_url", &self.api_url)
            .finish()
    }
}

impl TelegramConfig {
    /// Create a new Telegram config.
    pub fn new(bot_token: &str, chat_id: i64) -> Self {
        Self {
            bot_token: bot_token.to_string(),
            chat_id,
            disable_web_preview: true,
            disable_notification: false,
            timeout: Duration::from_secs(10),
            api_url: API_URL.to_string(),
        }
    }
}

/// Telegram notifier.
pub struct TelegramNotifier {
    config: TelegramConfig,
    client: Client,
}

impl TelegramNotifier {
    /// Create a new Telegram notifier.
    pub fn new(bot_token: &str, chat_id: i64) -> Self {
        Self::from_config(TelegramConfig::new(bot_token, chat_id))
    }

    /// Create from config.
    pub fn from_config(config: TelegramConfig) -> Self {
        let client = crate::base::http_client(config.timeout);
        Self { config, client }
    }

    /// Get the API URL for sending messages.
    fn api_url(&self) -> String {
        format!(
            "{}/bot{}/sendMessage",
            self.config.api_url.trim_end_matches('/'),
            self.config.bot_token
        )
    }

    /// Send a message. Its title and body are shown as they are.
    pub async fn send(&self, message: &NotificationMessage) -> Result<NotificationResult> {
        self.send_text(&escape_html(&message.to_text())).await
    }

    /// Send text in the Telegram HTML markup. Pass foreign values (symbols,
    /// error texts) through [`escape_html`]: Telegram rejects the whole message
    /// on a stray `<` or `&`.
    pub async fn send_text(&self, text: &str) -> Result<NotificationResult> {
        let request = TelegramRequest {
            chat_id: self.config.chat_id,
            text: text.to_string(),
            parse_mode: Some("HTML".to_string()),
            disable_web_page_preview: Some(self.config.disable_web_preview),
            disable_notification: Some(self.config.disable_notification),
        };

        debug!("Sending Telegram message to chat {}", self.config.chat_id);

        let response = self
            .client
            .post(self.api_url())
            .json(&request)
            .send()
            .await
            // The URL holds the bot token.
            .map_err(reqwest::Error::without_url)?;

        let response_text = response.text().await.map_err(reqwest::Error::without_url)?;
        debug!("Telegram response: {}", response_text);

        let result: TelegramResponse = serde_json::from_str(&response_text)?;

        if result.ok {
            info!("Telegram message sent successfully");
            Ok(NotificationResult::success())
        } else {
            let error_msg = result
                .description
                .unwrap_or_else(|| "Unknown error".to_string());
            error!("Telegram error: {}", error_msg);
            Ok(NotificationResult::failure(&error_msg))
        }
    }

    /// Test connection by sending a test message.
    pub async fn test_connection(&self) -> bool {
        let message = NotificationMessage::info("Test", "Connection test successful");
        match self.send(&message).await {
            Ok(result) => result.success,
            Err(e) => {
                error!("Telegram test failed: {}", e);
                false
            }
        }
    }

    /// Send an info notification.
    pub async fn send_info(&self, title: &str, body: &str) -> Result<NotificationResult> {
        self.send(&NotificationMessage::info(title, body)).await
    }

    /// Send an error notification.
    pub async fn send_error(&self, title: &str, body: &str) -> Result<NotificationResult> {
        self.send(&NotificationMessage::error(title, body)).await
    }

    /// Send a trading alert.
    pub async fn send_trade_alert(
        &self,
        symbol: &str,
        side: &str,
        price: f64,
        amount: f64,
    ) -> Result<NotificationResult> {
        let message = format!(
            "\u{1f514} <b>Trade Alert</b>\n\n\
             Symbol: <code>{}</code>\n\
             Side: <b>{}</b>\n\
             Price: <code>{:.4}</code>\n\
             Amount: <code>{:.4}</code>",
            escape_html(symbol),
            escape_html(side),
            price,
            amount
        );

        self.send_text(&message).await
    }
}

/// Escape text for the Telegram HTML markup.
pub fn escape_html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[derive(Debug, Serialize)]
struct TelegramRequest {
    chat_id: i64,
    text: String,
    parse_mode: Option<String>,
    disable_web_page_preview: Option<bool>,
    disable_notification: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct TelegramResponse {
    ok: bool,
    description: Option<String>,
    result: Option<serde_json::Value>,
}
