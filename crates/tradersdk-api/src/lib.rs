//! HTTP API module for exchange adapter testing.
//!
//! The server works with the exchange keys from `config.json`, so it listens on
//! `127.0.0.1` by default and every route except the health check needs
//! `Authorization: Bearer <token>`. It never changes the state of an account:
//! no orders, no leverage. It sends no CORS headers, so a page from another
//! origin cannot read its answers.
//!
//! ## Endpoints
//!
//! - `GET /api/v1/health` - Health check, no token needed
//! - `GET /api/v1/exchanges` - List supported exchanges
//! - `GET /api/v1/exchanges/methods` - List available test methods
//! - `GET /api/v1/exchanges/bots` - List enabled bots from config.json
//! - `POST /api/v1/exchanges/test` - Test an exchange adapter

pub mod config;
pub mod handlers;
pub mod server;
pub mod types;

pub use config::Config;
pub use handlers::AppState;
pub use server::{ApiServer, MIN_TOKEN_LEN};
pub use types::*;
