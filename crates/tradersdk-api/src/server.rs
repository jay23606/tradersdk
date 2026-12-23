//! HTTP API server setup.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    extract::{Request, State},
    http::{header, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use subtle::ConstantTimeEq;
use tower_http::trace::TraceLayer;

use crate::config::Config;
use crate::handlers::{self, AppState};
use crate::types::ApiResponse;

/// Shortest access token the server accepts.
pub const MIN_TOKEN_LEN: usize = 16;

/// API Server.
pub struct ApiServer {
    host: String,
    port: u16,
    config_path: String,
    token: Arc<str>,
}

impl ApiServer {
    /// Create a new API server. Every route except the health check requires
    /// `Authorization: Bearer <token>`; a token shorter than [`MIN_TOKEN_LEN`]
    /// characters is refused.
    pub fn new(
        host: impl Into<String>,
        port: u16,
        config_path: impl Into<String>,
        token: impl AsRef<str>,
    ) -> anyhow::Result<Self> {
        let token = token.as_ref().trim();
        if token.len() < MIN_TOKEN_LEN {
            anyhow::bail!("the API token must have at least {MIN_TOKEN_LEN} characters");
        }
        Ok(Self {
            host: host.into(),
            port,
            config_path: config_path.into(),
            token: token.into(),
        })
    }

    /// Start the server.
    pub async fn start(&self) -> anyhow::Result<()> {
        // Load configuration
        let config = Config::load(&self.config_path).unwrap_or_else(|e| {
            tracing::warn!(
                "Failed to load config from '{}': {}. Using default.",
                self.config_path,
                e
            );
            Config::default()
        });

        tracing::info!(
            "Loaded {} bot(s) from configuration, {} enabled",
            config.bots.len(),
            config.enabled_bots().count()
        );

        let state = Arc::new(AppState::new(config, self.config_path.clone()));
        let app = build_router(state, self.token.clone());

        let addr: SocketAddr = format!("{}:{}", self.host, self.port).parse()?;
        if !addr.ip().is_loopback() {
            tracing::warn!(
                "Listening on {addr}, which other machines can reach. The server speaks plain HTTP: put TLS in front of it."
            );
        }

        tracing::info!("TraderSDK API server starting on http://{}", addr);

        let listener = tokio::net::TcpListener::bind(addr).await?;
        axum::serve(listener, app).await?;

        Ok(())
    }
}

/// Build the router with all routes.
fn build_router(state: Arc<AppState>, token: Arc<str>) -> Router {
    let protected = Router::new()
        .route("/exchanges", get(handlers::list_exchanges))
        .route("/exchanges/methods", get(handlers::list_adapter_methods))
        .route("/exchanges/bots", get(handlers::list_bots_for_testing))
        .route("/exchanges/test", post(handlers::test_exchange))
        .route_layer(middleware::from_fn_with_state(token, require_token));

    let api_v1 = Router::new()
        .route("/health", get(handlers::health_check))
        .merge(protected);

    Router::new()
        .nest("/api/v1", api_v1)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

/// Let a request through only when it carries the access token.
async fn require_token(State(token): State<Arc<str>>, request: Request, next: Next) -> Response {
    let sent = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, sent)| sent.trim());

    match sent {
        Some(sent) if bool::from(sent.as_bytes().ct_eq(token.as_bytes())) => {
            next.run(request).await
        }
        _ => (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            Json(ApiResponse::<()>::error("missing or wrong access token")),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests;
