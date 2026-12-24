//! The connection orders are made, changed and cancelled over.

use std::sync::PoisonError;
use std::time::Duration;

use async_trait::async_trait;
use tradersdk_core::exchange::*;
use tradersdk_core::ws::WsConnection;

use crate::account::{sign_in, Head};
use crate::api::Session;
use crate::config::{NAME, WS, WS_TEST};

pub(crate) struct Protocol {
    pub config: ExchangeConfig,
    pub session: Session,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let host = self.config.choose(NAME, WS, Some(WS_TEST))?;
        let (socket, grant) = sign_in(&self.config, host).await?;
        *self.session.lock().unwrap_or_else(PoisonError::into_inner) = Some(grant);
        Ok(socket)
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(head) = serde_json::from_str::<Head>(text) else {
            return Incoming::Other;
        };
        if let Some(reply) = head.heartbeat_reply() {
            return Incoming::Ping(reply);
        }
        match head.id() {
            Some(id) => Incoming::Answer(id),
            None => Incoming::Other,
        }
    }

    /// A new connection, with a new token, well before the old token ends.
    fn renew_after(&self) -> Option<Duration> {
        let session = self.session.lock().unwrap_or_else(PoisonError::into_inner);
        session.as_ref().and_then(|grant| grant.renew_after())
    }
}
