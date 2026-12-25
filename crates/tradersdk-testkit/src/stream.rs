use std::collections::HashSet;
use tradersdk_core::exchange::Exchange;
use tradersdk_core::models::MarketDataSubscription;
use tradersdk_core::traits::MarketDataStream;

use crate::{MockHttp, MockWs};

/// Check that a market stream uses the list of instruments of an adapter with
/// the same config, and does not load one of its own.
///
/// Both are made from clones of one `ExchangeConfig` that points to `server`
/// and `socket`. The adapter has made no request yet.
///
/// # Panics
///
/// The stream asks for the list again, or does not subscribe to `symbol`.
pub async fn shares_instruments(
    server: &MockHttp,
    socket: &MockWs,
    exchange: &dyn Exchange,
    stream: &dyn MarketDataStream,
    symbol: &str,
) {
    exchange.instruments().await.expect("no instruments");
    let asked = |from: usize| -> Vec<String> {
        let requests = server.requests();
        let paths = requests[from..].iter();
        paths
            .map(|request| format!("{} {}", request.method, request.path))
            .collect()
    };
    let list: HashSet<String> = asked(0).into_iter().collect();
    assert!(
        !list.is_empty(),
        "the adapter did not ask the server for its instruments"
    );
    let before = server.requests().len();

    let subscription = MarketDataSubscription::trades_and_book(&[symbol]);
    let subscribed = || socket.until("a subscription", |socket| !socket.frames().is_empty());
    // Some streams answer at once, others when the exchange has confirmed.
    let _open = tokio::select! {
        open = stream.subscribe(subscription, 64) => {
            let open = open.expect("no subscription");
            subscribed().await;
            Some(open)
        }
        () = subscribed() => None,
    };
    let again: Vec<String> = asked(before)
        .into_iter()
        .filter(|request| list.contains(request))
        .collect();
    assert!(
        again.is_empty(),
        "the stream loaded the instruments again: {again:?}"
    );
}
