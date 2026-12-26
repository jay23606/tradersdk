//! Tests for exchange adapters without an exchange.
//!
//! - [`MockHttp`] and [`MockWs`] are local servers. They answer from a list and
//!   remember what they were sent.
//! - [`check`] runs one set of checks against an adapter. The adapter's tests
//!   describe one market in a [`Subject`]; the checks place, refuse, lose and
//!   cancel orders and compare what arrives with what was asked. An adapter with
//!   an order WebSocket passes them twice: with the WebSocket closed and open.
//! - [`shares_instruments`] checks that a market stream does not load the list
//!   of instruments a second time.
//! - [`Logs`] keeps everything a test logs.
//! - [`live`] reads the public endpoints of the real exchange. Such a test is
//!   `#[ignore]`d and run by hand.
//!
//! `tests/toy.rs` of this crate shows a complete small adapter with its subject.

mod bridge;
mod checks;
mod http;
pub mod live;
mod logs;
mod stream;
mod subject;
mod ws;

pub use checks::{check, failures};
pub use http::{Answer, MockHttp, Request};
pub use logs::Logs;
pub use stream::shares_instruments;
pub use subject::{
    credentials, EditSubject, Heard, HedgeSubject, Signature, SocketSubject, Subject, WireAmount,
    WireOrder,
};
pub use ws::{MockWs, Say};

use std::sync::{Mutex, MutexGuard, PoisonError};

/// A failed test must not hide its message behind a poisoned lock.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
