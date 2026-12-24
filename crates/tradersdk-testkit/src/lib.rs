//! Tests for exchange adapters without an exchange.
//!
//! - [`MockHttp`] and [`MockWs`] are local servers. They answer from a list and
//!   remember what they were sent.
//! - [`check`] runs one set of checks against an adapter. The adapter's tests
//!   describe one market in a [`Subject`]; the checks place, refuse, lose and
//!   cancel orders and compare what arrives with what was asked.
//! - [`Logs`] keeps everything a test logs.
//! - [`live`] reads the public endpoints of the real exchange. Such a test is
//!   `#[ignore]`d and run by hand.
//!
//! `tests/toy.rs` of this crate shows a complete small adapter with its subject.

mod checks;
mod http;
pub mod live;
mod logs;
mod subject;
mod ws;

pub use checks::{check, failures};
pub use http::{Answer, MockHttp, Request};
pub use logs::Logs;
pub use subject::{credentials, Signature, Subject, WireAmount, WireOrder};
pub use ws::MockWs;

use std::sync::{Mutex, MutexGuard, PoisonError};

/// A failed test must not hide its message behind a poisoned lock.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
