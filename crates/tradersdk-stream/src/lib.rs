//! Stream (stream.marketmaker.cc) inside TraderSDK.
//!
//! A bot reads Stream through the same [`MarketDataStream`] trait it uses to read an
//! exchange directly, so switching the source changes one constructor, not the bot.
//!
//! * [`envelope`]: the Stream wire format v1 (subjects, envelope, decimal strings,
//!   microsecond clocks). The Stream edge encodes with it and this crate decodes with it,
//!   so the format has one source of truth.
//! * [`sequencer`]: per-subject sequence check. A lost message becomes
//!   [`MarketDataEvent::Gap`] and the book is rebuilt from a fresh snapshot.
//! * [`pricing`]: price version v1 and the local [`pricing::Meter`] that shows what the
//!   open channels cost while the bot runs.
//! * `client` (feature `nats`): [`Stream`] and [`StreamMarket`], the live client.
//! * `account` (feature `account`): balance and Stream charges from auth.marketmaker.cc.
//!
//! Time is integer microseconds on the wire (`*_us`).
//!
//! [`MarketDataStream`]: tradersdk_core::MarketDataStream
//! [`MarketDataEvent::Gap`]: tradersdk_core::models::MarketDataEvent::Gap

pub mod envelope;
pub mod pricing;
pub mod sequencer;

#[cfg(feature = "nats")]
mod book;
#[cfg(feature = "nats")]
mod client;
#[cfg(feature = "nats")]
pub use client::{inbox_prefix, Stream, StreamMarket};

#[cfg(feature = "account")]
pub mod account;

pub use envelope::{Envelope, Kind};
pub use pricing::{Bill, Channel, Meter, PriceVersion, PRICE_V1};

/// The TraderSDK types a Stream reader needs, so one dependency is enough.
pub use tradersdk_core::models::{MarketDataEvent, MarketDataSubscription, MarketType};
pub use tradersdk_core::MarketDataStream;
