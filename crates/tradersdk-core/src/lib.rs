//! Types, traits and tools shared by every exchange adapter of TraderSDK.
//!
//! New adapters implement [`exchange::Exchange`]. [`ExchangeTrader`] is the
//! older interface: every `Exchange` has it too.

pub mod error;
pub mod exchange;
pub mod http;
pub mod models;
pub mod num;
pub mod secret;
pub mod traits;
pub mod utils;
pub mod ws;

pub use error::*;
pub use secret::{Credentials, Secret};
pub use traits::*;

pub mod prelude {
    pub use crate::error::*;
    pub use crate::models::*;
    pub use crate::traits::*;
    pub use crate::utils::*;
}
