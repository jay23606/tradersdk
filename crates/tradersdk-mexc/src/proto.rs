//! The protobuf messages of the spot streams that are read, written by hand
//! after the schemas of https://github.com/mexcdevelop/websocket-proto.
//!
//! The wrapper keeps its bodies in a `oneof`. On the wire that is the same as
//! optional fields, which is how they are declared here.

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Wrapper {
    #[prost(string, tag = "1")]
    pub channel: String,
    #[prost(string, optional, tag = "3")]
    pub symbol: Option<String>,
    #[prost(int64, optional, tag = "6")]
    pub send_time: Option<i64>,
    #[prost(message, optional, tag = "304")]
    pub order: Option<PrivateOrder>,
    #[prost(message, optional, tag = "306")]
    pub deal: Option<PrivateDeal>,
    #[prost(message, optional, tag = "313")]
    pub depth: Option<Depth>,
    #[prost(message, optional, tag = "314")]
    pub deals: Option<Deals>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Level {
    #[prost(string, tag = "1")]
    pub price: String,
    #[prost(string, tag = "2")]
    pub quantity: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Depth {
    #[prost(message, repeated, tag = "1")]
    pub asks: Vec<Level>,
    #[prost(message, repeated, tag = "2")]
    pub bids: Vec<Level>,
    #[prost(string, tag = "4")]
    pub from_version: String,
    #[prost(string, tag = "5")]
    pub to_version: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Deals {
    #[prost(message, repeated, tag = "1")]
    pub deals: Vec<Deal>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Deal {
    #[prost(string, tag = "1")]
    pub price: String,
    #[prost(string, tag = "2")]
    pub quantity: String,
    /// Side of the taker: 1 buy, 2 sell.
    #[prost(int32, tag = "3")]
    pub side: i32,
    #[prost(int64, tag = "4")]
    pub time: i64,
    #[prost(string, tag = "5")]
    pub id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct PrivateOrder {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub client_id: String,
    #[prost(string, tag = "3")]
    pub price: String,
    #[prost(string, tag = "4")]
    pub quantity: String,
    /// In the quote currency.
    #[prost(string, tag = "5")]
    pub amount: String,
    #[prost(string, tag = "6")]
    pub avg_price: String,
    #[prost(int32, tag = "7")]
    pub order_type: i32,
    /// 1 buy, 2 sell.
    #[prost(int32, tag = "8")]
    pub side: i32,
    #[prost(string, tag = "13")]
    pub cumulative_quantity: String,
    /// 1 new, 2 filled, 3 partly filled, 4 cancelled, 5 partly filled and
    /// cancelled.
    #[prost(int32, tag = "15")]
    pub status: i32,
    #[prost(int64, tag = "16")]
    pub create_time: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct PrivateDeal {
    #[prost(string, tag = "1")]
    pub price: String,
    #[prost(string, tag = "2")]
    pub quantity: String,
    #[prost(int32, tag = "4")]
    pub side: i32,
    #[prost(bool, tag = "5")]
    pub is_maker: bool,
    #[prost(string, tag = "7")]
    pub trade_id: String,
    #[prost(string, tag = "8")]
    pub client_order_id: String,
    #[prost(string, tag = "9")]
    pub order_id: String,
    #[prost(string, tag = "10")]
    pub fee_amount: String,
    #[prost(string, tag = "11")]
    pub fee_currency: String,
    #[prost(int64, tag = "12")]
    pub time: i64,
}
