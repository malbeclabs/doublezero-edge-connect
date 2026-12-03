//! Multicast ingest pipeline (always on): bind each selected feed's DZ Edge multicast group,
//! decode the binary edge-feed-spec datagrams (Top-of-Book, Midpoint, Market-by-Order,
//! Market-by-Price), drive the
//! reference-data state machine, and produce normalized `FeedMessage`s onto the shared broadcast
//! that the output sinks (`crate::sinks`) consume. This half has no knowledge of how the data is
//! re-served.

pub mod arbiter;
pub mod authority;
pub mod book;
pub mod channel_filter;
pub mod channel_state;
pub mod codec;
pub mod codec_common;
pub mod codec_mbo;
pub mod codec_mbp;
pub mod codec_midpoint;
pub mod diagnostics;
pub mod feeds;
pub mod health;
pub mod path_race;
pub mod phoenix_input;
pub mod pricebook;
pub mod processor;
pub mod public_input;
pub mod quote_map;
pub mod race;
pub mod receiver;
pub mod reconcile;
pub mod registry;
pub mod sources;
pub mod subscriber;
pub mod subscriptions;
pub mod ws_input;
