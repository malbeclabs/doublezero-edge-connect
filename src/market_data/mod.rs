//! Response semantics for an upcoming public market-data quote server: freshness, cache policy,
//! the Problem Details catalog, origin headers, near-match instrument hints and the native
//! response bodies, and the operator's allowlist of which feeds it serves.
//!
//! Pure functions only. Nothing calls them yet; the server that renders responses with them
//! arrives separately and is off by default.

pub mod allowlist;
pub mod build;
pub mod native;
pub mod near_match;
pub mod ready;
pub mod response;
pub mod snapshot;
