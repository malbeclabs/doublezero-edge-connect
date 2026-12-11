//! The public market-data quote server: its response semantics (freshness, cache policy, the
//! Problem Details catalog, origin headers, near-match instrument hints, the native response
//! bodies), the operator's allowlist of which feeds it serves, the snapshot it answers from and the
//! builder that publishes it, the keep-alive server and its routes, and what the server says about
//! itself (`selfdesc`).
//!
//! Nothing starts the builder or the server yet.

pub mod allowlist;
pub mod build;
pub mod native;
pub mod native_routes;
pub mod near_match;
pub mod params;
pub mod ready;
pub mod reference;
pub mod reference_routes;
pub mod response;
pub mod routes;
pub mod selfdesc;
pub mod server;
pub mod snapshot;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
