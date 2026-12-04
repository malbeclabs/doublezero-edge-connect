//! Test support for the market-data routes: a server over a fixed snapshot.

use std::net::SocketAddr;

use crate::market_data::{
    build::SnapshotReader,
    server::{spawn_server, ServerConfig},
    snapshot::MarketDataSnapshot,
};

/// Start the server on `127.0.0.1:0` over `snapshot`, which never changes, with the default
/// configuration. The server runs until the process exits.
pub fn spawn(snapshot: MarketDataSnapshot) -> SocketAddr {
    let cfg = ServerConfig::new(SocketAddr::from(([127, 0, 0, 1], 0)));
    spawn_server(cfg, SnapshotReader::fixed(snapshot))
        .expect("start the market-data test server")
        .0
}
