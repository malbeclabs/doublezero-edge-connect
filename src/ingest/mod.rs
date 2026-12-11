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

/// Run `f` under a thread-local `fmt` subscriber at `TRACE` and return what it logged, for tests
/// that pin how a log line renders venue-supplied text.
#[cfg(test)]
pub(crate) fn capture_logs(f: impl FnOnce()) -> String {
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buf = Buf::default();
    let writer = buf.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    let out = buf.0.lock().unwrap().clone();
    String::from_utf8(out).unwrap()
}

/// Assert `logs` carries `marker` only escaped: a raw newline before it would start a log line
/// whose text the venue chose.
#[cfg(test)]
pub(crate) fn assert_symbol_escaped(logs: &str, marker: &str) {
    assert!(
        logs.contains(&format!("\\n{marker}")),
        "the symbol was not logged: {logs}"
    );
    assert!(
        !logs.lines().any(|l| l.starts_with(marker)),
        "a venue-supplied symbol forged a log line: {logs}"
    );
}
