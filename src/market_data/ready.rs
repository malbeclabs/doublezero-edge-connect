//! Whether this host should serve market data, worked out from what the builder copies each tick.
//!
//! [`Readiness`] turns those inputs into a [`HostState`], which the snapshot carries; the verdict
//! itself is [`MarketDataSnapshot::is_ready`](crate::market_data::snapshot::MarketDataSnapshot::is_ready),
//! asked per request, so a builder that stops turns the host unready on its own.
//!
//! Two inputs, kept apart because they behave differently:
//!
//! - **The DoubleZero connection** is checked on every build and can come and go: the tunnel
//!   interface has an address, and the reconciler's last good `doublezero status` showed a healthy
//!   session and is recent. A failed read keeps the last good one's verdict until it is too old, so
//!   one transient CLI failure does not take the host out of rotation; a daemon that is really down
//!   takes the interface with it, which the address check sees at once.
//! - **The start-up warm-up** latches once per process. It waits for the first good status read
//!   that shows an allowlisted code subscribed, and then for every allowlisted code that read
//!   showed to be warm or declared down. A read showing none is the normal state while the
//!   container's subscriptions are still being made, so it cannot count as done; a host that
//!   never subscribes one finishes at the warm timeout. A channel
//!   going cold later answers `503` for its own instruments only and never unreadies the host.

use std::sync::Arc;

use tracing::{info, warn};

use crate::{
    ingest::{channel_state::LinkView, health::TapeLiveness},
    market_data::snapshot::HostState,
};

/// One allowlisted, non-retired code as a build saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodeState {
    pub code: Arc<str>,
    /// Its receivers merged: `Up` when any is up, `Down` when one is registered and none is up,
    /// `Unregistered` when none has bound.
    pub receiver: TapeLiveness,
    /// Each channel seen, and whether it is warm.
    pub channels: Vec<(u8, bool)>,
    /// The channels it must carry: a derived row's admitted channels. Empty for a flat row, whose
    /// channels are the ones seen so far.
    pub expected: Vec<u8>,
}

impl CodeState {
    /// Warm or declared down. Warm: registered, at least one channel seen, every channel seen
    /// warm, every expected channel seen. Down: registered and silent. Anything else is cold, so a
    /// receiver that never binds or a flat row that has seen nothing holds the warm-up.
    pub fn settled(&self) -> bool {
        match self.receiver {
            TapeLiveness::Unregistered => false,
            TapeLiveness::Down => true,
            TapeLiveness::Up => {
                !self.channels.is_empty()
                    && self.channels.iter().all(|&(_, warm)| warm)
                    && self
                        .expected
                        .iter()
                        .all(|e| self.channels.iter().any(|&(c, _)| c == *e))
            }
        }
    }
}

/// How readiness is timed.
#[derive(Debug, Clone, Copy)]
pub struct ReadinessConfig {
    /// The snapshot interval, carried into [`HostState`].
    pub interval_ns: u64,
    /// After this long the warm-up counts as done whatever is still cold.
    pub warm_timeout_ns: u64,
    /// How old the last good `doublezero status` may be: three reconciler ticks.
    pub link_max_age_ns: u64,
}

/// The builder's readiness state, kept between builds.
#[derive(Debug)]
pub struct Readiness {
    cfg: ReadinessConfig,
    started_ns: u64,
    /// The allowlisted codes the first good status read showing any showed subscribed. `None`
    /// until such a read arrives.
    warm_set: Option<Vec<Arc<str>>>,
    warmed_up: bool,
    /// The last connection verdict, so only a change is logged.
    connected: Option<bool>,
}

impl Readiness {
    pub fn new(cfg: ReadinessConfig, started_ns: u64) -> Self {
        Self {
            cfg,
            started_ns,
            warm_set: None,
            warmed_up: false,
            connected: None,
        }
    }

    /// One build's inputs: the reconciler's last status outcome, whether the tunnel interface has
    /// an address, and each allowlisted, non-retired code.
    pub fn observe(
        &mut self,
        link: &LinkView,
        iface_up: bool,
        codes: &[CodeState],
        now_ns: u64,
    ) -> HostState {
        let recent = link.detected_at_ns != 0
            && now_ns.saturating_sub(link.detected_at_ns) <= self.cfg.link_max_age_ns;
        // An unrecognized status (`None`) is not read as down: one upstream rename must not
        // unready every host.
        let dz_connected = iface_up && recent && link.session_up != Some(false);
        if self.connected != Some(dz_connected) {
            self.connected = Some(dz_connected);
            if dz_connected {
                info!("market data: DoubleZero connection is up");
            } else {
                warn!(
                    iface_up,
                    status_read = link.detected_at_ns != 0,
                    status_recent = recent,
                    session_up = ?link.session_up,
                    detail = link.detail.as_deref().unwrap_or(""),
                    "market data: DoubleZero connection is down; not ready"
                );
            }
        }
        if !self.warmed_up {
            self.warm_up(link, codes, now_ns);
        }
        HostState {
            dz_connected,
            warmed_up: self.warmed_up,
            interval_ns: self.cfg.interval_ns,
        }
    }

    fn warm_up(&mut self, link: &LinkView, codes: &[CodeState], now_ns: u64) {
        if self.warm_set.is_none() && link.detected_at_ns != 0 {
            let set: Vec<Arc<str>> = codes
                .iter()
                .filter(|c| link.subscribed_codes.iter().any(|s| **s == *c.code))
                .map(|c| c.code.clone())
                .collect();
            // Nothing subscribed yet holds nothing, so it must not finish the warm-up.
            if !set.is_empty() {
                self.warm_set = Some(set);
            }
        }
        // A code that has left the allowlist since holds nothing.
        let cold = |set: &[Arc<str>]| -> Vec<Arc<str>> {
            set.iter()
                .filter(|code| codes.iter().any(|c| c.code == **code && !c.settled()))
                .cloned()
                .collect()
        };
        if let Some(set) = &self.warm_set {
            if cold(set).is_empty() {
                self.warmed_up = true;
                info!(codes = set.len(), "market data: warm-up done");
                return;
            }
        }
        if now_ns.saturating_sub(self.started_ns) >= self.cfg.warm_timeout_ns {
            self.warmed_up = true;
            let still: Vec<Arc<str>> = match &self.warm_set {
                Some(set) => cold(set),
                None => Vec::new(),
            };
            warn!(
                cold = ?still,
                status_read = self.warm_set.is_some(),
                "market data: warm-up timed out; serving with these codes cold"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: u64 = 1_000_000_000;
    const TICK: u64 = 30 * S;

    fn cfg() -> ReadinessConfig {
        ReadinessConfig {
            interval_ns: 250_000_000,
            warm_timeout_ns: 300 * S,
            link_max_age_ns: 3 * TICK,
        }
    }

    fn readiness() -> Readiness {
        Readiness::new(cfg(), S)
    }

    /// A good status read at `at`, healthy, showing `codes` subscribed.
    fn ok_at(at: u64, codes: &[&str]) -> LinkView {
        LinkView {
            detected_at_ns: at,
            session_up: Some(true),
            subscribed_codes: codes.iter().map(|c| c.to_string()).collect(),
            detail: None,
        }
    }

    fn code(name: &str, receiver: TapeLiveness, channels: &[(u8, bool)]) -> CodeState {
        CodeState {
            code: Arc::from(name),
            receiver,
            channels: channels.to_vec(),
            expected: Vec::new(),
        }
    }

    fn warm(name: &str) -> CodeState {
        code(name, TapeLiveness::Up, &[(0, true)])
    }

    fn ready(h: HostState) -> bool {
        h.dz_connected && h.warmed_up
    }

    #[test]
    fn not_ready_before_the_first_detected_ok() {
        let mut r = readiness();
        // Every code is warm and the interface is up, but no status read has succeeded: an empty
        // subscription set must not count as a finished warm-up.
        let h = r.observe(&LinkView::default(), true, &[warm("a")], 2 * S);
        assert!(!h.warmed_up);
        assert!(!h.dz_connected);
        assert!(ready(r.observe(
            &ok_at(3 * S, &["a"]),
            true,
            &[warm("a")],
            3 * S
        )));
    }

    #[test]
    fn an_unregistered_receiver_holds_warm_up() {
        let mut r = readiness();
        let codes = [warm("a"), code("b", TapeLiveness::Unregistered, &[])];
        let h = r.observe(&ok_at(2 * S, &["a", "b"]), true, &codes, 2 * S);
        assert!(h.dz_connected);
        assert!(!h.warmed_up);
    }

    #[test]
    fn a_flat_row_with_no_channel_seen_holds_warm_up() {
        let mut r = readiness();
        let codes = [code("a", TapeLiveness::Up, &[])];
        assert!(
            !r.observe(&ok_at(2 * S, &["a"]), true, &codes, 2 * S)
                .warmed_up
        );
    }

    #[test]
    fn an_expected_channel_not_seen_holds_warm_up() {
        let mut r = readiness();
        let mut c = code("a", TapeLiveness::Up, &[(10, true)]);
        c.expected = vec![10, 11];
        assert!(
            !r.observe(&ok_at(2 * S, &["a"]), true, &[c.clone()], 2 * S)
                .warmed_up
        );
        c.channels.push((11, true));
        assert!(
            r.observe(&ok_at(2 * S, &["a"]), true, &[c], 3 * S)
                .warmed_up
        );
    }

    #[test]
    fn ready_when_every_code_in_the_set_is_warm_or_down() {
        let mut r = readiness();
        let link = ok_at(2 * S, &["a", "b", "c"]);
        let mut codes = vec![
            warm("a"),
            code("b", TapeLiveness::Down, &[]),
            code("c", TapeLiveness::Up, &[(0, true), (1, false)]),
        ];
        assert!(!r.observe(&link, true, &codes, 2 * S).warmed_up);
        codes[2].channels[1].1 = true;
        assert!(ready(r.observe(&link, true, &codes, 3 * S)));
    }

    #[test]
    fn codes_not_in_subscribed_codes_do_not_hold_warm_up() {
        let mut r = readiness();
        let codes = [warm("a"), code("b", TapeLiveness::Unregistered, &[])];
        assert!(ready(r.observe(&ok_at(2 * S, &["a"]), true, &codes, 2 * S)));
    }

    /// A good read showing no allowlisted code subscribed, as at container start, does not
    /// finish the warm-up; the first read showing one sets what it waits for.
    #[test]
    fn a_read_with_nothing_subscribed_does_not_finish_the_warm_up() {
        let mut r = readiness();
        let cold = [code("a", TapeLiveness::Unregistered, &[])];
        let h = r.observe(&ok_at(2 * S, &[]), true, &cold, 2 * S);
        assert!(h.dz_connected);
        assert!(!h.warmed_up);
        assert!(
            !r.observe(&ok_at(3 * S, &["a"]), true, &cold, 3 * S)
                .warmed_up
        );
        assert!(ready(r.observe(
            &ok_at(4 * S, &["a"]),
            true,
            &[warm("a")],
            4 * S
        )));
    }

    /// The warm-up set is the first good read's: a code subscribed later does not reopen it.
    #[test]
    fn the_warm_up_set_is_taken_from_the_first_ok() {
        let mut r = readiness();
        let codes = [
            code("a", TapeLiveness::Up, &[(0, false)]),
            code("b", TapeLiveness::Unregistered, &[]),
        ];
        r.observe(&ok_at(2 * S, &["a"]), true, &codes, 2 * S);
        let codes = [warm("a"), code("b", TapeLiveness::Unregistered, &[])];
        assert!(ready(r.observe(
            &ok_at(3 * S, &["a", "b"]),
            true,
            &codes,
            3 * S
        )));
    }

    #[test]
    fn ready_at_the_warm_timeout_with_a_cold_code() {
        let mut r = readiness();
        let codes = [code("a", TapeLiveness::Unregistered, &[])];
        let link = ok_at(2 * S, &["a"]);
        assert!(!r.observe(&link, true, &codes, 300 * S).warmed_up);
        let link = ok_at(301 * S, &["a"]);
        assert!(ready(r.observe(&link, true, &codes, 301 * S)));
    }

    #[test]
    fn unready_when_session_is_not_up() {
        let mut r = readiness();
        let mut link = ok_at(2 * S, &["a"]);
        link.session_up = Some(false);
        let h = r.observe(&link, true, &[warm("a")], 2 * S);
        assert!(!h.dz_connected);
        // The warm-up does not need the session: it latches on its own inputs.
        assert!(h.warmed_up);
        // A status this build does not recognize is not read as down.
        link.session_up = None;
        assert!(r.observe(&link, true, &[warm("a")], 3 * S).dz_connected);
    }

    #[test]
    fn unready_when_iface_has_no_address() {
        let mut r = readiness();
        let link = ok_at(2 * S, &["a"]);
        assert!(ready(r.observe(&link, true, &[warm("a")], 2 * S)));
        assert!(!r.observe(&link, false, &[warm("a")], 3 * S).dz_connected);
    }

    /// The reconciler keeps the last good read's time and verdict when a read fails, so the host
    /// stays connected until that read is three ticks old.
    #[test]
    fn one_unavailable_keeps_the_last_ok() {
        let mut r = readiness();
        let mut link = ok_at(2 * S, &["a"]);
        assert!(ready(r.observe(&link, true, &[warm("a")], 2 * S)));
        link.detail = Some("Please start the doublezerod service.".into());
        assert!(ready(r.observe(&link, true, &[warm("a")], 2 * S + TICK)));
    }

    #[test]
    fn three_ticks_without_an_ok_unready() {
        let mut r = readiness();
        let link = ok_at(2 * S, &["a"]);
        assert!(ready(r.observe(
            &link,
            true,
            &[warm("a")],
            2 * S + 3 * TICK
        )));
        assert!(
            !r.observe(&link, true, &[warm("a")], 2 * S + 3 * TICK + 1)
                .dz_connected
        );
    }

    /// No CLI never yields a good read, so the host never becomes ready, even once the warm-up
    /// times out.
    #[test]
    fn cli_missing_is_never_ready() {
        let mut r = readiness();
        let link = LinkView {
            detail: Some("doublezero CLI not found".into()),
            ..LinkView::default()
        };
        for now in [2 * S, 400 * S] {
            assert!(!r.observe(&link, true, &[warm("a")], now).dz_connected);
        }
    }

    #[test]
    fn a_channel_down_after_warm_up_leaves_the_host_ready() {
        let mut r = readiness();
        let link = ok_at(2 * S, &["a"]);
        assert!(ready(r.observe(&link, true, &[warm("a")], 2 * S)));
        let cold = [code("a", TapeLiveness::Unregistered, &[(0, false)])];
        assert!(ready(r.observe(&ok_at(3 * S, &["a"]), true, &cold, 3 * S)));
    }

    #[test]
    fn ready_again_when_the_session_returns() {
        let mut r = readiness();
        let mut link = ok_at(2 * S, &["a"]);
        assert!(ready(r.observe(&link, true, &[warm("a")], 2 * S)));
        link = LinkView {
            session_up: Some(false),
            ..ok_at(3 * S, &["a"])
        };
        assert!(!ready(r.observe(&link, true, &[warm("a")], 3 * S)));
        assert!(ready(r.observe(
            &ok_at(4 * S, &["a"]),
            true,
            &[warm("a")],
            4 * S
        )));
    }
}
