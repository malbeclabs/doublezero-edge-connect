//! The deployment profile (`--profile` / `DZ_PROFILE`): which set of features a host is allowed to
//! run.
//!
//! `standard`, the default, checks nothing. `market-data` is for a host that serves only market
//! data: it turns nothing on, it only refuses to start unless every other surface is off. The check
//! reads the **resolved** settings, so a surface that is on by default (`WS_BIND`, `DZ_ADMIN_BIND`,
//! the venue sinks, the automatic shred forwarder) counts the same as one set explicitly.
//!
//! It runs in `main` right after the arguments parse, before the feed registry loads (a URL origin
//! fetches) and before anything binds, so a refused process has had no effect at all. It reports
//! every violation at once, so one restart fixes the whole set.
//!
//! A flag added later must not slip past it. [`REVIEWED_ARGS`] names every `Args` argument, each
//! either checked here or harmless under the profile, and a test in `main.rs` fails on any argument
//! missing from it.

use std::{net::SocketAddr, sync::OnceLock};

/// A deployment profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Profile {
    /// Every feature at its own default. Checks nothing.
    Standard,
    /// Only the market-data features. Refuses to start with any other surface on.
    MarketData,
}

impl Profile {
    /// The name as `--profile` takes it and as `/v1/status` and `dz_profile_info` report it.
    pub fn as_str(self) -> &'static str {
        match self {
            Profile::Standard => "standard",
            Profile::MarketData => "market-data",
        }
    }
}

static ACTIVE: OnceLock<Profile> = OnceLock::new();

/// Record the profile this process runs. `main` calls it once, after the check passes; a second
/// call is ignored.
pub fn set_active(p: Profile) {
    let _ = ACTIVE.set(p);
}

/// The profile this process runs: `Standard` until [`set_active`] has been called, which is the
/// case in tests.
pub fn active() -> Profile {
    ACTIVE.get().copied().unwrap_or(Profile::Standard)
}

/// The resolved settings the market-data check reads, one field per [`Coverage::Checked`] argument.
pub struct Settings<'a> {
    pub ws_bind: &'a str,
    pub hl_ws_bind: &'a str,
    pub binance_ws_bind: &'a str,
    pub kalshi_ws_bind: &'a str,
    pub ws_input_coins: &'a [String],
    pub phoenix_ws_input_markets: &'a [String],
    pub shred_disable: bool,
    pub shred_sources: &'a [String],
    pub admin_bind: &'a str,
    pub metrics_bind: &'a str,
    pub api_bind: &'a str,
    pub feed_registry_url: &'a str,
    pub feed_registry: &'a str,
    pub market_data_bind: &'a str,
    pub market_data_base_url: &'a str,
    pub market_data_terms_url: &'a str,
}

/// One setting the market-data profile refuses: its env name, the value found, and what passes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub env: &'static str,
    pub found: String,
    pub fix: &'static str,
}

/// Every setting that stops a market-data host from starting. Empty means allowed.
pub fn check_market_data(s: &Settings) -> Vec<Violation> {
    let q = |v: &str| format!("{v:?}");
    let list = |v: &[String]| format!("{:?}", v.join(","));
    // (refused, env, found, fix)
    let rules: [(bool, &'static str, String, &'static str); 16] = [
        (
            !s.ws_bind.is_empty(),
            "WS_BIND",
            q(s.ws_bind),
            "set WS_BIND=\"\"",
        ),
        (
            !s.hl_ws_bind.is_empty(),
            "HL_WS_BIND",
            q(s.hl_ws_bind),
            "set HL_WS_BIND=\"\"",
        ),
        (
            !s.binance_ws_bind.is_empty(),
            "BINANCE_WS_BIND",
            q(s.binance_ws_bind),
            "set BINANCE_WS_BIND=\"\"",
        ),
        (
            !s.kalshi_ws_bind.is_empty(),
            "KALSHI_WS_BIND",
            q(s.kalshi_ws_bind),
            "set KALSHI_WS_BIND=\"\"",
        ),
        (
            named(s.ws_input_coins),
            "WS_INPUT_COINS",
            list(s.ws_input_coins),
            "unset WS_INPUT_COINS",
        ),
        (
            named(s.phoenix_ws_input_markets),
            "PHOENIX_WS_INPUT_MARKETS",
            list(s.phoenix_ws_input_markets),
            "unset PHOENIX_WS_INPUT_MARKETS",
        ),
        // The forwarder is automatic: off only when disabled outright.
        (
            !s.shred_disable,
            "DZ_SHRED_DISABLE",
            "false".into(),
            "set DZ_SHRED_DISABLE=true",
        ),
        // Disabling wins over explicit sources, but setting them says someone meant it to run.
        (
            named(s.shred_sources),
            "DZ_SHRED_SOURCES",
            list(s.shred_sources),
            "unset DZ_SHRED_SOURCES",
        ),
        // Off, not merely loopback: it is the one mutation path.
        (
            !s.admin_bind.is_empty(),
            "DZ_ADMIN_BIND",
            q(s.admin_bind),
            "set DZ_ADMIN_BIND=\"\"",
        ),
        // On, because the registry hash is checked through `dz_feed_registry_info`.
        (
            !loopback(s.metrics_bind),
            "METRICS_BIND",
            q(s.metrics_bind),
            "set METRICS_BIND to a literal loopback address, e.g. 127.0.0.1:9090",
        ),
        (
            !loopback_or_empty(s.api_bind),
            "DZ_API_BIND",
            q(s.api_bind),
            "set DZ_API_BIND=\"\" or a literal loopback address, e.g. 127.0.0.1:9099",
        ),
        // The registry comes from a pinned file, whose failures are fatal; a URL falls back to the
        // built-in copy with only a warning.
        (
            !s.feed_registry_url.is_empty(),
            "DZ_FEED_REGISTRY_URL",
            q(s.feed_registry_url),
            "set DZ_FEED_REGISTRY_URL=\"\"",
        ),
        (
            s.feed_registry.is_empty(),
            "DZ_FEED_REGISTRY",
            q(s.feed_registry),
            "set DZ_FEED_REGISTRY to the pinned registry file",
        ),
        // The proxy in front of it is the public surface; the server itself has no TLS.
        (
            !loopback_or_empty(s.market_data_bind),
            "DZ_MARKET_DATA_BIND",
            q(s.market_data_bind),
            "set DZ_MARKET_DATA_BIND to a literal loopback address, e.g. 127.0.0.1:9100",
        ),
        (
            !s.market_data_bind.is_empty() && s.market_data_base_url.is_empty(),
            "DZ_MARKET_DATA_BASE_URL",
            q(s.market_data_base_url),
            "set DZ_MARKET_DATA_BASE_URL to the public https:// URL the server is reached at",
        ),
        // Every response links the terms a caller accepts; a public server may not omit them.
        (
            !s.market_data_bind.is_empty() && s.market_data_terms_url.is_empty(),
            "DZ_MARKET_DATA_TERMS_URL",
            q(s.market_data_terms_url),
            "set DZ_MARKET_DATA_TERMS_URL to the https:// URL of the terms of service",
        ),
    ];
    rules
        .into_iter()
        .filter(|r| r.0)
        .map(|(_, env, found, fix)| Violation { env, found, fix })
        .collect()
}

/// The startup error for a refused configuration: one line per violation, `ENV=found: fix`.
pub fn refusal(v: &[Violation]) -> anyhow::Error {
    let lines: Vec<String> = v
        .iter()
        .map(|v| format!("  {}={}: {}", v.env, v.found, v.fix))
        .collect();
    anyhow::anyhow!(
        "--profile market-data refuses to start with {} setting(s) that expose more than market data:\n{}",
        v.len(),
        lines.join("\n")
    )
}

/// A literal socket address on a loopback IP. Never a host name: `localhost` can resolve elsewhere.
fn loopback(bind: &str) -> bool {
    bind.parse::<SocketAddr>()
        .is_ok_and(|a| a.ip().is_loopback())
}

/// A list naming at least one entry. An empty name turns nothing on (the public inputs drop it), and
/// the installers relay a variable set to empty, so `WS_INPUT_COINS=""` must pass.
fn named(list: &[String]) -> bool {
    list.iter().any(|n| !n.is_empty())
}

fn loopback_or_empty(bind: &str) -> bool {
    bind.is_empty() || loopback(bind)
}

/// How the market-data profile treats one `Args` argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    /// Read by [`check_market_data`] through a field of [`Settings`].
    Checked,
    /// Safe at any value under the profile: a tunable, a selection within the feeds, or a setting
    /// of a feature the profile already requires off.
    Harmless,
}

/// Every `Args` argument id (clap's id, the field name), classified for the market-data profile.
///
/// A test in `main.rs` fails until a new argument is listed here, so adding a flag means deciding
/// this in review. A flag that exposes a surface, adds an input or changes where data comes from is
/// `Checked`, and gets a field in [`Settings`] and a rule in [`check_market_data`].
pub const REVIEWED_ARGS: &[(&str, Coverage)] = &[
    ("profile", Coverage::Harmless),
    // Which feeds, publishers and channels to ingest: a narrowing of the registry, never a surface.
    ("feeds", Coverage::Harmless),
    ("publisher_ports", Coverage::Harmless),
    ("channels", Coverage::Harmless),
    ("feed_registry_url", Coverage::Checked),
    ("feed_registry", Coverage::Checked),
    ("iface", Coverage::Harmless),
    ("recv_buf", Coverage::Harmless),
    ("ws_bind", Coverage::Checked),
    // WebSocket sink tunables; the sink itself is refused.
    ("ws_allowed_origins", Coverage::Harmless),
    ("ws_heartbeat_secs", Coverage::Harmless),
    ("ws_idle_timeout_secs", Coverage::Harmless),
    ("ws_max_clients", Coverage::Harmless),
    ("ws_max_subs", Coverage::Harmless),
    ("ws_max_inbound_per_min", Coverage::Harmless),
    // Also the capacity of the broadcast every sink reads.
    ("ws_broadcast_capacity", Coverage::Harmless),
    ("shred_disable", Coverage::Checked),
    ("shred_sources", Coverage::Checked),
    // Shred forwarder settings; the forwarder itself is refused.
    ("shred_code_prefix", Coverage::Harmless),
    ("shred_port", Coverage::Harmless),
    ("shred_forward", Coverage::Harmless),
    ("shred_dedup_mode", Coverage::Harmless),
    ("shred_rpc_url", Coverage::Harmless),
    ("shred_dedup_window_slots", Coverage::Harmless),
    ("ws_input_coins", Coverage::Checked),
    ("phoenix_ws_input_markets", Coverage::Checked),
    // Public input endpoints; the inputs themselves are refused.
    ("ws_input_url", Coverage::Harmless),
    ("phoenix_ws_input_url", Coverage::Harmless),
    ("hl_ws_bind", Coverage::Checked),
    ("binance_ws_bind", Coverage::Checked),
    ("kalshi_ws_bind", Coverage::Checked),
    ("metrics_bind", Coverage::Checked),
    ("api_bind", Coverage::Checked),
    ("admin_bind", Coverage::Checked),
    // Which subscribed feeds run; no surface depends on it that the profile does not check.
    ("subscription_refresh_secs", Coverage::Harmless),
    ("subscription_gating_disable", Coverage::Harmless),
    ("quote_map", Coverage::Harmless),
    // Arbitration tunables.
    ("arb_sample_interval_secs", Coverage::Harmless),
    ("arb_transfer_margin_us", Coverage::Harmless),
    ("arb_transfer_win_rate", Coverage::Harmless),
    ("arb_leader_timeout_secs", Coverage::Harmless),
    ("arb_min_window_samples", Coverage::Harmless),
    ("arb_match_window_secs", Coverage::Harmless),
    ("arb_book_dedup_window_ms", Coverage::Harmless),
    ("arb_book_retention_secs", Coverage::Harmless),
    ("arb_book_ts_jump_secs", Coverage::Harmless),
    ("arb_quote_id_max_jump", Coverage::Harmless),
    ("arb_book_reseat_secs", Coverage::Harmless),
    ("market_data_bind", Coverage::Checked),
    // The market-data server's own settings; it reads the stores, never adds an input.
    ("market_data_allowlist", Coverage::Harmless),
    ("market_data_snapshot_ms", Coverage::Harmless),
    ("market_data_threads", Coverage::Harmless),
    ("market_data_max_conns", Coverage::Harmless),
    ("market_data_warm_timeout", Coverage::Harmless),
    ("market_data_base_url", Coverage::Checked),
    ("market_data_terms_url", Coverage::Checked),
    // Where the responses link and attribute; checked as URLs when the server starts.
    ("market_data_docs_url", Coverage::Harmless),
    ("market_data_status_url", Coverage::Harmless),
    ("market_data_attribution_url", Coverage::Harmless),
];

#[cfg(test)]
mod tests {
    use super::*;

    const EMPTY: &[String] = &[];

    fn market_data_ok() -> Settings<'static> {
        Settings {
            ws_bind: "",
            hl_ws_bind: "",
            binance_ws_bind: "",
            kalshi_ws_bind: "",
            ws_input_coins: EMPTY,
            phoenix_ws_input_markets: EMPTY,
            shred_disable: true,
            shred_sources: EMPTY,
            admin_bind: "",
            metrics_bind: "127.0.0.1:9090",
            api_bind: "127.0.0.1:9099",
            feed_registry_url: "",
            feed_registry: "/etc/doublezero-edge/registry.json",
            market_data_bind: "127.0.0.1:9100",
            market_data_base_url: "https://md.example",
            market_data_terms_url: "https://md.example/terms",
        }
    }

    /// Exactly one violation, for `env`.
    fn refused_for(s: &Settings, env: &str) {
        let v = check_market_data(s);
        assert_eq!(v.iter().map(|v| v.env).collect::<Vec<_>>(), [env], "{v:?}");
    }

    #[test]
    fn the_full_market_data_setting_passes() {
        assert_eq!(check_market_data(&market_data_ok()), []);
    }

    #[test]
    fn each_sink_bind_is_refused_on_its_own() {
        let on = "127.0.0.1:8081";
        refused_for(
            &Settings {
                ws_bind: on,
                ..market_data_ok()
            },
            "WS_BIND",
        );
        refused_for(
            &Settings {
                hl_ws_bind: on,
                ..market_data_ok()
            },
            "HL_WS_BIND",
        );
        refused_for(
            &Settings {
                binance_ws_bind: on,
                ..market_data_ok()
            },
            "BINANCE_WS_BIND",
        );
        refused_for(
            &Settings {
                kalshi_ws_bind: on,
                ..market_data_ok()
            },
            "KALSHI_WS_BIND",
        );
    }

    #[test]
    fn each_public_input_is_refused() {
        let some = ["BTC".to_string()];
        refused_for(
            &Settings {
                ws_input_coins: &some,
                ..market_data_ok()
            },
            "WS_INPUT_COINS",
        );
        refused_for(
            &Settings {
                phoenix_ws_input_markets: &some,
                ..market_data_ok()
            },
            "PHOENIX_WS_INPUT_MARKETS",
        );
    }

    /// `WS_INPUT_COINS=""` parses to one empty name, which turns nothing on.
    #[test]
    fn an_empty_name_in_a_list_passes() {
        let empty = [String::new()];
        let s = Settings {
            ws_input_coins: &empty,
            phoenix_ws_input_markets: &empty,
            shred_sources: &empty,
            ..market_data_ok()
        };
        assert_eq!(check_market_data(&s), []);
    }

    #[test]
    fn the_shred_forwarder_is_refused_unless_disabled_and_sourceless() {
        refused_for(
            &Settings {
                shred_disable: false,
                ..market_data_ok()
            },
            "DZ_SHRED_DISABLE",
        );
        let src = ["233.84.178.1:7733".to_string()];
        refused_for(
            &Settings {
                shred_sources: &src,
                ..market_data_ok()
            },
            "DZ_SHRED_SOURCES",
        );
    }

    /// Loopback is still refused: the admin surface is the one mutation path.
    #[test]
    fn the_admin_surface_must_be_off_not_just_loopback() {
        refused_for(
            &Settings {
                admin_bind: "127.0.0.1:9098",
                ..market_data_ok()
            },
            "DZ_ADMIN_BIND",
        );
    }

    #[test]
    fn metrics_must_be_on_at_loopback() {
        for bad in ["", "0.0.0.0:9090", "localhost:9090"] {
            refused_for(
                &Settings {
                    metrics_bind: bad,
                    ..market_data_ok()
                },
                "METRICS_BIND",
            );
        }
        assert_eq!(
            check_market_data(&Settings {
                metrics_bind: "[::1]:9090",
                ..market_data_ok()
            }),
            []
        );
    }

    #[test]
    fn the_query_api_may_be_off_or_loopback() {
        refused_for(
            &Settings {
                api_bind: "10.0.0.5:9099",
                ..market_data_ok()
            },
            "DZ_API_BIND",
        );
        for ok in ["", "[::1]:9099"] {
            assert_eq!(
                check_market_data(&Settings {
                    api_bind: ok,
                    ..market_data_ok()
                }),
                []
            );
        }
    }

    #[test]
    fn the_market_data_server_binds_loopback_only() {
        for bind in ["0.0.0.0:9100", "localhost:9100"] {
            refused_for(
                &Settings {
                    market_data_bind: bind,
                    ..market_data_ok()
                },
                "DZ_MARKET_DATA_BIND",
            );
        }
    }

    #[test]
    fn profile_requires_the_base_url() {
        refused_for(
            &Settings {
                market_data_base_url: "",
                ..market_data_ok()
            },
            "DZ_MARKET_DATA_BASE_URL",
        );
        // Not while the server is off: nothing links from it.
        let off = Settings {
            market_data_bind: "",
            market_data_base_url: "",
            ..market_data_ok()
        };
        assert_eq!(check_market_data(&off), []);
    }

    #[test]
    fn profile_requires_the_terms_url() {
        refused_for(
            &Settings {
                market_data_terms_url: "",
                ..market_data_ok()
            },
            "DZ_MARKET_DATA_TERMS_URL",
        );
        let off = Settings {
            market_data_bind: "",
            market_data_terms_url: "",
            ..market_data_ok()
        };
        assert_eq!(check_market_data(&off), []);
    }

    #[test]
    fn the_registry_must_come_from_a_file() {
        refused_for(
            &Settings {
                feed_registry_url: "https://example.com/r.json",
                ..market_data_ok()
            },
            "DZ_FEED_REGISTRY_URL",
        );
        refused_for(
            &Settings {
                feed_registry: "",
                ..market_data_ok()
            },
            "DZ_FEED_REGISTRY",
        );
    }

    #[test]
    fn loopback_means_a_literal_loopback_address() {
        for ok in ["127.0.0.1:1", "127.0.0.2:1", "[::1]:1"] {
            assert!(loopback(ok), "{ok}");
        }
        assert!(loopback_or_empty(""));
        for bad in [
            "",
            "localhost:1",
            "0.0.0.0:1",
            "[::]:1",
            "10.0.0.5:1",
            "127.0.0.1",
        ] {
            assert!(!loopback(bad), "{bad}");
        }
    }

    #[test]
    fn two_violations_are_both_reported() {
        let s = Settings {
            ws_bind: "0.0.0.0:8081",
            admin_bind: "127.0.0.1:9098",
            ..market_data_ok()
        };
        let v = check_market_data(&s);
        assert_eq!(v.len(), 2, "{v:?}");
        let msg = refusal(&v).to_string();
        assert!(
            msg.contains("WS_BIND=\"0.0.0.0:8081\": set WS_BIND=\"\""),
            "{msg}"
        );
        assert!(msg.contains("DZ_ADMIN_BIND=\"127.0.0.1:9098\""), "{msg}");
    }

    #[test]
    fn the_names_are_the_flag_values() {
        assert_eq!(Profile::Standard.as_str(), "standard");
        assert_eq!(Profile::MarketData.as_str(), "market-data");
        use clap::ValueEnum;
        for p in Profile::value_variants() {
            assert_eq!(p.to_possible_value().unwrap().get_name(), p.as_str());
        }
    }

    #[test]
    fn the_reviewed_list_has_no_duplicates() {
        let mut ids: Vec<&str> = REVIEWED_ARGS.iter().map(|(id, _)| *id).collect();
        ids.sort_unstable();
        let n = ids.len();
        ids.dedup();
        assert_eq!(ids.len(), n);
    }
}
