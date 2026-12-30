//! Exchanges as the bot sees them: lot rules, IOC/market orders that return
//! their final state, reduce-only brackets, positions, balance and the key's
//! permissions. One [`Venue`] per configured exchange account.
//!
//! The exchange code itself is the crate [`autoarb_venues`]; this module
//! only speaks the protocol's types to it and adds the simulator.

pub mod sim;

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use autoarb_proto::{Balance, Perms, Side, Status, VenuePosition};
pub use autoarb_venues::{Rules, bingx, bybit, fmt_step, gate, kucoin, mexc, now_ms, okx, parse_iso_ms, transient};

/// An order the bot sends.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderSpec {
    /// Our id on the venue; also the key for looking it up after a restart.
    pub client_id: String,
    pub symbol: String,
    pub side: Side,
    /// Base units, already on the lot.
    pub qty: f64,
    /// IOC limit; None = market.
    pub limit: Option<f64>,
    pub reduce_only: bool,
}

/// An order's final state.
#[derive(Clone, Debug, PartialEq)]
pub struct Done {
    pub status: Status,
    pub filled: f64,
    pub avg_px: f64,
    /// Quote, positive = paid.
    pub fee: f64,
    pub venue_order_id: String,
    pub error: String,
}

impl Done {
    pub fn rejected(error: impl Into<String>) -> Done {
        Done { status: Status::Rejected, filled: 0.0, avg_px: 0.0, fee: 0.0, venue_order_id: String::new(), error: error.into() }
    }
}

/// Reduce-only market orders the venue triggers on the mark price rising
/// to `up` or falling to `down`, for a leg's held quantity.
#[derive(Clone, Debug, PartialEq)]
pub struct BracketSpec {
    /// Letters and digits; the venue's order ids derive from it.
    pub client_id: String,
    pub symbol: String,
    /// The closing side: sell for a long leg, buy for a short one.
    pub side: Side,
    pub qty: f64,
    pub up: f64,
    pub down: f64,
}

/// One exchange account; one each per run, behind an Arc, so their size
/// does not matter.
#[allow(clippy::large_enum_variant)]
pub enum Venue {
    Live(autoarb_venues::Venue),
    Sim(sim::Sim),
}

fn side(s: Side) -> autoarb_venues::Side {
    match s {
        Side::Buy => autoarb_venues::Side::Buy,
        Side::Sell => autoarb_venues::Side::Sell,
    }
}

fn done(d: autoarb_venues::Done) -> Done {
    use autoarb_venues::Status as S;
    let status = match d.status {
        Some(S::Filled) => Status::Filled,
        Some(S::Partial) => Status::Partial,
        Some(S::Cancelled) => Status::Cancelled,
        Some(S::Rejected) => Status::Rejected,
        None => Status::Unknown,
    };
    Done { status, filled: d.filled, avg_px: d.avg_px, fee: d.fee, venue_order_id: d.venue_order_id, error: d.error }
}

impl Venue {
    pub fn name(&self) -> &str {
        match self {
            Venue::Live(v) => v.name(),
            Venue::Sim(s) => s.name(),
        }
    }

    pub fn rules(&self, symbol: &str) -> Option<Rules> {
        match self {
            Venue::Live(v) => v.rules(symbol),
            Venue::Sim(v) => v.rules(symbol),
        }
    }

    /// Reloads the lot rules (new listings).
    pub async fn refresh(&self) -> Result<()> {
        match self {
            Venue::Live(v) => v.refresh().await,
            Venue::Sim(_) => Ok(()),
        }
    }

    /// Measures the venue clock again; returns venue − local (ms).
    pub async fn sync(&self) -> Result<i64> {
        match self {
            Venue::Live(v) => v.sync().await,
            Venue::Sim(_) => Ok(0),
        }
    }

    /// The last measured venue − local clock (ms).
    pub fn skew(&self) -> i64 {
        match self {
            Venue::Live(v) => v.skew(),
            Venue::Sim(_) => 0,
        }
    }

    /// Sets the symbol's leverage once per run.
    pub async fn prepare(&self, symbol: &str, leverage: Option<f64>) -> Result<()> {
        match (self, leverage) {
            (Venue::Live(v), Some(l)) => v.prepare(symbol, l).await,
            _ => Ok(()),
        }
    }

    /// Sends the order and waits for its final state. Never fails: errors
    /// come back as a rejected (nothing left us) or unknown (it may have
    /// left) state.
    pub async fn place(&self, o: &OrderSpec) -> Done {
        match self {
            Venue::Live(v) => {
                let spec = autoarb_venues::OrderSpec {
                    client_id: o.client_id.clone(),
                    symbol: o.symbol.clone(),
                    side: side(o.side),
                    qty: o.qty,
                    limit: o.limit,
                    reduce_only: o.reduce_only,
                };
                done(v.place(&spec).await)
            }
            Venue::Sim(v) => v.place(o),
        }
    }

    /// The final state of an order sent earlier; None = the venue does not
    /// know it (it never arrived).
    pub async fn find(&self, symbol: &str, client_id: &str) -> Result<Option<Done>> {
        match self {
            Venue::Live(v) => Ok(v.find(symbol, client_id).await?.map(done)),
            Venue::Sim(v) => Ok(v.find(client_id)),
        }
    }

    pub async fn place_bracket(&self, b: &BracketSpec) -> Result<()> {
        match self {
            Venue::Live(v) => {
                let spec = autoarb_venues::Bracket {
                    client_id: b.client_id.clone(),
                    symbol: b.symbol.clone(),
                    side: side(b.side),
                    qty: b.qty,
                    up: b.up,
                    down: b.down,
                };
                v.place_bracket(&spec).await
            }
            Venue::Sim(v) => v.place_bracket(b),
        }
    }

    pub async fn cancel_bracket(&self, symbol: &str, client_id: &str) -> Result<()> {
        match self {
            Venue::Live(v) => v.cancel_bracket(symbol, client_id).await,
            Venue::Sim(v) => v.cancel_bracket(client_id),
        }
    }

    /// Open brackets whose id starts with `prefix`: (symbol, client id).
    /// Gate and MEXC give their triggers no id of ours: there every open
    /// reduce-only trigger is listed, as "#<trigger id>".
    pub async fn brackets(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        match self {
            Venue::Live(v) => v.brackets(prefix).await,
            Venue::Sim(v) if v.is_down() => anyhow::bail!("{} does not answer", v.name()),
            Venue::Sim(v) => Ok(v.brackets(prefix)),
        }
    }

    pub async fn positions(&self) -> Result<Vec<VenuePosition>> {
        match self {
            Venue::Live(v) => Ok(v
                .positions()
                .await?
                .into_iter()
                .map(|p| VenuePosition {
                    exchange: v.name().to_string(),
                    symbol: p.symbol,
                    qty: p.qty,
                    entry_px: p.entry_px,
                    mark_px: p.mark_px,
                    liq_px: p.liq_px,
                    upnl: p.upnl,
                })
                .collect()),
            Venue::Sim(v) if v.is_down() => anyhow::bail!("{} does not answer", v.name()),
            Venue::Sim(v) => Ok(v.positions()),
        }
    }

    pub async fn balance(&self) -> Result<Balance> {
        match self {
            Venue::Live(v) => {
                let b = v.balance().await?;
                Ok(Balance {
                    exchange: v.name().to_string(),
                    wallet: b.wallet,
                    equity: b.equity,
                    available: b.available,
                    upnl: b.upnl,
                    spot_free: b.spot_free,
                })
            }
            Venue::Sim(v) if v.is_down() => anyhow::bail!("{} does not answer", v.name()),
            Venue::Sim(v) => Ok(v.balance()),
        }
    }

    /// The best bid of a spot market: what coins held there sell for.
    pub async fn spot_bid(&self, symbol: &str) -> Result<f64> {
        match self {
            Venue::Live(v) => v.spot_bid(symbol).await,
            Venue::Sim(v) if v.is_down() => anyhow::bail!("{} does not answer", v.name()),
            Venue::Sim(v) => v.spot_bid(symbol),
        }
    }

    pub async fn perms(&self) -> Result<Perms> {
        match self {
            Venue::Live(v) => {
                let p = v.perms().await?;
                Ok(Perms { read: true, trade: p.trade, spot: p.spot, withdraw: p.withdraw, ip_bound: p.ip_bound, expires_ms: p.expires_ms })
            }
            Venue::Sim(_) => Ok(Perms { read: true, trade: true, spot: true, withdraw: false, ip_bound: true, expires_ms: 0 }),
        }
    }

    /// Keeps the venue's private order stream up (order states arrive
    /// there first); never returns. Nothing to do for a simulator.
    pub async fn run_stream(&self) {
        match self {
            Venue::Live(v) => v.run_stream(&autoarb_venues::Stderr).await,
            Venue::Sim(_) => std::future::pending().await,
        }
    }
}

/// The configured venues by exchange name.
pub type Venues = Arc<HashMap<String, Arc<Venue>>>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crate_states_map_to_the_protocol() {
        let d = done(autoarb_venues::Done::unknown("x".into()));
        assert_eq!((d.status, d.venue_order_id.as_str()), (Status::Unknown, "x"));
        assert_eq!(done(autoarb_venues::Done::rejected("no")).status, Status::Rejected);
        assert_eq!(side(Side::Sell), autoarb_venues::Side::Sell);
        let r = Rules { step: 0.1, min_qty: 0.2, min_notional: 5.0, tick: 0.01 };
        assert!((r.floor(1.2999999) - 1.2).abs() < 1e-12);
        assert!(!r.tradable(0.1, 100.0));
        assert!(!r.tradable(0.3, 10.0));
        assert!(r.tradable(0.3, 20.0));
        assert_eq!(fmt_step(0.0035004, 0.000001, true), "0.003501");
        assert_eq!(parse_iso_ms("2020-12-08T09:08:57.715Z"), Some(1_607_418_537_715));
    }
}
