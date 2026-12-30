//! The auto-arbitrage protocol: commands our server sends to the client's
//! bot and events the bot sends back. JSON text frames over one WebSocket;
//! every message is an object with a `type` field.
//!
//! Units everywhere:
//! - quantities are in the venue's base units (coins, not contracts): the bot
//!   converts to contracts where the venue counts them;
//! - prices are per base unit in the quote (USDT);
//! - times are unix milliseconds; `deadline_ms` is on the server's clock;
//! - legs of a position are 0 and 1, the same in every command;
//! - a symbol is the venue's own name of a perpetual (BTCUSDT on Bybit,
//!   BTC-USDT-SWAP on OKX) or, with the `spot:` prefix, of its spot market
//!   against USDT (`spot:BTCUSDT`, `spot:BTC-USDT`). A spot leg holds the
//!   coin itself: it only buys (no borrowing), has no leverage and no venue
//!   stop, and is sold to close.

use serde::{Deserialize, Serialize};

/// Protocol version; the bot sends it in [`Hello`], the server refuses a
/// version it does not speak.
pub const VERSION: u32 = 2;

/// Prefix of spot symbols; other symbols are perpetuals.
pub const SPOT_PREFIX: &str = "spot:";

/// Whether `symbol` names a spot market.
pub fn is_spot(symbol: &str) -> bool {
    symbol.starts_with(SPOT_PREFIX)
}

/// WebSocket close codes the server uses; the bot reacts to each.
/// Another connection with the same key took over: the bot alerts and
/// waits a minute before trying again (two bots on one account).
pub const CLOSE_REPLACED: u16 = 4001;
/// The bot's protocol or version is too old: it alerts and retries rarely.
pub const CLOSE_UPGRADE: u16 = 4002;
/// The key is unknown, the tariff does not include auto-arbitrage, or it
/// has ended: the bot alerts and retries rarely.
pub const CLOSE_DENIED: u16 = 4003;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn opposite(self) -> Side {
        match self {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        }
    }

    /// +1 for a buy, -1 for a sell.
    pub fn sign(self) -> f64 {
        match self {
            Side::Buy => 1.0,
            Side::Sell => -1.0,
        }
    }
}

// ---------------------------------------------------------------- server → bot

/// Everything the server sends.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    /// The answer to [`Hello`]: the server's clock and the last event `seq`
    /// it has stored; the bot resends the events after it.
    Welcome(Welcome),
    Open(Open),
    Close(Close),
    Order(Order),
    SetStops(SetStops),
    /// Stops a running close plan: no more retries, nothing is unwound.
    Cancel {
        plan: u64,
    },
    /// No new opens until [`Command::Resume`]; closes still run.
    Halt {
        reason: String,
    },
    Resume,
    /// The server stored every event up to `seq`; the bot may forget them.
    Ack {
        seq: u64,
    },
    /// The answer to [`Event::Ping`].
    Pong {
        bot_ms: i64,
        server_ms: i64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Welcome {
    pub server_ms: i64,
    /// The last event seq the server has; 0 = none.
    pub resume_from: u64,
    /// The account the bot is logged in as (for the bot's log and page).
    #[serde(default)]
    pub account: String,
}

/// How the two legs of an open are sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpenMode {
    /// Leg `first` first; the other only for what it filled.
    Sequential,
    /// Both legs at once; the one that filled less is retried, the excess of
    /// the other is unwound.
    Parallel,
}

/// One leg of an open.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Leg {
    pub exchange: String,
    /// The venue's own symbol; `spot:…` for its spot market.
    pub symbol: String,
    /// A spot leg buys.
    pub side: Side,
    /// Base units; the bot rounds down to the venue's lot. A spot buy pays
    /// its fee in the coin on most venues: the leg holds a little less, and
    /// the other leg is matched to what it holds.
    pub qty: f64,
    /// IOC limit: the worst price the leg may fill at.
    pub limit: f64,
    /// Emergency exits on the venue; None = none. Perpetuals only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<Bracket>,
    /// Leverage set on the symbol before the first order (once per symbol);
    /// perpetuals only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leverage: Option<f64>,
}

/// Opens a hedged position: the whole plan in one message.
///
/// The hedge ratio is `legs[1].qty / legs[0].qty` (venues may count one
/// coin in different units, e.g. 1000PEPE vs PEPE). Whatever the first leg
/// fills, the other is sized by that ratio, retried with IOC at its limit every
/// `retry_every_ms` until it matches or `hedge_window_ms` has passed; then
/// any unmatched part is closed with a reduce-only market order. Stops are
/// placed on what is held at the end.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Open {
    /// Unique per account, never reused.
    pub plan: u64,
    /// The position this opens; it must not exist in the bot yet.
    pub pos: u64,
    /// Not started after this (server clock).
    pub deadline_ms: i64,
    pub mode: OpenMode,
    pub legs: [Leg; 2],
    /// Sequential: the leg sent first (0 or 1), the other hedges it.
    #[serde(default)]
    pub first: u8,
    /// Sequential: the hedge's limit comes from what the first leg paid,
    /// this far apart (%), instead of its own `limit`: a hedging sell no
    /// lower than the first leg's average × (1 + gap), a buy no higher than
    /// it ÷ (1 + gap), in the hedge's units. None = its `limit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hedge_gap_pct: Option<f64>,
    pub hedge_window_ms: u64,
    pub retry_every_ms: u64,
    /// Strategy label, for the journal and the page.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub strategy: String,
}

/// One leg of a close. The exchange, symbol and side come from the
/// position the bot holds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CloseLeg {
    pub leg: u8,
    /// Base units; None = all the bot holds on the leg.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qty: Option<f64>,
    /// IOC limit; None = market.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<f64>,
}

/// Closes legs of a position with reduce-only orders, each leg on its own:
/// IOC at its limit every `retry_every_ms` until done, `window_ms` passed or
/// a [`Command::Cancel`]; then, if `market_after`, a market order for the
/// rest. The leg's stop is re-placed for what is left (or removed).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Close {
    pub plan: u64,
    pub pos: u64,
    pub deadline_ms: i64,
    pub legs: Vec<CloseLeg>,
    pub window_ms: u64,
    pub retry_every_ms: u64,
    #[serde(default)]
    pub market_after: bool,
    /// Why (take_profit, stop, max_hold, delisting, …), for the journal.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
}

/// A single order, for repairs (closing an orphan, evening out a leg).
/// With `pos` and `leg` the fill counts toward that leg.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Order {
    pub plan: u64,
    pub deadline_ms: i64,
    pub exchange: String,
    pub symbol: String,
    pub side: Side,
    pub qty: f64,
    /// IOC limit; None = market.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<f64>,
    pub reduce_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pos: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leg: Option<u8>,
}

/// Emergency exits of a leg: reduce-only market orders on the venue that
/// close what the leg holds when the mark price rises to `up` or falls to
/// `down`. Give both legs of a hedge the same prices: a move that fires one
/// leg's exit fires the other's too, and no leg is left alone. For a long
/// leg `down` is the stop and `up` the take-profit, for a short one the
/// other way round.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Bracket {
    pub up: f64,
    pub down: f64,
}

impl Bracket {
    /// Both prices positive and `down` below `up`.
    pub fn valid(&self) -> bool {
        self.down > 0.0 && self.up > self.down && self.up.is_finite()
    }
}

/// Replaces the emergency stops of a position (None removes a leg's stop).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SetStops {
    pub plan: u64,
    pub pos: u64,
    pub stops: [Option<Bracket>; 2],
}

// ---------------------------------------------------------------- bot → server

/// Every event the bot sends. `seq` > 0 marks a journaled event: the bot
/// keeps it on disk until an [`Command::Ack`] covers it and resends it after
/// a reconnect, so the server sees each one at least once and must
/// deduplicate by seq. `seq` = 0: not journaled (pings, snapshots).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub seq: u64,
    pub ts_ms: i64,
    #[serde(flatten)]
    pub event: Event,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    Hello(Hello),
    Ping {
        bot_ms: i64,
    },
    /// The plan passed the bot's checks and runs now.
    Accepted {
        plan: u64,
    },
    Rejected {
        plan: u64,
        reason: Reject,
        detail: String,
    },
    /// The final state of one order.
    Order(OrderReport),
    /// A plan has finished.
    Done(PlanDone),
    /// A leg went flat on the venue while the bot held it (stop, liquidation,
    /// someone closed it by hand). The bot closes the other leg at market.
    LegLost {
        pos: u64,
        leg: u8,
        held: f64,
        venue_qty: f64,
    },
    Snapshot(Snapshot),
    Alert(Alert),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Hello {
    pub proto: u32,
    pub bot_version: String,
    /// The bot's journal: a random id made when the journal is created.
    /// Seqs count within one journal; a new id (the client wiped the data
    /// directory) starts again from 1, so the server keys seqs by
    /// (account, journal) and answers resume_from = 0 for a journal it has
    /// not seen.
    pub journal: String,
    /// The bot's last journaled seq.
    pub last_seq: u64,
    pub exchanges: Vec<ExchangeState>,
    pub limits: Limits,
    /// Clock offsets the bot measured at start.
    #[serde(default)]
    pub clock: Clocks,
}

/// How far the clocks around the bot are from its own (ms; + = ahead of
/// the bot). The bot works on these offsets, never on its own clock: venue
/// requests are signed with the venue's time, deadlines are read on the
/// server's.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Clocks {
    /// Server clock − bot clock; 0 until the first pong.
    pub server_offset_ms: i64,
    /// Shortest recent ping round trip to the server; 0 = not measured.
    pub rtt_ms: i64,
    pub venues: Vec<VenueClock>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct VenueClock {
    pub exchange: String,
    /// Venue clock − bot clock.
    pub skew_ms: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExchangeState {
    pub exchange: String,
    /// Keys loaded, permissions read, no withdrawal right.
    pub ready: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(default)]
    pub perms: Perms,
}

/// What the venue reports for the API key.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Perms {
    pub read: bool,
    /// Perpetuals.
    pub trade: bool,
    /// Spot markets.
    #[serde(default)]
    pub spot: bool,
    pub withdraw: bool,
    /// The key is bound to IP addresses (keys without it expire on some
    /// venues, Bybit after ~3 months).
    pub ip_bound: bool,
    /// When the key expires (ms); 0 = never or not reported.
    #[serde(default)]
    pub expires_ms: i64,
}

/// The client's own limits; the bot refuses commands past them, the server
/// should not send such.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Limits {
    /// Per leg, quote.
    pub max_leg_usdt: f64,
    /// Sum of open legs' notionals, quote.
    pub max_total_usdt: f64,
    pub max_positions: u32,
    pub max_leverage: f64,
    /// Equity drop since the UTC day start that halts opens, quote; 0 = off.
    pub daily_loss_usdt: f64,
    /// Exchanges the bot may trade.
    pub exchanges: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reject {
    /// Past `deadline_ms`.
    Expired,
    /// Paused by the client or halted.
    Paused,
    /// Over one of the client's [`Limits`].
    Limit,
    /// The exchange is not configured or not ready.
    Exchange,
    /// The plan id was seen already, or the position exists.
    Duplicate,
    /// The position (or its symbol on that exchange) is busy with another plan.
    Busy,
    /// No such position.
    Unknown,
    /// Malformed: zero size, below the venue's minimum, unknown symbol, …
    Invalid,
    /// The bot is starting: no clock sync with the server yet, or venue
    /// positions and balances not read yet. Opens only; retry in a second.
    NotReady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Purpose {
    /// A leg's first order in an open.
    Entry,
    /// Retries that bring the lagging leg up to the other.
    Hedge,
    /// Closes the part of a leg the other did not match.
    Unwind,
    Exit,
    /// The bot closes the other leg after a [`Event::LegLost`].
    Rescue,
    /// A [`Command::Order`].
    Repair,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Filled,
    /// Part traded, the rest was cancelled (IOC).
    Partial,
    /// Nothing traded.
    Cancelled,
    /// The venue refused the order (or it never left: see `error`).
    Rejected,
    /// No final state known (lost connection); the bot looks it up later.
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OrderReport {
    pub plan: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pos: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leg: Option<u8>,
    pub purpose: Purpose,
    /// Our id on the venue (orderLinkId, clOrdId).
    pub client_id: String,
    pub exchange: String,
    pub symbol: String,
    pub side: Side,
    /// Requested, base units after lot rounding.
    pub qty: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<f64>,
    pub reduce_only: bool,
    pub status: Status,
    pub filled: f64,
    /// Average fill price; 0 when nothing filled.
    pub avg_px: f64,
    /// Quote; positive = paid.
    pub fee: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub venue_order_id: String,
    pub sent_ms: i64,
    pub done_ms: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// Open: both legs hold matching quantities.
    Opened,
    /// Open: the first leg filled nothing; no position.
    NotFilled,
    /// Open: the hedge failed, the first leg was closed; no position.
    Unwound,
    /// The legs do not match and the bot could not fix it: the server must.
    Unbalanced,
    /// Close: every leg asked for is closed.
    Closed,
    /// Close: window over or cancelled with something left.
    Partial,
    /// Order / set_stops ran.
    Ran,
    /// An exception stopped the plan (see detail).
    Failed,
}

/// What a leg holds now.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LegState {
    pub leg: u8,
    pub exchange: String,
    pub symbol: String,
    /// The side the leg was opened with.
    pub side: Side,
    /// Base units held, ≥ 0.
    pub held: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<Bracket>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanDone {
    pub plan: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pos: Option<u64>,
    pub outcome: Outcome,
    /// The position's legs after the plan (empty when it is gone).
    pub legs: Vec<LegState>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Balance {
    pub exchange: String,
    /// USDT wallet balance (the futures wallet where spot is apart).
    pub wallet: f64,
    pub equity: f64,
    /// Free USDT for perpetual margin (and for spot on a unified account).
    pub available: f64,
    pub upnl: f64,
    /// Free USDT of a separate spot wallet (KuCoin, MEXC, Gate, BingX): what
    /// spot buys can pay. None on a unified account (Bybit, OKX), where
    /// `available` pays for both.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spot_free: Option<f64>,
}

/// A position as the venue reports it; for a spot market, the coins held
/// (the client's own included).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct VenuePosition {
    pub exchange: String,
    pub symbol: String,
    /// Base units, signed: + long, - short.
    pub qty: f64,
    pub entry_px: f64,
    pub mark_px: f64,
    /// 0 = none reported.
    pub liq_px: f64,
    pub upnl: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BotPosition {
    pub pos: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub strategy: String,
    pub legs: Vec<LegState>,
    /// A plan runs on it now.
    pub busy: bool,
}

/// The bot's view every few seconds: venue balances and positions next to
/// its own book, for the server's reconciliation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    pub balances: Vec<Balance>,
    pub venue_positions: Vec<VenuePosition>,
    pub positions: Vec<BotPosition>,
    pub paused: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub halted: String,
    /// Venues that did not answer this round.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale: Vec<String>,
    #[serde(default)]
    pub clock: Clocks,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Info,
    Warn,
    Critical,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Alert {
    pub level: Level,
    /// Stable code: naked_leg, leg_lost, no_balance, key_rejected, link_down,
    /// daily_loss, plan_interrupted, venue_down, …
    pub code: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pos: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_open_reads_from_the_documented_json() {
        let j = r#"{"type":"open","plan":17,"pos":5,"deadline_ms":1765300000000,"mode":"sequential",
            "legs":[{"exchange":"okx","symbol":"ZETA-USDT-SWAP","side":"buy","qty":1000,"limit":0.2513,"stop":{"up":0.272,"down":0.236},"leverage":3},
                    {"exchange":"bybit","symbol":"ZETAUSDT","side":"sell","qty":1000,"limit":0.2561,"stop":{"up":0.272,"down":0.236}}],
            "hedge_window_ms":5000,"retry_every_ms":300,"strategy":"cross"}"#;
        let c: Command = serde_json::from_str(j).unwrap();
        let Command::Open(o) = &c else { panic!("{c:?}") };
        assert_eq!(o.legs[1].side, Side::Sell);
        assert_eq!(o.legs[0].leverage, Some(3.0));
        assert_eq!(o.legs[1].leverage, None);
        let back: Command = serde_json::from_str(&serde_json::to_string(&c).unwrap()).unwrap();
        assert_eq!(back, c);
    }

    #[test]
    fn a_spot_perp_open_reads() {
        let j = r#"{"type":"open","plan":21,"pos":6,"deadline_ms":0,"mode":"sequential",
            "legs":[{"exchange":"gate","symbol":"spot:ZETA_USDT","side":"buy","qty":1000,"limit":0.2513},
                    {"exchange":"gate","symbol":"ZETA_USDT","side":"sell","qty":1000,"limit":0.2561,"stop":{"up":0.30,"down":0.20},"leverage":2}],
            "hedge_window_ms":5000,"retry_every_ms":300,"strategy":"spot-perp"}"#;
        let Command::Open(o) = serde_json::from_str::<Command>(j).unwrap() else { panic!() };
        assert!(is_spot(&o.legs[0].symbol) && !is_spot(&o.legs[1].symbol));
        assert_eq!((o.legs[0].stop, o.legs[0].leverage), (None, None));
        let b: Balance = serde_json::from_str(r#"{"exchange":"bybit","wallet":1,"equity":1,"available":1,"upnl":0}"#).unwrap();
        assert_eq!(b.spot_free, None);
    }

    #[test]
    fn an_envelope_is_flat() {
        let e = Envelope { seq: 3, ts_ms: 1, event: Event::Accepted { plan: 9 } };
        assert_eq!(serde_json::to_string(&e).unwrap(), r#"{"seq":3,"ts_ms":1,"type":"accepted","plan":9}"#);
        let back: Envelope = serde_json::from_str(r#"{"type":"accepted","plan":9,"seq":3,"ts_ms":1}"#).unwrap();
        assert_eq!(back, e);
    }

    #[test]
    fn small_commands_read() {
        assert_eq!(serde_json::from_str::<Command>(r#"{"type":"ack","seq":42}"#).unwrap(), Command::Ack { seq: 42 });
        assert_eq!(serde_json::from_str::<Command>(r#"{"type":"resume"}"#).unwrap(), Command::Resume);
        let c: Command = serde_json::from_str(r#"{"type":"close","plan":18,"pos":5,"deadline_ms":0,"legs":[{"leg":0},{"leg":1,"limit":0.25}],"window_ms":3000,"retry_every_ms":300}"#).unwrap();
        let Command::Close(c) = c else { panic!() };
        assert!(!c.market_after);
        assert_eq!(c.legs[1].limit, Some(0.25));
    }
}
