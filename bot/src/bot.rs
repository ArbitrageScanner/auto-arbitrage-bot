//! The bot: takes the server's commands, checks them against the client's
//! limits and runs them as plans on the venues. It makes no market
//! decisions; every rule here is mechanical:
//! - an open sends leg 0 (or both legs), brings the lagging leg up with IOC
//!   retries at the server's limit until the hedge window ends, then closes
//!   whatever is unmatched at market, then places the emergency stops;
//! - a close reduces legs with IOC retries at the server's limit, then at
//!   market if asked;
//! - when a leg goes flat on the venue by itself (stop, liquidation), the
//!   other leg is closed at market.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use anyhow::Result;
use autoarb_proto::{
    Alert, Balance, Clocks, Close, Command, Event, Level, Limits, Open, OpenMode, Order, OrderReport, Outcome, PlanDone, Purpose, Reject,
    SetStops, Snapshot, Status, VenueClock, VenuePosition, is_spot,
};
use futures_util::future::join_all;

use crate::clock;
use crate::journal::Journal;
use crate::state::{Leg, Pending, Pos, State, Store};
use crate::venue::{BracketSpec, Done, OrderSpec, Rules, Venue, Venues, now_ms};

mod adopt;
pub use adopt::{Adopt, AdoptLeg};

const EPS: f64 = 1e-12;

pub struct Bot {
    pub venues: Venues,
    pub limits: Limits,
    store: Store,
    state: Mutex<State>,
    pub journal: Journal,
    /// A pong has fixed the server's clock (set by the link).
    synced: AtomicBool,
    /// The first monitor round has read every venue.
    ticked: AtomicBool,
    /// Venue positions by exchange → symbol (signed qty), last round.
    venue_pos: Mutex<HashMap<String, HashMap<String, f64>>>,
    /// Foreign positions already reported.
    foreign_seen: Mutex<HashSet<(String, String)>>,
    /// Venues that did not answer the last monitor round.
    stale: Mutex<HashSet<String>>,
    /// Legs whose stop could not be placed (alerted once, retried each round).
    stop_failed: Mutex<HashSet<(u64, usize)>>,
    /// Legs whose stop lies past the liquidation price (alerted once).
    liq_alerted: Mutex<HashSet<(u64, usize)>>,
    cancels: Mutex<HashMap<u64, Arc<AtomicBool>>>,
    /// Consecutive monitor rounds a leg was seen flat on its venue.
    strikes: Mutex<HashMap<(u64, u8), u32>>,
    /// Consecutive monitor rounds the capital was past the daily loss limit:
    /// one round can catch a spot buy between its balance and coin reads.
    loss_strikes: AtomicU32,
    balances: Mutex<HashMap<String, Balance>>,
    running: AtomicUsize,
    local_ids: AtomicU32,
    /// The link to our server is up (set by the link), and as whom.
    pub link_up: AtomicBool,
    pub link_account: Mutex<String>,
}

/// Base-36 for short client ids.
fn b36(mut n: u64) -> String {
    const D: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut s = Vec::new();
    loop {
        s.push(D[(n % 36) as usize]);
        n /= 36;
        if n == 0 {
            break;
        }
    }
    s.reverse();
    String::from_utf8(s).unwrap()
}

/// Order ids within one plan.
struct Run {
    /// "aa" for the server's plans, "ab" for the bot's own (rescue, close-all).
    prefix: &'static str,
    plan: u64,
    n: AtomicU32,
    cancel: Arc<AtomicBool>,
}

impl Run {
    /// Letters and digits only (OKX), ≤ 32 chars.
    fn next_id(&self) -> String {
        format!("{}{}o{}", self.prefix, b36(self.plan), self.n.fetch_add(1, Ordering::Relaxed))
    }

    fn stop_id(&self, leg: usize) -> String {
        format!("{}{}s{leg}", self.prefix, b36(self.plan))
    }

    fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }
}

type Refusal = (Reject, String);

fn refuse<T>(r: Reject, detail: impl Into<String>) -> Result<T, Refusal> {
    Err((r, detail.into()))
}

impl Bot {
    pub fn new(venues: Venues, limits: Limits, store: Store, journal: Journal) -> Result<Arc<Bot>> {
        let mut state = store.load()?;
        // Plans a restart cut short: their positions are free again, the
        // server decides what to do with them.
        let cut: Vec<u64> = state.positions.values().filter(|p| p.busy).map(|p| p.pos).collect();
        for p in state.positions.values_mut() {
            p.busy = false;
        }
        for p in state.pending.values_mut() {
            p.live = false;
        }
        store.save(&state)?;
        let bot = Arc::new(Bot {
            venues,
            limits,
            store,
            state: Mutex::new(state),
            journal,
            synced: AtomicBool::new(false),
            ticked: AtomicBool::new(false),
            venue_pos: Mutex::default(),
            foreign_seen: Mutex::default(),
            stale: Mutex::default(),
            stop_failed: Mutex::default(),
            liq_alerted: Mutex::default(),
            cancels: Mutex::default(),
            strikes: Mutex::default(),
            loss_strikes: AtomicU32::new(0),
            balances: Mutex::default(),
            running: AtomicUsize::new(0),
            local_ids: AtomicU32::new(0),
            link_up: AtomicBool::new(false),
            link_account: Mutex::default(),
        });
        for pos in cut {
            bot.alert(Level::Critical, "plan_interrupted", format!("a restart cut a plan on position {pos}"), Some(pos));
        }
        Ok(bot)
    }

    /// The link measured the server's clock.
    pub fn mark_synced(&self) {
        self.synced.store(true, Ordering::Relaxed);
    }

    /// Opens are taken only when the server's clock is known and the
    /// venues' positions and balances have been read once.
    pub fn ready(&self) -> bool {
        self.synced.load(Ordering::Relaxed) && self.ticked.load(Ordering::Relaxed)
    }

    /// For runs without the server (tests, the plan command).
    pub fn assume_ready(&self) {
        self.synced.store(true, Ordering::Relaxed);
        self.ticked.store(true, Ordering::Relaxed);
    }

    /// The clocks around the bot, for hello and snapshots.
    pub fn clocks(&self) -> Clocks {
        let mut venues: Vec<VenueClock> = self.venues.iter().map(|(n, v)| VenueClock { exchange: n.clone(), skew_ms: v.skew() }).collect();
        venues.sort_by(|a, b| a.exchange.cmp(&b.exchange));
        Clocks { server_offset_ms: if clock::synced() { clock::offset() } else { 0 }, rtt_ms: clock::rtt(), venues }
    }

    fn save(&self, s: &State) {
        if let Err(e) = self.store.save(s) {
            eprintln!("state save failed: {e:#}");
        }
    }

    pub fn alert(&self, level: Level, code: &str, text: String, pos: Option<u64>) {
        self.journal.push(Event::Alert(Alert { level, code: code.into(), text, pos }));
    }

    pub fn running(&self) -> usize {
        self.running.load(Ordering::Relaxed)
    }

    pub fn positions(&self) -> Vec<Pos> {
        self.state.lock().unwrap().positions.values().cloned().collect()
    }

    pub fn set_paused(&self, paused: bool) {
        self.pause(paused);
    }

    fn venue(&self, exchange: &str) -> Option<Arc<Venue>> {
        self.venues.get(exchange).cloned()
    }

    fn rules(&self, exchange: &str, symbol: &str) -> Option<Rules> {
        self.venue(exchange)?.rules(symbol)
    }

    /// Takes one command from the server. Plans run on their own tasks.
    pub fn handle(self: &Arc<Self>, cmd: Command) {
        match cmd {
            Command::Open(o) => {
                let plan = o.plan;
                match self.accept_open(&o) {
                    Ok(()) => self.spawn(plan, Some(o.pos), |bot, run| async move { bot.open(&o, &run).await }),
                    Err((reason, detail)) => self.reject(plan, reason, detail),
                }
            }
            Command::Close(c) => {
                let plan = c.plan;
                match self.accept_close(&c) {
                    Ok(()) => self.spawn(plan, Some(c.pos), |bot, run| async move { bot.close(&c, &run).await }),
                    Err((reason, detail)) => self.reject(plan, reason, detail),
                }
            }
            Command::Order(o) => {
                let plan = o.plan;
                match self.accept_order(&o) {
                    Ok(()) => self.spawn(plan, o.pos, |bot, run| async move { bot.repair(&o, &run).await }),
                    Err((reason, detail)) => self.reject(plan, reason, detail),
                }
            }
            Command::SetStops(s) => {
                let plan = s.plan;
                match self.accept_stops(&s) {
                    Ok(()) => self.spawn(plan, Some(s.pos), |bot, run| async move { bot.set_stops(&s, &run).await }),
                    Err((reason, detail)) => self.reject(plan, reason, detail),
                }
            }
            Command::Cancel { plan } => {
                if let Some(f) = self.cancels.lock().unwrap().get(&plan) {
                    f.store(true, Ordering::Relaxed);
                }
            }
            Command::Halt { reason } => {
                let mut s = self.state.lock().unwrap();
                s.server_halt = if reason.is_empty() { "no reason".into() } else { reason.clone() };
                self.save(&s);
                drop(s);
                self.alert(Level::Warn, "halted", format!("the server halted new opens: {reason}"), None);
            }
            Command::Resume => {
                let mut s = self.state.lock().unwrap();
                let was = !s.server_halt.is_empty();
                s.server_halt.clear();
                self.save(&s);
                drop(s);
                if was {
                    self.alert(Level::Info, "resumed", "the server resumed new opens".into(), None);
                }
            }
            // The link handles these.
            Command::Welcome(_) | Command::Ack { .. } | Command::Pong { .. } => {}
        }
    }

    fn reject(&self, plan: u64, reason: Reject, detail: String) {
        self.journal.push(Event::Rejected { plan, reason, detail });
    }

    fn spawn<F, Fut>(self: &Arc<Self>, plan: u64, pos: Option<u64>, f: F)
    where
        F: FnOnce(Arc<Bot>, Arc<Run>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = (Outcome, String)> + Send + 'static,
    {
        let cancel = Arc::new(AtomicBool::new(false));
        self.cancels.lock().unwrap().insert(plan, cancel.clone());
        self.running.fetch_add(1, Ordering::Relaxed);
        self.journal.push(Event::Accepted { plan });
        let bot = self.clone();
        let run = Arc::new(Run { prefix: "aa", plan, n: AtomicU32::new(0), cancel });
        tokio::spawn(async move {
            let (outcome, detail) = f(bot.clone(), run).await;
            bot.finish(plan, pos, outcome, detail);
            bot.cancels.lock().unwrap().remove(&plan);
            bot.running.fetch_sub(1, Ordering::Relaxed);
        });
    }

    /// Frees the position, drops it once flat, reports the plan's end.
    fn finish(&self, plan: u64, pos: Option<u64>, outcome: Outcome, detail: String) {
        let legs = {
            let mut s = self.state.lock().unwrap();
            // An order with no known final state may still have filled: keep
            // the position until the monitor has looked it up.
            let unresolved = pos.is_some_and(|id| s.pending.values().any(|x| x.pos == Some(id)));
            let legs = match pos.and_then(|p| s.positions.get_mut(&p)) {
                Some(p) => {
                    p.busy = false;
                    let legs = p.leg_states();
                    if p.flat() && !unresolved {
                        let id = p.pos;
                        s.positions.remove(&id);
                        Vec::new()
                    } else {
                        legs
                    }
                }
                None => Vec::new(),
            };
            self.save(&s);
            legs
        };
        self.journal.push(Event::Done(PlanDone { plan, pos, outcome, legs, detail }));
    }

    // ------------------------------------------------------------ checks

    fn deadline(&self, deadline_ms: i64) -> Result<(), Refusal> {
        let now = clock::server_now().unwrap_or_else(now_ms);
        if deadline_ms > 0 && now > deadline_ms {
            return refuse(Reject::Expired, format!("{} ms past the deadline", now - deadline_ms));
        }
        Ok(())
    }

    fn exchange(&self, exchange: &str) -> Result<(), Refusal> {
        if !self.limits.exchanges.iter().any(|e| e == exchange) {
            return refuse(Reject::Exchange, format!("{exchange} is not allowed by the client"));
        }
        if !self.venues.contains_key(exchange) {
            return refuse(Reject::Exchange, format!("{exchange} is not connected"));
        }
        Ok(())
    }

    /// Checks an open and, under the same lock, books its position (busy).
    fn accept_open(&self, o: &Open) -> Result<(), Refusal> {
        let mut s = self.state.lock().unwrap();
        if s.seen(o.plan) {
            return refuse(Reject::Duplicate, "plan seen already");
        }
        s.mark_seen(o.plan);
        let r = self.check_open(&s, o);
        if r.is_ok() {
            let legs = o.legs.clone().map(|l| Leg {
                exchange: l.exchange,
                symbol: l.symbol,
                side: l.side,
                held: 0.0,
                cost: 0.0,
                stop: l.stop,
                stop_client: String::new(),
            });
            s.positions.insert(o.pos, Pos { pos: o.pos, strategy: o.strategy.clone(), legs, opened_ms: now_ms(), busy: true });
        }
        self.save(&s);
        r
    }

    fn check_open(&self, s: &State, o: &Open) -> Result<(), Refusal> {
        if !self.ready() {
            return refuse(Reject::NotReady, "starting: waiting for the server clock and the first read of the venues");
        }
        let halted = s.halted();
        if !halted.is_empty() {
            return refuse(Reject::Paused, halted);
        }
        self.deadline(o.deadline_ms)?;
        if s.positions.contains_key(&o.pos) {
            return refuse(Reject::Duplicate, format!("position {} exists", o.pos));
        }
        let [a, b] = &o.legs;
        if a.side == b.side {
            return refuse(Reject::Invalid, "both legs on the same side");
        }
        if o.first > 1 || o.hedge_gap_pct.is_some_and(|g| !(g.is_finite() && g > -50.0)) {
            return refuse(Reject::Invalid, "first must be 0 or 1, hedge_gap_pct a sane percentage");
        }
        if a.exchange == b.exchange && a.symbol == b.symbol {
            return refuse(Reject::Invalid, "both legs on one symbol");
        }
        let mut notional = 0.0;
        let mut need: HashMap<(&str, bool), f64> = HashMap::new();
        for l in &o.legs {
            self.exchange(&l.exchange)?;
            if self.stale.lock().unwrap().contains(&l.exchange) {
                return refuse(Reject::Exchange, format!("{} did not answer the last read", l.exchange));
            }
            if !(l.qty > 0.0 && l.limit > 0.0 && l.qty.is_finite() && l.limit.is_finite()) {
                return refuse(Reject::Invalid, format!("{} {}: qty {} limit {}", l.exchange, l.symbol, l.qty, l.limit));
            }
            if let Some(b) = l.stop
                && !b.valid()
            {
                return refuse(Reject::Invalid, format!("{} {}: stop {b:?} needs 0 < down < up", l.exchange, l.symbol));
            }
            let spot = is_spot(&l.symbol);
            if spot && l.side == autoarb_proto::Side::Sell {
                return refuse(Reject::Invalid, format!("{} {}: a spot leg buys (no borrowing)", l.exchange, l.symbol));
            }
            if spot && l.stop.is_some() {
                return refuse(Reject::Invalid, format!("{} {}: no venue stop on a spot leg", l.exchange, l.symbol));
            }
            if let Some(p) = s.holder(&l.exchange, &l.symbol) {
                return refuse(Reject::Busy, format!("{} {} is held by position {p}", l.exchange, l.symbol));
            }
            // A position the bot did not open (the client's own, or one left
            // from a lost data directory): one-way venues would net into it.
            // Coins are not netted: the bot sells only what it bought.
            if !spot
                && let Some(q) = self.venue_pos.lock().unwrap().get(&l.exchange).and_then(|m| m.get(&l.symbol)).copied()
                && q != 0.0
            {
                return refuse(Reject::Busy, format!("{} {} has a position of {q} the bot did not open", l.exchange, l.symbol));
            }
            let lev = if spot { 1.0 } else { l.leverage.unwrap_or(1.0) };
            if self.limits.max_leverage > 0.0 && lev > self.limits.max_leverage {
                return refuse(Reject::Limit, format!("leverage {lev} over {}", self.limits.max_leverage));
            }
            let n = l.qty * l.limit;
            if self.limits.max_leg_usdt > 0.0 && n > self.limits.max_leg_usdt * 1.001 {
                return refuse(Reject::Limit, format!("{} leg {n:.2} over {}", l.exchange, self.limits.max_leg_usdt));
            }
            // A spot buy pays in full, from the spot wallet where it is apart.
            let apart = spot && self.balances.lock().unwrap().get(&l.exchange).is_some_and(|b| b.spot_free.is_some());
            *need.entry((l.exchange.as_str(), apart)).or_insert(0.0) += n / lev.max(1.0);
            notional += n;
        }
        // Both legs on one venue share its wallet.
        for ((exchange, apart), want) in need {
            let Some(b) = self.balances.lock().unwrap().get(exchange).cloned() else { continue };
            let (free, wallet) = if apart { (b.spot_free.unwrap_or(0.0), "spot USDT") } else { (b.available, "available") };
            if free < want {
                return refuse(Reject::Limit, format!("{exchange}: {wallet} {free:.2} < {want:.2} needed"));
            }
        }
        if self.limits.max_positions > 0 && s.positions.len() as u32 >= self.limits.max_positions {
            return refuse(Reject::Limit, format!("{} positions open", s.positions.len()));
        }
        let open: f64 = s.positions.values().map(|p| p.notional()).sum();
        if self.limits.max_total_usdt > 0.0 && open + notional > self.limits.max_total_usdt * 1.001 {
            return refuse(Reject::Limit, format!("open {open:.2} + {notional:.2} over {}", self.limits.max_total_usdt));
        }
        // Lots: both legs must be tradable after rounding to a common grid.
        let (Some(r0), Some(r1)) = (self.rules(&a.exchange, &a.symbol), self.rules(&b.exchange, &b.symbol)) else {
            return refuse(Reject::Invalid, "unknown symbol");
        };
        let (q0, q1) = grid(a.qty, b.qty, r0, r1);
        if !r0.tradable(q0, a.limit) || !r1.tradable(q1, b.limit) {
            return refuse(Reject::Invalid, format!("below the venues' minimum after lots: {q0} / {q1}"));
        }
        Ok(())
    }

    fn accept_close(&self, c: &Close) -> Result<(), Refusal> {
        let mut s = self.state.lock().unwrap();
        if s.seen(c.plan) {
            return refuse(Reject::Duplicate, "plan seen already");
        }
        s.mark_seen(c.plan);
        let r = (|| {
            self.deadline(c.deadline_ms)?;
            let Some(p) = s.positions.get(&c.pos) else { return refuse(Reject::Unknown, format!("no position {}", c.pos)) };
            if p.busy {
                return refuse(Reject::Busy, format!("position {} runs another plan", c.pos));
            }
            if c.legs.is_empty() || c.legs.iter().any(|l| l.leg > 1) {
                return refuse(Reject::Invalid, "legs must be 0 or 1");
            }
            Ok(())
        })();
        if r.is_ok() {
            s.positions.get_mut(&c.pos).unwrap().busy = true;
        }
        self.save(&s);
        r
    }

    fn accept_order(&self, o: &Order) -> Result<(), Refusal> {
        let mut s = self.state.lock().unwrap();
        if s.seen(o.plan) {
            return refuse(Reject::Duplicate, "plan seen already");
        }
        s.mark_seen(o.plan);
        let r = (|| {
            self.deadline(o.deadline_ms)?;
            self.exchange(&o.exchange)?;
            if o.qty.is_nan() || o.qty <= 0.0 {
                return refuse(Reject::Invalid, "qty must be positive");
            }
            if self.rules(&o.exchange, &o.symbol).is_none() {
                return refuse(Reject::Invalid, "unknown symbol");
            }
            if !o.reduce_only {
                let halted = s.halted();
                if !halted.is_empty() {
                    return refuse(Reject::Paused, halted);
                }
                let Some(px) = o.limit else { return refuse(Reject::Invalid, "an opening order needs a limit") };
                if self.limits.max_leg_usdt > 0.0 && o.qty * px > self.limits.max_leg_usdt * 1.001 {
                    return refuse(Reject::Limit, format!("{:.2} over {}", o.qty * px, self.limits.max_leg_usdt));
                }
            }
            match (o.pos, o.leg) {
                (Some(pos), Some(leg)) => {
                    let Some(p) = s.positions.get(&pos) else { return refuse(Reject::Unknown, format!("no position {pos}")) };
                    if p.busy {
                        return refuse(Reject::Busy, format!("position {pos} runs another plan"));
                    }
                    let Some(l) = p.legs.get(leg as usize) else { return refuse(Reject::Invalid, "leg must be 0 or 1") };
                    if l.exchange != o.exchange || l.symbol != o.symbol {
                        return refuse(Reject::Invalid, "the order is not on that leg's symbol");
                    }
                }
                (None, None) => {
                    if let Some(p) = s.holder(&o.exchange, &o.symbol) {
                        return refuse(Reject::Busy, format!("{} {} is held by position {p}: name it", o.exchange, o.symbol));
                    }
                }
                _ => return refuse(Reject::Invalid, "pos and leg go together"),
            }
            Ok(())
        })();
        if r.is_ok()
            && let Some(p) = o.pos.and_then(|p| s.positions.get_mut(&p))
        {
            p.busy = true;
        }
        self.save(&s);
        r
    }

    fn accept_stops(&self, st: &SetStops) -> Result<(), Refusal> {
        let mut s = self.state.lock().unwrap();
        if s.seen(st.plan) {
            return refuse(Reject::Duplicate, "plan seen already");
        }
        s.mark_seen(st.plan);
        let r = match s.positions.get(&st.pos) {
            _ if st.stops.iter().flatten().any(|b| !b.valid()) => refuse(Reject::Invalid, "a stop needs 0 < down < up"),
            None => refuse(Reject::Unknown, format!("no position {}", st.pos)),
            Some(p) if p.busy => refuse(Reject::Busy, format!("position {} runs another plan", st.pos)),
            Some(_) => Ok(()),
        };
        if r.is_ok() {
            s.positions.get_mut(&st.pos).unwrap().busy = true;
        }
        self.save(&s);
        r
    }

    // ------------------------------------------------------------ orders

    fn held(&self, pos: u64) -> [f64; 2] {
        let s = self.state.lock().unwrap();
        s.positions.get(&pos).map_or([0.0; 2], |p| [p.legs[0].held, p.legs[1].held])
    }

    fn leg(&self, pos: u64, leg: usize) -> Option<Leg> {
        self.state.lock().unwrap().positions.get(&pos).map(|p| p.legs[leg].clone())
    }

    /// Sends one order, waits for its final state, books the fill on the
    /// position's leg and reports it.
    #[allow(clippy::too_many_arguments)]
    async fn send(&self, plan: u64, pos: Option<u64>, leg: Option<u8>, purpose: Purpose, exchange: &str, spec: OrderSpec) -> Done {
        let Some(venue) = self.venue(exchange) else { return Done::rejected(format!("{exchange} is not connected")) };
        let p = Pending {
            client_id: spec.client_id.clone(),
            plan,
            pos,
            leg,
            purpose,
            exchange: exchange.to_string(),
            symbol: spec.symbol.clone(),
            side: spec.side,
            qty: spec.qty,
            limit: spec.limit,
            reduce_only: spec.reduce_only,
            sent_ms: now_ms(),
            live: true,
        };
        {
            let mut s = self.state.lock().unwrap();
            s.pending.insert(p.client_id.clone(), p.clone());
            self.save(&s);
        }
        let d = venue.place(&spec).await;
        self.settle(&p, &d);
        d
    }

    /// Books an order's final state (or marks it for a later lookup).
    fn settle(&self, p: &Pending, d: &Done) {
        {
            let mut s = self.state.lock().unwrap();
            if d.status == Status::Unknown {
                if let Some(x) = s.pending.get_mut(&p.client_id) {
                    x.live = false;
                }
            } else {
                s.pending.remove(&p.client_id);
                if d.filled > 0.0
                    && let (Some(pos), Some(leg)) = (p.pos, p.leg)
                    && let Some(l) = s.positions.get_mut(&pos).and_then(|x| x.legs.get_mut(leg as usize))
                {
                    if p.side == l.side {
                        l.held += d.filled;
                        l.cost += d.filled * d.avg_px;
                    } else {
                        let f = d.filled.min(l.held);
                        if l.held > 0.0 {
                            l.cost -= l.cost * f / l.held;
                        }
                        l.held -= f;
                        // What a spot sell cannot take (under one lot, or
                        // under the venue's minimum order) stays as dust.
                        let dust = is_spot(&l.symbol)
                            && self.rules(&l.exchange, &l.symbol).is_some_and(|r| !r.tradable(r.floor(l.held), d.avg_px));
                        if l.held < EPS || dust {
                            l.held = 0.0;
                            l.cost = 0.0;
                        }
                    }
                }
            }
            self.save(&s);
        }
        let now = clock::stamp();
        self.journal.push(Event::Order(OrderReport {
            plan: p.plan,
            pos: p.pos,
            leg: p.leg,
            purpose: p.purpose,
            client_id: p.client_id.clone(),
            exchange: p.exchange.clone(),
            symbol: p.symbol.clone(),
            side: p.side,
            qty: p.qty,
            limit: p.limit,
            reduce_only: p.reduce_only,
            status: d.status,
            filled: d.filled,
            avg_px: d.avg_px,
            fee: d.fee,
            venue_order_id: d.venue_order_id.clone(),
            sent_ms: p.sent_ms + (now - now_ms()),
            done_ms: now,
            error: d.error.clone(),
        }));
        if d.status == Status::Unknown {
            self.alert(
                Level::Warn,
                "order_unknown",
                format!("{} {} {}: no final state yet, looking it up", p.exchange, p.symbol, p.client_id),
                p.pos,
            );
        }
    }

    /// The limit of a hedging order on `leg`: its own, or, for the leg that
    /// follows in a sequential open with `hedge_gap_pct`, the first leg's
    /// average price that far apart, in this leg's units.
    fn hedge_limit(&self, o: &Open, leg: usize, ratio: f64) -> f64 {
        let own = o.legs[leg].limit;
        let (Some(g), OpenMode::Sequential) = (o.hedge_gap_pct, o.mode) else { return own };
        let first = o.first as usize;
        if leg == first {
            return own;
        }
        let Some(f) = self.leg(o.pos, first) else { return own };
        if f.held <= EPS {
            return own;
        }
        let avg = f.cost / f.held;
        // Leg 1 counts `ratio` of its units per unit of leg 0.
        let base = if leg == 1 { avg / ratio } else { avg * ratio };
        if o.legs[leg].side == autoarb_proto::Side::Sell { base * (1.0 + g / 100.0) } else { base / (1.0 + g / 100.0) }
    }

    /// An opening (or hedging) IOC on a leg of `o`.
    async fn send_leg(&self, o: &Open, run: &Run, leg: usize, qty: f64, limit: f64, purpose: Purpose) -> Done {
        let l = &o.legs[leg];
        let spec =
            OrderSpec { client_id: run.next_id(), symbol: l.symbol.clone(), side: l.side, qty, limit: Some(limit), reduce_only: false };
        self.send(o.plan, Some(o.pos), Some(leg as u8), purpose, &l.exchange, spec).await
    }

    /// A reduce-only order on a leg the bot holds: IOC at `limit` or market.
    #[allow(clippy::too_many_arguments)]
    async fn reduce(&self, plan: u64, run_id: String, pos: u64, leg: usize, qty: f64, limit: Option<f64>, purpose: Purpose) -> Done {
        let Some(l) = self.leg(pos, leg) else { return Done::rejected("no such position") };
        // On the lot: a spot leg holds what its buy left after the fee.
        let qty = self.rules(&l.exchange, &l.symbol).map_or(qty, |r| r.floor(qty));
        if qty <= EPS {
            return Done::rejected("under one lot");
        }
        let spec = OrderSpec { client_id: run_id, symbol: l.symbol.clone(), side: l.side.opposite(), qty, limit, reduce_only: true };
        self.send(plan, Some(pos), Some(leg as u8), purpose, &l.exchange, spec).await
    }

    // ------------------------------------------------------------ plans

    async fn open(&self, o: &Open, run: &Run) -> (Outcome, String) {
        let [a, b] = &o.legs;
        let (Some(va), Some(vb)) = (self.venue(&a.exchange), self.venue(&b.exchange)) else {
            return (Outcome::Failed, "venue gone".into());
        };
        let (Some(r0), Some(r1)) = (va.rules(&a.symbol), vb.rules(&b.symbol)) else {
            return (Outcome::Failed, "symbol gone".into());
        };
        let (pa, pb) = tokio::join!(va.prepare(&a.symbol, a.leverage), vb.prepare(&b.symbol, b.leverage));
        if let Err(e) = pa.and(pb) {
            return (Outcome::Failed, format!("{e:#}"));
        }
        let ratio = b.qty / a.qty;
        let (q0, q1) = grid(a.qty, b.qty, r0, r1);
        match o.mode {
            OpenMode::Sequential if o.first == 1 => {
                self.send_leg(o, run, 1, q1, b.limit, Purpose::Entry).await;
            }
            OpenMode::Sequential => {
                self.send_leg(o, run, 0, q0, a.limit, Purpose::Entry).await;
            }
            OpenMode::Parallel => {
                tokio::join!(self.send_leg(o, run, 0, q0, a.limit, Purpose::Entry), self.send_leg(o, run, 1, q1, b.limit, Purpose::Entry));
            }
        }
        if self.held(o.pos).iter().all(|h| *h <= EPS) {
            return (Outcome::NotFilled, String::new());
        }
        // Bring the lagging leg up to the other.
        let end = Instant::now() + Duration::from_millis(o.hedge_window_ms);
        let mut first = true;
        loop {
            let [h0, h1] = self.held(o.pos);
            let want1 = r1.floor(h0 * ratio);
            let want0 = r0.floor(h1 / ratio);
            let lag = if want1 - h1 > r1.step * 0.5 + EPS {
                Some((1, r1.floor(want1 - h1), self.hedge_limit(o, 1, ratio), r1))
            } else if want0 - h0 > r0.step * 0.5 + EPS {
                Some((0, r0.floor(want0 - h0), self.hedge_limit(o, 0, ratio), r0))
            } else {
                None
            };
            let Some((leg, q, px, r)) = lag else { break };
            if !r.tradable(q, px) {
                break;
            }
            if !first {
                if Instant::now() + Duration::from_millis(o.retry_every_ms) > end {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(o.retry_every_ms)).await;
            }
            first = false;
            self.send_leg(o, run, leg, q, px, Purpose::Hedge).await;
        }
        // Close whatever the other leg does not match.
        let [h0, h1] = self.held(o.pos);
        let ex0 = r0.floor((h0 - h1 / ratio).max(0.0));
        let ex1 = r1.floor((h1 - h0 * ratio).max(0.0));
        let (id0, id1) = (run.next_id(), run.next_id());
        let u0 = async {
            if ex0 > EPS {
                self.reduce(o.plan, id0, o.pos, 0, ex0, None, Purpose::Unwind).await;
            }
        };
        let u1 = async {
            if ex1 > EPS {
                self.reduce(o.plan, id1, o.pos, 1, ex1, None, Purpose::Unwind).await;
            }
        };
        tokio::join!(u0, u1);
        let [h0, h1] = self.held(o.pos);
        if h0 <= EPS && h1 <= EPS {
            return (Outcome::Unwound, String::new());
        }
        self.place_stops(o.plan, o.pos, run).await;
        let tolerance = r1.step.max(r0.step * ratio) + EPS;
        if (h1 - h0 * ratio).abs() <= tolerance {
            (Outcome::Opened, String::new())
        } else {
            let text = format!("position {} legs do not match: {h0} {} vs {h1} {}", o.pos, a.symbol, b.symbol);
            self.alert(Level::Critical, "naked_leg", text.clone(), Some(o.pos));
            (Outcome::Unbalanced, text)
        }
    }

    async fn close(&self, c: &Close, run: &Run) -> (Outcome, String) {
        let jobs = c.legs.iter().map(|cl| self.close_leg(c, cl.leg as usize, cl.qty, cl.limit, run));
        let reached = join_all(jobs).await;
        for cl in &c.legs {
            self.restop(c.plan, c.pos, cl.leg as usize, run).await;
        }
        if reached.iter().all(|r| *r) { (Outcome::Closed, String::new()) } else { (Outcome::Partial, String::new()) }
    }

    /// Reduces one leg by `qty` (or all); true when done.
    async fn close_leg(&self, c: &Close, leg: usize, qty: Option<f64>, limit: Option<f64>, run: &Run) -> bool {
        let Some(l) = self.leg(c.pos, leg) else { return true };
        let Some(r) = self.rules(&l.exchange, &l.symbol) else { return false };
        let start = l.held;
        let target = qty.unwrap_or(start).min(start);
        let end = Instant::now() + Duration::from_millis(c.window_ms);
        let left = |bot: &Bot| {
            let now = bot.leg(c.pos, leg).map_or(0.0, |l| l.held);
            r.floor((target - (start - now)).max(0.0))
        };
        let mut first = true;
        loop {
            let rem = left(self);
            if rem <= EPS {
                return true;
            }
            if run.cancelled() {
                return false;
            }
            if !first {
                if Instant::now() + Duration::from_millis(c.retry_every_ms) > end {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(c.retry_every_ms)).await;
                if run.cancelled() {
                    return false;
                }
            }
            first = false;
            self.reduce(c.plan, run.next_id(), c.pos, leg, rem, limit, Purpose::Exit).await;
            if limit.is_none() {
                break;
            }
        }
        let rem = left(self);
        if rem > EPS && c.market_after && !run.cancelled() && limit.is_some() {
            self.reduce(c.plan, run.next_id(), c.pos, leg, rem, None, Purpose::Exit).await;
        }
        left(self) <= EPS
    }

    async fn repair(&self, o: &Order, run: &Run) -> (Outcome, String) {
        let spec = OrderSpec {
            client_id: run.next_id(),
            symbol: o.symbol.clone(),
            side: o.side,
            qty: o.qty,
            limit: o.limit,
            reduce_only: o.reduce_only,
        };
        let d = self.send(o.plan, o.pos, o.leg, Purpose::Repair, &o.exchange, spec).await;
        if let Some(pos) = o.pos {
            self.restop(o.plan, pos, o.leg.unwrap_or(0) as usize, run).await;
        }
        (Outcome::Ran, d.error)
    }

    async fn set_stops(&self, st: &SetStops, run: &Run) -> (Outcome, String) {
        {
            let mut s = self.state.lock().unwrap();
            if let Some(p) = s.positions.get_mut(&st.pos) {
                for (l, stop) in p.legs.iter_mut().zip(st.stops) {
                    l.stop = stop;
                }
            }
        }
        for leg in 0..2 {
            self.restop(st.plan, st.pos, leg, run).await;
        }
        (Outcome::Ran, String::new())
    }

    // ------------------------------------------------------------ stops

    async fn place_stops(&self, plan: u64, pos: u64, run: &Run) {
        for leg in 0..2 {
            self.restop(plan, pos, leg, run).await;
        }
    }

    /// Makes the leg's venue stop match what it holds: cancels the old one,
    /// places a new one for the held quantity when the leg has a stop price.
    async fn restop(&self, _plan: u64, pos: u64, leg: usize, run: &Run) {
        let Some(l) = self.leg(pos, leg) else { return };
        let Some(v) = self.venue(&l.exchange) else { return };
        if !l.stop_client.is_empty() {
            if let Err(e) = v.cancel_bracket(&l.symbol, &l.stop_client).await {
                self.alert(Level::Warn, "stop_failed", format!("{} {}: cancel stop: {e:#}", l.exchange, l.symbol), Some(pos));
            }
            self.set_stop(pos, leg, String::new());
        }
        let Some(stop) = l.stop else { return };
        if l.held <= EPS {
            return;
        }
        let spec = BracketSpec {
            client_id: format!("{}{}", run.stop_id(leg), run.n.fetch_add(1, Ordering::Relaxed)),
            symbol: l.symbol.clone(),
            side: l.side.opposite(),
            qty: l.held,
            up: stop.up,
            down: stop.down,
        };
        let at = format!("{}/{}", stop.down, stop.up);
        match v.place_bracket(&spec).await {
            Ok(()) => {
                self.set_stop(pos, leg, spec.client_id);
                if self.stop_failed.lock().unwrap().remove(&(pos, leg)) {
                    self.alert(Level::Info, "stop_placed", format!("{} {}: stop at {at} placed", l.exchange, l.symbol), Some(pos));
                }
            }
            Err(e) => {
                // The monitor retries every round; one alert is enough.
                if self.stop_failed.lock().unwrap().insert((pos, leg)) {
                    self.alert(
                        Level::Critical,
                        "stop_failed",
                        format!("{} {}: stop at {at} not placed, retrying: {e:#}", l.exchange, l.symbol),
                        Some(pos),
                    );
                }
            }
        }
    }

    /// Ids for the bot's own orders, apart from the server's plans.
    fn local_run(&self) -> Run {
        Run {
            prefix: "ab",
            plan: now_ms() as u64,
            n: AtomicU32::new(self.local_ids.fetch_add(1, Ordering::Relaxed) * 1000),
            cancel: Arc::default(),
        }
    }

    /// Every round: legs that should have a stop and have none get it again;
    /// a stop past the leg's liquidation price is reported (the venue would
    /// liquidate first).
    async fn mend_stops(&self, seen: &HashMap<String, Vec<VenuePosition>>) {
        let legs: Vec<(u64, usize, Leg)> = {
            let s = self.state.lock().unwrap();
            s.positions
                .values()
                .filter(|p| !p.busy)
                .flat_map(|p| p.legs.iter().enumerate().map(move |(i, l)| (p.pos, i, l.clone())))
                .filter(|(_, _, l)| l.held > EPS && l.stop.is_some())
                .collect()
        };
        for (pos, leg, l) in legs {
            if l.stop_client.is_empty() {
                let run = self.local_run();
                self.restop(0, pos, leg, &run).await;
            }
            let Some(b) = l.stop else { continue };
            // The losing side's price: a long leg loses below, a short above.
            let stop = if l.side == autoarb_proto::Side::Buy { b.down } else { b.up };
            let liq = seen.get(&l.exchange).and_then(|v| v.iter().find(|p| p.symbol == l.symbol)).map_or(0.0, |p| p.liq_px);
            let past = liq > 0.0 && if l.side == autoarb_proto::Side::Buy { stop <= liq } else { stop >= liq };
            if past && self.liq_alerted.lock().unwrap().insert((pos, leg)) {
                self.alert(
                    Level::Critical,
                    "stop_past_liquidation",
                    format!("{} {}: stop {stop} is past the liquidation price {liq}", l.exchange, l.symbol),
                    Some(pos),
                );
            }
        }
    }

    /// The client's pause (no opens; closes still run).
    pub fn pause(&self, paused: bool) {
        let was = {
            let mut s = self.state.lock().unwrap();
            let was = s.paused;
            s.paused = paused;
            self.save(&s);
            was
        };
        if was != paused {
            let text = if paused { "paused by the client: no new trades" } else { "resumed by the client" };
            self.alert(Level::Info, if paused { "paused" } else { "resumed" }, text.into(), None);
        }
    }

    /// The client's "close everything": pauses, then closes every leg of
    /// every position at market (waiting up to a minute for running plans),
    /// removes the stops. Works without the server. Returns a summary.
    pub async fn close_all(&self) -> String {
        self.pause(true);
        self.alert(Level::Warn, "close_all", "the client closes every position".into(), None);
        let until = Instant::now() + Duration::from_secs(60);
        let mut report = Vec::new();
        let mut tried = HashSet::new();
        loop {
            let (next, waiting) = {
                let mut s = self.state.lock().unwrap();
                let id = s.positions.values().find(|p| !p.busy && !tried.contains(&p.pos)).map(|p| p.pos);
                if let Some(id) = id {
                    s.positions.get_mut(&id).unwrap().busy = true;
                    self.save(&s);
                }
                // Positions a running plan holds: wait for them.
                (id, s.positions.values().any(|p| !tried.contains(&p.pos)))
            };
            let Some(pos) = next else {
                if !waiting || Instant::now() > until {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            };
            tried.insert(pos);
            let run = self.local_run();
            for leg in 0..2 {
                let held = self.leg(pos, leg).map_or(0.0, |l| l.held);
                if held > EPS {
                    self.reduce(0, run.next_id(), pos, leg, held, None, Purpose::Exit).await;
                }
                self.restop(0, pos, leg, &run).await;
            }
            let [h0, h1] = self.held(pos);
            let ok = h0 <= EPS && h1 <= EPS;
            report.push(format!("position {pos}: {}", if ok { "closed".to_string() } else { format!("left {h0} / {h1}") }));
            self.finish(0, Some(pos), if ok { Outcome::Closed } else { Outcome::Partial }, "closed by the client".into());
            if !ok {
                self.alert(Level::Critical, "naked_leg", format!("close-all could not close position {pos}: {h0} / {h1}"), Some(pos));
            }
        }
        let left = self.positions().len();
        report.push(if left == 0 { "nothing left open; the bot stays paused".into() } else { format!("{left} positions left open") });
        report.join("\n")
    }

    fn set_stop(&self, pos: u64, leg: usize, client: String) {
        let mut s = self.state.lock().unwrap();
        if let Some(p) = s.positions.get_mut(&pos) {
            p.legs[leg].stop_client = client;
        }
        self.save(&s);
    }

    // ------------------------------------------------------------ monitor

    /// One monitor round: venue balances and positions → snapshot, daily
    /// loss, legs lost on their venue, orders whose state is unknown.
    pub async fn tick(self: &Arc<Self>) {
        let names: Vec<String> = self.venues.keys().cloned().collect();
        let reads = names.iter().map(|n| {
            let v = self.venues[n].clone();
            async move {
                let t = Duration::from_secs(10);
                let b = tokio::time::timeout(t, v.balance()).await;
                let p = tokio::time::timeout(t, v.positions()).await;
                match (b, p) {
                    (Ok(Ok(b)), Ok(Ok(p))) => Ok((b, p)),
                    (Ok(Err(e)), _) | (_, Ok(Err(e))) => Err(format!("{e:#}")),
                    _ => Err("timeout".to_string()),
                }
            }
        });
        let answers = join_all(reads).await;
        let mut balances = Vec::new();
        let mut venue_positions: Vec<VenuePosition> = Vec::new();
        let mut stale = Vec::new();
        let mut seen: HashMap<String, Vec<VenuePosition>> = HashMap::new();
        for (n, a) in names.iter().zip(answers) {
            match a {
                Ok((b, p)) => {
                    self.balances.lock().unwrap().insert(n.clone(), b.clone());
                    balances.push(b);
                    seen.insert(n.clone(), p.clone());
                    venue_positions.extend(p);
                }
                Err(e) => {
                    eprintln!("{n}: monitor read failed: {e}");
                    stale.push(n.clone());
                }
            }
        }
        {
            let mut vp = self.venue_pos.lock().unwrap();
            for (n, ps) in &seen {
                vp.insert(n.clone(), ps.iter().map(|p| (p.symbol.clone(), p.qty)).collect());
            }
        }
        // The capital: the venues' USDT (their balances count nothing else)
        // and the coins the bot holds for its legs, at the bid. A coin
        // without a price this round leaves it unknown, never low.
        let spot = self.value_spot_legs(&mut venue_positions).await;
        if let (true, Some(spot)) = (stale.is_empty(), spot) {
            self.daily_loss(balances.iter().map(|b| b.equity).sum::<f64>() + spot);
        }
        *self.stale.lock().unwrap() = stale.iter().cloned().collect();
        self.report_foreign(&seen);
        self.find_lost_legs(&seen).await;
        self.mend_stops(&seen).await;
        self.look_up_pending().await;
        let (positions, paused, halted) = {
            let s = self.state.lock().unwrap();
            (s.positions.values().map(|p| p.view()).collect(), s.paused, s.halted())
        };
        let clock = self.clocks();
        self.journal.snapshot(Event::Snapshot(Snapshot { balances, venue_positions, positions, paused, halted, stale, clock }));
        if self.venues.keys().all(|n| seen.contains_key(n)) {
            self.ticked.store(true, Ordering::Relaxed);
        }
    }

    /// Venue positions on symbols no bot position holds: the client's own
    /// trades, or positions left from a lost data directory. Reported once
    /// each; opens on those symbols are refused while they last.
    fn report_foreign(&self, seen: &HashMap<String, Vec<VenuePosition>>) {
        let mut found = Vec::new();
        {
            let s = self.state.lock().unwrap();
            let mut known = self.foreign_seen.lock().unwrap();
            let mut now = HashSet::new();
            for (n, ps) in seen {
                // Coins held are the client's business, not a position.
                for p in ps.iter().filter(|p| p.qty != 0.0 && !is_spot(&p.symbol)) {
                    if s.holder(n, &p.symbol).is_some() {
                        continue;
                    }
                    let key = (n.clone(), p.symbol.clone());
                    if !known.contains(&key) {
                        found.push(format!("{n} {} {}", p.symbol, p.qty));
                    }
                    now.insert(key);
                }
            }
            // Forget the ones gone (on venues that answered).
            known.retain(|k| now.contains(k) || !seen.contains_key(&k.0));
            known.extend(now);
        }
        if !found.is_empty() {
            self.alert(
                Level::Warn,
                "foreign_position",
                format!("positions the bot did not open (it will not trade these symbols): {}", found.join(", ")),
                None,
            );
        }
    }

    /// Values the bot's own spot legs at their venues' bids (a venue's
    /// coins may include the client's own, left out) and writes the price
    /// into their venue positions, with the entry and P&L the legs' cost
    /// gives. None when a coin had no price.
    async fn value_spot_legs(&self, venue_positions: &mut [VenuePosition]) -> Option<f64> {
        // (exchange, symbol) → held, cost
        let mut legs: HashMap<(String, String), (f64, f64)> = HashMap::new();
        {
            let s = self.state.lock().unwrap();
            for l in s.positions.values().flat_map(|p| p.legs.iter()) {
                if is_spot(&l.symbol) && l.held > EPS {
                    let e = legs.entry((l.exchange.clone(), l.symbol.clone())).or_default();
                    e.0 += l.held;
                    e.1 += l.cost;
                }
            }
        }
        let keys: Vec<(String, String)> = legs.keys().cloned().collect();
        let bids = join_all(keys.iter().map(|(ex, sym)| {
            let v = self.venues.get(ex).cloned();
            async move {
                let v = v?;
                match tokio::time::timeout(Duration::from_secs(5), v.spot_bid(sym)).await {
                    Ok(Ok(b)) => Some(b),
                    Ok(Err(e)) => {
                        eprintln!("{ex} {sym}: spot bid: {e:#}");
                        None
                    }
                    Err(_) => None,
                }
            }
        }))
        .await;
        let mut value = 0.0;
        let mut priced = true;
        for (k, bid) in keys.iter().zip(bids) {
            let Some(bid) = bid else {
                priced = false;
                continue;
            };
            let (held, cost) = legs[k];
            value += held * bid;
            if let Some(v) = venue_positions.iter_mut().find(|v| v.exchange == k.0 && v.symbol == k.1) {
                v.mark_px = bid;
                if cost > 0.0 {
                    v.entry_px = cost / held;
                    v.upnl = held * bid - cost;
                }
            }
        }
        priced.then_some(value)
    }

    fn daily_loss(&self, equity: f64) {
        // The UTC day by the server's clock, not the client's.
        let day = clock::stamp().div_euclid(86_400_000);
        let mut s = self.state.lock().unwrap();
        if s.day != day {
            let was = s.loss_halt;
            s.day = day;
            s.day_equity = equity;
            s.loss_halt = false;
            self.save(&s);
            drop(s);
            if was {
                self.alert(Level::Info, "daily_loss", "a new UTC day: opens allowed again".into(), None);
            }
            return;
        }
        let limit = self.limits.daily_loss_usdt;
        let over = limit > 0.0 && !s.loss_halt && s.day_equity - equity > limit;
        if !over {
            self.loss_strikes.store(0, Ordering::Relaxed);
        } else if self.loss_strikes.fetch_add(1, Ordering::Relaxed) + 1 >= 2 {
            self.loss_strikes.store(0, Ordering::Relaxed);
            s.loss_halt = true;
            let text = format!(
                "equity {equity:.2} is {:.2} under the day start {:.2}: no opens until 00:00 UTC",
                s.day_equity - equity,
                s.day_equity
            );
            self.save(&s);
            drop(s);
            self.alert(Level::Critical, "daily_loss", text, None);
        }
    }

    /// A leg the bot holds that its venue shows flat (or nearly) in two
    /// rounds running: a stop fired, a liquidation, a manual close. The
    /// other leg is closed at market.
    async fn find_lost_legs(self: &Arc<Self>, seen: &HashMap<String, Vec<VenuePosition>>) {
        let mut lost = Vec::new();
        {
            let s = self.state.lock().unwrap();
            let mut strikes = self.strikes.lock().unwrap();
            let mut live = Vec::new();
            for p in s.positions.values().filter(|p| !p.busy) {
                for (i, l) in p.legs.iter().enumerate() {
                    let Some(vp) = seen.get(&l.exchange) else { continue };
                    if l.held <= EPS {
                        continue;
                    }
                    let q = vp.iter().find(|x| x.symbol == l.symbol).map_or(0.0, |x| x.qty * l.side.sign());
                    let key = (p.pos, i as u8);
                    live.push(key);
                    if q < l.held * 0.5 {
                        let n = strikes.entry(key).or_insert(0);
                        *n += 1;
                        if *n >= 2 {
                            lost.push((p.pos, i, l.held, q.max(0.0)));
                        }
                    } else {
                        strikes.remove(&key);
                    }
                }
            }
            strikes.retain(|k, _| live.contains(k));
        }
        for (pos, leg, held, venue_qty) in lost {
            self.strikes.lock().unwrap().remove(&(pos, leg as u8));
            self.rescue(pos, leg, held, venue_qty).await;
        }
    }

    async fn rescue(self: &Arc<Self>, pos: u64, leg: usize, held: f64, venue_qty: f64) {
        {
            let mut s = self.state.lock().unwrap();
            let Some(p) = s.positions.get_mut(&pos) else { return };
            if p.busy {
                return;
            }
            p.busy = true;
            let l = &mut p.legs[leg];
            if l.held > 0.0 {
                l.cost *= venue_qty / l.held;
            }
            l.held = venue_qty;
            self.save(&s);
        }
        self.journal.push(Event::LegLost { pos, leg: leg as u8, held, venue_qty });
        self.alert(
            Level::Critical,
            "leg_lost",
            format!("position {pos} leg {leg} went flat on its venue; closing the other leg"),
            Some(pos),
        );
        let plan = 0;
        let run = self.local_run();
        self.restop(plan, pos, leg, &run).await;
        let other = 1 - leg;
        // The other leg may have gone too (both stops fired while the bot
        // was down): then there is nothing to close, only to book.
        if let Some(o) = self.leg(pos, other) {
            let vq = self.venue_pos.lock().unwrap().get(&o.exchange).map(|m| m.get(&o.symbol).copied().unwrap_or(0.0) * o.side.sign());
            if let Some(vq) = vq
                && o.held > EPS
                && vq < o.held * 0.5
            {
                let vq = vq.max(0.0);
                {
                    let mut s = self.state.lock().unwrap();
                    if let Some(l) = s.positions.get_mut(&pos).map(|p| &mut p.legs[other]) {
                        l.cost *= vq / l.held;
                        l.held = vq;
                    }
                    self.save(&s);
                }
                self.journal.push(Event::LegLost { pos, leg: other as u8, held: o.held, venue_qty: vq });
            }
        }
        if let Some(o) = self.leg(pos, other)
            && o.held > EPS
        {
            self.reduce(plan, run.next_id(), pos, other, o.held, None, Purpose::Rescue).await;
            self.restop(plan, pos, other, &run).await;
        }
        let [h0, h1] = self.held(pos);
        let outcome = if h0 <= EPS && h1 <= EPS { Outcome::Closed } else { Outcome::Unbalanced };
        self.finish(plan, Some(pos), outcome, format!("leg {leg} lost on its venue"));
    }

    /// Orders sent whose final state never came (timeouts, a restart).
    async fn look_up_pending(&self) {
        let todo: Vec<Pending> = self.state.lock().unwrap().pending.values().filter(|p| !p.live).cloned().collect();
        for p in todo {
            let Some(v) = self.venue(&p.exchange) else { continue };
            match v.find(&p.symbol, &p.client_id).await {
                Ok(Some(d)) => self.settle(&p, &d),
                Ok(None) if now_ms() - p.sent_ms > 120_000 => {
                    self.settle(&p, &Done::rejected("the venue does not know this order: it never arrived"));
                }
                Ok(None) => {}
                Err(e) => eprintln!("{} {}: lookup {}: {e:#}", p.exchange, p.symbol, p.client_id),
            }
        }
    }
}

/// Both legs' quantities rounded down to lots that still match by the
/// ratio: q1 = q0 × ratio within leg 1's lot.
pub fn grid(qty0: f64, qty1: f64, r0: Rules, r1: Rules) -> (f64, f64) {
    let ratio = qty1 / qty0;
    let q0 = r0.floor(r1.floor(qty0 * ratio) / ratio);
    let q1 = r1.floor(q0 * ratio);
    (q0, q1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_short_and_alphanumeric() {
        assert_eq!(b36(0), "0");
        assert_eq!(b36(35), "z");
        assert_eq!(b36(36), "10");
        let id = format!("aa{}o{}", b36(u64::MAX), 999);
        assert!(id.len() <= 32 && id.chars().all(|c| c.is_ascii_alphanumeric()), "{id}");
    }

    #[test]
    fn the_grid_keeps_the_ratio() {
        let r0 = Rules { step: 0.01, min_qty: 0.01, min_notional: 0.0, tick: 0.0 };
        let r1 = Rules { step: 0.1, min_qty: 0.1, min_notional: 0.0, tick: 0.0 };
        assert_eq!(grid(1.05, 1.05, r0, r1), (1.0, 1.0));
        // 1000PEPE (leg 1) against PEPE (leg 0): ratio 1/1000.
        let pepe = Rules { step: 100.0, min_qty: 100.0, min_notional: 0.0, tick: 0.0 };
        let k = Rules { step: 1.0, min_qty: 1.0, min_notional: 0.0, tick: 0.0 };
        assert_eq!(grid(123_456.0, 123.456, pepe, k), (123_000.0, 123.0));
    }
}
