//! A simulated venue for tests and dry runs: one top-of-book price per
//! side with a depth, positions, brackets, and scripted fill caps to play out
//! misses and partial fills. A `spot:` symbol behaves like a venue's spot
//! market: a buy pays its fee in the coin, nothing is sold that is not
//! held, and with [`Sim::split_wallets`] its USDT sits in a wallet apart.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use anyhow::{Result, bail};
use autoarb_proto::{Balance, Side, Status, VenuePosition, is_spot};

use super::{BracketSpec, Done, OrderSpec, Rules};

#[derive(Clone, Copy, Debug)]
struct Book {
    bid: f64,
    ask: f64,
    depth: f64,
}

#[derive(Default)]
struct State {
    rules: HashMap<String, Rules>,
    books: HashMap<String, Book>,
    /// Signed qty and average entry.
    pos: HashMap<String, (f64, f64)>,
    orders: HashMap<String, Done>,
    stops: HashMap<String, BracketSpec>,
    /// Caps on the next orders' fills per symbol (consumed one per order).
    caps: HashMap<String, VecDeque<f64>>,
    wallet: f64,
    fee_rate: f64,
    /// Reads fail (the venue does not answer).
    down: bool,
    /// Brackets are refused.
    refuse_stops: bool,
    liq: HashMap<String, f64>,
    sent: Vec<OrderSpec>,
    /// Free USDT of a separate spot wallet; None = one account for both.
    spot_free: Option<f64>,
}

pub struct Sim {
    name: String,
    s: Mutex<State>,
}

impl Sim {
    pub fn new(name: &str) -> Sim {
        Sim { name: name.to_string(), s: Mutex::new(State { wallet: 10_000.0, fee_rate: 0.0005, ..State::default() }) }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Adds a symbol with its rules and book.
    pub fn list(&self, symbol: &str, rules: Rules, bid: f64, ask: f64, depth: f64) {
        let mut s = self.s.lock().unwrap();
        s.rules.insert(symbol.into(), rules);
        s.books.insert(symbol.into(), Book { bid, ask, depth });
    }

    pub fn set_book(&self, symbol: &str, bid: f64, ask: f64) {
        if let Some(b) = self.s.lock().unwrap().books.get_mut(symbol) {
            b.bid = bid;
            b.ask = ask;
        }
    }

    /// The next orders on `symbol` fill at most these quantities, one each.
    pub fn cap_fills(&self, symbol: &str, caps: &[f64]) {
        self.s.lock().unwrap().caps.entry(symbol.into()).or_default().extend(caps);
    }

    pub fn set_down(&self, down: bool) {
        self.s.lock().unwrap().down = down;
    }

    pub fn is_down(&self) -> bool {
        self.s.lock().unwrap().down
    }

    pub fn refuse_stops(&self, refuse: bool) {
        self.s.lock().unwrap().refuse_stops = refuse;
    }

    /// The USDT wallet (10 000 at start).
    pub fn set_wallet(&self, usdt: f64) {
        self.s.lock().unwrap().wallet = usdt;
    }

    /// Spot buys pay from a wallet of their own holding `usdt`.
    pub fn split_wallets(&self, usdt: f64) {
        self.s.lock().unwrap().spot_free = Some(usdt);
    }

    /// Coins bought outside the bot (the client's own).
    pub fn hold(&self, symbol: &str, qty: f64, px: f64) {
        self.s.lock().unwrap().pos.insert(symbol.into(), (qty, px));
    }

    pub fn set_liq(&self, symbol: &str, px: f64) {
        self.s.lock().unwrap().liq.insert(symbol.into(), px);
    }

    /// The venue closes the position by itself (a stop fired, liquidation).
    pub fn flatten(&self, symbol: &str) {
        let mut s = self.s.lock().unwrap();
        s.pos.remove(symbol);
        s.stops.retain(|_, st| st.symbol != symbol);
    }

    pub fn position(&self, symbol: &str) -> f64 {
        self.s.lock().unwrap().pos.get(symbol).map_or(0.0, |p| p.0)
    }

    pub fn stops(&self) -> Vec<BracketSpec> {
        let mut v: Vec<_> = self.s.lock().unwrap().stops.values().cloned().collect();
        v.sort_by(|a, b| a.client_id.cmp(&b.client_id));
        v
    }

    /// Every order sent, in order.
    pub fn sent(&self) -> Vec<OrderSpec> {
        self.s.lock().unwrap().sent.clone()
    }

    pub fn rules(&self, symbol: &str) -> Option<Rules> {
        self.s.lock().unwrap().rules.get(symbol).copied()
    }

    pub fn place(&self, o: &OrderSpec) -> Done {
        let mut s = self.s.lock().unwrap();
        s.sent.push(o.clone());
        let Some(book) = s.books.get(&o.symbol).copied() else {
            return Done::rejected(format!("{} is not listed", o.symbol));
        };
        let px = if o.side == Side::Buy { book.ask } else { book.bid };
        let crosses = match o.limit {
            Some(l) if o.side == Side::Buy => px <= l + 1e-12,
            Some(l) => px >= l - 1e-12,
            None => true,
        };
        let held = s.pos.get(&o.symbol).map_or(0.0, |p| p.0);
        let spot = is_spot(&o.symbol);
        let mut q = o.qty.min(book.depth);
        if spot && o.side == Side::Sell {
            if held <= 0.0 {
                let d = Done::rejected("insufficient balance");
                s.orders.insert(o.client_id.clone(), d.clone());
                return d;
            }
            q = q.min(held);
        } else if o.reduce_only {
            let reducible = if o.side == Side::Buy { (-held).max(0.0) } else { held.max(0.0) };
            if reducible <= 0.0 {
                let d = Done::rejected("reduce-only order would open a position");
                s.orders.insert(o.client_id.clone(), d.clone());
                return d;
            }
            q = q.min(reducible);
        }
        if let Some(cap) = s.caps.get_mut(&o.symbol).and_then(|c| c.pop_front()) {
            q = q.min(cap);
        }
        if !crosses {
            q = 0.0;
        }
        let status = if q <= 0.0 {
            Status::Cancelled
        } else if q + 1e-12 < o.qty {
            Status::Partial
        } else {
            Status::Filled
        };
        let fee = q * px * s.fee_rate;
        // A spot buy's fee comes out of the coins bought.
        let got = if spot && o.side == Side::Buy { q * (1.0 - s.fee_rate) } else { q };
        // Spot coins cost USDT, as on a venue: the separate spot wallet's,
        // or the one account's.
        if spot && q > 0.0 {
            let paid = o.side.sign() * q * px + if o.side == Side::Sell { fee } else { 0.0 };
            match s.spot_free.as_mut() {
                Some(free) => *free -= paid,
                None => s.wallet -= paid,
            }
        }
        let q = got;
        if q > 0.0 {
            let e = s.pos.entry(o.symbol.clone()).or_insert((0.0, 0.0));
            let signed = q * o.side.sign();
            if e.0 == 0.0 || e.0.signum() == signed.signum() {
                e.1 = (e.1 * e.0.abs() + px * q) / (e.0.abs() + q);
            }
            e.0 += signed;
            if e.0.abs() < 1e-12 {
                s.pos.remove(&o.symbol);
            }
            if !(spot && s.spot_free.is_some()) {
                s.wallet -= fee;
            }
        }
        let d = Done {
            status,
            filled: q,
            avg_px: if q > 0.0 { px } else { 0.0 },
            fee,
            venue_order_id: format!("sim-{}", s.sent.len()),
            error: String::new(),
        };
        s.orders.insert(o.client_id.clone(), d.clone());
        d
    }

    pub fn find(&self, client_id: &str) -> Option<Done> {
        self.s.lock().unwrap().orders.get(client_id).cloned()
    }

    pub fn place_bracket(&self, b: &BracketSpec) -> Result<()> {
        if b.qty <= 0.0 || b.down <= 0.0 || b.up <= b.down {
            bail!("bad bracket {b:?}");
        }
        if self.s.lock().unwrap().refuse_stops {
            bail!("sim: bracket refused");
        }
        self.s.lock().unwrap().stops.insert(b.client_id.clone(), b.clone());
        Ok(())
    }

    /// Open brackets whose id starts with `prefix`: (symbol, client id).
    pub fn brackets(&self, prefix: &str) -> Vec<(String, String)> {
        let mut v: Vec<_> = self
            .s
            .lock()
            .unwrap()
            .stops
            .values()
            .filter(|b| b.client_id.starts_with(prefix))
            .map(|b| (b.symbol.clone(), b.client_id.clone()))
            .collect();
        v.sort();
        v
    }

    pub fn cancel_bracket(&self, client_id: &str) -> Result<()> {
        self.s.lock().unwrap().stops.remove(client_id);
        Ok(())
    }

    pub fn positions(&self) -> Vec<VenuePosition> {
        let s = self.s.lock().unwrap();
        let mut v: Vec<_> = s
            .pos
            .iter()
            .map(|(sym, &(q, entry))| {
                // Coins held, as a venue reports them: a quantity, no price.
                if is_spot(sym) {
                    return VenuePosition { exchange: self.name.clone(), symbol: sym.clone(), qty: q, ..VenuePosition::default() };
                }
                let mark = s.books.get(sym).map_or(entry, |b| (b.bid + b.ask) / 2.0);
                VenuePosition {
                    exchange: self.name.clone(),
                    symbol: sym.clone(),
                    qty: q,
                    entry_px: entry,
                    mark_px: mark,
                    liq_px: s.liq.get(sym).copied().unwrap_or(0.0),
                    upnl: (mark - entry) * q,
                }
            })
            .collect();
        v.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        v
    }

    pub fn balance(&self) -> Balance {
        let upnl: f64 = self.positions().iter().map(|p| p.upnl).sum();
        let s = self.s.lock().unwrap();
        // As the adapters count it: the contracts' wallet and the spot
        // wallet's USDT, never the coins.
        let wallet = s.wallet + s.spot_free.unwrap_or(0.0);
        Balance { exchange: self.name.clone(), wallet, equity: wallet + upnl, available: s.wallet + upnl, upnl, spot_free: s.spot_free }
    }

    /// The book's bid of a spot market.
    pub fn spot_bid(&self, symbol: &str) -> Result<f64> {
        match self.s.lock().unwrap().books.get(symbol) {
            Some(b) if is_spot(symbol) && b.bid > 0.0 => Ok(b.bid),
            _ => bail!("{symbol}: no bid"),
        }
    }
}
