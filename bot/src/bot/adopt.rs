//! Positions opened elsewhere taken into the book as if the bot had opened
//! them: an account that already holds hedged legs moves onto the bot with
//! what it holds.
//!
//! The venue must hold each leg (a contract on the leg's side, coins for a
//! spot leg, at least the leg's quantity). A bracket already on the venue
//! for a contract leg becomes the leg's stop: the server's next stops
//! cancel it and place the bot's own, as after any open. Nothing is
//! ordered here.

use autoarb_proto::{Level, Side, is_spot};
use serde::{Deserialize, Serialize};

use super::{Bot, EPS};
use crate::state::{Leg, Pos};
use crate::venue::now_ms;

/// One position to take over, as the server knows it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Adopt {
    pub pos: u64,
    #[serde(default)]
    pub strategy: String,
    /// When it was opened (ms); 0 = now.
    #[serde(default)]
    pub opened_ms: i64,
    pub legs: [AdoptLeg; 2],
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AdoptLeg {
    pub exchange: String,
    pub symbol: String,
    pub side: Side,
    /// Base units held, > 0.
    pub held: f64,
    /// Quote paid or received for it (avg entry × held).
    #[serde(default)]
    pub cost: f64,
}

/// Quantities read back from venues differ in the last digits.
const QTY_TOL: f64 = 1e-6;

impl Bot {
    /// Takes the positions in, one by one; the answer has a line each.
    /// `stops` is the id prefix of the brackets to take over ("" = none).
    pub async fn adopt(&self, list: &[Adopt], stops: &str) -> Vec<Result<String, String>> {
        let mut out = Vec::new();
        for a in list {
            out.push(self.adopt_one(a, stops).await.map_err(|e| format!("{}: {e}", a.pos)));
        }
        out
    }

    async fn adopt_one(&self, a: &Adopt, stops: &str) -> Result<String, String> {
        self.adopt_free(a)?;
        let mut legs = Vec::new();
        let mut notes = Vec::new();
        for l in &a.legs {
            if !(l.held.is_finite() && l.held > EPS) {
                return Err(format!("{} {}: quantity {} is not positive", l.exchange, l.symbol, l.held));
            }
            if !self.limits.exchanges.contains(&l.exchange) {
                return Err(format!("{} is not among the client's exchanges", l.exchange));
            }
            let Some(v) = self.venue(&l.exchange) else { return Err(format!("{} is not connected", l.exchange)) };
            let spot = is_spot(&l.symbol);
            if spot && l.side != Side::Buy {
                return Err(format!("{} {}: a spot leg can only be held", l.exchange, l.symbol));
            }
            let held = v.positions().await.map_err(|e| format!("{}: {e:#}", l.exchange))?;
            let qty = held.iter().find(|p| p.symbol == l.symbol).map_or(0.0, |p| p.qty);
            let want = if l.side == Side::Buy { l.held } else { -l.held };
            if qty * want.signum() < l.held * (1.0 - QTY_TOL) {
                return Err(format!("{} {}: the venue holds {qty}, the leg is {want}", l.exchange, l.symbol));
            }
            if !spot && qty.abs() > l.held * (1.0 + QTY_TOL) {
                notes.push(format!("{} {} holds {qty}, more than the leg's {want}", l.exchange, l.symbol));
            }
            let mut stop_client = String::new();
            if !spot && !stops.is_empty() {
                let found: Vec<String> = v
                    .brackets(stops)
                    .await
                    .map_err(|e| format!("{} brackets: {e:#}", l.exchange))?
                    .into_iter()
                    .filter(|(s, _)| *s == l.symbol)
                    .map(|(_, id)| id)
                    .collect();
                if let Some(first) = found.first() {
                    stop_client = first.clone();
                }
                if found.len() > 1 {
                    notes.push(format!(
                        "{} {}: {} stops on the venue, the others stay: {}",
                        l.exchange,
                        l.symbol,
                        found.len(),
                        found[1..].join(", ")
                    ));
                } else if found.is_empty() {
                    notes.push(format!("{} {}: no stop on the venue", l.exchange, l.symbol));
                }
            }
            legs.push(Leg {
                exchange: l.exchange.clone(),
                symbol: l.symbol.clone(),
                side: l.side,
                held: l.held,
                cost: l.cost.abs(),
                stop: None,
                stop_client,
            });
        }
        let legs: [Leg; 2] = legs.try_into().map_err(|_| "two legs".to_string())?;
        let p = Pos {
            pos: a.pos,
            strategy: a.strategy.clone(),
            legs,
            opened_ms: if a.opened_ms > 0 { a.opened_ms } else { now_ms() },
            busy: false,
        };
        let notional = p.notional();
        {
            let mut s = self.state.lock().unwrap();
            // Again: the venue reads gave a plan time to take the symbols.
            if s.positions.contains_key(&a.pos) {
                return Err("already in the book".into());
            }
            for l in &p.legs {
                if let Some(h) = s.holder(&l.exchange, &l.symbol) {
                    return Err(format!("{} {} belongs to position {h}", l.exchange, l.symbol));
                }
            }
            s.positions.insert(p.pos, p.clone());
            self.save(&s);
        }
        let legs: Vec<String> = p.legs.iter().map(|l| format!("{} {} {:?} {}", l.exchange, l.symbol, l.side, l.held)).collect();
        let mut line = format!("{} {} taken: {} ({notional:.2} USDT)", p.pos, p.strategy, legs.join(" | "));
        self.alert(Level::Info, "adopted", line.clone(), Some(p.pos));
        for n in notes {
            self.alert(Level::Warn, "adopted", format!("{}: {n}", p.pos), Some(p.pos));
            line.push_str(&format!("\n    {n}"));
        }
        Ok(line)
    }

    /// The position and its symbols are not the bot's yet, and the limits
    /// leave room for it.
    fn adopt_free(&self, a: &Adopt) -> Result<(), String> {
        let s = self.state.lock().unwrap();
        if s.positions.contains_key(&a.pos) {
            return Err("already in the book".into());
        }
        if a.legs[0].exchange == a.legs[1].exchange && a.legs[0].symbol == a.legs[1].symbol {
            return Err("both legs on one symbol".into());
        }
        for l in &a.legs {
            if let Some(h) = s.holder(&l.exchange, &l.symbol) {
                return Err(format!("{} {} belongs to position {h}", l.exchange, l.symbol));
            }
            if s.pending.values().any(|p| p.exchange == l.exchange && p.symbol == l.symbol) {
                return Err(format!("{} {}: an order of the bot is still out there", l.exchange, l.symbol));
            }
            let n = l.cost.abs();
            if self.limits.max_leg_usdt > 0.0 && n > self.limits.max_leg_usdt * 1.001 {
                return Err(format!("{} leg {n:.2} over the leg limit {}", l.exchange, self.limits.max_leg_usdt));
            }
        }
        if self.limits.max_positions > 0 && s.positions.len() as u32 >= self.limits.max_positions {
            return Err(format!("{} positions held, the limit is {}", s.positions.len(), self.limits.max_positions));
        }
        let open: f64 = s.positions.values().map(|p| p.notional()).sum();
        let notional: f64 = a.legs.iter().map(|l| l.cost.abs()).sum();
        if self.limits.max_total_usdt > 0.0 && open + notional > self.limits.max_total_usdt * 1.001 {
            return Err(format!("open {open:.2} + {notional:.2} over the total limit {}", self.limits.max_total_usdt));
        }
        Ok(())
    }
}
