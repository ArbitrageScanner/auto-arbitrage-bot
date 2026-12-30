//! What the bot holds: positions by the server's id, orders whose final
//! state is not known yet, plan ids already seen, pause and halt flags. Saved
//! to `state.json` (write to a temp file, then rename) after every change.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use autoarb_proto::{BotPosition, Bracket, LegState, Purpose, Side};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Leg {
    pub exchange: String,
    pub symbol: String,
    /// The side the leg was opened with.
    pub side: Side,
    /// Base units held, ≥ 0.
    pub held: f64,
    /// Quote paid or received for what is held (avg entry × held).
    #[serde(default)]
    pub cost: f64,
    /// The leg's emergency exits, as the server set them.
    #[serde(default)]
    pub stop: Option<Bracket>,
    /// The venue bracket placed for them; empty = none on the venue.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stop_client: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Pos {
    pub pos: u64,
    #[serde(default)]
    pub strategy: String,
    pub legs: [Leg; 2],
    pub opened_ms: i64,
    /// A plan runs on it. Saved so that a restart can tell which plans it cut.
    #[serde(default)]
    pub busy: bool,
}

impl Pos {
    pub fn view(&self) -> BotPosition {
        BotPosition { pos: self.pos, strategy: self.strategy.clone(), legs: self.leg_states(), busy: self.busy }
    }

    pub fn leg_states(&self) -> Vec<LegState> {
        self.legs
            .iter()
            .enumerate()
            .map(|(i, l)| LegState {
                leg: i as u8,
                exchange: l.exchange.clone(),
                symbol: l.symbol.clone(),
                side: l.side,
                held: l.held,
                stop: if l.stop_client.is_empty() { None } else { l.stop },
            })
            .collect()
    }

    pub fn flat(&self) -> bool {
        self.legs.iter().all(|l| l.held <= 0.0)
    }

    /// Entry notional of what is held, quote.
    pub fn notional(&self) -> f64 {
        self.legs.iter().map(|l| l.cost.abs()).sum()
    }
}

/// An order sent whose final state is not recorded yet.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Pending {
    pub client_id: String,
    pub plan: u64,
    pub pos: Option<u64>,
    pub leg: Option<u8>,
    pub purpose: Purpose,
    pub exchange: String,
    pub symbol: String,
    pub side: Side,
    pub qty: f64,
    pub limit: Option<f64>,
    pub reduce_only: bool,
    pub sent_ms: i64,
    /// The plan that sent it still waits for it. False after a restart or
    /// once the plan gave up: the monitor then looks it up on the venue.
    #[serde(skip)]
    pub live: bool,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct State {
    pub positions: BTreeMap<u64, Pos>,
    pub pending: BTreeMap<String, Pending>,
    /// Plan ids seen, newest last (bounded).
    pub seen: VecDeque<u64>,
    #[serde(skip)]
    seen_set: HashSet<u64>,
    /// Paused by the client: no opens.
    pub paused: bool,
    /// Halted by the server (reason); no opens.
    pub server_halt: String,
    /// Opens stopped by the daily loss limit until the next UTC day.
    pub loss_halt: bool,
    /// UTC day number of `day_equity`.
    pub day: i64,
    pub day_equity: f64,
}

const SEEN_MAX: usize = 100_000;

impl State {
    pub fn seen(&self, plan: u64) -> bool {
        self.seen_set.contains(&plan)
    }

    pub fn mark_seen(&mut self, plan: u64) {
        if self.seen_set.insert(plan) {
            self.seen.push_back(plan);
            while self.seen.len() > SEEN_MAX {
                if let Some(p) = self.seen.pop_front() {
                    self.seen_set.remove(&p);
                }
            }
        }
    }

    /// Why opens are refused now; empty = they are allowed.
    pub fn halted(&self) -> String {
        if self.paused {
            "paused by the client".into()
        } else if !self.server_halt.is_empty() {
            format!("halted by the server: {}", self.server_halt)
        } else if self.loss_halt {
            "daily loss limit".into()
        } else {
            String::new()
        }
    }

    /// The position holding `symbol` on `exchange`, if any (one-way venues
    /// net every order on a symbol, so two positions must never share one).
    pub fn holder(&self, exchange: &str, symbol: &str) -> Option<u64> {
        self.positions.values().find(|p| p.legs.iter().any(|l| l.exchange == exchange && l.symbol == symbol)).map(|p| p.pos)
    }
}

pub struct Store {
    path: PathBuf,
}

impl Store {
    pub fn new(dir: &Path) -> Store {
        Store { path: dir.join("state.json") }
    }

    pub fn load(&self) -> Result<State> {
        let mut s: State = match std::fs::read(&self.path) {
            Ok(b) => serde_json::from_slice(&b).with_context(|| format!("read {}", self.path.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => State::default(),
            Err(e) => return Err(e).with_context(|| format!("read {}", self.path.display())),
        };
        s.seen_set = s.seen.iter().copied().collect();
        Ok(s)
    }

    pub fn save(&self, s: &State) -> Result<()> {
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(s)?).with_context(|| format!("write {}", tmp.display()))?;
        std::fs::rename(&tmp, &self.path).with_context(|| format!("rename to {}", self.path.display()))?;
        Ok(())
    }
}
