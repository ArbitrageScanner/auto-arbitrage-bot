//! Plans end to end on simulated venues.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autoarb_bot::bot::Bot;
use autoarb_bot::journal::Journal;
use autoarb_bot::state::Store;
use autoarb_bot::venue::sim::Sim;
use autoarb_bot::venue::{Rules, Venue};
use autoarb_proto::*;

struct T {
    bot: Arc<Bot>,
    events: Arc<Mutex<Vec<Envelope>>>,
    dir: std::path::PathBuf,
}

const R: Rules = Rules { step: 0.1, min_qty: 0.1, min_notional: 0.0, tick: 0.0001 };
/// A spot market with whole coins and a $5 minimum order.
const SPOT: Rules = Rules { step: 1.0, min_qty: 1.0, min_notional: 5.0, tick: 0.0001 };

impl T {
    fn new(name: &str) -> T {
        T::with_dir(name, true)
    }

    fn with_dir(name: &str, fresh: bool) -> T {
        T::with_loss_limit(name, fresh, 0.0)
    }

    fn with_loss_limit(name: &str, fresh: bool, daily_loss_usdt: f64) -> T {
        let dir = std::env::temp_dir().join(format!("autoarb-test-{name}-{}", std::process::id()));
        if fresh {
            let _ = std::fs::remove_dir_all(&dir);
        }
        std::fs::create_dir_all(&dir).unwrap();
        let a = Sim::new("okx");
        let b = Sim::new("bybit");
        a.list("ZETA-USDT-SWAP", R, 0.2500, 0.2510, 1e9);
        b.list("ZETAUSDT", R, 0.2560, 0.2570, 1e9);
        b.list("spot:ZETAUSDT", SPOT, 0.2550, 0.2555, 1e9);
        a.list("PEPE-USDT-SWAP", Rules { step: 100.0, min_qty: 100.0, min_notional: 0.0, tick: 1e-9 }, 0.0000100, 0.0000101, 1e12);
        b.list("1000PEPEUSDT", Rules { step: 1.0, min_qty: 1.0, min_notional: 0.0, tick: 1e-6 }, 0.0103, 0.0104, 1e9);
        let mut m = HashMap::new();
        m.insert("okx".to_string(), Arc::new(Venue::Sim(a)));
        m.insert("bybit".to_string(), Arc::new(Venue::Sim(b)));
        let events = Arc::new(Mutex::new(Vec::new()));
        let e2 = events.clone();
        let journal = Journal::open(&dir, Box::new(move |e| e2.lock().unwrap().push(e.clone()))).unwrap();
        let limits = Limits {
            max_leg_usdt: 1000.0,
            max_total_usdt: 3000.0,
            max_positions: 3,
            max_leverage: 5.0,
            daily_loss_usdt,
            exchanges: vec!["okx".into(), "bybit".into()],
        };
        let bot = Bot::new(Arc::new(m), limits, Store::new(&dir), journal).unwrap();
        bot.assume_ready();
        T { bot, events, dir }
    }

    fn sim(&self, name: &str) -> &Sim {
        match self.bot.venues[name].as_ref() {
            Venue::Sim(s) => s,
            _ => unreachable!(),
        }
    }

    async fn run(&self, c: Command) {
        self.bot.handle(c);
        for _ in 0..400 {
            if self.bot.running() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("plan did not finish");
    }

    fn done(&self, plan: u64) -> PlanDone {
        let events = self.events.lock().unwrap().clone();
        let found = events.iter().find_map(|e| match &e.event {
            Event::Done(d) if d.plan == plan => Some(d.clone()),
            _ => None,
        });
        // Not inside the lock: the panic prints the events.
        found.unwrap_or_else(|| panic!("no done for plan {plan}: {events:?}"))
    }

    fn rejected(&self, plan: u64) -> Option<(Reject, String)> {
        self.events.lock().unwrap().iter().find_map(|e| match &e.event {
            Event::Rejected { plan: p, reason, detail } if *p == plan => Some((*reason, detail.clone())),
            _ => None,
        })
    }

    fn orders(&self, plan: u64) -> Vec<OrderReport> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|e| match &e.event {
                Event::Order(o) if o.plan == plan => Some(o.clone()),
                _ => None,
            })
            .collect()
    }

    fn has(&self, pred: impl Fn(&Event) -> bool) -> bool {
        self.events.lock().unwrap().iter().any(|e| pred(&e.event))
    }
}

impl Drop for T {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn open(plan: u64, pos: u64, qty: f64, mode: OpenMode) -> Command {
    Command::Open(Open {
        plan,
        pos,
        deadline_ms: 0,
        mode,
        legs: [
            Leg {
                exchange: "okx".into(),
                symbol: "ZETA-USDT-SWAP".into(),
                side: Side::Buy,
                qty,
                limit: 0.2515,
                stop: Some(Bracket { up: 0.31, down: 0.20 }),
                leverage: Some(3.0),
            },
            Leg {
                exchange: "bybit".into(),
                symbol: "ZETAUSDT".into(),
                side: Side::Sell,
                qty,
                limit: 0.2555,
                stop: Some(Bracket { up: 0.31, down: 0.20 }),
                leverage: Some(3.0),
            },
        ],
        first: 0,
        hedge_gap_pct: None,
        hedge_window_ms: 200,
        retry_every_ms: 20,
        strategy: "cross".into(),
    })
}

#[tokio::test]
async fn a_sequential_open_fills_both_legs_and_places_stops() {
    let t = T::new("seq");
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    let d = t.done(1);
    assert_eq!(d.outcome, Outcome::Opened, "{d:?}");
    assert_eq!(d.legs[0].held, 1000.0);
    assert_eq!(d.legs[1].held, 1000.0);
    let o = t.orders(1);
    assert_eq!(o.len(), 2);
    assert_eq!((o[0].exchange.as_str(), o[0].purpose), ("okx", Purpose::Entry));
    assert_eq!(o[1].exchange, "bybit");
    assert!(o[0].client_id.chars().all(|c| c.is_ascii_alphanumeric()));
    assert_eq!(t.sim("okx").position("ZETA-USDT-SWAP"), 1000.0);
    assert_eq!(t.sim("bybit").position("ZETAUSDT"), -1000.0);
    let s = t.sim("okx").stops();
    assert_eq!((s.len(), s[0].side, s[0].qty, s[0].down, s[0].up), (1, Side::Sell, 1000.0, 0.20, 0.31));
    let s = t.sim("bybit").stops();
    assert_eq!((s.len(), s[0].side, s[0].down, s[0].up), (1, Side::Buy, 0.20, 0.31));
}

#[tokio::test]
async fn the_hedge_is_retried_until_it_fills() {
    let t = T::new("retry");
    t.sim("bybit").cap_fills("ZETAUSDT", &[0.0, 0.0, 400.0]);
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    let d = t.done(1);
    assert_eq!(d.outcome, Outcome::Opened);
    let hedges: Vec<_> = t.orders(1).into_iter().filter(|o| o.exchange == "bybit").collect();
    assert_eq!(hedges.len(), 4, "{hedges:?}");
    assert_eq!(hedges[3].qty, 600.0);
    assert_eq!(t.sim("bybit").position("ZETAUSDT"), -1000.0);
}

#[tokio::test]
async fn a_hedge_that_never_fills_unwinds_the_first_leg() {
    let t = T::new("unwind");
    t.sim("bybit").set_book("ZETAUSDT", 0.2500, 0.2510); // under our sell limit
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    let d = t.done(1);
    assert_eq!(d.outcome, Outcome::Unwound);
    assert!(d.legs.is_empty());
    let last = t.orders(1).pop().unwrap();
    assert_eq!((last.purpose, last.reduce_only, last.limit, last.filled), (Purpose::Unwind, true, None, 1000.0));
    assert_eq!(t.sim("okx").position("ZETA-USDT-SWAP"), 0.0);
    assert!(t.sim("okx").stops().is_empty());
    assert!(t.bot.positions().is_empty());
}

#[tokio::test]
async fn a_partial_hedge_keeps_the_matched_part() {
    let t = T::new("partial");
    t.sim("bybit").cap_fills("ZETAUSDT", &[600.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]);
    t.sim("bybit").set_book("ZETAUSDT", 0.2560, 0.2570);
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    let d = t.done(1);
    assert_eq!(d.outcome, Outcome::Opened, "{d:?}");
    assert_eq!((d.legs[0].held, d.legs[1].held), (600.0, 600.0));
    assert_eq!(t.sim("okx").position("ZETA-USDT-SWAP"), 600.0);
    assert_eq!(t.sim("okx").stops()[0].qty, 600.0);
}

#[tokio::test]
async fn a_missed_first_leg_opens_nothing() {
    let t = T::new("miss");
    t.sim("okx").set_book("ZETA-USDT-SWAP", 0.2550, 0.2560); // ask above our buy limit
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    assert_eq!(t.done(1).outcome, Outcome::NotFilled);
    assert_eq!(t.orders(1).len(), 1);
    assert!(t.sim("bybit").sent().is_empty());
    assert!(t.bot.positions().is_empty());
}

#[tokio::test]
async fn a_parallel_open_evens_out_and_unwinds_the_excess() {
    let t = T::new("par");
    // Leg 0 fills 300 and never more; leg 1 fills everything.
    t.sim("okx").cap_fills("ZETA-USDT-SWAP", &[300.0; 20]);
    t.sim("okx").cap_fills("ZETA-USDT-SWAP", &[0.0; 20]);
    t.run(open(1, 10, 1000.0, OpenMode::Parallel)).await;
    let d = t.done(1);
    assert_eq!(d.outcome, Outcome::Opened, "{d:?}");
    // 300 first, then the leg-0 retries add 300 each while caps last.
    let (h0, h1) = (d.legs[0].held, d.legs[1].held);
    assert_eq!(h0, h1);
    assert_eq!(t.sim("bybit").position("ZETAUSDT"), -h1);
    assert!(t.orders(1).iter().any(|o| o.purpose == Purpose::Hedge && o.exchange == "okx"));
}

#[tokio::test]
async fn units_differ_by_the_hedge_ratio() {
    let t = T::new("ratio");
    let c = Command::Open(Open {
        plan: 1,
        pos: 10,
        deadline_ms: 0,
        mode: OpenMode::Sequential,
        legs: [
            Leg {
                exchange: "okx".into(),
                symbol: "PEPE-USDT-SWAP".into(),
                side: Side::Buy,
                qty: 20_012_345.0,
                limit: 0.0000102,
                stop: None,
                leverage: None,
            },
            Leg {
                exchange: "bybit".into(),
                symbol: "1000PEPEUSDT".into(),
                side: Side::Sell,
                qty: 20_012.345,
                limit: 0.0102,
                stop: None,
                leverage: None,
            },
        ],
        first: 0,
        hedge_gap_pct: None,
        hedge_window_ms: 100,
        retry_every_ms: 20,
        strategy: String::new(),
    });
    t.run(c).await;
    let d = t.done(1);
    assert_eq!(d.outcome, Outcome::Opened, "{d:?}");
    assert_eq!((d.legs[0].held, d.legs[1].held), (20_012_000.0, 20_012.0));
}

#[tokio::test]
async fn limits_and_duplicates_are_refused() {
    let t = T::new("limits");
    t.run(open(1, 10, 5000.0, OpenMode::Sequential)).await; // 5000 × 0.25 > 1000
    assert_eq!(t.rejected(1).unwrap().0, Reject::Limit);
    t.run(open(2, 10, 1000.0, OpenMode::Sequential)).await;
    assert_eq!(t.done(2).outcome, Outcome::Opened);
    t.run(open(2, 11, 1000.0, OpenMode::Sequential)).await;
    assert_eq!(t.rejected(2).unwrap().0, Reject::Duplicate);
    t.run(open(3, 11, 1000.0, OpenMode::Sequential)).await; // same symbols as position 10
    assert_eq!(t.rejected(3).unwrap().0, Reject::Busy);
    let mut late = open(4, 12, 1000.0, OpenMode::Sequential);
    if let Command::Open(o) = &mut late {
        o.deadline_ms = 1;
    }
    t.run(late).await;
    assert_eq!(t.rejected(4).unwrap().0, Reject::Expired);
    t.bot.set_paused(true);
    t.run(open(5, 13, 100.0, OpenMode::Sequential)).await;
    assert_eq!(t.rejected(5).unwrap().0, Reject::Paused);
    t.run(Command::Halt { reason: "maintenance".into() }).await;
    t.bot.set_paused(false);
    t.run(open(6, 13, 100.0, OpenMode::Sequential)).await;
    assert_eq!(t.rejected(6).unwrap().0, Reject::Paused);
}

#[tokio::test]
async fn a_close_retries_its_limit_then_goes_to_market() {
    let t = T::new("close");
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    // Leg 0 (long okx) sells at ≥ 0.2600: the bid is 0.2500, never there.
    let c = Command::Close(Close {
        plan: 2,
        pos: 10,
        deadline_ms: 0,
        legs: vec![CloseLeg { leg: 0, qty: None, limit: Some(0.2600) }, CloseLeg { leg: 1, qty: None, limit: Some(0.2600) }],
        window_ms: 100,
        retry_every_ms: 20,
        market_after: true,
        reason: "take_profit".into(),
    });
    t.run(c).await;
    let d = t.done(2);
    assert_eq!(d.outcome, Outcome::Closed, "{d:?}");
    assert!(d.legs.is_empty());
    let exits = t.orders(2);
    assert!(exits.iter().any(|o| o.exchange == "okx" && o.limit.is_none() && o.filled == 1000.0));
    // Leg 1 (short bybit) buys at ≤ 0.2600: the ask 0.2570 fills at once.
    assert_eq!(exits.iter().filter(|o| o.exchange == "bybit").count(), 1);
    assert_eq!(t.sim("okx").position("ZETA-USDT-SWAP"), 0.0);
    assert!(t.sim("okx").stops().is_empty() && t.sim("bybit").stops().is_empty());
    assert!(t.bot.positions().is_empty());
}

#[tokio::test]
async fn a_cancelled_close_stops_and_reports_partial() {
    let t = T::new("cancel");
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    let c = Command::Close(Close {
        plan: 2,
        pos: 10,
        deadline_ms: 0,
        legs: vec![CloseLeg { leg: 0, qty: None, limit: Some(0.2600) }],
        window_ms: 5000,
        retry_every_ms: 20,
        market_after: true,
        reason: String::new(),
    });
    t.bot.handle(c);
    tokio::time::sleep(Duration::from_millis(60)).await;
    t.bot.handle(Command::Cancel { plan: 2 });
    for _ in 0..100 {
        if t.bot.running() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let d = t.done(2);
    assert_eq!(d.outcome, Outcome::Partial);
    assert_eq!(d.legs[0].held, 1000.0);
    // The stop was re-placed for what is held.
    assert_eq!(t.sim("okx").stops().len(), 1);
}

#[tokio::test]
async fn a_leg_lost_on_its_venue_closes_the_other() {
    let t = T::new("lost");
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    t.sim("bybit").flatten("ZETAUSDT"); // the bybit stop fired
    t.bot.tick().await;
    assert!(!t.has(|e| matches!(e, Event::LegLost { .. })), "one round is not enough");
    t.bot.tick().await;
    assert!(t.has(|e| matches!(e, Event::LegLost { pos: 10, leg: 1, .. })));
    assert!(t.has(|e| matches!(e, Event::Alert(a) if a.code == "leg_lost")));
    assert!(t.has(|e| matches!(e, Event::Order(o) if o.purpose == Purpose::Rescue && o.filled == 1000.0)));
    assert_eq!(t.sim("okx").position("ZETA-USDT-SWAP"), 0.0);
    assert!(t.sim("okx").stops().is_empty());
    assert!(t.bot.positions().is_empty());
}

#[tokio::test]
async fn positions_survive_a_restart() {
    {
        let t = T::with_dir("restart", true);
        t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
        std::mem::forget(t); // keep the directory
    }
    let t = T::with_dir("restart", false);
    let p = t.bot.positions();
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].legs[1].held, 1000.0);
    t.run(open(1, 11, 100.0, OpenMode::Sequential)).await;
    assert_eq!(t.rejected(1).unwrap().0, Reject::Duplicate, "plan ids are remembered");
}

#[tokio::test]
async fn repairs_and_stops() {
    let t = T::new("repair");
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    t.run(Command::SetStops(SetStops { plan: 2, pos: 10, stops: [Some(Bracket { up: 0.30, down: 0.21 }), None] })).await;
    assert_eq!(t.done(2).outcome, Outcome::Ran);
    assert_eq!(t.sim("okx").stops()[0].down, 0.21);
    assert!(t.sim("bybit").stops().is_empty());
    let o = Command::Order(Order {
        plan: 3,
        deadline_ms: 0,
        exchange: "bybit".into(),
        symbol: "ZETAUSDT".into(),
        side: Side::Buy,
        qty: 400.0,
        limit: None,
        reduce_only: true,
        pos: Some(10),
        leg: Some(1),
    });
    t.run(o).await;
    assert_eq!(t.done(3).legs[1].held, 600.0);
    // An opening order without a limit is refused.
    let o = Command::Order(Order {
        plan: 4,
        deadline_ms: 0,
        exchange: "okx".into(),
        symbol: "PEPE-USDT-SWAP".into(),
        side: Side::Buy,
        qty: 100.0,
        limit: None,
        reduce_only: false,
        pos: None,
        leg: None,
    });
    t.run(o).await;
    assert_eq!(t.rejected(4).unwrap().0, Reject::Invalid);
}

#[tokio::test]
async fn opens_wait_until_the_bot_is_ready() {
    let t = T::new("ready");
    // A second bot on the same venues, fresh: no clock sync, no venue read.
    let dir = t.dir.join("fresh");
    let journal = Journal::open(&dir, Box::new(|_| {})).unwrap();
    let raw = Bot::new(t.bot.venues.clone(), t.bot.limits.clone(), Store::new(&dir), journal).unwrap();
    let log = || std::fs::read_to_string(dir.join("journal/events.jsonl")).unwrap();
    raw.handle(open(1, 10, 100.0, OpenMode::Sequential));
    assert!(log().contains(r#""type":"rejected","plan":1,"reason":"not_ready""#), "{}", log());
    raw.tick().await;
    raw.handle(open(2, 10, 100.0, OpenMode::Sequential));
    assert!(log().contains(r#""plan":2,"reason":"not_ready""#), "the clock is still not synced");
    raw.mark_synced();
    raw.handle(open(3, 10, 100.0, OpenMode::Sequential));
    for _ in 0..100 {
        if raw.running() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(log().contains(r#""type":"done","plan":3,"pos":10,"outcome":"opened""#), "{}", log());
}

#[tokio::test]
async fn a_position_the_bot_did_not_open_blocks_its_symbol() {
    let t = T::new("foreign");
    // The client holds ZETA on bybit by hand.
    t.sim("bybit").place(&autoarb_bot::venue::OrderSpec {
        client_id: "manual".into(),
        symbol: "ZETAUSDT".into(),
        side: Side::Buy,
        qty: 50.0,
        limit: None,
        reduce_only: false,
    });
    t.bot.tick().await;
    assert!(t.has(|e| matches!(e, Event::Alert(a) if a.code == "foreign_position" && a.text.contains("bybit ZETAUSDT 50"))));
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    let (r, d) = t.rejected(1).unwrap();
    assert_eq!(r, Reject::Busy, "{d}");
    // Reported once, not every round.
    t.bot.tick().await;
    let n = t.events.lock().unwrap().iter().filter(|e| matches!(&e.event, Event::Alert(a) if a.code == "foreign_position")).count();
    assert_eq!(n, 1);
}

#[tokio::test]
async fn both_legs_gone_are_booked_without_orders() {
    let t = T::new("bothlost");
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    t.sim("okx").flatten("ZETA-USDT-SWAP");
    t.sim("bybit").flatten("ZETAUSDT");
    let sent = t.sim("okx").sent().len() + t.sim("bybit").sent().len();
    t.bot.tick().await;
    t.bot.tick().await;
    assert_eq!(t.sim("okx").sent().len() + t.sim("bybit").sent().len(), sent, "no orders on flat legs");
    assert!(t.bot.positions().is_empty());
    let lost = t.events.lock().unwrap().iter().filter(|e| matches!(e.event, Event::LegLost { pos: 10, .. })).count();
    assert_eq!(lost, 2);
    assert!(t.has(|e| matches!(e, Event::Done(d) if d.pos == Some(10) && d.outcome == Outcome::Closed && d.plan == 0)));
}

#[tokio::test]
async fn close_all_closes_everything_and_pauses() {
    let t = T::new("closeall");
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    let mut o = open(2, 11, 1000.0, OpenMode::Sequential);
    if let Command::Open(o) = &mut o {
        o.legs[0].symbol = "PEPE-USDT-SWAP".into();
        o.legs[0].qty = 10_000_000.0;
        o.legs[0].limit = 0.0000102;
        o.legs[1].symbol = "1000PEPEUSDT".into();
        o.legs[1].qty = 10_000.0;
        o.legs[1].limit = 0.0102;
    }
    t.run(o).await;
    assert_eq!(t.bot.positions().len(), 2);
    let answer = autoarb_bot::control::run(&t.bot, "close-all").await;
    assert!(answer.contains("nothing left open"), "{answer}");
    assert!(t.bot.positions().is_empty());
    for (v, sym) in [("okx", "ZETA-USDT-SWAP"), ("bybit", "ZETAUSDT"), ("okx", "PEPE-USDT-SWAP"), ("bybit", "1000PEPEUSDT")] {
        assert_eq!(t.sim(v).position(sym), 0.0, "{v} {sym}");
    }
    assert!(t.sim("okx").stops().is_empty() && t.sim("bybit").stops().is_empty());
    t.run(open(3, 12, 100.0, OpenMode::Sequential)).await;
    assert_eq!(t.rejected(3).unwrap().0, Reject::Paused);
    autoarb_bot::control::run(&t.bot, "resume").await;
    t.run(open(4, 12, 100.0, OpenMode::Sequential)).await;
    assert_eq!(t.done(4).outcome, Outcome::Opened);
}

#[tokio::test]
async fn the_control_socket_answers() {
    let t = T::new("socket");
    let path = t.dir.join("control.sock");
    tokio::spawn(autoarb_bot::control::serve(t.bot.clone(), path.clone()));
    for _ in 0..50 {
        if path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let a = autoarb_bot::control::send(&path, "pause").await.unwrap();
    assert!(a.starts_with("paused"), "{a}");
    assert!(t.has(|e| matches!(e, Event::Alert(a) if a.code == "paused")));
    let a = autoarb_bot::control::send(&path, "status").await.unwrap();
    assert!(a.starts_with("0 positions"), "{a}");
    assert!(autoarb_bot::control::send(&t.dir.join("nope.sock"), "pause").await.is_err());
}

#[tokio::test]
async fn a_venue_that_did_not_answer_takes_no_opens() {
    let t = T::new("stale");
    t.sim("bybit").set_down(true);
    t.bot.tick().await;
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    let (r, d) = t.rejected(1).unwrap();
    assert_eq!(r, Reject::Exchange, "{d}");
    t.sim("bybit").set_down(false);
    t.bot.tick().await;
    t.run(open(2, 10, 1000.0, OpenMode::Sequential)).await;
    assert_eq!(t.done(2).outcome, Outcome::Opened);
}

#[tokio::test]
async fn a_stop_that_failed_is_placed_again_and_liquidation_is_checked() {
    let t = T::new("mend");
    t.sim("bybit").refuse_stops(true);
    t.run(open(1, 10, 1000.0, OpenMode::Sequential)).await;
    assert!(t.sim("bybit").stops().is_empty());
    t.bot.tick().await;
    t.bot.tick().await;
    let failed = t.events.lock().unwrap().iter().filter(|e| matches!(&e.event, Event::Alert(a) if a.code == "stop_failed")).count();
    assert_eq!(failed, 1, "one alert, not one per round");
    t.sim("bybit").refuse_stops(false);
    // The short bybit leg's stop 0.31 is above its liquidation at 0.30.
    t.sim("bybit").set_liq("ZETAUSDT", 0.30);
    t.bot.tick().await;
    assert_eq!(t.sim("bybit").stops().len(), 1);
    assert!(t.has(|e| matches!(e, Event::Alert(a) if a.code == "stop_placed")));
    assert!(t.has(|e| matches!(e, Event::Alert(a) if a.code == "stop_past_liquidation" && a.text.contains("0.31"))));
}

/// Spot and perpetual on one venue: buy the coin, short its perpetual.
fn spot_perp(plan: u64, pos: u64, qty: f64) -> Command {
    let Command::Open(mut o) = open(plan, pos, qty, OpenMode::Sequential) else { unreachable!() };
    o.legs[0] =
        Leg { exchange: "bybit".into(), symbol: "spot:ZETAUSDT".into(), side: Side::Buy, qty, limit: 0.2560, stop: None, leverage: None };
    o.strategy = "spot-perp".into();
    Command::Open(o)
}

#[tokio::test]
async fn spot_perp_buys_the_coin_shorts_the_perpetual_and_stops_only_the_perpetual() {
    let t = T::new("spot-perp");
    t.run(spot_perp(1, 10, 1000.0)).await;
    let d = t.done(1);
    assert_eq!(d.outcome, Outcome::Opened, "{d:?}");
    // The spot fee came out of the coins: the short matches what arrived.
    assert!((d.legs[0].held - 999.5).abs() < 1e-9, "{d:?}");
    assert!((d.legs[1].held - 999.5).abs() < 1e-9, "{d:?}");
    assert!((t.sim("bybit").position("spot:ZETAUSDT") - 999.5).abs() < 1e-9);
    let s = t.sim("bybit").stops();
    assert_eq!((s.len(), s[0].symbol.as_str(), s[0].side), (1, "ZETAUSDT", Side::Buy));
}

#[tokio::test]
async fn spot_legs_buy_without_stops() {
    let t = T::new("spot-rules");
    let Command::Open(mut o) = spot_perp(1, 10, 100.0) else { unreachable!() };
    o.legs[0].side = Side::Sell;
    o.legs[1].side = Side::Buy;
    t.run(Command::Open(o)).await;
    assert_eq!(t.rejected(1).unwrap().0, Reject::Invalid);
    let Command::Open(mut o) = spot_perp(2, 11, 100.0) else { unreachable!() };
    o.legs[0].stop = Some(Bracket { up: 0.3, down: 0.2 });
    t.run(Command::Open(o)).await;
    let (r, why) = t.rejected(2).unwrap();
    assert_eq!(r, Reject::Invalid, "{why}");
    assert!(why.contains("spot"), "{why}");
}

#[tokio::test]
async fn a_spot_wallet_apart_pays_the_spot_leg_in_full() {
    let t = T::new("spot-wallet");
    t.sim("bybit").split_wallets(100.0);
    t.bot.tick().await;
    t.run(spot_perp(1, 10, 1000.0)).await;
    let (r, why) = t.rejected(1).unwrap();
    assert_eq!(r, Reject::Limit);
    assert!(why.contains("spot USDT 100.00"), "{why}");
    t.sim("bybit").split_wallets(300.0);
    t.bot.tick().await;
    t.run(spot_perp(2, 10, 1000.0)).await;
    assert_eq!(t.done(2).outcome, Outcome::Opened);
}

#[tokio::test]
async fn closing_a_spot_leg_leaves_the_dust_and_the_position_goes() {
    let t = T::new("spot-dust");
    t.run(spot_perp(1, 10, 1000.0)).await;
    let close = Close {
        plan: 2,
        pos: 10,
        deadline_ms: 0,
        legs: vec![CloseLeg { leg: 0, qty: None, limit: None }, CloseLeg { leg: 1, qty: None, limit: None }],
        window_ms: 1000,
        retry_every_ms: 20,
        market_after: true,
        reason: "exit".into(),
    };
    t.run(Command::Close(close)).await;
    let d = t.done(2);
    assert_eq!(d.outcome, Outcome::Closed, "{d:?}");
    assert!(t.bot.positions().is_empty(), "{:?}", t.bot.positions());
    // 999 whole coins sold; half a coin is under the lot and stays.
    assert!((t.sim("bybit").position("spot:ZETAUSDT") - 0.5).abs() < 1e-9);
    assert_eq!(t.sim("bybit").position("ZETAUSDT"), 0.0);
    assert!(t.sim("bybit").stops().is_empty());
}

#[tokio::test]
async fn the_clients_own_coins_are_not_a_foreign_position() {
    let t = T::new("spot-own");
    t.sim("bybit").hold("spot:ZETAUSDT", 50.0, 0.25);
    t.bot.tick().await;
    assert!(!t.has(|e| matches!(e, Event::Alert(a) if a.code == "foreign_position")));
    t.run(spot_perp(1, 10, 1000.0)).await;
    assert_eq!(t.done(1).outcome, Outcome::Opened);
    t.bot.tick().await;
    t.bot.tick().await;
    assert!(!t.has(|e| matches!(e, Event::LegLost { .. })));
}

#[tokio::test]
async fn a_fired_perpetual_stop_sells_the_coin() {
    let t = T::new("spot-perp-lost");
    t.run(spot_perp(1, 10, 1000.0)).await;
    t.sim("bybit").flatten("ZETAUSDT"); // the perpetual's bracket fired
    t.bot.tick().await;
    t.bot.tick().await;
    assert!(t.has(|e| matches!(e, Event::LegLost { pos: 10, leg: 1, .. })));
    assert!(t.has(|e| matches!(e, Event::Order(o) if o.purpose == Purpose::Rescue && o.symbol == "spot:ZETAUSDT" && o.filled == 999.0)));
    assert!((t.sim("bybit").position("spot:ZETAUSDT") - 0.5).abs() < 1e-9);
    assert!(t.bot.positions().is_empty(), "{:?}", t.bot.positions());
}

#[tokio::test]
async fn the_first_leg_can_be_either() {
    let t = T::new("first-leg");
    let Command::Open(mut o) = open(1, 10, 1000.0, OpenMode::Sequential) else { unreachable!() };
    o.first = 1;
    t.run(Command::Open(o)).await;
    assert_eq!(t.done(1).outcome, Outcome::Opened);
    let o = t.orders(1);
    assert_eq!((o[0].exchange.as_str(), o[0].purpose), ("bybit", Purpose::Entry));
    assert_eq!((o[1].exchange.as_str(), o[1].purpose), ("okx", Purpose::Hedge));
}

#[tokio::test]
async fn a_hedge_gap_prices_the_hedge_from_the_first_fill() {
    let t = T::new("hedge-gap");
    // The coin cost 0.2555; the short sells at the 0.2560 bid only while
    // that is at least the gap above.
    let Command::Open(mut o) = spot_perp(1, 10, 1000.0) else { unreachable!() };
    o.hedge_gap_pct = Some(0.1);
    o.legs[1].limit = 0.30; // ignored with a gap
    t.run(Command::Open(o)).await;
    assert_eq!(t.done(1).outcome, Outcome::Opened);
    let h = t.orders(1).into_iter().find(|r| r.leg == Some(1)).unwrap();
    assert!((h.limit.unwrap() - 0.2555 * 1.001).abs() < 1e-9, "{h:?}");
    let t = T::new("hedge-gap-far");
    let Command::Open(mut o) = spot_perp(2, 11, 1000.0) else { unreachable!() };
    o.hedge_gap_pct = Some(0.5);
    o.hedge_window_ms = 60;
    t.run(Command::Open(o)).await;
    assert_eq!(t.done(2).outcome, Outcome::Unwound, "0.2560 is under 0.2555 × 1.005");
}

fn adopt_req(pos: u64, held_perp: f64, held_spot: f64) -> autoarb_bot::bot::Adopt {
    serde_json::from_value(serde_json::json!({
        "pos": pos,
        "strategy": "spot-perp",
        "opened_ms": 1_766_000_000_000i64,
        "legs": [
            {"exchange": "bybit", "symbol": "spot:ZETAUSDT", "side": "buy", "held": held_spot, "cost": held_spot * 0.255},
            {"exchange": "okx", "symbol": "ZETA-USDT-SWAP", "side": "sell", "held": held_perp, "cost": held_perp * 0.25},
        ],
    }))
    .unwrap()
}

#[tokio::test]
async fn held_positions_are_taken_in_with_their_stops_and_close_like_our_own() {
    let t = T::new("adopt");
    t.sim("bybit").hold("spot:ZETAUSDT", 400.5, 0.255);
    t.sim("okx").hold("ZETA-USDT-SWAP", -400.0, 0.25);
    // The account's former trader left its bracket on the venue.
    t.sim("okx")
        .place_bracket(&autoarb_bot::venue::BracketSpec {
            client_id: "old7x9".into(),
            symbol: "ZETA-USDT-SWAP".into(),
            side: Side::Buy,
            qty: 400.0,
            up: 0.40,
            down: 0.10,
        })
        .unwrap();
    let res = t.bot.adopt(&[adopt_req(9, 400.0, 400.5)], "old").await;
    assert!(res[0].is_ok(), "{res:?}");
    let p = &t.bot.positions()[0];
    assert_eq!((p.pos, p.strategy.as_str(), p.opened_ms), (9, "spot-perp", 1_766_000_000_000));
    assert_eq!(p.legs[1].stop_client, "old7x9");
    assert_eq!(p.legs[0].stop_client, "");
    assert!((p.notional() - (400.5 * 0.255 + 100.0)).abs() < 1e-9);
    assert!(t.sim("okx").sent().is_empty() && t.sim("bybit").sent().is_empty(), "adopting orders nothing");
    assert!(t.has(|e| matches!(e, Event::Alert(a) if a.code == "adopted" && a.pos == Some(9))));
    // The book is saved: a restart keeps the position.
    assert_eq!(Store::new(&t.dir).load().unwrap().positions[&9].legs[1].held, 400.0);

    // The server's stops replace the old bracket.
    t.run(Command::SetStops(SetStops { plan: 2, pos: 9, stops: [None, Some(Bracket { up: 0.30, down: 0.20 })] })).await;
    let stops = t.sim("okx").stops();
    assert_eq!(stops.len(), 1, "{stops:?}");
    assert!(stops[0].client_id.starts_with("aa") && stops[0].up == 0.30, "{stops:?}");

    // And it closes like a position the bot opened.
    t.run(Command::Close(Close {
        plan: 3,
        pos: 9,
        deadline_ms: 0,
        legs: vec![CloseLeg { leg: 0, qty: None, limit: None }, CloseLeg { leg: 1, qty: None, limit: None }],
        window_ms: 100,
        retry_every_ms: 20,
        market_after: true,
        reason: "take_profit".into(),
    }))
    .await;
    assert_eq!(t.done(3).outcome, Outcome::Closed, "{:?}", t.done(3));
    assert!(t.bot.positions().is_empty());
    assert_eq!(t.sim("okx").position("ZETA-USDT-SWAP"), 0.0);
    assert!(t.sim("okx").stops().is_empty());
}

#[tokio::test]
async fn positions_the_venues_do_not_hold_are_refused() {
    let t = T::new("adopt-refused");
    t.sim("bybit").hold("spot:ZETAUSDT", 400.0, 0.255);
    t.sim("okx").hold("ZETA-USDT-SWAP", -300.0, 0.25);
    let refused = |r: &Result<String, String>, what: &str| {
        let e = r.as_ref().expect_err("refused");
        assert!(e.contains(what), "{e}");
    };
    // Less held than the leg says.
    refused(&t.bot.adopt(&[adopt_req(1, 400.0, 400.0)], "old").await[0], "the venue holds -300");
    // Held on the other side.
    t.sim("okx").hold("ZETA-USDT-SWAP", 400.0, 0.25);
    refused(&t.bot.adopt(&[adopt_req(1, 400.0, 400.0)], "old").await[0], "the venue holds 400");
    // Fewer coins than the spot leg.
    t.sim("okx").hold("ZETA-USDT-SWAP", -400.0, 0.25);
    refused(&t.bot.adopt(&[adopt_req(1, 400.0, 500.0)], "old").await[0], "spot:ZETAUSDT");
    // An exchange the client did not tick.
    let mut a = adopt_req(1, 400.0, 400.0);
    a.legs[0].exchange = "gate".into();
    refused(&t.bot.adopt(&[a], "").await[0], "gate is not among");
    // Over the leg limit (1000 USDT).
    let mut a = adopt_req(1, 400.0, 400.0);
    a.legs[1].cost = 1500.0;
    refused(&t.bot.adopt(&[a], "").await[0], "leg limit");
    assert!(t.bot.positions().is_empty());

    // Taken once; the same position or its symbols again are refused.
    let res = t.bot.adopt(&[adopt_req(1, 400.0, 400.0), adopt_req(1, 400.0, 400.0), adopt_req(2, 400.0, 400.0)], "old").await;
    assert!(res[0].is_ok(), "{res:?}");
    refused(&res[1], "already in the book");
    refused(&res[2], "belongs to position 1");
    assert_eq!(t.bot.positions().len(), 1);
}

#[tokio::test]
async fn the_control_socket_takes_an_adopt_request() {
    let t = T::new("adopt-control");
    t.sim("bybit").hold("spot:ZETAUSDT", 400.0, 0.255);
    t.sim("okx").hold("ZETA-USDT-SWAP", -400.0, 0.25);
    let req =
        autoarb_bot::control::AdoptRequest { stops: "old".into(), positions: vec![adopt_req(5, 400.0, 400.0), adopt_req(6, 1.0, 1.0)] };
    let answer = autoarb_bot::control::run(&t.bot, &format!("adopt {}", serde_json::to_string(&req).unwrap())).await;
    assert!(answer.starts_with("1 of 2 taken"), "{answer}");
    assert!(answer.contains("refused 6: bybit spot:ZETAUSDT belongs to position 5"), "{answer}");
    assert!(answer.contains("no stop on the venue"), "{answer}");
    assert!(autoarb_bot::control::run(&t.bot, "adopt {").await.starts_with("adopt: "));
}

fn snapshot(t: &T) -> autoarb_proto::Snapshot {
    match t.bot.journal.latest_snapshot().map(|e| e.event) {
        Some(Event::Snapshot(s)) => s,
        other => panic!("no snapshot: {other:?}"),
    }
}

/// The coins a spot leg bought are capital: buying them is no loss, and
/// the daily limit sees their price fall (in two rounds running, so that
/// a buy caught between the balance and coin reads cannot trip it).
#[tokio::test]
async fn spot_coins_count_as_capital_at_the_bid() {
    let t = T::with_loss_limit("spot-capital", true, 5.0);
    t.bot.tick().await;
    t.run(spot_perp(1, 10, 1000.0)).await;
    assert_eq!(t.done(1).outcome, Outcome::Opened);
    t.bot.tick().await;
    t.bot.tick().await;
    let s = snapshot(&t);
    assert_eq!(s.halted, "", "{s:?}");
    assert!(!t.has(|e| matches!(e, Event::Alert(a) if a.code == "daily_loss")));
    // The bid, and the entry and P&L from the leg's cost.
    let v = s.venue_positions.iter().find(|v| v.symbol == "spot:ZETAUSDT").unwrap();
    assert_eq!(v.mark_px, 0.2550);
    assert!((v.entry_px - 0.2555).abs() < 1e-6, "{v:?}");
    assert!((v.upnl - (999.5 * 0.2550 - 999.5 * v.entry_px)).abs() < 1e-9, "{v:?}");

    // The coin falls 0.255 → 0.20: about 55 down, past the limit of 5.
    t.sim("bybit").set_book("spot:ZETAUSDT", 0.2000, 0.2005);
    t.bot.tick().await;
    assert_eq!(snapshot(&t).halted, "", "one round is not enough");
    t.bot.tick().await;
    assert_ne!(snapshot(&t).halted, "");
    assert!(t.has(|e| matches!(e, Event::Alert(a) if a.code == "daily_loss")));
}

/// A coin without a price leaves the capital unknown: no daily-loss
/// verdict on a number that leaves it out.
#[tokio::test]
async fn a_coin_without_a_bid_leaves_the_capital_unknown() {
    let t = T::with_loss_limit("spot-nobid", true, 5.0);
    t.bot.tick().await;
    t.run(spot_perp(1, 10, 1000.0)).await;
    t.sim("bybit").set_book("spot:ZETAUSDT", 0.0, 0.2555);
    for _ in 0..3 {
        t.bot.tick().await;
    }
    assert_eq!(snapshot(&t).halted, "");
    assert!(!t.has(|e| matches!(e, Event::Alert(a) if a.code == "daily_loss")));
}
