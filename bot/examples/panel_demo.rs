//! The panel on simulated exchanges and a fake server, to look at it in a
//! browser: `cargo run -p autoarb-bot --example panel_demo -- <dir> [fresh]`.
//!
//! Without `fresh` the keys are already set (password `demo-password`, the
//! manual mode): log in and the bot trades two positions the fake server
//! opens. With `fresh` the panel starts at its first-start setup (the code
//! is printed).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use autoarb_bot::app::{App, Starter};
use autoarb_bot::config::{Config, Exchange};
use autoarb_bot::exchanges::Started;
use autoarb_bot::keys::{KeyPair, Vault};
use autoarb_bot::venue::sim::Sim;
use autoarb_bot::venue::{Rules, Venue, now_ms};
use autoarb_proto::*;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

const PASSWORD: &str = "demo-password";

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let dir = std::path::PathBuf::from(args.next().unwrap_or_else(|| "panel-demo".into()));
    let fresh = args.next().as_deref() == Some("fresh");
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("config.toml"), "data_dir = \"data\"\n[panel]\nlisten = \"127.0.0.1:8787\"\n")?;
    let cfg = Config::load(&dir.join("config.toml"))?;

    let server = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}/v1/autoarb/ws", server.local_addr()?);
    if !fresh && !Vault::exists(&cfg.secrets_path()) {
        let mut s = cfg.settings()?;
        s.server_url = url.clone();
        s.exchanges = ["okx", "bybit", "kucoin", "gate"].iter().map(|x| (x.to_string(), Exchange::default())).collect();
        s.limits.max_leg_usdt = 300.0;
        s.limits.max_total_usdt = 1200.0;
        s.limits.max_positions = 4;
        cfg.save_settings(&s)?;
        let mut v = Vault::create(&cfg.secrets_path(), PASSWORD, None)?;
        v.update(|s| {
            s.api_key = "arb_demo_0123456789".into();
            for x in ["okx", "bybit", "kucoin", "gate"] {
                let passphrase = if matches!(x, "okx" | "kucoin") { "pass".into() } else { String::new() };
                s.exchanges.insert(x.into(), KeyPair { key: format!("{x}DemoKey123"), secret: "secret".into(), passphrase });
            }
        })?;
    } else if !fresh {
        // A restart: the server address changes every run.
        let mut s = cfg.settings()?;
        s.server_url = url.clone();
        cfg.save_settings(&s)?;
    }

    let app = App::new(cfg)?;
    let venues: Arc<std::sync::Mutex<Vec<Arc<Venue>>>> = Arc::default();
    let starter: Starter = {
        let venues = venues.clone();
        Arc::new(move |settings, _secrets| {
            let venues = venues.clone();
            Box::pin(async move {
                let r = Rules { step: 1.0, min_qty: 1.0, min_notional: 0.0, tick: 0.0001 };
                let mut m = HashMap::new();
                let mut states = Vec::new();
                for x in settings.exchanges() {
                    let s = Sim::new(x);
                    s.set_wallet(match x {
                        "okx" => 412.37,
                        "bybit" => 388.10,
                        "kucoin" => 205.55,
                        _ => 190.02,
                    });
                    if matches!(x, "kucoin" | "gate") {
                        s.split_wallets(146.80);
                    }
                    s.list("ZETA-USDT-SWAP", r, 0.2500, 0.2510, 1e9);
                    s.list("ZETAUSDT", r, 0.2560, 0.2570, 1e9);
                    s.list("ORCA_USDT", r, 1.8420, 1.8440, 1e9);
                    s.list("spot:ORCA-USDT", r, 1.8100, 1.8120, 1e9);
                    let v = Arc::new(Venue::Sim(s));
                    venues.lock().unwrap().push(v.clone());
                    m.insert(x.to_string(), v);
                    let perms = Perms { read: true, trade: true, spot: true, withdraw: false, ip_bound: x != "gate", expires_ms: 0 };
                    states.push(ExchangeState { exchange: x.to_string(), ready: true, error: String::new(), perms });
                }
                tokio::time::sleep(Duration::from_millis(700)).await;
                Ok(Started {
                    venues: Arc::new(m),
                    states,
                    warnings: vec!["gate: the key is not bound to an IP address".into()],
                    streams: vec![],
                })
            })
        })
    };
    app.set_starter(starter);

    let panel = autoarb_bot::panel::bind(&app.cfg.panel.listen).await?;
    eprintln!("panel: http://{}/", app.cfg.panel.listen);
    if fresh {
        eprintln!("setup code {}", app.setup_code);
    } else {
        eprintln!("password {PASSWORD}");
    }
    tokio::spawn(autoarb_bot::panel::serve(app.clone(), panel));
    tokio::spawn({
        let app = app.clone();
        async move { app.supervise().await }
    });
    tokio::spawn(drift(venues));
    loop {
        let (tcp, _) = server.accept().await?;
        tokio::spawn(async move {
            if let Err(e) = session(tcp).await {
                eprintln!("fake server: {e:#}");
            }
        });
    }
}

/// The prices wander so the P&L moves.
async fn drift(venues: Arc<std::sync::Mutex<Vec<Arc<Venue>>>>) {
    let mut t = 0f64;
    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        t += 1.0;
        let w = (t / 5.0).sin();
        for v in venues.lock().unwrap().iter() {
            if let Venue::Sim(s) = v.as_ref() {
                s.set_book("ZETA-USDT-SWAP", 0.2522 + 0.0006 * w, 0.2524 + 0.0006 * w);
                s.set_book("ZETAUSDT", 0.2541 - 0.0004 * w, 0.2543 - 0.0004 * w);
                s.set_book("ORCA_USDT", 1.8340 + 0.004 * w, 1.8350 + 0.004 * w);
                s.set_book("spot:ORCA-USDT", 1.8230 + 0.003 * w, 1.8240 + 0.003 * w);
            }
        }
    }
}

async fn session(tcp: tokio::net::TcpStream) -> Result<()> {
    let mut ws = tokio_tungstenite::accept_async(tcp).await?;
    let send = |c: Command| Message::text(serde_json::to_string(&c).expect("json"));
    let mut opened = false;
    while let Some(m) = ws.next().await {
        let Message::Text(t) = m? else { continue };
        let e: Envelope = serde_json::from_str(&t)?;
        match e.event {
            Event::Hello(h) => {
                ws.send(send(Command::Welcome(Welcome { server_ms: now_ms(), resume_from: h.last_seq, account: "b2b:demo:42".into() })))
                    .await?;
            }
            Event::Ping { bot_ms } => {
                ws.send(send(Command::Pong { bot_ms, server_ms: now_ms() + 12 })).await?;
                if !opened {
                    opened = true;
                    for c in opens() {
                        ws.send(send(c)).await?;
                    }
                }
            }
            _ => {}
        }
        if e.seq > 0 {
            ws.send(send(Command::Ack { seq: e.seq })).await?;
        }
    }
    Ok(())
}

fn opens() -> Vec<Command> {
    let leg = |ex: &str, sym: &str, side, qty, limit, stop: Option<Bracket>| Leg {
        exchange: ex.into(),
        symbol: sym.into(),
        side,
        qty,
        limit,
        stop,
        leverage: Some(3.0),
    };
    let open = |plan, legs, strategy: &str| {
        Command::Open(Open {
            plan,
            pos: plan,
            deadline_ms: now_ms() + 10_000,
            mode: OpenMode::Sequential,
            legs,
            first: 0,
            hedge_gap_pct: None,
            hedge_window_ms: 100,
            retry_every_ms: 20,
            strategy: strategy.into(),
        })
    };
    vec![
        open(
            1,
            [
                leg("okx", "ZETA-USDT-SWAP", Side::Buy, 1000.0, 0.2515, Some(Bracket { up: 0.2760, down: 0.2380 })),
                leg("bybit", "ZETAUSDT", Side::Sell, 1000.0, 0.2555, Some(Bracket { up: 0.2690, down: 0.2310 })),
            ],
            "spot-perp",
        ),
        open(
            2,
            [
                leg("kucoin", "spot:ORCA-USDT", Side::Buy, 80.0, 1.8130, None),
                leg("gate", "ORCA_USDT", Side::Sell, 80.0, 1.8410, Some(Bracket { up: 2.0100, down: 1.6600 })),
            ],
            "cross",
        ),
    ]
}
