//! autoarb-bot: runs our server's trade plans on your exchange accounts.
//!
//!   autoarb-bot run    [-c config.toml]          the panel (http://127.0.0.1:8787) and, once set up there, trading
//!   autoarb-bot check  [-c config.toml]          keys, permissions, balances, positions; no trading
//!   autoarb-bot keys set api|<exchange> [-c …]   store a key (read from stdin) in the encrypted secrets file
//!   autoarb-bot plan FILE.json [-c …]            run commands from a file without the server (testing)
//!   autoarb-bot status [-c …]                    what the bot holds (from its state file)
//!   autoarb-bot pause | resume [-c …]            stop / allow new trades of the running bot
//!   autoarb-bot close-all [-c …]                 pause and close every position at market (works without our server;
//!                                                if the bot is not running, does it itself)
//!   autoarb-bot adopt FILE.json [--stops PREFIX] take positions the venues already hold into the running bot's book,
//!                                                as if it had opened them (moving an account onto the bot); brackets
//!                                                whose id starts with PREFIX become the legs' stops
//!
//! Setup, keys and limits: in the panel. Commands that need the keys open
//! them with the master file (AUTOARB_MASTER_FILE or AUTOARB_MASTER, the
//! auto mode) or ask for the panel password.

use std::io::BufRead;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use autoarb_bot::app::{self, lock_data};
use autoarb_bot::bot::Bot;
use autoarb_bot::config::{self, Config, Settings};
use autoarb_bot::control;
use autoarb_bot::exchanges;
use autoarb_bot::journal::Journal;
use autoarb_bot::keys::{self, KeyPair, Vault};
use autoarb_bot::state::Store;
use autoarb_proto::{Command, Envelope, Event, Level};

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("tokio runtime");
    if let Err(e) = rt.block_on(real_main()) {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}

async fn real_main() -> Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut config = PathBuf::from("config.toml");
    if let Some(i) = args.iter().position(|a| a == "-c" || a == "--config") {
        if i + 1 >= args.len() {
            bail!("-c needs a path");
        }
        config = PathBuf::from(args.remove(i + 1));
        args.remove(i);
    }
    let cmd = args.first().cloned().unwrap_or_default();
    let cfg = Config::load(&config)?;
    match cmd.as_str() {
        "run" => app::run(cfg).await,
        "check" => check(&cfg).await,
        "keys" if args.get(1).map(String::as_str) == Some("set") => set_key(&cfg, args.get(2).map(String::as_str).unwrap_or("")),
        "plan" => plan(&cfg, args.get(1).context("plan needs a file")?).await,
        "status" => status(&cfg),
        "pause" | "resume" => {
            println!("{}", control::send(&control::socket(&cfg.data_dir), &cmd).await?);
            Ok(())
        }
        "close-all" => close_all(&cfg).await,
        "adopt" => adopt(&cfg, &args[1..]).await,
        "version" | "--version" => {
            println!("autoarb-bot {} (protocol {})", env!("CARGO_PKG_VERSION"), autoarb_proto::VERSION);
            Ok(())
        }
        _ => {
            eprintln!(
                "{}",
                include_str!("main.rs")
                    .lines()
                    .take_while(|l| l.starts_with("//!"))
                    .map(|l| l.trim_start_matches("//!").trim_start_matches(' '))
                    .collect::<Vec<_>>()
                    .join("\n")
            );
            bail!("unknown command {cmd:?}")
        }
    }
}

/// Lines from stdin, asked for one by one.
struct Ask(std::io::Lines<std::io::StdinLock<'static>>);

impl Ask {
    fn new() -> Ask {
        Ask(std::io::stdin().lock().lines())
    }

    fn ask(&mut self, what: &str) -> Result<String> {
        eprint!("{what}: ");
        Ok(self.0.next().context("stdin closed")??.trim().to_string())
    }
}

/// The keys, opened by the master file or the panel password.
fn unlock(cfg: &Config, ask: &mut Ask) -> Result<Vault> {
    let path = cfg.secrets_path();
    if !Vault::exists(&path) {
        bail!("no keys yet: start `autoarb-bot run` and set the bot up in the panel (http://{}/)", cfg.panel.listen);
    }
    if let Some(m) = keys::master()?
        && Vault::file_auto(&path)?
        && let Ok(v) = Vault::unlock(&path, "master", &m)?
    {
        return Ok(v);
    }
    let pw = ask.ask("panel password")?;
    match Vault::unlock(&path, "password", &pw)? {
        Ok(v) => Ok(v),
        Err(_) => bail!("wrong password"),
    }
}

fn tap() -> Box<dyn Fn(&Envelope) + Send + Sync> {
    Box::new(|e: &Envelope| {
        let line = serde_json::to_string(e).unwrap_or_default();
        match &e.event {
            Event::Alert(a) if a.level != Level::Info => eprintln!("ALERT {line}"),
            _ => eprintln!("event {line}"),
        }
    })
}

fn open_bot(cfg: &Config, settings: &Settings, venues: autoarb_bot::venue::Venues) -> Result<std::sync::Arc<Bot>> {
    let journal = Journal::open(&cfg.data_dir, tap())?;
    Bot::new(venues, settings.limits(), Store::new(&cfg.data_dir), journal)
}

async fn check(cfg: &Config) -> Result<()> {
    let v = unlock(cfg, &mut Ask::new())?;
    let settings = cfg.settings()?;
    let secrets = v.secrets();
    println!("api key: {}", if secrets.api_key.is_empty() { "NOT SET" } else { "set" });
    for name in settings.exchanges() {
        let Some(k) = secrets.exchanges.get(name) else {
            println!("{name}: NO KEY");
            continue;
        };
        let x = settings.exchange(name).expect("traded");
        let venue = match exchanges::start(name, x, k).await {
            Ok(v) => autoarb_bot::venue::Venue::Live(v),
            Err(e) => {
                println!("{name}: {e:#}");
                continue;
            }
        };
        let c = exchanges::check(name, &venue).await;
        match &c.perms {
            Some(p) => println!(
                "{name}: trade={} spot={} withdraw={} ip_bound={} clock {:+} ms",
                p.trade,
                p.spot,
                p.withdraw,
                p.ip_bound,
                c.clock_ms.unwrap_or(0)
            ),
            None => println!("{name}:"),
        }
        if !c.error.is_empty() {
            println!("  REFUSED: {}", c.error);
        }
        for w in &c.warnings {
            println!("  warning: {w}");
        }
        if let (Some(a), Some(e)) = (c.available, c.equity) {
            println!("  balance: equity {e:.2} available {a:.2}");
        }
        if let Some(f) = c.spot_free {
            println!("  spot wallet: {f:.2} USDT free");
        }
        match venue.positions().await {
            Ok(ps) if ps.is_empty() => println!("  positions: none"),
            Ok(ps) => {
                for p in ps {
                    println!("  position {} {} @ {} (mark {}, upnl {:.2})", p.symbol, p.qty, p.entry_px, p.mark_px, p.upnl);
                }
            }
            Err(e) => println!("  positions: {e:#}"),
        }
    }
    Ok(())
}

fn set_key(cfg: &Config, which: &str) -> Result<()> {
    if which != "api" && !config::EXCHANGES.contains(&which) {
        bail!("keys set api|{}", config::EXCHANGES.join("|"));
    }
    let mut ask = Ask::new();
    let mut v = unlock(cfg, &mut ask)?;
    if which == "api" {
        let k = ask.ask("API key")?;
        v.update(|s| s.api_key = k)?;
    } else {
        let title = which[..1].to_uppercase() + &which[1..];
        let key = ask.ask(&format!("{title} API key"))?;
        let secret = ask.ask(&format!("{title} API secret"))?;
        let passphrase = if config::has_passphrase(which) { ask.ask(&format!("{title} passphrase"))? } else { String::new() };
        v.update(|s| {
            s.exchanges.insert(which.into(), KeyPair { key, secret, passphrase });
        })?;
    }
    eprintln!("saved; a running bot takes it after \"apply\" in the panel");
    Ok(())
}

/// Runs commands from a JSON file (one command or a list) against the real
/// venues, without the server: deadlines are ignored, each plan runs to its
/// end before the next.
async fn plan(cfg: &Config, file: &str) -> Result<()> {
    let v = unlock(cfg, &mut Ask::new())?;
    let settings = cfg.settings()?;
    let text = std::fs::read_to_string(file).with_context(|| format!("read {file}"))?;
    let cmds: Vec<Command> =
        if text.trim_start().starts_with('[') { serde_json::from_str(&text)? } else { vec![serde_json::from_str(&text)?] };
    let _lock = lock_data(&cfg.data_dir)?;
    let started = exchanges::start_all(&settings, v.secrets()).await?;
    let bot = open_bot(cfg, &settings, started.venues.clone())?;
    bot.tick().await;
    bot.assume_ready();
    for mut c in cmds {
        match &mut c {
            Command::Open(o) => o.deadline_ms = 0,
            Command::Close(x) => x.deadline_ms = 0,
            Command::Order(x) => x.deadline_ms = 0,
            _ => {}
        }
        bot.handle(c);
        tokio::time::sleep(Duration::from_millis(50)).await;
        while bot.running() > 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    bot.tick().await;
    if let Some(s) = bot.journal.take_snapshot() {
        println!("{}", serde_json::to_string_pretty(&s)?);
    }
    Ok(())
}

/// Through the running bot if there is one, else by itself.
async fn close_all(cfg: &Config) -> Result<()> {
    match control::send(&control::socket(&cfg.data_dir), "close-all").await {
        Ok(answer) => {
            println!("{answer}");
            return Ok(());
        }
        Err(e) => eprintln!("{e:#}: closing without it"),
    }
    let v = unlock(cfg, &mut Ask::new())?;
    let settings = cfg.settings()?;
    let _lock = lock_data(&cfg.data_dir)?;
    let started = exchanges::start_all(&settings, v.secrets()).await?;
    let bot = open_bot(cfg, &settings, started.venues.clone())?;
    bot.tick().await;
    println!("{}", bot.close_all().await);
    Ok(())
}

/// FILE holds an adopt request ({"stops": …, "positions": […]}) or just
/// the positions.
async fn adopt(cfg: &Config, args: &[String]) -> Result<()> {
    let file = args.first().filter(|a| !a.starts_with("--")).context("adopt needs a file")?;
    let text = std::fs::read_to_string(file).with_context(|| format!("read {file}"))?;
    let mut req: control::AdoptRequest = match serde_json::from_str(&text) {
        Ok(r) => r,
        Err(_) => control::AdoptRequest {
            positions: serde_json::from_str(&text).with_context(|| format!("{file}: neither an adopt request nor a list of positions"))?,
            ..Default::default()
        },
    };
    if let Some(i) = args.iter().position(|a| a == "--stops") {
        req.stops = args.get(i + 1).context("--stops needs a prefix")?.clone();
    }
    let line = format!("adopt {}", serde_json::to_string(&req)?);
    let answer = control::send(&control::socket(&cfg.data_dir), &line).await?;
    println!("{answer}");
    if !answer.starts_with(&format!("{n} of {n} taken", n = req.positions.len())) {
        bail!("not every position was taken");
    }
    Ok(())
}

fn status(cfg: &Config) -> Result<()> {
    let s = Store::new(&cfg.data_dir).load()?;
    println!("paused: {}  halted: {:?}  pending orders: {}", s.paused, s.halted(), s.pending.len());
    for p in s.positions.values() {
        println!("position {} {} busy={}", p.pos, p.strategy, p.busy);
        for (i, l) in p.legs.iter().enumerate() {
            println!("  leg {i}: {} {} {:?} held {} stop {:?} {}", l.exchange, l.symbol, l.side, l.held, l.stop, l.stop_client);
        }
    }
    Ok(())
}
