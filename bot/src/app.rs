//! The bot as a process (`autoarb-bot run`): the panel always, the trading
//! core when the keys are unlocked and the settings are complete.
//!
//! - **setup**: no secrets file yet. The panel asks for the setup code
//!   printed in the log, a password and the mode.
//! - **locked**: the secrets file is there, nothing opened it yet (manual
//!   mode, or the master file does not open it). Nothing trades and nothing
//!   watches the positions; only the stops on the exchanges protect them.
//! - **stopped**: unlocked, but something is missing (our API key, an
//!   exchange, its key) or the last start failed: the panel says what.
//!   A failed start is retried every minute.
//! - **running**: the venues, the monitor, the control socket and the link
//!   to our server.
//!
//! Settings and keys changed in the panel apply when the client presses
//! apply: the core stops (between plans) and starts again with them.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use autoarb_proto::{Envelope, Event, ExchangeState, Level};
use serde::Serialize;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::bot::Bot;
use crate::config::{Config, Settings};
use crate::control;
use crate::exchanges::{self, Started};
use crate::journal::Journal;
use crate::keys::{self, Secrets, Vault};
use crate::link::Link;
use crate::state::Store;

/// Journaled events the panel shows.
const RECENT: usize = 300;
/// A failed start is tried again after this long.
const RETRY: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Phase {
    Setup,
    Locked,
    Stopped,
    Starting,
    Running,
}

pub struct State {
    pub phase: Phase,
    pub vault: Option<Vault>,
    pub settings: Settings,
    /// What the running core started with: a difference is "apply pending".
    pub started_with: Option<(Settings, Secrets)>,
    pub bot: Option<Arc<Bot>>,
    pub exchanges: Vec<ExchangeState>,
    pub warnings: Vec<String>,
    /// Why the core is not running (a failed start).
    pub error: String,
    pub apply: bool,
}

/// Starts the exchanges: the real ones, or (tests, the panel's demo) others.
pub type Starter =
    Arc<dyn Fn(Settings, Secrets) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Started>> + Send>> + Send + Sync>;

pub struct App {
    pub cfg: Config,
    starter: Mutex<Option<Starter>>,
    pub state: Mutex<State>,
    pub wake: Notify,
    pub recent: Arc<Mutex<VecDeque<Envelope>>>,
    /// The code the panel's setup asks for (printed in the log).
    pub setup_code: String,
    quit: AtomicBool,
}

impl App {
    pub fn new(cfg: Config) -> Result<Arc<App>> {
        let settings = cfg.settings()?;
        let code = setup_code()?;
        Ok(Arc::new(App {
            cfg,
            starter: Mutex::new(None),
            state: Mutex::new(State {
                phase: Phase::Locked,
                vault: None,
                settings,
                started_with: None,
                bot: None,
                exchanges: Vec::new(),
                warnings: Vec::new(),
                error: String::new(),
                apply: false,
            }),
            wake: Notify::new(),
            recent: Arc::default(),
            setup_code: code,
            quit: AtomicBool::new(false),
        }))
    }

    /// Starts the exchanges with `s` instead of the real venues.
    pub fn set_starter(&self, s: Starter) {
        *self.starter.lock().unwrap() = Some(s);
    }

    pub fn phase(&self) -> Phase {
        self.state.lock().unwrap().phase
    }

    /// Asks the supervisor to (re)start the core with the saved settings.
    /// Refused while a plan runs: it would be cut.
    pub fn request_apply(&self) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if let Some(b) = &s.bot
            && b.running() > 0
        {
            bail!("a trade is in progress; apply in a moment");
        }
        s.apply = true;
        drop(s);
        self.wake.notify_one();
        Ok(())
    }

    /// Whether the saved settings or keys differ from what runs.
    pub fn pending(&self) -> bool {
        let s = self.state.lock().unwrap();
        match (&s.started_with, &s.vault) {
            (Some((set, sec)), Some(v)) => *set != s.settings || !same_secrets(sec, v.secrets()),
            _ => false,
        }
    }

    pub fn stop(&self) {
        self.quit.store(true, Ordering::Release);
        self.wake.notify_one();
    }

    fn quitting(&self) -> bool {
        self.quit.load(Ordering::Acquire)
    }

    /// Decides the phase; Some when the core can start.
    fn prepare(&self) -> Option<(Settings, Secrets)> {
        let path = self.cfg.secrets_path();
        let mut s = self.state.lock().unwrap();
        if !Vault::exists(&path) {
            s.phase = Phase::Setup;
            return None;
        }
        if s.vault.is_none() {
            match self.auto_unlock(&path) {
                Ok(Some(v)) => s.vault = Some(v),
                Ok(None) => {
                    s.phase = Phase::Locked;
                    return None;
                }
                Err(e) => {
                    s.phase = Phase::Locked;
                    s.error = format!("{e:#}");
                    return None;
                }
            }
        }
        let missing = missing(&s.settings, s.vault.as_ref().expect("unlocked").secrets());
        if !missing.is_empty() {
            s.phase = Phase::Stopped;
            s.error = String::new();
            return None;
        }
        let secrets = s.vault.as_ref().expect("unlocked").secrets().clone();
        Some((s.settings.clone(), secrets))
    }

    fn auto_unlock(&self, path: &Path) -> Result<Option<Vault>> {
        let Some(m) = keys::master()? else { return Ok(None) };
        if !Vault::file_auto(path)? {
            return Ok(None);
        }
        match Vault::unlock(path, "master", &m)? {
            Ok(v) => Ok(Some(v)),
            Err(_) => bail!("the master file does not open the keys: unlock with the password and switch the auto mode on again"),
        }
    }

    async fn wait(&self, at_most: Option<Duration>) {
        match at_most {
            Some(d) => {
                let _ = tokio::time::timeout(d, self.wake.notified()).await;
            }
            None => self.wake.notified().await,
        }
    }

    /// Runs until stopped: the panel is served by the caller.
    pub async fn supervise(self: &Arc<Self>) {
        while !self.quitting() {
            let Some((settings, secrets)) = self.prepare() else {
                self.wait(None).await;
                continue;
            };
            self.state.lock().unwrap().phase = Phase::Starting;
            match self.start(&settings, &secrets).await {
                Err(e) => {
                    eprintln!("start: {e:#}");
                    {
                        let mut s = self.state.lock().unwrap();
                        s.phase = Phase::Stopped;
                        s.error = format!("{e:#}");
                        s.apply = false;
                    }
                    self.wait(Some(RETRY)).await;
                }
                Ok(core) => {
                    {
                        let mut s = self.state.lock().unwrap();
                        s.phase = Phase::Running;
                        s.error = String::new();
                        s.bot = Some(core.bot.clone());
                        s.exchanges = core.started.states.clone();
                        s.warnings = core.started.warnings.clone();
                        s.started_with = Some((settings, secrets));
                        s.apply = false;
                    }
                    while !self.quitting() && !self.state.lock().unwrap().apply {
                        self.wait(None).await;
                    }
                    eprintln!("{}", if self.quitting() { "stopping" } else { "applying new settings" });
                    core.stop().await;
                    let mut s = self.state.lock().unwrap();
                    s.bot = None;
                    s.started_with = None;
                    s.exchanges.clear();
                    s.apply = false;
                }
            }
        }
    }

    async fn start(&self, settings: &Settings, secrets: &Secrets) -> Result<Core> {
        let starter = self.starter.lock().unwrap().clone();
        let started = match starter {
            Some(f) => f(settings.clone(), secrets.clone()).await?,
            None => exchanges::start_all(settings, secrets).await?,
        };
        let recent = self.recent.clone();
        let tap: Box<dyn Fn(&Envelope) + Send + Sync> = Box::new(move |e: &Envelope| {
            let line = serde_json::to_string(e).unwrap_or_default();
            match &e.event {
                Event::Alert(a) if a.level != Level::Info => eprintln!("ALERT {line}"),
                _ => eprintln!("event {line}"),
            }
            let mut r = recent.lock().unwrap();
            if r.len() >= RECENT {
                r.pop_front();
            }
            r.push_back(e.clone());
        });
        let journal = Journal::open(&self.cfg.data_dir, tap)?;
        let bot = Bot::new(started.venues.clone(), settings.limits(), Store::new(&self.cfg.data_dir), journal)?;
        for w in &started.warnings {
            bot.alert(Level::Warn, "startup", w.clone(), None);
        }
        // Before the server can send anything: read the venues, find legs
        // lost while the bot was down, settle orders left without a state.
        bot.tick().await;
        eprintln!(
            "autoarb-bot {}: {} exchanges, {} positions held",
            env!("CARGO_PKG_VERSION"),
            started.states.len(),
            bot.positions().len()
        );
        let every = Duration::from_secs(settings.monitor.every_s.max(1));
        let monitor = tokio::spawn(monitor(bot.clone(), every));
        let ctl = control::socket(&self.cfg.data_dir);
        let control = tokio::spawn({
            let bot = bot.clone();
            async move {
                if let Err(e) = control::serve(bot, ctl).await {
                    eprintln!("control socket: {e:#}");
                }
            }
        });
        let tls = match &self.cfg.server_ca {
            Some(p) => Some(crate::link::tls_trusting(p)?),
            None => None,
        };
        let link = Link { url: settings.server_url.clone(), api_key: secrets.api_key.clone(), exchanges: started.states.clone(), tls };
        let link = tokio::spawn(link.run(bot.clone()));
        Ok(Core { bot, started, monitor, control, link })
    }
}

/// What keeps the core from starting, for the panel ("api_key",
/// "exchanges", "key:<exchange>").
pub fn missing(settings: &Settings, secrets: &Secrets) -> Vec<String> {
    let mut m = Vec::new();
    if secrets.api_key.is_empty() {
        m.push("api_key".to_string());
    }
    if settings.exchanges.is_empty() {
        m.push("exchanges".to_string());
    }
    for x in settings.exchanges() {
        if !secrets.exchanges.contains_key(x) {
            m.push(format!("key:{x}"));
        }
    }
    m
}

fn same_secrets(a: &Secrets, b: &Secrets) -> bool {
    a.api_key == b.api_key
        && a.exchanges.len() == b.exchanges.len()
        && a.exchanges
            .iter()
            .all(|(k, x)| b.exchanges.get(k).is_some_and(|y| x.key == y.key && x.secret == y.secret && x.passphrase == y.passphrase))
}

struct Core {
    bot: Arc<Bot>,
    started: Started,
    monitor: JoinHandle<()>,
    control: JoinHandle<()>,
    link: JoinHandle<()>,
}

impl Core {
    /// No new commands; the running plans finish (a minute at most).
    async fn stop(self) {
        self.link.abort();
        self.bot.link_up.store(false, Ordering::Relaxed);
        let until = Instant::now() + Duration::from_secs(60);
        while self.bot.running() > 0 && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        if self.bot.running() > 0 {
            eprintln!("{} plans still running; their positions will be checked on the next start", self.bot.running());
        }
        self.monitor.abort();
        self.control.abort();
        drop(self.started);
    }
}

async fn monitor(m: Arc<Bot>, every: Duration) {
    let mut refreshed = Instant::now();
    let mut synced = Instant::now();
    loop {
        tokio::time::sleep(every).await;
        m.tick().await;
        // Venue clocks drift: measure them every 10 minutes (and on any
        // timestamp error, see the venues).
        if synced.elapsed() > Duration::from_secs(600) {
            synced = Instant::now();
            for (n, v) in m.venues.iter() {
                if let Err(e) = v.sync().await {
                    eprintln!("{n}: clock sync: {e:#}");
                }
            }
        }
        if refreshed.elapsed() > Duration::from_secs(3600) {
            refreshed = Instant::now();
            for (n, v) in m.venues.iter() {
                if let Err(e) = v.refresh().await {
                    eprintln!("{n}: rules refresh: {e:#}");
                }
            }
        }
    }
}

/// Eight characters the panel's first setup asks for: whoever opens the
/// page must also see the bot's log.
fn setup_code() -> Result<String> {
    const ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    let mut b = [0u8; 8];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut b).map_err(|_| anyhow::anyhow!("rng"))?;
    let s: String = b.iter().map(|x| ALPHABET[*x as usize % ALPHABET.len()] as char).collect();
    Ok(format!("{}-{}", &s[..4], &s[4..]))
}

/// One bot per data directory: two would trade the same accounts with two
/// books. The lock goes with the process.
pub fn lock_data(dir: &Path) -> Result<std::fs::File> {
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("lock"))
        .with_context(|| format!("open {}/lock", dir.display()))?;
    if f.try_lock().is_err() {
        bail!("another autoarb-bot runs on {}", dir.display());
    }
    Ok(f)
}

/// `autoarb-bot run`: the panel and the supervisor until SIGTERM/Ctrl-C.
pub async fn run(cfg: Config) -> Result<()> {
    let _lock = lock_data(&cfg.data_dir)?;
    let app = App::new(cfg)?;
    let listener = crate::panel::bind(&app.cfg.panel.listen).await?;
    eprintln!("panel: http://{}/", app.cfg.panel.listen);
    if !Vault::exists(&app.cfg.secrets_path()) {
        eprintln!("first start: open the panel and enter the setup code {}", app.setup_code);
    }
    let panel = tokio::spawn(crate::panel::serve(app.clone(), listener));
    let sup = {
        let app = app.clone();
        tokio::spawn(async move { app.supervise().await })
    };
    shutdown_signal().await;
    eprintln!("stopping: no new commands; waiting for running plans");
    app.stop();
    let _ = sup.await;
    panel.abort();
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
