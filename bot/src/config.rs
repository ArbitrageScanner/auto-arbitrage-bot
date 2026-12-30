//! Two files.
//!
//! - config.toml, optional, the installer's: where the data lives and where
//!   the panel listens.
//! - data_dir/settings.json, the panel's: the server, the client's limits,
//!   the exchanges traded. Made on the first start from config.toml's
//!   [server], [limits] and exchange sections when they are there (a setup
//!   by file), else from defaults.
//!
//! Keys are in neither (keys.rs).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use autoarb_proto::Limits;
use serde::{Deserialize, Serialize};

/// The exchanges the bot can trade.
pub const EXCHANGES: [&str; 6] = ["bybit", "okx", "kucoin", "mexc", "gate", "bingx"];

/// Exchanges whose keys have a passphrase.
pub fn has_passphrase(exchange: &str) -> bool {
    matches!(exchange, "okx" | "kucoin")
}

pub const DEFAULT_SERVER: &str = "wss://b2b.api.arbitragescanner.io/api/screener-v3/v1/autoarb/ws";
pub const DEFAULT_PANEL: &str = "127.0.0.1:8787";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default = "default_data")]
    data_dir: PathBuf,
    #[serde(default)]
    panel: Panel,
    /// The server's CA (PEM): with it the bot trusts only this CA for the
    /// server's wss:// address, else the public roots.
    #[serde(default)]
    server_ca: Option<PathBuf>,
    // A setup by file: seeds settings.json once.
    #[serde(default)]
    server: Option<Server>,
    #[serde(default)]
    limits: Option<LimitsCfg>,
    #[serde(default)]
    bybit: Option<Exchange>,
    #[serde(default)]
    okx: Option<Exchange>,
    #[serde(default)]
    kucoin: Option<Exchange>,
    #[serde(default)]
    mexc: Option<Exchange>,
    #[serde(default)]
    gate: Option<Exchange>,
    #[serde(default)]
    bingx: Option<Exchange>,
    #[serde(default)]
    monitor: Option<Monitor>,
}

fn default_data() -> PathBuf {
    PathBuf::from("data")
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Panel {
    /// host:port; a loopback address unless the installer knows better
    /// (inside a container with host networking it stays 127.0.0.1).
    #[serde(default = "default_panel")]
    pub listen: String,
}

impl Default for Panel {
    fn default() -> Self {
        Panel { listen: default_panel() }
    }
}

fn default_panel() -> String {
    DEFAULT_PANEL.into()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Server {
    url: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsCfg {
    /// One leg's notional, USDT.
    pub max_leg_usdt: f64,
    /// All open legs together.
    pub max_total_usdt: f64,
    pub max_positions: u32,
    #[serde(default = "default_leverage")]
    pub max_leverage: f64,
    /// Equity lost since 00:00 UTC that stops new opens; 0 = off.
    #[serde(default)]
    pub daily_loss_usdt: f64,
}

impl Default for LimitsCfg {
    fn default() -> Self {
        LimitsCfg { max_leg_usdt: 100.0, max_total_usdt: 1000.0, max_positions: 5, max_leverage: 3.0, daily_loss_usdt: 50.0 }
    }
}

fn default_leverage() -> f64 {
    3.0
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Exchange {
    /// Overrides the API base URL (a test server; spoken to over REST only).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub url: String,
    /// Broker id / tag sent with orders (Bybit, OKX); empty = none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub broker: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Monitor {
    #[serde(default = "default_every")]
    pub every_s: u64,
}

impl Default for Monitor {
    fn default() -> Self {
        Monitor { every_s: default_every() }
    }
}

fn default_every() -> u64 {
    5
}

/// What the installer set: where things are.
#[derive(Debug, Clone)]
pub struct Config {
    pub data_dir: PathBuf,
    pub panel: Panel,
    /// A CA to trust instead of the public roots for a wss:// server with a
    /// certificate of its own. Unset for the public server.
    pub server_ca: Option<PathBuf>,
    seed: Settings,
}

/// What the client sets in the panel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub server_url: String,
    pub limits: LimitsCfg,
    /// The exchanges traded (keys may be stored for others too).
    pub exchanges: BTreeMap<String, Exchange>,
    #[serde(default)]
    pub monitor: Monitor,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            server_url: DEFAULT_SERVER.into(),
            limits: LimitsCfg::default(),
            exchanges: BTreeMap::new(),
            monitor: Monitor::default(),
        }
    }
}

impl Config {
    /// Reads config.toml; a missing file is the defaults (data next to the
    /// working directory).
    pub fn load(path: &Path) -> Result<Config> {
        let f: File = match std::fs::read_to_string(path) {
            Ok(text) => toml::from_str(&text).with_context(|| format!("parse {}", path.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => toml::from_str("").expect("defaults"),
            Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
        };
        let mut data_dir = f.data_dir;
        if data_dir.is_relative()
            && let Some(dir) = path.parent()
        {
            data_dir = dir.join(&data_dir);
        }
        let mut seed = Settings::default();
        if let Some(s) = f.server {
            seed.server_url = s.url;
        }
        if let Some(l) = f.limits {
            seed.limits = l;
        }
        if let Some(m) = f.monitor {
            seed.monitor = m;
        }
        for (name, x) in [("bybit", f.bybit), ("okx", f.okx), ("kucoin", f.kucoin), ("mexc", f.mexc), ("gate", f.gate), ("bingx", f.bingx)]
        {
            if let Some(x) = x {
                seed.exchanges.insert(name.into(), x);
            }
        }
        seed.validate().with_context(|| format!("{}", path.display()))?;
        let server_ca = f.server_ca.map(|p| if p.is_relative() { path.parent().map_or(p.clone(), |d| d.join(&p)) } else { p });
        Ok(Config { data_dir, panel: f.panel, server_ca, seed })
    }

    pub fn secrets_path(&self) -> PathBuf {
        self.data_dir.join("secrets.enc")
    }

    pub fn settings_path(&self) -> PathBuf {
        self.data_dir.join("settings.json")
    }

    /// settings.json, made from config.toml (or the defaults) when absent.
    pub fn settings(&self) -> Result<Settings> {
        let path = self.settings_path();
        match std::fs::read(&path) {
            Ok(b) => {
                let s: Settings = serde_json::from_slice(&b).with_context(|| format!("parse {}", path.display()))?;
                s.validate().with_context(|| format!("{}", path.display()))?;
                Ok(s)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                self.save_settings(&self.seed)?;
                Ok(self.seed.clone())
            }
            Err(e) => Err(e).with_context(|| format!("read {}", path.display())),
        }
    }

    pub fn save_settings(&self, s: &Settings) -> Result<()> {
        s.validate()?;
        std::fs::create_dir_all(&self.data_dir).with_context(|| format!("create {}", self.data_dir.display()))?;
        let path = self.settings_path();
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(s)?).with_context(|| format!("write {}", tmp.display()))?;
        std::fs::rename(&tmp, &path).with_context(|| format!("write {}", path.display()))?;
        Ok(())
    }
}

impl Settings {
    pub fn validate(&self) -> Result<()> {
        let l = &self.limits;
        let finite = [l.max_leg_usdt, l.max_total_usdt, l.max_leverage, l.daily_loss_usdt].iter().all(|x| x.is_finite());
        if !(finite && l.max_leg_usdt > 0.0 && l.max_total_usdt >= l.max_leg_usdt && l.max_positions > 0 && l.max_leverage >= 1.0)
            || l.daily_loss_usdt < 0.0
        {
            bail!("limits: max_leg_usdt > 0, max_total_usdt ≥ max_leg_usdt, max_positions > 0, max_leverage ≥ 1, daily_loss_usdt ≥ 0");
        }
        if let Some(x) = self.exchanges.keys().find(|x| !EXCHANGES.contains(&x.as_str())) {
            bail!("{x}: not an exchange the bot trades ({})", EXCHANGES.join(", "));
        }
        if !(self.server_url.starts_with("wss://") || self.server_url.starts_with("ws://")) {
            bail!("server_url: a ws:// or wss:// address");
        }
        if self.monitor.every_s == 0 {
            bail!("monitor.every_s: at least 1");
        }
        Ok(())
    }

    /// The exchanges traded, in [`EXCHANGES`] order.
    pub fn exchanges(&self) -> Vec<&'static str> {
        EXCHANGES.into_iter().filter(|n| self.exchanges.contains_key(*n)).collect()
    }

    pub fn exchange(&self, name: &str) -> Option<&Exchange> {
        self.exchanges.get(name)
    }

    pub fn limits(&self) -> Limits {
        Limits {
            max_leg_usdt: self.limits.max_leg_usdt,
            max_total_usdt: self.limits.max_total_usdt,
            max_positions: self.limits.max_positions,
            max_leverage: self.limits.max_leverage,
            daily_loss_usdt: self.limits.daily_loss_usdt,
            exchanges: self.exchanges().iter().map(|s| s.to_string()).collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_example_config_parses_and_its_commented_sections_seed_the_settings() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.toml");
        let c = Config::load(&path).unwrap();
        assert_eq!(c.panel.listen, DEFAULT_PANEL);
        assert!(c.seed.exchanges().is_empty());
        assert_eq!(c.seed.server_url, DEFAULT_SERVER);

        // The commented sections, switched on.
        let text = std::fs::read_to_string(&path).unwrap();
        let (head, tail) = text.split_once("# The sections below").unwrap();
        let on: String =
            tail.lines().skip_while(|l| !l.starts_with("# [")).map(|l| format!("{}\n", l.strip_prefix("# ").unwrap_or(l))).collect();
        let d = std::env::temp_dir().join(format!("autoarb-example-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("config.toml"), format!("{head}{on}")).unwrap();
        let c = Config::load(&d.join("config.toml")).unwrap();
        assert_eq!(c.seed.exchanges(), vec!["bybit", "okx"]);
        assert_eq!(c.seed.limits().max_positions, 5);
        assert_eq!(c.seed.monitor.every_s, 5);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn no_config_file_is_the_defaults_and_the_settings_file_wins_after_the_first_start() {
        let d = std::env::temp_dir().join(format!("autoarb-config-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let c = Config::load(&d.join("config.toml")).unwrap();
        assert_eq!(c.data_dir, d.join("data"));
        let mut s = c.settings().unwrap();
        assert_eq!(s.server_url, DEFAULT_SERVER);
        assert!(s.exchanges.is_empty());
        s.exchanges.insert("okx".into(), Exchange::default());
        s.limits.max_leg_usdt = 50.0;
        c.save_settings(&s).unwrap();
        assert_eq!(c.settings().unwrap(), s);
        s.limits.max_total_usdt = 10.0;
        assert!(c.save_settings(&s).is_err(), "total under one leg");
        s.limits.max_total_usdt = 1000.0;
        s.exchanges.insert("binance".into(), Exchange::default());
        assert!(c.save_settings(&s).is_err(), "not an exchange of the bot");
        let _ = std::fs::remove_dir_all(&d);
    }
}
