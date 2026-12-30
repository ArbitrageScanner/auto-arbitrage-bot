//! Starting the client's exchange accounts and checking their keys: for
//! the bot's start, `autoarb-bot check` and the panel's "check key".

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use autoarb_proto::{ExchangeState, Perms};
use serde::Serialize;
use tokio::task::JoinHandle;

use crate::config::{self, Settings};
use crate::keys::{KeyPair, Secrets};
use crate::venue::{Venue, Venues, bingx, bybit, gate, kucoin, mexc, now_ms, okx};

/// One exchange account on the shared venue code, spot markets included,
/// with the order streams the venue has. A test server (url set) is spoken
/// to over REST only.
pub async fn start(name: &str, x: &config::Exchange, k: &KeyPair) -> Result<autoarb_venues::Venue> {
    use autoarb_venues::Venue as V;
    let test = !x.url.is_empty();
    let or = |d: &str| if test { x.url.clone() } else { d.to_string() };
    let stream = |d: &str| if test { String::new() } else { d.to_string() };
    let (key, secret, passphrase) = (k.key.clone(), k.secret.clone(), k.passphrase.clone());
    Ok(match name {
        "bybit" => {
            let c = bybit::Config {
                url: or(bybit::URL),
                key,
                secret,
                stream: stream(bybit::STREAM),
                trade: stream(bybit::TRADE),
                spot: true,
                broker: x.broker.clone(),
            };
            V::Bybit(bybit::Bybit::start(c).await?)
        }
        "okx" => {
            let c = okx::Config {
                url: or(okx::URL),
                key,
                secret,
                passphrase,
                demo: false,
                stream: stream(okx::STREAM),
                spot: true,
                broker: x.broker.clone(),
            };
            V::Okx(okx::Okx::start(c).await?)
        }
        "kucoin" => {
            let c = kucoin::Config { spot_url: or(kucoin::SPOT_URL), fut_url: or(kucoin::FUT_URL), key, secret, passphrase, spot: true };
            V::Kucoin(kucoin::Kucoin::start(c).await?)
        }
        "mexc" => {
            let c = mexc::Config { spot_url: or(mexc::URL), fut_url: or(mexc::URL), key, secret, stream: stream(mexc::STREAM), spot: true };
            V::Mexc(mexc::Mexc::start(c).await?)
        }
        "gate" => {
            let c = gate::Config { url: or(gate::URL), key, secret, stream: stream(gate::STREAM), spot: true };
            V::Gate(gate::Gate::start(c).await?)
        }
        "bingx" => V::Bingx(bingx::Bingx::start(bingx::Config { url: or(bingx::URL), key, secret, spot: true }).await?),
        _ => bail!("{name}: no such exchange"),
    })
}

/// What a key may do and what the account holds, as the panel shows it.
#[derive(Debug, Clone, Default, Serialize)]
pub struct KeyCheck {
    pub exchange: String,
    pub ok: bool,
    /// Why the bot will not run with this key.
    pub error: String,
    pub warnings: Vec<String>,
    pub perms: Option<Perms>,
    /// Futures (or unified) wallet.
    pub available: Option<f64>,
    pub equity: Option<f64>,
    pub spot_free: Option<f64>,
    pub clock_ms: Option<i64>,
}

/// Checks a started venue's key: refusals (withdrawal right, no trading,
/// expired, unreadable balance) are errors, the rest warnings.
pub async fn check(name: &str, v: &Venue) -> KeyCheck {
    let mut c = KeyCheck { exchange: name.into(), ..KeyCheck::default() };
    let perms = match v.perms().await {
        Ok(p) => p,
        Err(e) => {
            c.error = format!("read the key's permissions: {e:#}");
            return c;
        }
    };
    c.perms = Some(perms.clone());
    if perms.withdraw {
        c.error = "the API key may withdraw funds. Create a key with trading rights only; the bot refuses to run with this one".into();
        return c;
    }
    if !perms.trade {
        c.error = "the API key may not trade derivatives".into();
        return c;
    }
    if !perms.spot {
        c.warnings.push("the API key may not trade spot; spot legs there will fail".into());
    }
    if !perms.ip_bound {
        c.warnings.push("the key is not bound to an IP address; some exchanges expire such keys (Bybit after ~3 months)".into());
    }
    if perms.expires_ms > 0 {
        let days = (perms.expires_ms - now_ms()) / 86_400_000;
        if days < 0 {
            c.error = "the API key has expired".into();
            return c;
        }
        if days < 14 {
            c.warnings.push(format!("the API key expires in {days} days"));
        }
    }
    // The balance read proves the account type works (Bybit: unified).
    match v.balance().await {
        Ok(b) => {
            c.available = Some(b.available);
            c.equity = Some(b.equity);
            c.spot_free = b.spot_free;
            if b.available <= 0.0 {
                c.warnings.push("no free USDT on the account".into());
            }
            if b.spot_free.is_some_and(|f| f <= 0.0) {
                c.warnings.push("no USDT in the spot wallet; spot buys there will be refused".into());
            }
        }
        Err(e) => {
            c.error = format!("read the balance (Bybit needs a unified trading account): {e:#}");
            return c;
        }
    }
    let skew = v.skew();
    c.clock_ms = Some(skew);
    if skew.abs() > 5_000 {
        c.warnings
            .push(format!("this server's clock is {} s off the exchange's; the bot compensates, but fix time sync (NTP)", skew / 1000));
    }
    c.ok = true;
    c
}

/// Starts a venue with `k` and checks it (the panel's button).
pub async fn try_key(name: &str, x: &config::Exchange, k: &KeyPair) -> KeyCheck {
    match start(name, x, k).await {
        Ok(v) => check(name, &Venue::Live(v)).await,
        Err(e) => KeyCheck { exchange: name.into(), error: format!("{e:#}"), ..KeyCheck::default() },
    }
}

/// The started venues and the tasks of their order streams.
pub struct Started {
    pub venues: Venues,
    pub states: Vec<ExchangeState>,
    pub warnings: Vec<String>,
    pub streams: Vec<JoinHandle<()>>,
}

impl Drop for Started {
    fn drop(&mut self) {
        for s in &self.streams {
            s.abort();
        }
    }
}

/// Starts every traded exchange and checks its key. A key the bot refuses
/// stops the start.
pub async fn start_all(settings: &Settings, secrets: &Secrets) -> Result<Started> {
    let mut map = HashMap::new();
    let mut out = Started { venues: Arc::new(HashMap::new()), states: Vec::new(), warnings: Vec::new(), streams: Vec::new() };
    for name in settings.exchanges() {
        let k = secrets.exchanges.get(name).with_context(|| format!("no keys for {name}"))?;
        let x = settings.exchange(name).expect("traded");
        let v = Venue::Live(start(name, x, k).await.with_context(|| name.to_string())?);
        let c = check(name, &v).await;
        if !c.ok {
            bail!("{name}: {}", c.error);
        }
        out.warnings.extend(c.warnings.iter().map(|w| format!("{name}: {w}")));
        out.states.push(ExchangeState {
            exchange: name.to_string(),
            ready: true,
            error: String::new(),
            perms: c.perms.unwrap_or_default(),
        });
        let v = Arc::new(v);
        // Order states arrive there first; place() falls back to REST.
        out.streams.push(tokio::spawn({
            let v = v.clone();
            async move { v.run_stream().await }
        }));
        map.insert(name.to_string(), v);
    }
    out.venues = Arc::new(map);
    Ok(out)
}
