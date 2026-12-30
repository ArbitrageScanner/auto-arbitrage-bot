//! Gate API v4, classic account: USDT perpetuals (whole contracts of
//! `quanto_multiplier` coins, cross margin, one-way mode) and USDT spot (no
//! borrowing). Spot and futures are separate wallets: each needs its own
//! USDT. Brackets are two price-triggered orders on the mark price, market
//! (price 0, ioc) on trigger, reduce-only.
//!
//! An IOC comes back finished from the create call (spot: with its fee;
//! futures: the fee is the taker rate it names on the filled value).
//! Neither market moves a limit past its band: futures refuse it past
//! mark × (1 ± order_price_deviate) (PRICE_TOO_DEVIATED), spot cancels it
//! (finish_as price_protect_cancelled). The order goes again inside the
//! band under a new client id: Gate does not refuse a `text` twice, so a
//! request that may have landed is looked up, never sent again.
//!
//! Read-back by client id is short: a futures order that ended unfilled is
//! found by its `text` for 60 s, a spot order only while it is open (after
//! that by the venue's id, kept from the create answer, or in the list of
//! finished orders).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use crate::stream::{self, Orders};
use crate::{
    Aliases, BAND_RETRIES, Balance, Bracket, Created, Done, Errors, Log, OrderSpec, Perms, Rules, SPOT_PREFIX, Side, Status, VenuePosition,
    fmt_step, hex, into_band, now_ms, num, percent, place_and_read, positive_bid, resend_id, spot_symbol, transient,
};

pub const URL: &str = "https://api.gateio.ws";
pub const STREAM: &str = "wss://fx-ws.gateio.ws/v4/ws/usdt";
/// VIP0 as the help center has it; the account's own rates are read at
/// start (`/wallet/fee`) and win.
pub const SPOT_TAKER: f64 = 0.001;
pub const PERP_TAKER: f64 = 0.0005;
const PREFIX: &str = "/api/v4";

#[derive(Clone, Debug)]
pub struct Config {
    /// Host without /api/v4.
    pub url: String,
    pub key: String,
    pub secret: String,
    /// The futures order stream; empty = none.
    pub stream: String,
    pub spot: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Contract {
    /// Coins per contract.
    pub ct: f64,
    pub min_size: f64,
    pub tick: f64,
    /// Limit band around the mark price (fraction).
    pub deviate: f64,
    /// Entries are taken (status trading); a delisting one only closes.
    pub trading: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Spot {
    pub base: String,
    pub rules: Rules,
    /// Band around the recent price: up for buys, down for sells.
    pub up: f64,
    pub down: f64,
}

pub struct Gate {
    cfg: Config,
    http: reqwest::Client,
    contracts: RwLock<HashMap<String, Contract>>,
    spots: RwLock<HashMap<String, Spot>>,
    leveraged: Mutex<HashSet<String>>,
    /// The account's taker rates: spot, futures.
    takers: Mutex<(f64, f64)>,
    /// Spot client id → the venue's id: finished spot orders are found by
    /// that only.
    spot_ids: Mutex<HashMap<String, String>>,
    /// Bracket id → its trigger orders (contract, venue id).
    triggers: Mutex<HashMap<String, Vec<(String, String)>>>,
    user_id: Mutex<String>,
    skew: AtomicI64,
    orders: Orders,
    aliases: Aliases,
}

/// hex(HMAC-SHA512(secret, payload)).
pub fn sign(secret: &str, payload: &str) -> String {
    let k = ring::hmac::Key::new(ring::hmac::HMAC_SHA512, secret.as_bytes());
    hex(ring::hmac::sign(&k, payload.as_bytes()).as_ref())
}

/// What a request signs: method, path with /api/v4, the raw query, the
/// body's SHA-512 and the time in seconds, one per line.
pub fn signed_string(method: &str, path: &str, query: &str, body: &str, ts: &str) -> String {
    let h = hex(ring::digest::digest(&ring::digest::SHA512, body.as_bytes()).as_ref());
    format!("{method}\n{path}\n{query}\n{h}\n{ts}")
}

/// Gate's client id: our id after "t-".
fn text(id: &str) -> String {
    format!("t-{id}")
}

/// Refused before it reached the book: may go again.
fn refused(msg: &str) -> bool {
    msg.contains("HTTP 429") || msg.contains("TOO_MANY_REQUESTS")
}

/// The answer may have been lost after the order was taken.
fn unknown(msg: &str) -> bool {
    transient(msg) || ["HTTP 5", "INTERNAL", "SERVER_ERROR", "TOO_BUSY"].iter().any(|c| msg.contains(c))
}

fn never(_: &str) -> bool {
    false
}

fn not_found(msg: &str) -> bool {
    msg.contains("ORDER_NOT_FOUND") || msg.contains("NOT_FOUND")
}

impl Gate {
    pub async fn start(cfg: Config) -> Result<Gate> {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?;
        let g = Gate {
            cfg,
            http,
            contracts: RwLock::default(),
            spots: RwLock::default(),
            leveraged: Mutex::default(),
            takers: Mutex::new((SPOT_TAKER, PERP_TAKER)),
            spot_ids: Mutex::default(),
            triggers: Mutex::default(),
            user_id: Mutex::default(),
            skew: AtomicI64::new(0),
            orders: Orders::default(),
            aliases: Aliases::default(),
        };
        g.sync_clock().await.context("gate time")?;
        g.refresh().await.context("gate instruments")?;
        // Classic accounts only: a unified one shares its wallet, and its
        // balances read elsewhere.
        if let Ok(u) = g.call(reqwest::Method::GET, "/unified/unified_mode", "", None).await
            && u["mode"].as_str().is_some_and(|m| m != "classic")
        {
            bail!("gate: the account is in unified mode {:?}; only the classic account is supported", u["mode"]);
        }
        let a = g
            .call(reqwest::Method::GET, "/futures/usdt/accounts", "", None)
            .await
            .context("gate futures account (transfer USDT to futures once)")?;
        if a["in_dual_mode"] == true {
            g.call(reqwest::Method::POST, "/futures/usdt/dual_mode", "dual_mode=false", None)
                .await
                .context("gate: one-way mode (close every position and order first)")?;
        }
        let d = g.call(reqwest::Method::GET, "/account/detail", "", None).await.context("gate account")?;
        *g.user_id.lock().unwrap() =
            d["user_id"].as_i64().map_or_else(|| d["user_id"].as_str().unwrap_or("").to_string(), |u| u.to_string());
        let f = g.call(reqwest::Method::GET, "/wallet/fee", "settle=usdt", None).await.context("gate fee rates")?;
        let (s, p) = (num(&f["taker_fee"]), num(&f["futures_taker_fee"]));
        *g.takers.lock().unwrap() = (if s > 0.0 { s } else { SPOT_TAKER }, if p > 0.0 { p } else { PERP_TAKER });
        Ok(g)
    }

    /// The account's taker rates (spot, futures).
    pub fn takers(&self) -> (f64, f64) {
        *self.takers.lock().unwrap()
    }

    /// The last measured venue − local clock (ms).
    pub fn skew(&self) -> i64 {
        self.skew.load(Ordering::Relaxed)
    }

    pub async fn sync_clock(&self) -> Result<i64> {
        let t0 = now_ms();
        let d = self.call_once(reqwest::Method::GET, "/spot/time", "", None, false).await?;
        let t1 = now_ms();
        let venue = num(&d["server_time"]) as i64;
        if venue <= 0 {
            bail!("gate time: {d}");
        }
        let skew = venue - (t0 + t1) / 2;
        self.skew.store(skew, Ordering::Relaxed);
        Ok(skew)
    }

    /// Signed; REQUEST_EXPIRED (our clock off by a minute): measured again,
    /// once more.
    async fn call(&self, method: reqwest::Method, path: &str, query: &str, body: Option<&Value>) -> Result<Value> {
        match self.call_once(method.clone(), path, query, body, true).await {
            Err(e) if format!("{e:#}").contains("REQUEST_EXPIRED") => {
                self.sync_clock().await?;
                self.call_once(method, path, query, body, true).await
            }
            r => r,
        }
    }

    async fn call_once(&self, method: reqwest::Method, path: &str, query: &str, body: Option<&Value>, signed: bool) -> Result<Value> {
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let full = format!("{PREFIX}{path}");
        let url = if query.is_empty() { format!("{}{full}", self.cfg.url) } else { format!("{}{full}?{query}", self.cfg.url) };
        let mut req =
            self.http.request(method.clone(), url).header("Content-Type", "application/json").header("Accept", "application/json");
        if signed {
            let ts = ((now_ms() + self.skew.load(Ordering::Relaxed)) / 1000).to_string();
            let sig = sign(&self.cfg.secret, &signed_string(method.as_str(), &full, query, &body, &ts));
            req = req.header("KEY", &self.cfg.key).header("Timestamp", ts).header("SIGN", sig);
        }
        if !body.is_empty() {
            req = req.body(body);
        }
        let resp = req.send().await.with_context(|| format!("{method} {path}"))?;
        let status = resp.status();
        let text = resp.text().await.context("read body")?;
        let v: Value = if text.trim().is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text)
                .with_context(|| format!("{method} {path}: HTTP {status}: {}", text.chars().take(200).collect::<String>()))?
        };
        if !status.is_success() {
            let label = v["label"].as_str().unwrap_or("");
            bail!("gate HTTP {} {label}: {}", status.as_u16(), v["message"].as_str().unwrap_or(&text));
        }
        Ok(v)
    }

    fn contract(&self, symbol: &str) -> Option<Contract> {
        self.contracts.read().ok()?.get(symbol).copied()
    }

    fn spot(&self, symbol: &str) -> Option<Spot> {
        self.spots.read().ok()?.get(spot_symbol(symbol)?).cloned()
    }

    pub fn rules(&self, symbol: &str) -> Option<Rules> {
        if spot_symbol(symbol).is_some() {
            return self.spot(symbol).map(|s| s.rules);
        }
        let c = self.contract(symbol)?;
        Some(Rules { step: c.ct, min_qty: c.min_size * c.ct, min_notional: 0.0, tick: c.tick })
    }

    pub fn taker(&self, symbol: &str) -> f64 {
        let (s, p) = self.takers();
        if self.spot(symbol).is_some() {
            s
        } else if self.contract(symbol).is_some() {
            p
        } else {
            0.0
        }
    }

    pub fn symbols(&self) -> Vec<String> {
        self.contracts.read().map(|r| r.iter().filter(|(_, c)| c.trading).map(|(k, _)| k.clone()).collect()).unwrap_or_default()
    }

    pub async fn refresh(&self) -> Result<()> {
        let mut c = HashMap::new();
        for page in 0..50 {
            let d = self
                .call_once(reqwest::Method::GET, "/futures/usdt/contracts", &format!("limit=100&offset={}", page * 100), None, false)
                .await?;
            let rows = d.as_array().map_or(0, Vec::len);
            c.extend(parse_contracts(&d));
            if rows != 100 {
                break;
            }
        }
        if c.is_empty() {
            bail!("no contracts");
        }
        if self.cfg.spot {
            let d = self.call_once(reqwest::Method::GET, "/spot/currency_pairs", "", None, false).await?;
            let s = parse_spots(&d);
            if s.is_empty() {
                bail!("no spot markets");
            }
            *self.spots.write().unwrap() = s;
        }
        *self.contracts.write().unwrap() = c;
        Ok(())
    }

    /// Cross margin at this leverage (leverage 0 is cross; the limit is
    /// its leverage).
    pub async fn prepare(&self, symbol: &str, lev: f64) -> Result<()> {
        let key = format!("{symbol}:{lev}");
        if self.leveraged.lock().unwrap().contains(&key) {
            return Ok(());
        }
        let q = format!("leverage=0&cross_leverage_limit={lev}");
        self.call(reqwest::Method::POST, &format!("/futures/usdt/positions/{symbol}/leverage"), &q, None)
            .await
            .with_context(|| format!("gate leverage {symbol}"))?;
        self.leveraged.lock().unwrap().insert(key);
        Ok(())
    }

    pub async fn place(&self, o: &OrderSpec) -> Done {
        let tick = match (self.spot(&o.symbol), self.contract(&o.symbol)) {
            (Some(s), _) => s.rules.tick,
            (None, Some(c)) => c.tick,
            _ => return Done::rejected(format!("{} is not traded on gate", o.symbol)),
        };
        let mut limit = o.limit;
        let mut id = o.client_id.clone();
        for n in 1..=BAND_RETRIES + 1 {
            let d = self.place_as(o, &id, limit).await;
            let Some(px) = limit else { return d };
            let refused = (d.status == Some(Status::Rejected) && d.error.contains("PRICE_TOO_DEVIATED"))
                || (d.status == Some(Status::Cancelled) && d.error.contains("price_protect"));
            if n > BAND_RETRIES || !refused {
                return d;
            }
            let Some(px) = self.band_price(o, px, tick).await else { return d };
            id = resend_id(&o.client_id, n);
            self.aliases.set(&o.client_id, &id);
            limit = Some(px);
        }
        unreachable!()
    }

    /// The band now: futures around the mark, spot around the last trade.
    async fn band_price(&self, o: &OrderSpec, px: f64, tick: f64) -> Option<f64> {
        let (lo, hi) = if let Some(s) = self.spot(&o.symbol) {
            let sym = spot_symbol(&o.symbol)?;
            let t = self.call_once(reqwest::Method::GET, "/spot/tickers", &format!("currency_pair={sym}"), None, false).await.ok()?;
            let last = num(&t[0]["last"]);
            // Its reference is a recent average: most of the band only.
            (last * (1.0 - s.down * 0.8), last * (1.0 + s.up * 0.8))
        } else {
            let c = self.call_once(reqwest::Method::GET, &format!("/futures/usdt/contracts/{}", o.symbol), "", None, false).await.ok()?;
            let (mark, dev) = (num(&c["mark_price"]), num(&c["order_price_deviate"]));
            (mark * (1.0 - dev), mark * (1.0 + dev))
        };
        if lo <= 0.0 && hi <= 0.0 {
            return None;
        }
        into_band(o.side, px, lo, hi, tick)
    }

    async fn place_as(&self, o: &OrderSpec, id: &str, limit: Option<f64>) -> Done {
        let errors = Errors { duplicate: never, retryable: refused, unknown };
        if let Some(s) = self.spot(&o.symbol) {
            let amount = fmt_step(o.qty, s.rules.step, false);
            if amount.parse::<f64>().unwrap_or(0.0) <= 0.0 {
                return Done::rejected(format!("qty {} below the lot {}", o.qty, s.rules.step));
            }
            let mut body = json!({
                "currency_pair": spot_symbol(&o.symbol),
                "side": if o.side == Side::Buy { "buy" } else { "sell" },
                "amount": amount,
                "time_in_force": "ioc",
                "text": text(id),
            });
            match limit {
                Some(px) => {
                    body["type"] = json!("limit");
                    body["price"] = json!(fmt_step(px, s.rules.tick, o.side == Side::Sell));
                }
                // A market buy is sized in USDT only.
                None if o.side == Side::Buy => return Done::rejected("gate spot: a market buy needs a limit price"),
                None => body["type"] = json!("market"),
            }
            let create = || async {
                let d = self.call(reqwest::Method::POST, "/spot/orders", "", Some(&body)).await?;
                let order_id = d["id"].as_str().map_or_else(|| d["id"].to_string(), str::to_string);
                self.spot_ids.lock().unwrap().insert(id.to_string(), order_id.clone());
                Ok(Created { done: parse_spot_order(&d, &s.base), order_id })
            };
            return place_and_read(self.orders.expect(id), false, errors, create, || self.find_as(&o.symbol, id)).await;
        }
        let Some(c) = self.contract(&o.symbol) else { return Done::rejected(format!("{} is not traded on gate", o.symbol)) };
        let size = fmt_step(o.qty / c.ct, 1.0, false).parse::<f64>().unwrap_or(0.0);
        if size < c.min_size.max(1.0) {
            return Done::rejected(format!("qty {} below the minimum ({} contracts of {})", o.qty, c.min_size, c.ct));
        }
        let signed = if o.side == Side::Buy { size } else { -size };
        let mut body = json!({
            "contract": o.symbol,
            "size": signed as i64,
            "price": limit.map_or_else(|| "0".to_string(), |px| fmt_step(px, c.tick, o.side == Side::Sell)),
            "tif": "ioc",
            "text": text(id),
        });
        if o.reduce_only {
            body["reduce_only"] = json!(true);
        }
        let create = || async {
            let d = self.call(reqwest::Method::POST, "/futures/usdt/orders", "", Some(&body)).await?;
            Ok(Created {
                order_id: d["id"].as_i64().map_or_else(|| d["id"].to_string(), |x| x.to_string()),
                done: parse_futures_order(&d, c.ct),
            })
        };
        place_and_read(self.orders.expect(id), self.orders.up(), errors, create, || self.find_as(&o.symbol, id)).await
    }

    pub async fn find(&self, symbol: &str, client_id: &str) -> Result<Option<Done>> {
        let id = self.aliases.get(client_id);
        self.find_as(symbol, &id).await
    }

    async fn find_as(&self, symbol: &str, id: &str) -> Result<Option<Done>> {
        if let Some(s) = self.spot(symbol) {
            let pair = spot_symbol(symbol).unwrap_or("");
            let venue_id = self.spot_ids.lock().unwrap().get(id).cloned();
            let by = venue_id.clone().unwrap_or_else(|| text(id));
            match self.call(reqwest::Method::GET, &format!("/spot/orders/{}", percent(&by)), &format!("currency_pair={pair}"), None).await {
                Ok(d) => return Ok(parse_spot_order(&d, &s.base)),
                Err(e) if !not_found(&format!("{e:#}")) => return Err(e),
                Err(_) => {}
            }
            // Finished orders answer to the venue's id only: look for ours
            // among the latest finished.
            let d =
                self.call(reqwest::Method::GET, "/spot/orders", &format!("currency_pair={pair}&status=finished&limit=100"), None).await?;
            let t = text(id);
            return Ok(d.as_array().into_iter().flatten().find(|o| o["text"] == t.as_str()).and_then(|o| parse_spot_order(o, &s.base)));
        }
        let c = self.contract(symbol).with_context(|| format!("{symbol} is not traded on gate"))?;
        match self.call(reqwest::Method::GET, &format!("/futures/usdt/orders/{}", percent(&text(id))), "", None).await {
            Ok(d) => Ok(parse_futures_order(&d, c.ct)),
            Err(e) if not_found(&format!("{e:#}")) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Two trigger orders on the mark price: market (price 0, ioc),
    /// reduce-only, for part of a position (plan-close-*).
    pub async fn place_bracket(&self, b: &Bracket) -> Result<()> {
        let c = self.contract(&b.symbol).with_context(|| format!("{} is not traded on gate", b.symbol))?;
        let size = fmt_step(b.qty / c.ct, 1.0, false).parse::<f64>().unwrap_or(0.0) as i64;
        let (size, kind) = if b.side == Side::Buy { (size, "plan-close-short-position") } else { (-size, "plan-close-long-position") };
        let mut ids = Vec::new();
        for (up, px) in [(true, b.up), (false, b.down)] {
            let body = json!({
                "initial": {"contract": b.symbol, "size": size, "price": "0", "tif": "ioc", "reduce_only": true},
                "trigger": {"strategy_type": 0, "price_type": 1, "price": fmt_step(px, c.tick, up), "rule": if up { 1 } else { 2 }},
                "order_type": kind,
            });
            let d = self.call(reqwest::Method::POST, "/futures/usdt/price_orders", "", Some(&body)).await;
            if let Ok(d) = &d {
                let id = d["id_string"].as_str().map_or_else(|| d["id"].to_string(), str::to_string);
                ids.push((b.symbol.clone(), id));
                self.triggers.lock().unwrap().insert(b.client_id.clone(), ids.clone());
            }
            d?;
        }
        Ok(())
    }

    /// `client_id`: a bracket's, or "#<trigger id>" as [`Self::brackets`] lists it.
    pub async fn cancel_bracket(&self, symbol: &str, client_id: &str) -> Result<()> {
        let ids = match client_id.strip_prefix('#') {
            Some(id) => vec![(symbol.to_string(), id.to_string())],
            None => self.triggers.lock().unwrap().remove(client_id).unwrap_or_default(),
        };
        for (_, id) in ids {
            match self.call(reqwest::Method::DELETE, &format!("/futures/usdt/price_orders/{id}"), "", None).await {
                // Fired or gone.
                Err(e) if !not_found(&format!("{e:#}")) && !format!("{e:#}").contains("FINISHED") => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }

    /// Trigger orders carry no client id: every open reduce-only one on
    /// the mark price is taken for an earlier run's bracket (the account
    /// is the bot's own). Listed as "#<trigger id>".
    pub async fn brackets(&self, _prefix: &str) -> Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        for page in 0..10 {
            let d = self
                .call(reqwest::Method::GET, "/futures/usdt/price_orders", &format!("status=open&limit=100&offset={}", page * 100), None)
                .await?;
            let rows = d.as_array().cloned().unwrap_or_default();
            out.extend(parse_triggers(&rows));
            if rows.len() < 100 {
                break;
            }
        }
        Ok(out)
    }

    /// futures.orders for all contracts: the subscription is the login (its
    /// answer tells whether the key was taken).
    pub async fn run_stream(&self, log: &dyn Log) {
        if self.cfg.stream.is_empty() {
            return std::future::pending().await;
        }
        loop {
            let t = (now_ms() + self.skew.load(Ordering::Relaxed)) / 1000;
            let (channel, user) = ("futures.orders", self.user_id.lock().unwrap().clone());
            let on_message = |v: &Value| {
                if v["channel"] != channel || v["event"] != "update" {
                    return;
                }
                for o in v["result"].as_array().into_iter().flatten() {
                    let (Some(id), Some(c)) =
                        (o["text"].as_str().and_then(|t| t.strip_prefix("t-")), o["contract"].as_str().and_then(|s| self.contract(s)))
                    else {
                        continue;
                    };
                    if let Some(d) = parse_futures_order(o, c.ct) {
                        self.orders.done(id, d);
                    }
                }
            };
            let p = stream::Proto {
                url: &self.cfg.stream,
                login: json!({
                    "time": t, "channel": channel, "event": "subscribe", "payload": [user, "!all"],
                    "auth": {"method": "api_key", "KEY": self.cfg.key, "SIGN": sign(&self.cfg.secret, &format!("channel={channel}&event=subscribe&time={t}"))},
                }),
                // Nothing more to subscribe: marks the stream up.
                subscribe: Some(json!({"time": t, "channel": "futures.ping"})),
                ping: r#"{"time":0,"channel":"futures.ping"}"#.into(),
                logged_in: |v| (v["channel"] == "futures.orders" && v["event"] == "subscribe").then(|| v["error"].is_null()),
                on_message: &on_message,
                wire: None,
            };
            if let Err(e) = stream::run(p, &self.orders).await {
                log.warn("gate order stream", &format!("{e:#}"));
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }

    pub async fn positions(&self) -> Result<Vec<VenuePosition>> {
        let d = self.call(reqwest::Method::GET, "/futures/usdt/positions", "holding=true", None).await?;
        let mut out = parse_positions(&d, &self.contracts.read().unwrap());
        if self.cfg.spot {
            let d = self.call(reqwest::Method::GET, "/spot/accounts", "", None).await?;
            out.extend(parse_coins(&d, &self.spots.read().unwrap()));
        }
        Ok(out)
    }

    /// The best bid of a spot market ("spot:X_USDT"): what the coins held
    /// there sell for.
    pub async fn spot_bid(&self, symbol: &str) -> Result<f64> {
        let id = spot_symbol(symbol).with_context(|| format!("{symbol}: not a spot market"))?;
        let v = self.call_once(reqwest::Method::GET, "/spot/tickers", &format!("currency_pair={id}"), None, false).await?;
        positive_bid(num(&v[0]["highest_bid"]), symbol)
    }

    /// The futures wallet and the spot wallet's USDT together.
    pub async fn balance(&self) -> Result<Balance> {
        let f = self.call(reqwest::Method::GET, "/futures/usdt/accounts", "", None).await?;
        let s = self.call(reqwest::Method::GET, "/spot/accounts", "currency=USDT", None).await?;
        let usdt = || s.as_array().into_iter().flatten().filter(|a| a["currency"] == "USDT");
        let spot: f64 = usdt().map(|a| num(&a["available"]) + num(&a["locked"])).sum();
        let free: f64 = usdt().map(|a| num(&a["available"])).sum();
        let (total, upnl) = (num(&f["total"]), num(&f["unrealised_pnl"]));
        Ok(Balance { wallet: total + spot, equity: total + upnl + spot, available: num(&f["available"]), upnl, spot_free: Some(free) })
    }

    pub async fn perms(&self) -> Result<Perms> {
        let d = self.call(reqwest::Method::GET, "/account/detail", "", None).await?;
        let k = self.call(reqwest::Method::GET, "/account/main_keys", "", None).await.context("gate: the key's rights")?;
        Ok(parse_perms(&d, &k, &self.cfg.key))
    }
}

/// futures/usdt/contracts → USDT perpetuals that trade or close.
pub fn parse_contracts(d: &Value) -> HashMap<String, Contract> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter(|c| c["status"] == "trading" || c["status"] == "delisting" || c["in_delisting"] == true)
        .filter(|c| c["status"] != "delisted")
        .filter_map(|c| {
            let ct = num(&c["quanto_multiplier"]);
            if ct <= 0.0 {
                return None;
            }
            let k = Contract {
                ct,
                min_size: num(&c["order_size_min"]).max(1.0),
                tick: num(&c["order_price_round"]),
                deviate: num(&c["order_price_deviate"]),
                trading: c["status"] == "trading" && c["in_delisting"] != true,
            };
            Some((c["name"].as_str()?.to_string(), k))
        })
        .collect()
}

/// spot/currency_pairs → USDT pairs that trade both ways.
pub fn parse_spots(d: &Value) -> HashMap<String, Spot> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter(|p| p["quote"] == "USDT" && p["trade_status"] == "tradable" && p["type"].as_str().is_none_or(|t| t == "normal"))
        .filter_map(|p| {
            let decimals = |k: &str| 10f64.powi(-(num(&p[k]) as i32));
            let step = decimals("amount_precision");
            let rules = Rules {
                step,
                min_qty: num(&p["min_base_amount"]).max(step),
                min_notional: num(&p["min_quote_amount"]),
                tick: decimals("precision"),
            };
            Some((
                p["id"].as_str()?.to_string(),
                Spot { base: p["base"].as_str()?.to_string(), rules, up: num(&p["up_rate"]), down: num(&p["down_rate"]) },
            ))
        })
        .collect()
}

/// A spot order's state; None while open. The fee is in `fee_currency`
/// (the coin received), or in GT / points when the account deducts so.
pub fn parse_spot_order(o: &Value, base: &str) -> Option<Done> {
    let filled = num(&o["filled_amount"]);
    let finish = o["finish_as"].as_str().unwrap_or("");
    let status = match o["status"].as_str()? {
        "closed" => Status::Filled,
        "cancelled" if filled > 0.0 => Status::Partial,
        "cancelled" => Status::Cancelled,
        _ => return None,
    };
    let d = Done {
        status: Some(status),
        filled,
        avg_px: if filled > 0.0 { num(&o["filled_total"]) / filled } else { 0.0 },
        fee: 0.0,
        venue_order_id: o["id"].as_str().map_or_else(|| o["id"].to_string(), str::to_string),
        error: if finish == "price_protect_cancelled" { "price_protect_cancelled".into() } else { String::new() },
    };
    let fees = [(o["fee_currency"].as_str().unwrap_or("USDT"), num(&o["fee"])), ("GT", num(&o["gt_fee"])), ("POINT", num(&o["point_fee"]))];
    Some(d.with_spot_fees(base, fees.into_iter().filter(|(_, f)| *f != 0.0)))
}

/// A futures order (REST or push) in coins; None while open. Its fee is the
/// one the push names, else the taker rate it was charged on its value.
pub fn parse_futures_order(o: &Value, ct: f64) -> Option<Done> {
    if o["status"] != "finished" {
        return None;
    }
    // `left` carries the order's sign, or none: compare magnitudes.
    let (size, left) = (num(&o["size"]).abs(), num(&o["left"]).abs());
    let lots = (size - left).max(0.0);
    let filled = lots * ct;
    let status = match o["finish_as"].as_str().unwrap_or("") {
        "filled" => Status::Filled,
        _ if lots > 0.0 && lots >= size * (1.0 - 1e-9) => Status::Filled,
        _ if lots > 0.0 => Status::Partial,
        _ => Status::Cancelled,
    };
    let px = num(&o["fill_price"]);
    let fee = if o["fee"].is_null() { filled * px * num(&o["tkfr"]).max(0.0) } else { num(&o["fee"]) + num(&o["point_fee"]) };
    Some(Done {
        status: Some(status),
        filled,
        avg_px: if filled > 0.0 { px } else { 0.0 },
        fee,
        venue_order_id: o["id_string"]
            .as_str()
            .map_or_else(|| o["id"].as_i64().map_or_else(|| o["id"].to_string(), |x| x.to_string()), str::to_string),
        error: String::new(),
    })
}

/// Open trigger orders that look like brackets: reduce-only, mark price.
pub fn parse_triggers(rows: &[Value]) -> Vec<(String, String)> {
    rows.iter()
        .filter(|t| t["status"] == "open" && t["initial"]["reduce_only"] == true && num(&t["trigger"]["price_type"]) == 1.0)
        .filter_map(|t| {
            let id = t["id_string"].as_str().map_or_else(|| t["id"].as_i64().map(|x| x.to_string()), |s| Some(s.to_string()))?;
            Some((t["initial"]["contract"].as_str()?.to_string(), format!("#{id}")))
        })
        .collect()
}

pub fn parse_positions(d: &Value, contracts: &HashMap<String, Contract>) -> Vec<VenuePosition> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let sym = p["contract"].as_str()?;
            let size = num(&p["size"]);
            if size == 0.0 {
                return None;
            }
            // Signed in one-way mode; the hedge modes name the side.
            let sign = if p["mode"] == "dual_short" && size > 0.0 { -1.0 } else { 1.0 };
            Some(VenuePosition {
                symbol: sym.to_string(),
                qty: sign * size * contracts.get(sym)?.ct,
                entry_px: num(&p["entry_price"]),
                mark_px: num(&p["mark_price"]),
                liq_px: num(&p["liq_price"]),
                upnl: num(&p["unrealised_pnl"]),
            })
        })
        .collect()
}

pub fn parse_coins(d: &Value, spots: &HashMap<String, Spot>) -> Vec<VenuePosition> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter_map(|a| {
            let id = format!("{}_USDT", a["currency"].as_str()?);
            let qty = num(&a["available"]) + num(&a["locked"]);
            (qty > 0.0 && spots.contains_key(&id)).then(|| VenuePosition {
                symbol: format!("{SPOT_PREFIX}{id}"),
                qty,
                ..VenuePosition::default()
            })
        })
        .collect()
}

/// account/detail (IP whitelist) and account/main_keys (rights, by group:
/// spot, futures, wallet …). Withdrawing is a right of its own
/// ("withdraw"); wallet writing only moves money between the account's own
/// wallets (spot, futures, …), which the bot needs anyway.
pub fn parse_perms(detail: &Value, keys: &Value, key: &str) -> Perms {
    // One key's info, or a list of them: ours by its name.
    let k = match keys.as_array() {
        Some(a) => a.iter().find(|x| x["key"] == key || x["api_key"] == key).or(a.first()).cloned().unwrap_or(Value::Null),
        None => keys.clone(),
    };
    let writes = |g: &str| k["perms"].as_array().into_iter().flatten().any(|p| p["name"] == g && p["read_only"] == false);
    let ips = |v: &Value| v["ip_whitelist"].as_array().is_some_and(|a| a.iter().any(|x| x.as_str().is_some_and(|s| !s.is_empty())));
    Perms {
        trade: writes("futures") || writes("unified"),
        spot: writes("spot") || writes("unified"),
        withdraw: writes("withdraw"),
        ip_bound: ips(detail) || ips(&k),
        expires_ms: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_signed_string_hashes_the_body_as_the_docs_show() {
        let get = signed_string("GET", "/api/v4/futures/orders", "contract=BTC_USD&status=finished&limit=50", "", "1541993715");
        assert_eq!(
            get,
            "GET\n/api/v4/futures/orders\ncontract=BTC_USD&status=finished&limit=50\ncf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e\n1541993715"
        );
        let post = signed_string(
            "POST",
            "/api/v4/futures/orders",
            "",
            r#"{"contract":"BTC_USD","type":"limit","size":100,"price":6800,"time_in_force":"gtc"}"#,
            "1541993715",
        );
        assert!(post.contains("\nad3c169203dc3026558f01b4df307641fa1fa361f086b2306658886d5708767b1854797c68d9e62fef2f991645aa82673622ebf417e091d0bd22bafe5d956cca\n"));
        // HMAC-SHA512, hex (RFC 4231 test case 2).
        assert_eq!(
            sign("Jefe", "what do ya want for nothing?"),
            "164b7a7bfcf819e2e395fbe73b56e0a387bd64222e831fd610270cd7ea2505549758bf75c05a994a6d034f65f8f0e6fdcaeab1a34d4a6b4b636e070a38bce737"
        );
    }

    #[test]
    fn contracts_and_pairs_parse() {
        // The collector's real sample row, and two that do not trade.
        let d: Value = serde_json::from_str(
            r#"[{"name":"BTC_USDT","quanto_multiplier":"0.0001","order_price_round":"0.1","order_size_min":1,"order_price_deviate":"0.03","status":"trading","in_delisting":false,"type":"direct"},
                {"name":"OLD_USDT","quanto_multiplier":"1","order_price_round":"0.1","order_size_min":1,"status":"delisting","in_delisting":true},
                {"name":"GONE_USDT","quanto_multiplier":"1","order_price_round":"0.1","order_size_min":1,"status":"delisted"}]"#,
        )
        .unwrap();
        let c = parse_contracts(&d);
        assert_eq!(c.len(), 2);
        assert_eq!(c["BTC_USDT"], Contract { ct: 0.0001, min_size: 1.0, tick: 0.1, deviate: 0.03, trading: true });
        assert!(!c["OLD_USDT"].trading, "a delisting contract only closes");

        let p: Value = serde_json::from_str(
            r#"[{"id":"BTC_USDT","base":"BTC","quote":"USDT","fee":"0.2","min_base_amount":"0.000001","min_quote_amount":"3","amount_precision":6,"precision":1,"trade_status":"tradable","type":"normal","up_rate":"0.08","down_rate":"0.08"},
                {"id":"PRE_USDT","base":"PRE","quote":"USDT","amount_precision":2,"precision":4,"trade_status":"tradable","type":"premarket"},
                {"id":"HALF_USDT","base":"HALF","quote":"USDT","amount_precision":2,"precision":4,"trade_status":"sellable","type":"normal"}]"#,
        )
        .unwrap();
        let s = parse_spots(&p);
        assert_eq!(s.len(), 1);
        assert_eq!(s["BTC_USDT"].rules, Rules { step: 0.000001, min_qty: 0.000001, min_notional: 3.0, tick: 0.1 });
        assert_eq!((s["BTC_USDT"].up, s["BTC_USDT"].down), (0.08, 0.08));
    }

    #[test]
    fn orders_read_back_from_the_create_answer() {
        // The docs' FULL answer: a buy, its fee in the coin bought.
        let o: Value = serde_json::from_str(
            r#"{"id":"1852454420","text":"t-abc123","status":"closed","currency_pair":"BTC_USDT","side":"buy","amount":"0.001","left":"0","filled_amount":"0.001","filled_total":"63.4693","avg_deal_price":"63469.3","fee":"0.00000022","fee_currency":"BTC","point_fee":"0","gt_fee":"0","finish_as":"filled"}"#,
        )
        .unwrap();
        let d = parse_spot_order(&o, "BTC").unwrap();
        assert_eq!((d.status, d.venue_order_id.as_str()), (Some(Status::Filled), "1852454420"));
        assert!((d.filled - 0.00099978).abs() < 1e-12 && (d.avg_px - 63469.3).abs() < 1e-6);
        let c = parse_spot_order(
            &serde_json::from_str(r#"{"id":"1","status":"cancelled","filled_amount":"0","finish_as":"price_protect_cancelled"}"#).unwrap(),
            "X",
        )
        .unwrap();
        assert_eq!((c.status, c.error.as_str()), (Some(Status::Cancelled), "price_protect_cancelled"));
        assert!(parse_spot_order(&serde_json::from_str(r#"{"id":"1","status":"open","filled_amount":"0"}"#).unwrap(), "X").is_none());

        // The docs' futures answer: an order that ended unfilled.
        let f: Value = serde_json::from_str(
            r#"{"id":15675394,"contract":"BTC_USDT","size":"6024","left":"6024","price":"3765","fill_price":"0","tkfr":"0.00075","tif":"gtc","text":"t-my-custom-id","status":"finished","finish_as":"cancelled"}"#,
        )
        .unwrap();
        let d = parse_futures_order(&f, 0.0001).unwrap();
        assert_eq!((d.status, d.filled, d.venue_order_id.as_str()), (Some(Status::Cancelled), 0.0, "15675394"));
        // A short IOC, partly filled: its fee is the taker rate on what filled.
        let f: Value = serde_json::from_str(
            r#"{"id":1,"size":"-10","left":"-4","fill_price":"100","tkfr":"0.0005","status":"finished","finish_as":"ioc"}"#,
        )
        .unwrap();
        let d = parse_futures_order(&f, 0.1).unwrap();
        assert_eq!(d.status, Some(Status::Partial));
        assert!((d.filled - 0.6).abs() < 1e-12 && (d.fee - 0.03).abs() < 1e-12);
        // The push names its fee.
        let w: Value = serde_json::from_str(
            r#"{"contract":"BTC_USDT","fill_price":"40000.4","finish_as":"filled","id":4872460,"id_string":"4872460","left":"0","size":"1.5","status":"finished","text":"api","tkfr":0.0005,"fee":0.0009290592,"point_fee":0}"#,
        )
        .unwrap();
        let d = parse_futures_order(&w, 0.0001).unwrap();
        assert_eq!((d.status, d.fee, d.venue_order_id.as_str()), (Some(Status::Filled), 0.0009290592, "4872460"));
        assert!(parse_futures_order(&serde_json::from_str(r#"{"status":"open","size":"1","left":"1"}"#).unwrap(), 1.0).is_none());
    }

    #[test]
    fn positions_triggers_and_perms_parse() {
        let mut cs = HashMap::new();
        cs.insert("BTC_USDT".to_string(), Contract { ct: 0.0001, min_size: 1.0, tick: 0.1, deviate: 0.03, trading: true });
        let p: Value = serde_json::from_str(
            r#"[{"contract":"BTC_USDT","size":"-30","mode":"single","entry_price":"90000","mark_price":"90100","liq_price":"120000","unrealised_pnl":"-0.3"}]"#,
        )
        .unwrap();
        let p = parse_positions(&p, &cs);
        assert!((p[0].qty + 0.003).abs() < 1e-12 && p[0].liq_px == 120000.0);

        let t: Vec<Value> = serde_json::from_str(
            r#"[{"id":7,"id_string":"7","status":"open","initial":{"contract":"BTC_USDT","size":3,"price":"0","reduce_only":true},"trigger":{"price_type":1,"rule":1}},
                {"id":8,"status":"open","initial":{"contract":"BTC_USDT","size":3,"price":"0","reduce_only":false},"trigger":{"price_type":1,"rule":1}}]"#,
        )
        .unwrap();
        assert_eq!(parse_triggers(&t), vec![("BTC_USDT".to_string(), "#7".to_string())]);

        let detail: Value = serde_json::from_str(r#"{"user_id":1,"ip_whitelist":["127.0.0.1"],"key":{"mode":1}}"#).unwrap();
        let keys: Value = serde_json::from_str(
            r#"{"state":1,"mode":1,"perms":[{"name":"spot","read_only":false},{"name":"futures","read_only":false},{"name":"wallet","read_only":true}]}"#,
        )
        .unwrap();
        assert_eq!(parse_perms(&detail, &keys, "K"), Perms { trade: true, spot: true, withdraw: false, ip_bound: true, expires_ms: 0 });
        // Wallet writing is transfers between the account's own wallets.
        let keys: Value =
            serde_json::from_str(r#"[{"perms":[{"name":"futures","read_only":false},{"name":"wallet","read_only":false}]}]"#).unwrap();
        let k = parse_perms(&json!({"ip_whitelist": []}), &keys, "K");
        assert!(k.trade && !k.spot && !k.withdraw && !k.ip_bound);
        let keys: Value = serde_json::from_str(
            r#"{"perms":[{"name":"futures","read_only":false},{"name":"wallet","read_only":false},{"name":"withdraw","read_only":false}]}"#,
        )
        .unwrap();
        assert!(parse_perms(&detail, &keys, "K").withdraw);
        let keys: Value =
            serde_json::from_str(r#"{"perms":[{"name":"futures","read_only":false},{"name":"withdraw","read_only":true}]}"#).unwrap();
        assert!(!parse_perms(&detail, &keys, "K").withdraw);
    }
}
