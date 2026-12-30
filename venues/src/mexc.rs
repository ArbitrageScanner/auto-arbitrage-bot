//! MEXC: USDT perpetuals (contracts of `contractSize` coins, cross margin,
//! one-way mode) and USDT spot (no borrowing). Both on api.mexc.com, signed
//! differently; spot and futures are separate accounts, each needs its own
//! USDT. Futures over the API are open to KYC'd accounts since 2026-03-31,
//! at 0.08 % taker (four times the web's).
//!
//! Neither market moves a limit past its band: futures refuse it past
//! fair × (1 ± bid/askLimitPriceRate) (2003 / 2004, naming the edge), spot
//! past last × (1 ± PERCENT_PRICE_BY_SIDE) (BTC 0.5 %). The order goes again
//! at the edge under a new client id.
//!
//! Brackets are plan orders on the fair (mark) price, market on trigger,
//! reduce-only. They take no client id and live 7 days at most. The order
//! stream is the futures one (JSON); spot pushes are protobuf only, spot
//! states are read over REST.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use crate::stream::{self, Orders};
use crate::{
    Aliases, BAND_RETRIES, Balance, Bracket, Created, Done, Errors, Log, OrderSpec, Perms, Rules, SPOT_PREFIX, Side, Status, VenuePosition,
    fmt_step, get_json, hex, hmac_sha256, into_band, now_ms, num, percent, place_and_read, positive_bid, resend_id, spot_symbol, transient,
};

pub const URL: &str = "https://api.mexc.com";
pub const STREAM: &str = "wss://contract.mexc.com/edge";
/// API orders (2026-06-01): spot taker, futures taker.
pub const SPOT_TAKER: f64 = 0.0005;
pub const PERP_TAKER: f64 = 0.0008;
const RECV_WINDOW: &str = "5000";

#[derive(Clone, Debug)]
pub struct Config {
    pub spot_url: String,
    pub fut_url: String,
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
    /// Contract step and minimum.
    pub lot: f64,
    pub min_vol: f64,
    pub tick: f64,
    /// Limit band around the fair price, buy and sell.
    pub bid_rate: f64,
    pub ask_rate: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Spot {
    pub base: String,
    pub rules: Rules,
    pub taker: f64,
    /// Band around the last trade: a buy no higher than last × (1 + up),
    /// a sell no lower than last × (1 − down).
    pub up: f64,
    pub down: f64,
}

pub struct Mexc {
    cfg: Config,
    http: reqwest::Client,
    contracts: RwLock<HashMap<String, Contract>>,
    spots: RwLock<HashMap<String, Spot>>,
    /// Leverage by symbol: it goes with every opening order.
    leverage: Mutex<HashMap<String, f64>>,
    /// Bracket id → its plan orders (symbol, venue id).
    plans: Mutex<HashMap<String, Vec<(String, String)>>>,
    skew: AtomicI64,
    orders: Orders,
    aliases: Aliases,
}

pub fn sign(secret: &str, payload: &str) -> String {
    hex(&hmac_sha256(secret, payload))
}

/// `k=v&…` sorted by key: how futures GETs are signed.
fn sorted_query(params: &[(&str, String)]) -> String {
    let mut p: Vec<&(&str, String)> = params.iter().collect();
    p.sort_by(|a, b| a.0.cmp(b.0));
    p.iter().map(|(k, v)| format!("{k}={}", percent(v))).collect::<Vec<_>>().join("&")
}

/// A futures answer's data; success false is an error.
fn fut_data(v: &Value) -> Result<Value> {
    if v["success"] == true {
        return Ok(v["data"].clone());
    }
    let msg = v["message"].as_str().or(v["msg"].as_str()).unwrap_or("");
    bail!("mexc {}: {msg}", v["code"])
}

/// Spot answers the result itself, or {code, msg} when refused.
fn spot_data(v: Value) -> Result<Value> {
    if let Some(code) = v.get("code").filter(|c| !c.is_null())
        && v.get("msg").is_some()
        && num(code) != 0.0
        && num(code) != 200.0
    {
        bail!("mexc {code}: {}", v["msg"].as_str().unwrap_or(""));
    }
    Ok(v)
}

/// Futures refuse an externalOid twice (2042): busy and rate-limited
/// requests may go again.
fn fut_retryable(msg: &str) -> bool {
    transient(msg) || ["mexc 510:", "mexc 2037:", "mexc 500:", "mexc 501:"].iter().any(|c| msg.contains(c))
}

fn fut_duplicate(msg: &str) -> bool {
    msg.contains("mexc 2042:") || msg.contains("mexc 603:")
}

/// Spot does not say it refuses a client id twice: only an outright
/// refusal goes again.
fn spot_refused(msg: &str) -> bool {
    msg.contains("HTTP 429") || msg.contains("mexc 429:")
}

/// The answer may have been lost after the order was taken.
fn spot_unknown(msg: &str) -> bool {
    transient(msg) || msg.contains("HTTP 5")
}

fn never(_: &str) -> bool {
    false
}

fn not_found(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    m.contains("-2011") || m.contains("not exist") || m.contains("not found") || m.contains("unknown order")
}

/// The edge in "Exceeded the maximum buying price 47364.7USDT, please …".
fn edge_in(msg: &str) -> Option<f64> {
    let (_, tail) = msg.rsplit_once(" price ")?;
    let n: String = tail.chars().take_while(|c| c.is_ascii_digit() || *c == '.').collect();
    n.parse::<f64>().ok().filter(|x| *x > 0.0)
}

impl Mexc {
    pub async fn start(cfg: Config) -> Result<Mexc> {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?;
        let m = Mexc {
            cfg,
            http,
            contracts: RwLock::default(),
            spots: RwLock::default(),
            leverage: Mutex::default(),
            plans: Mutex::default(),
            skew: AtomicI64::new(0),
            orders: Orders::default(),
            aliases: Aliases::default(),
        };
        m.sync_clock().await.context("mexc time")?;
        m.refresh().await.context("mexc instruments")?;
        let mode = m.fut(reqwest::Method::GET, "/api/v1/private/position/position_mode", &[], None).await.context("mexc position mode")?;
        if num(&mode) != 2.0 {
            m.fut(reqwest::Method::POST, "/api/v1/private/position/change_position_mode", &[], Some(&json!({"positionMode": 2})))
                .await
                .context("mexc: one-way mode (close every position and order first)")?;
        }
        Ok(m)
    }

    /// The last measured venue − local clock (ms).
    pub fn skew(&self) -> i64 {
        self.skew.load(Ordering::Relaxed)
    }

    pub async fn sync_clock(&self) -> Result<i64> {
        let t0 = now_ms();
        let v = get_json(&self.http, &format!("{}/api/v1/contract/ping", self.cfg.fut_url)).await?;
        let t1 = now_ms();
        let venue = num(&fut_data(&v)?) as i64;
        if venue <= 0 {
            bail!("mexc time: {v}");
        }
        let skew = venue - (t0 + t1) / 2;
        self.skew.store(skew, Ordering::Relaxed);
        Ok(skew)
    }

    fn ts(&self) -> String {
        (now_ms() + self.skew.load(Ordering::Relaxed)).to_string()
    }

    /// A signed futures request; 513 (our clock off): measured again, once more.
    async fn fut(&self, method: reqwest::Method, path: &str, query: &[(&str, String)], body: Option<&Value>) -> Result<Value> {
        match self.fut_once(method.clone(), path, query, body).await {
            Err(e) if format!("{e:#}").contains("mexc 513:") => {
                self.sync_clock().await?;
                self.fut_once(method, path, query, body).await
            }
            r => r,
        }
    }

    async fn fut_once(&self, method: reqwest::Method, path: &str, query: &[(&str, String)], body: Option<&Value>) -> Result<Value> {
        let q = sorted_query(query);
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let ts = self.ts();
        let params = if method == reqwest::Method::GET || method == reqwest::Method::DELETE { q.clone() } else { body.clone() };
        let url = if q.is_empty() { format!("{}{path}", self.cfg.fut_url) } else { format!("{}{path}?{q}", self.cfg.fut_url) };
        let mut req = self
            .http
            .request(method.clone(), url)
            .header("Content-Type", "application/json")
            .header("ApiKey", &self.cfg.key)
            .header("Request-Time", &ts)
            .header("Signature", sign(&self.cfg.secret, &format!("{}{ts}{params}", self.cfg.key)));
        if !body.is_empty() {
            req = req.body(body);
        }
        let resp = req.send().await.with_context(|| format!("{method} {path}"))?;
        let status = resp.status();
        let text = resp.text().await.context("read body")?;
        let v: Value = serde_json::from_str(&text)
            .with_context(|| format!("{method} {path}: HTTP {status}: {}", text.chars().take(200).collect::<String>()))?;
        fut_data(&v)
    }

    /// A signed spot request: every parameter in the query, signed whole.
    async fn spot_call(&self, method: reqwest::Method, path: &str, params: &[(&str, String)]) -> Result<Value> {
        match self.spot_once(method.clone(), path, params).await {
            Err(e) if format!("{e:#}").contains("mexc 700003:") => {
                self.sync_clock().await?;
                self.spot_once(method, path, params).await
            }
            r => r,
        }
    }

    async fn spot_once(&self, method: reqwest::Method, path: &str, params: &[(&str, String)]) -> Result<Value> {
        let mut q: Vec<String> = params.iter().map(|(k, v)| format!("{k}={}", percent(v))).collect();
        q.push(format!("recvWindow={RECV_WINDOW}"));
        q.push(format!("timestamp={}", self.ts()));
        let q = q.join("&");
        let url = format!("{}{path}?{q}&signature={}", self.cfg.spot_url, sign(&self.cfg.secret, &q));
        let resp = self
            .http
            .request(method.clone(), url)
            .header("X-MEXC-APIKEY", &self.cfg.key)
            .header("Content-Type", "application/json")
            .send()
            .await
            .with_context(|| format!("{method} {path}"))?;
        let status = resp.status();
        let text = resp.text().await.context("read body")?;
        let v: Value = serde_json::from_str(&text)
            .with_context(|| format!("{method} {path}: HTTP {status}: {}", text.chars().take(200).collect::<String>()))?;
        if status.as_u16() == 429 {
            bail!("mexc HTTP 429: {v}");
        }
        spot_data(v)
    }

    async fn public(&self, url: String) -> Result<Value> {
        let v = get_json(&self.http, &url).await?;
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
        Some(Rules { step: c.lot * c.ct, min_qty: c.min_vol * c.ct, min_notional: 0.0, tick: c.tick })
    }

    pub fn taker(&self, symbol: &str) -> f64 {
        match self.spot(symbol) {
            Some(s) => s.taker,
            None if self.contract(symbol).is_some() => PERP_TAKER,
            None => 0.0,
        }
    }

    pub fn symbols(&self) -> Vec<String> {
        self.contracts.read().map(|r| r.keys().cloned().collect()).unwrap_or_default()
    }

    pub async fn refresh(&self) -> Result<()> {
        let v = self.public(format!("{}/api/v1/contract/detail", self.cfg.fut_url)).await?;
        let c = parse_contracts(&fut_data(&v)?);
        if c.is_empty() {
            bail!("no contracts");
        }
        if self.cfg.spot {
            let v = self.public(format!("{}/api/v3/exchangeInfo", self.cfg.spot_url)).await?;
            let s = parse_spots(&v["symbols"]);
            if s.is_empty() {
                bail!("no spot markets");
            }
            *self.spots.write().unwrap() = s;
        }
        *self.contracts.write().unwrap() = c;
        Ok(())
    }

    /// The leverage goes with each opening order (cross margin there too):
    /// nothing to set ahead.
    pub async fn prepare(&self, symbol: &str, lev: f64) -> Result<()> {
        self.leverage.lock().unwrap().insert(symbol.to_string(), lev);
        Ok(())
    }

    pub async fn place(&self, o: &OrderSpec) -> Done {
        let tick = match (self.spot(&o.symbol), self.contract(&o.symbol)) {
            (Some(s), _) => s.rules.tick,
            (None, Some(c)) => c.tick,
            _ => return Done::rejected(format!("{} is not traded on mexc", o.symbol)),
        };
        let mut limit = o.limit;
        let mut id = o.client_id.clone();
        for n in 1..=BAND_RETRIES + 1 {
            let d = self.place_as(o, &id, limit).await;
            let Some(px) = limit else { return d };
            if n > BAND_RETRIES || d.status != Some(Status::Rejected) {
                return d;
            }
            let Some(px) = self.band_price(o, px, &d.error, tick).await else { return d };
            id = resend_id(&o.client_id, n);
            self.aliases.set(&o.client_id, &id);
            limit = Some(px);
        }
        unreachable!()
    }

    /// A limit refused for its price, moved to the band's edge.
    async fn band_price(&self, o: &OrderSpec, px: f64, error: &str, tick: f64) -> Option<f64> {
        let (lo, hi) = if let Some(s) = self.spot(&o.symbol) {
            if !error.to_ascii_lowercase().contains("price") {
                return None;
            }
            let sym = spot_symbol(&o.symbol)?;
            let last = num(&self.public(format!("{}/api/v3/ticker/price?symbol={sym}", self.cfg.spot_url)).await.ok()?["price"]);
            if last <= 0.0 {
                return None;
            }
            (last * (1.0 - s.down), last * (1.0 + s.up))
        } else {
            if !error.contains("mexc 2003:") && !error.contains("mexc 2004:") {
                return None;
            }
            match edge_in(error) {
                Some(e) => (e, e),
                None => {
                    let c = self.contract(&o.symbol)?;
                    let v = self.public(format!("{}/api/v1/contract/fair_price/{}", self.cfg.fut_url, o.symbol)).await.ok()?;
                    let fair = num(&fut_data(&v).ok()?["fairPrice"]);
                    (fair * (1.0 - c.ask_rate), fair * (1.0 + c.bid_rate))
                }
            }
        };
        into_band(o.side, px, lo, hi, tick)
    }

    async fn place_as(&self, o: &OrderSpec, id: &str, limit: Option<f64>) -> Done {
        if let Some(s) = self.spot(&o.symbol) {
            let qty = fmt_step(o.qty, s.rules.step, false);
            if qty.parse::<f64>().unwrap_or(0.0) <= 0.0 {
                return Done::rejected(format!("qty {} below the lot {}", o.qty, s.rules.step));
            }
            let sym = spot_symbol(&o.symbol).unwrap_or("").to_string();
            let mut p = vec![
                ("symbol", sym),
                ("side", if o.side == Side::Buy { "BUY" } else { "SELL" }.to_string()),
                ("quantity", qty),
                ("newClientOrderId", id.to_string()),
            ];
            match limit {
                Some(px) => {
                    p.push(("type", "IMMEDIATE_OR_CANCEL".into()));
                    p.push(("price", fmt_step(px, s.rules.tick, o.side == Side::Sell)));
                }
                // A market buy is sized in USDT only.
                None if o.side == Side::Buy => return Done::rejected("mexc spot: a market buy needs a limit price"),
                None => p.push(("type", "MARKET".into())),
            }
            let create = || async {
                let d = self.spot_call(reqwest::Method::POST, "/api/v3/order", &p).await?;
                Ok(Created { order_id: d["orderId"].as_str().map_or_else(|| d["orderId"].to_string(), str::to_string), done: None })
            };
            let errors = Errors { duplicate: never, retryable: spot_refused, unknown: spot_unknown };
            return place_and_read(self.orders.expect(id), false, errors, create, || self.find_as(&o.symbol, id)).await;
        }
        let Some(c) = self.contract(&o.symbol) else { return Done::rejected(format!("{} is not traded on mexc", o.symbol)) };
        let vol = fmt_step(o.qty / c.ct, c.lot, false).parse::<f64>().unwrap_or(0.0);
        if vol < c.min_vol.max(c.lot) {
            return Done::rejected(format!("qty {} below the minimum ({} contracts of {})", o.qty, c.min_vol, c.ct));
        }
        // One-way mode: open long 1, close short 2, open short 3, close long 4.
        let side = match (o.side, o.reduce_only) {
            (Side::Buy, false) => 1,
            (Side::Buy, true) => 2,
            (Side::Sell, false) => 3,
            (Side::Sell, true) => 4,
        };
        let px = match limit {
            Some(px) => px,
            // A market order names a price too.
            None => match self.public(format!("{}/api/v1/contract/fair_price/{}", self.cfg.fut_url, o.symbol)).await {
                Ok(v) => num(&v["data"]["fairPrice"]),
                Err(e) => return Done::rejected(format!("mexc fair price: {e:#}")),
            },
        };
        let mut body = json!({
            "symbol": o.symbol,
            "price": fmt_step(px, c.tick, o.side == Side::Sell).parse::<f64>().unwrap_or(0.0),
            "vol": vol,
            "side": side,
            "type": if limit.is_some() { 3 } else { 5 },
            "openType": 2,
            "positionMode": 2,
            "externalOid": id,
        });
        if o.reduce_only {
            body["reduceOnly"] = json!(true);
        } else if let Some(lev) = self.leverage.lock().unwrap().get(&o.symbol) {
            body["leverage"] = json!(*lev as i64);
        }
        let create = || async {
            let d = self.fut(reqwest::Method::POST, "/api/v1/private/order/create", &[], Some(&body)).await?;
            let order_id =
                d["orderId"].as_str().map_or_else(|| d.as_str().map_or_else(|| d["orderId"].to_string(), str::to_string), str::to_string);
            Ok(Created { order_id, done: None })
        };
        let errors = Errors { duplicate: fut_duplicate, retryable: fut_retryable, unknown: transient };
        place_and_read(self.orders.expect(id), self.orders.up(), errors, create, || self.find_as(&o.symbol, id)).await
    }

    pub async fn find(&self, symbol: &str, client_id: &str) -> Result<Option<Done>> {
        let id = self.aliases.get(client_id);
        self.find_as(symbol, &id).await
    }

    async fn find_as(&self, symbol: &str, id: &str) -> Result<Option<Done>> {
        if let Some(s) = self.spot(symbol) {
            let sym = spot_symbol(symbol).unwrap_or("").to_string();
            let o = match self
                .spot_call(reqwest::Method::GET, "/api/v3/order", &[("symbol", sym.clone()), ("origClientOrderId", id.to_string())])
                .await
            {
                Ok(o) => o,
                Err(e) if not_found(&format!("{e:#}")) => return Ok(None),
                Err(e) => return Err(e),
            };
            let Some(mut d) = parse_spot_order(&o) else { return Ok(None) };
            // Fees are on the trades.
            if d.filled > 0.0 {
                let t = self
                    .spot_call(reqwest::Method::GET, "/api/v3/myTrades", &[("symbol", sym), ("orderId", d.venue_order_id.clone())])
                    .await?;
                let fees: Vec<(String, f64)> = t
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|x| (x["commissionAsset"].as_str().unwrap_or("USDT").to_string(), num(&x["commission"])))
                    .collect();
                d.fee = 0.0;
                d = d.with_spot_fees(&s.base, fees.iter().map(|(c, f)| (c.as_str(), *f)));
            }
            return Ok(Some(d));
        }
        let c = self.contract(symbol).with_context(|| format!("{symbol} is not traded on mexc"))?;
        match self.fut(reqwest::Method::GET, &format!("/api/v1/private/order/external/{symbol}/{}", percent(id)), &[], None).await {
            Ok(d) if d.is_null() => Ok(None),
            Ok(d) => Ok(parse_futures_order(&d, c.ct)),
            Err(e) if not_found(&format!("{e:#}")) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Two plan orders on the fair price, market on trigger, reduce-only,
    /// for 7 days (the longest a plan order lives).
    pub async fn place_bracket(&self, b: &Bracket) -> Result<()> {
        let c = self.contract(&b.symbol).with_context(|| format!("{} is not traded on mexc", b.symbol))?;
        let vol = fmt_step(b.qty / c.ct, c.lot, false).parse::<f64>().unwrap_or(0.0);
        let mut ids = Vec::new();
        for (up, px) in [(true, b.up), (false, b.down)] {
            let body = json!({
                "symbol": b.symbol,
                "vol": vol,
                "side": if b.side == Side::Buy { 2 } else { 4 },
                "openType": 2,
                "triggerPrice": fmt_step(px, c.tick, up).parse::<f64>().unwrap_or(0.0),
                "triggerType": if up { 1 } else { 2 },
                "executeCycle": 2,
                "orderType": 5,
                "trend": 2,
                "positionMode": 2,
                "reduceOnly": true,
            });
            let d = self.fut(reqwest::Method::POST, "/api/v1/private/planorder/place/v2", &[], Some(&body)).await;
            // Remembered as they go: a half-placed bracket is taken off too.
            if let Ok(d) = &d {
                ids.push((b.symbol.clone(), d.as_str().map_or_else(|| d.to_string(), str::to_string)));
                self.plans.lock().unwrap().insert(b.client_id.clone(), ids.clone());
            }
            d?;
        }
        Ok(())
    }

    /// `client_id`: a bracket's, or "#<plan id>" as [`Self::brackets`] lists it.
    pub async fn cancel_bracket(&self, symbol: &str, client_id: &str) -> Result<()> {
        let ids = match client_id.strip_prefix('#') {
            Some(id) => vec![(symbol.to_string(), id.to_string())],
            None => self.plans.lock().unwrap().remove(client_id).unwrap_or_default(),
        };
        if ids.is_empty() {
            return Ok(());
        }
        let body: Vec<Value> = ids.iter().map(|(s, id)| json!({"symbol": s, "orderId": id})).collect();
        match self.fut(reqwest::Method::POST, "/api/v1/private/planorder/cancel", &[], Some(&json!(body))).await {
            Err(e) if !not_found(&format!("{e:#}")) => Err(e),
            _ => Ok(()),
        }
    }

    /// Plan orders carry no client id: every live reduce-only one on the
    /// fair price is taken for an earlier run's bracket (the account is the
    /// bot's own). Listed as "#<plan id>".
    pub async fn brackets(&self, _prefix: &str) -> Result<Vec<(String, String)>> {
        let now = now_ms();
        let mut out = Vec::new();
        for page in 1..=10 {
            let q = [
                ("states", "1".to_string()),
                ("start_time", (now - 8 * 86_400_000).to_string()),
                ("end_time", (now + 60_000).to_string()),
                ("page_num", page.to_string()),
                ("page_size", "100".to_string()),
            ];
            let d = self.fut(reqwest::Method::GET, "/api/v1/private/planorder/list/orders", &q, None).await?;
            let rows = d.as_array().cloned().unwrap_or_default();
            out.extend(parse_plans(&rows));
            if rows.len() < 100 {
                break;
            }
        }
        Ok(out)
    }

    pub async fn run_stream(&self, log: &dyn Log) {
        if self.cfg.stream.is_empty() {
            return std::future::pending().await;
        }
        loop {
            let ts = self.ts();
            let on_message = |v: &Value| {
                if v["channel"] != "push.personal.order" {
                    return;
                }
                let o = &v["data"];
                if let (Some(id), Some(c)) = (o["externalOid"].as_str(), o["symbol"].as_str().and_then(|s| self.contract(s)))
                    && let Some(d) = parse_futures_order(o, c.ct)
                {
                    self.orders.done(id, d);
                }
            };
            let p = stream::Proto {
                url: &self.cfg.stream,
                login: json!({"method": "login", "subscribe": false, "param": {
                    "apiKey": self.cfg.key, "reqTime": ts, "signature": sign(&self.cfg.secret, &format!("{}{ts}", self.cfg.key)),
                }}),
                subscribe: Some(json!({"method": "personal.filter", "param": {"filters": [{"filter": "order"}]}})),
                ping: r#"{"method":"ping"}"#.into(),
                logged_in: |v| match v["channel"].as_str() {
                    Some("rs.login") => Some(v["data"] == "success"),
                    Some("rs.error") => Some(false),
                    _ => None,
                },
                on_message: &on_message,
                wire: None,
            };
            if let Err(e) = stream::run(p, &self.orders).await {
                log.warn("mexc order stream", &format!("{e:#}"));
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }

    pub async fn positions(&self) -> Result<Vec<VenuePosition>> {
        let d = self.fut(reqwest::Method::GET, "/api/v1/private/position/open_positions", &[], None).await?;
        let mut out = parse_positions(&d, &self.contracts.read().unwrap());
        if self.cfg.spot {
            let a = self.spot_call(reqwest::Method::GET, "/api/v3/account", &[]).await?;
            out.extend(parse_coins(&a["balances"], &self.spots.read().unwrap()));
        }
        Ok(out)
    }

    /// The best bid of a spot market ("spot:XUSDT"): what the coins held
    /// there sell for.
    pub async fn spot_bid(&self, symbol: &str) -> Result<f64> {
        let id = spot_symbol(symbol).with_context(|| format!("{symbol}: not a spot market"))?;
        let v = self.public(format!("{}/api/v3/ticker/bookTicker?symbol={id}", self.cfg.spot_url)).await?;
        positive_bid(num(&v["bidPrice"]), symbol)
    }

    /// The futures account and the spot account's USDT together.
    pub async fn balance(&self) -> Result<Balance> {
        let f = self.fut(reqwest::Method::GET, "/api/v1/private/account/asset/USDT", &[], None).await?;
        let a = self.spot_call(reqwest::Method::GET, "/api/v3/account", &[]).await?;
        let usdt = || a["balances"].as_array().into_iter().flatten().filter(|b| b["asset"] == "USDT");
        let spot: f64 = usdt().map(|b| num(&b["free"]) + num(&b["locked"])).sum();
        let free: f64 = usdt().map(|b| num(&b["free"])).sum();
        let (equity, upnl) = (num(&f["equity"]), num(&f["unrealized"]));
        Ok(Balance {
            wallet: equity - upnl + spot,
            equity: equity + spot,
            available: num(&f["availableBalance"]),
            upnl,
            spot_free: Some(free),
        })
    }

    pub async fn perms(&self) -> Result<Perms> {
        let d = self.spot_call(reqwest::Method::GET, "/api/v3/apiKeyInfo", &[("accessKey", self.cfg.key.clone())]).await?;
        Ok(parse_perms(&d, now_ms()))
    }
}

/// contract/detail → USDT perpetuals open to API trading.
pub fn parse_contracts(d: &Value) -> HashMap<String, Contract> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter(|c| {
            c["settleCoin"] == "USDT"
                && num(&c["state"]) == 0.0
                && c["apiAllowed"] != false
                && c["futureType"].as_i64().is_none_or(|t| t == 1)
        })
        .filter_map(|c| {
            let ct = num(&c["contractSize"]);
            if ct <= 0.0 {
                return None;
            }
            let lot = num(&c["volUnit"]).max(f64::MIN_POSITIVE);
            let k = Contract {
                ct,
                lot,
                min_vol: num(&c["minVol"]).max(lot),
                tick: num(&c["priceUnit"]),
                bid_rate: num(&c["bidLimitPriceRate"]),
                ask_rate: num(&c["askLimitPriceRate"]),
            };
            Some((c["symbol"].as_str()?.to_string(), k))
        })
        .collect()
}

/// exchangeInfo symbols → USDT markets open to API trading.
pub fn parse_spots(d: &Value) -> HashMap<String, Spot> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter(|s| (s["status"] == "1" || s["status"] == "ENABLED") && s["quoteAsset"] == "USDT" && s["isSpotTradingAllowed"] != false)
        .filter_map(|s| {
            let decimals = |k: &str| 10f64.powi(-(num(&s[k]) as i32));
            let step = num(&s["baseSizePrecision"]).max(decimals("baseAssetPrecision"));
            let rules = Rules { step, min_qty: step, min_notional: num(&s["quoteAmountPrecision"]), tick: decimals("quotePrecision") };
            let band = s["filters"].as_array().into_iter().flatten().find(|f| f["filterType"] == "PERCENT_PRICE_BY_SIDE");
            let (up, down) = band.map_or((0.0, 0.0), |f| (num(&f["bidMultiplierUp"]), num(&f["askMultiplierDown"])));
            let taker = num(&s["takerCommission"]);
            let spot =
                Spot { base: s["baseAsset"].as_str()?.to_string(), rules, taker: if taker > 0.0 { taker } else { SPOT_TAKER }, up, down };
            Some((s["symbol"].as_str()?.to_string(), spot))
        })
        .collect()
}

/// A spot order's final state (fees come from its trades); None while live.
pub fn parse_spot_order(o: &Value) -> Option<Done> {
    let filled = num(&o["executedQty"]);
    let quote = if o["cummulativeQuoteQty"].is_null() { num(&o["cumulativeQuoteQty"]) } else { num(&o["cummulativeQuoteQty"]) };
    let status = match o["status"].as_str()? {
        "FILLED" => Status::Filled,
        "PARTIALLY_CANCELED" => Status::Partial,
        "CANCELED" if filled > 0.0 => Status::Partial,
        "CANCELED" => Status::Cancelled,
        "REJECTED" | "EXPIRED" if filled == 0.0 => Status::Rejected,
        _ => return None, // NEW, PARTIALLY_FILLED
    };
    Some(Done {
        status: Some(status),
        filled,
        avg_px: if filled > 0.0 { quote / filled } else { 0.0 },
        fee: 0.0,
        venue_order_id: o["orderId"].as_str().map_or_else(|| o["orderId"].to_string(), str::to_string),
        error: String::new(),
    })
}

/// A futures order (REST row or push) in coins; None while live. States: 1
/// pending, 2 open, 3 filled, 4 cancelled, 5 invalid.
pub fn parse_futures_order(o: &Value, ct: f64) -> Option<Done> {
    let filled = num(&o["dealVol"]) * ct;
    let status = match num(&o["state"]) as i64 {
        3 => Status::Filled,
        4 if filled > 0.0 => Status::Partial,
        4 => Status::Cancelled,
        5 => Status::Rejected,
        _ => return None,
    };
    let code = num(&o["errorCode"]) as i64;
    Some(Done {
        status: Some(status),
        filled,
        avg_px: num(&o["dealAvgPrice"]),
        fee: num(&o["takerFee"]) + num(&o["makerFee"]),
        venue_order_id: o["orderId"].as_str().map_or_else(|| o["orderId"].to_string(), str::to_string),
        // 18 ioc_cancel, 21 market_cancel: the usual end of a taker order.
        error: if code != 0 && code != 18 && code != 21 { format!("mexc errorCode {code}") } else { String::new() },
    })
}

/// Live plan orders that look like brackets: reduce-only, on the fair price.
pub fn parse_plans(rows: &[Value]) -> Vec<(String, String)> {
    rows.iter()
        .filter(|p| num(&p["state"]) == 1.0 && p["reduceOnly"] == true && num(&p["trend"]) == 2.0)
        .filter_map(|p| {
            Some((p["symbol"].as_str()?.to_string(), format!("#{}", p["id"].as_str().map_or_else(|| p["id"].to_string(), str::to_string))))
        })
        .collect()
}

pub fn parse_positions(d: &Value, contracts: &HashMap<String, Contract>) -> Vec<VenuePosition> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let sym = p["symbol"].as_str()?;
            let vol = num(&p["holdVol"]);
            if vol == 0.0 || num(&p["state"]) == 3.0 {
                return None;
            }
            let sign = if num(&p["positionType"]) == 2.0 { -1.0 } else { 1.0 };
            let upnl = ["unRealizedPnl", "unrealisedPnl", "unrealized"].iter().map(|k| &p[*k]).find(|v| !v.is_null()).map_or(0.0, num);
            Some(VenuePosition {
                symbol: sym.to_string(),
                qty: sign * vol * contracts.get(sym)?.ct,
                entry_px: num(&p["holdAvgPrice"]),
                mark_px: 0.0,
                liq_px: num(&p["liquidatePrice"]),
                upnl,
            })
        })
        .collect()
}

pub fn parse_coins(balances: &Value, spots: &HashMap<String, Spot>) -> Vec<VenuePosition> {
    balances
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|b| {
            let id = format!("{}USDT", b["asset"].as_str()?);
            let qty = num(&b["free"]) + num(&b["locked"]);
            (qty > 0.0 && spots.contains_key(&id)).then(|| VenuePosition {
                symbol: format!("{SPOT_PREFIX}{id}"),
                qty,
                ..VenuePosition::default()
            })
        })
        .collect()
}

/// apiKeyInfo → the key's rights; `remainingValidity` in days (−999: none).
pub fn parse_perms(d: &Value, now_ms: i64) -> Perms {
    let perm = d["permissions"].as_str().unwrap_or("");
    let has = |p: &str| perm.split(',').any(|x| x.trim() == p);
    let days = num(&d["remainingValidity"]);
    Perms {
        trade: has("CONTRACT_DEAL_WRITE"),
        spot: has("SPOT_DEAL_WRITE"),
        withdraw: has("SPOT_WITHDRAW_WRITE"),
        ip_bound: !d["ipWhiteList"].as_str().unwrap_or("").trim().is_empty(),
        expires_ms: if days > 0.0 && d["remainingValidity"] != json!(-999) { now_ms + (days * 86_400_000.0) as i64 } else { 0 },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signatures_are_hex_hmac() {
        // The docs' spot example (the GitHub page prints a wrong one).
        let q = "symbol=BTCUSDT&side=BUY&type=LIMIT&quantity=1&price=11&recvWindow=5000&timestamp=1644489390087";
        assert_eq!(sign("45d0b3c26f2644f19bfb98b07741b2f5", q), "fd3e4e8543c5188531eb7279d68ae7d26a573d0fc5ab0d18eb692451654d837a");
        assert_eq!(
            sorted_query(&[("symbol", "A_USDT".into()), ("end_time", "2".into()), ("page_num", "1".into())]),
            "end_time=2&page_num=1&symbol=A_USDT"
        );
    }

    #[test]
    fn contracts_and_spot_markets_parse() {
        let d: Value = serde_json::from_str(
            r#"[{"symbol":"BTC_USDT","futureType":1,"settleCoin":"USDT","contractSize":0.0001,"priceUnit":0.1,"volUnit":1,"minVol":1,"bidLimitPriceRate":0.1,"askLimitPriceRate":0.1,"state":0,"apiAllowed":true,"takerFeeRate":0.0002},
                {"symbol":"OFF_USDT","futureType":1,"settleCoin":"USDT","contractSize":1,"priceUnit":0.1,"volUnit":1,"minVol":1,"state":4,"apiAllowed":true},
                {"symbol":"NOAPI_USDT","futureType":1,"settleCoin":"USDT","contractSize":1,"priceUnit":0.1,"volUnit":1,"minVol":1,"state":0,"apiAllowed":false},
                {"symbol":"BTC_USD","futureType":1,"settleCoin":"BTC","contractSize":1,"priceUnit":0.1,"volUnit":1,"minVol":1,"state":0}]"#,
        )
        .unwrap();
        let c = parse_contracts(&d);
        assert_eq!(c.len(), 1);
        assert_eq!(c["BTC_USDT"], Contract { ct: 0.0001, lot: 1.0, min_vol: 1.0, tick: 0.1, bid_rate: 0.1, ask_rate: 0.1 });

        // The collector's real sample row.
        let s: Value = serde_json::from_str(
            r#"[{"symbol":"BTCUSDT","status":"1","baseAsset":"BTC","baseAssetPrecision":8,"quoteAsset":"USDT","quotePrecision":2,"quoteAssetPrecision":2,"orderTypes":["LIMIT","MARKET","LIMIT_MAKER"],"isSpotTradingAllowed":true,"quoteAmountPrecision":"1","baseSizePrecision":"0.000001","filters":[{"filterType":"PERCENT_PRICE_BY_SIDE","bidMultiplierUp":"0.005","askMultiplierDown":"0.005"}],"makerCommission":"0","takerCommission":"0.0005"},
                {"symbol":"NOAPIUSDT","status":"1","baseAsset":"NOAPI","quoteAsset":"USDT","isSpotTradingAllowed":false},
                {"symbol":"XUSDC","status":"1","baseAsset":"X","quoteAsset":"USDC","isSpotTradingAllowed":true}]"#,
        )
        .unwrap();
        let s = parse_spots(&s);
        assert_eq!(s.len(), 1);
        let b = &s["BTCUSDT"];
        assert_eq!(b.rules, Rules { step: 0.000001, min_qty: 0.000001, min_notional: 1.0, tick: 0.01 });
        assert_eq!((b.up, b.down, b.taker, b.base.as_str()), (0.005, 0.005, 0.0005, "BTC"));
    }

    #[test]
    fn orders_read_back() {
        // The docs' futures row: a market close, filled.
        let o: Value = serde_json::from_str(
            r#"{"orderId":"102015012431820288","symbol":"ETH_USDT","price":1209.05,"vol":1,"side":2,"dealAvgPrice":1208.35,"dealVol":1,"takerFee":0.0072501,"makerFee":0,"feeCurrency":"USDT","state":3,"externalOid":"_m_f95eb","errorCode":0}"#,
        )
        .unwrap();
        let d = parse_futures_order(&o, 0.01).unwrap();
        assert_eq!(
            (d.status, d.avg_px, d.fee, d.venue_order_id.as_str()),
            (Some(Status::Filled), 1208.35, 0.0072501, "102015012431820288")
        );
        assert!((d.filled - 0.01).abs() < 1e-12);
        let ioc = |v: &str| parse_futures_order(&serde_json::from_str(v).unwrap(), 1.0);
        let p = ioc(r#"{"state":4,"dealVol":3,"dealAvgPrice":2,"takerFee":0.004,"errorCode":18}"#).unwrap();
        assert_eq!((p.status, p.filled, p.error.as_str()), (Some(Status::Partial), 3.0, ""));
        assert_eq!(ioc(r#"{"state":4,"dealVol":0,"errorCode":18}"#).unwrap().status, Some(Status::Cancelled));
        assert_eq!(ioc(r#"{"state":5,"dealVol":0,"errorCode":2}"#).unwrap().error, "mexc errorCode 2");
        assert!(ioc(r#"{"state":2,"dealVol":1}"#).is_none());

        let s = |v: &str| parse_spot_order(&serde_json::from_str(v).unwrap());
        let d = s(r#"{"orderId":"0a1","status":"PARTIALLY_CANCELED","executedQty":"4","cummulativeQuoteQty":"2"}"#).unwrap();
        assert_eq!((d.status, d.filled, d.avg_px), (Some(Status::Partial), 4.0, 0.5));
        let d = s(r#"{"orderId":"0a1","status":"FILLED","executedQty":"4","cumulativeQuoteQty":"2"}"#).unwrap();
        assert_eq!((d.status, d.avg_px), (Some(Status::Filled), 0.5));
        assert_eq!(s(r#"{"status":"CANCELED","executedQty":"0"}"#).unwrap().status, Some(Status::Cancelled));
        assert!(s(r#"{"status":"NEW","executedQty":"0"}"#).is_none());
        // The fee from the trades, in the coin bought.
        let f = s(r#"{"orderId":"1","status":"FILLED","executedQty":"100","cummulativeQuoteQty":"50"}"#)
            .unwrap()
            .with_spot_fees("X", [("X", 0.05)].into_iter());
        assert!((f.filled - 99.95).abs() < 1e-9 && (f.fee - 0.025).abs() < 1e-9);
    }

    #[test]
    fn edges_positions_plans_and_perms_parse() {
        assert_eq!(edge_in("mexc 2003: Exceeded the maximum buying price 47364.7USDT, please fill in again"), Some(47364.7));
        assert_eq!(edge_in("mexc 2004: Selling price is lower than the minimum price 0.0123USDT"), Some(0.0123));
        assert_eq!(edge_in("mexc 2003: Exceeded the maximum buying price {amount}{currency}"), None);

        let mut cs = HashMap::new();
        cs.insert("ETH_USDT".to_string(), Contract { ct: 0.01, lot: 1.0, min_vol: 1.0, tick: 0.01, bid_rate: 0.1, ask_rate: 0.1 });
        let p: Value = serde_json::from_str(
            r#"[{"symbol":"ETH_USDT","positionType":2,"state":1,"holdVol":5,"holdAvgPrice":1217.3,"liquidatePrice":1311.2,"unRealizedPnl":-0.2},{"symbol":"ETH_USDT","positionType":1,"state":3,"holdVol":1}]"#,
        )
        .unwrap();
        let p = parse_positions(&p, &cs);
        assert_eq!(p.len(), 1);
        assert!((p[0].qty + 0.05).abs() < 1e-12 && p[0].upnl == -0.2);

        let plans: Vec<Value> = serde_json::from_str(
            r#"[{"id":"739206374277809664","symbol":"ETH_USDT","state":1,"reduceOnly":true,"trend":2},{"id":"2","symbol":"ETH_USDT","state":1,"reduceOnly":false,"trend":2}]"#,
        )
        .unwrap();
        assert_eq!(parse_plans(&plans), vec![("ETH_USDT".to_string(), "#739206374277809664".to_string())]);

        let k: Value = serde_json::from_str(
            r#"{"permissions":"CONTRACT_ACCOUNT_READ,CONTRACT_DEAL_WRITE,SPOT_DEAL_WRITE,SPOT_ACCOUNT_READ","remainingValidity":-999,"ipWhiteList":"1.2.3.4","status":"VALID"}"#,
        )
        .unwrap();
        assert_eq!(parse_perms(&k, 0), Perms { trade: true, spot: true, withdraw: false, ip_bound: true, expires_ms: 0 });
        let k: Value =
            serde_json::from_str(r#"{"permissions":"CONTRACT_DEAL_WRITE,SPOT_WITHDRAW_WRITE","remainingValidity":66,"ipWhiteList":""}"#)
                .unwrap();
        let k = parse_perms(&k, 1000);
        assert!(k.withdraw && !k.ip_bound && k.expires_ms == 1000 + 66 * 86_400_000);
    }
}
