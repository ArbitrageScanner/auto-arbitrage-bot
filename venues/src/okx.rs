//! OKX V5, USDT swaps, cross margin, net position mode, and USDT spot
//! without borrowing (its sizes are coins: ct 1). OKX sizes are
//! contracts: base units are divided by ctVal on the way out and multiplied
//! back on fills and positions. Brackets are oco algo orders (reduce-only,
//! market on trigger, mark price).
//!
//! Demo Trading (header x-simulated-trading: 1) runs its own simulated
//! book: good for the order flow, not for fill quality.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use base64::Engine as _;
use ring::hmac;
use serde_json::{Value, json};

use crate::stream::{self, Orders, Sent, Wire};
use crate::{
    Balance, Bracket, Done, Log, OrderSpec, Perms, Rules, SPOT_PREFIX, Side, Status, VenuePosition, fmt_step, now_ms, positive_bid,
    spot_symbol, transient,
};

pub const URL: &str = "https://www.okx.com";
pub const STREAM: &str = "wss://ws.okx.com/ws/v5/private";
pub const DEMO_STREAM: &str = "wss://wspap.okx.com/ws/v5/private";

#[derive(Clone, Debug)]
pub struct Config {
    pub url: String,
    pub key: String,
    pub secret: String,
    pub passphrase: String,
    pub demo: bool,
    /// The private WebSocket, orders and their states; empty = none (REST only).
    pub stream: String,
    /// Trade spot markets too.
    pub spot: bool,
    /// Broker code sent as the tag of every order; empty = none.
    pub broker: String,
}

/// A spot market against USDT.
#[derive(Clone, Debug, PartialEq)]
pub struct Spot {
    pub base: String,
    pub inst: Swap,
}

/// One swap: sizes in contracts, `ct` base units per contract.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Swap {
    pub ct: f64,
    pub lot: f64,
    pub min_sz: f64,
    pub tick: f64,
    /// The venue's number of the instrument: orders over the socket name it
    /// so (instId is refused, 50014). 0 = unknown.
    pub code: i64,
}

pub struct Okx {
    cfg: Config,
    http: reqwest::Client,
    swaps: RwLock<HashMap<String, Swap>>,
    spots: RwLock<HashMap<String, Spot>>,
    /// tdMode of spot orders: by the account's mode.
    spot_td: &'static str,
    leveraged: Mutex<HashSet<String>>,
    skew: AtomicI64,
    orders: Orders,
    wire: Wire,
}

pub fn sign(secret: &str, payload: &str) -> String {
    let k = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(hmac::sign(&k, payload.as_bytes()))
}

fn num(v: &Value) -> f64 {
    v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()).unwrap_or(0.0)
}

/// ISO 8601 UTC with milliseconds, as OKX signs it.
pub fn iso(ms: i64) -> String {
    let (days, rem) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    // Civil date from days since 1970-01-01 (H. Hinnant).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    let (h, mi, s, milli) = (rem / 3_600_000, rem / 60_000 % 60, rem / 1000 % 60, rem % 1000);
    format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{milli:03}Z")
}

/// The data of an answer, REST's or the socket's; code 0 is success.
fn data(v: &Value) -> Result<Value> {
    if v["code"].as_str() != Some("0") {
        let s_code = v["data"][0]["sCode"].as_str().unwrap_or("");
        let detail = v["data"][0]["sMsg"].as_str().filter(|s| !s.is_empty()).unwrap_or(v["msg"].as_str().unwrap_or(""));
        bail!("okx {} {s_code}: {detail}", v["code"].as_str().unwrap_or("?"));
    }
    Ok(v["data"].clone())
}

/// 50011: rate limit; 50001/50013: service busy.
fn retryable(msg: &str) -> bool {
    transient(msg) || ["okx 50011", "okx 50001", "okx 50013", "okx 50026"].iter().any(|c| msg.contains(c))
}

impl Okx {
    pub async fn start(cfg: Config) -> Result<Okx> {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?;
        let mut o = Okx {
            cfg,
            http,
            swaps: RwLock::default(),
            spots: RwLock::default(),
            spot_td: "cash",
            leveraged: Mutex::default(),
            skew: AtomicI64::new(0),
            orders: Orders::default(),
            wire: Wire::default(),
        };
        o.sync_clock().await.context("okx time")?;
        o.refresh().await.context("okx instruments")?;
        let cfg = o.call(reqwest::Method::GET, "/api/v5/account/config", None, true).await.context("okx account config")?;
        // 1 spot, 2 futures, 3 multi-currency margin, 4 portfolio margin.
        match cfg[0]["acctLv"].as_str() {
            Some("1") => bail!("okx: the account is in spot mode, swaps need futures mode"),
            Some("3" | "4") => o.spot_td = "cross",
            _ => {}
        }
        if cfg[0]["posMode"] != "net_mode" {
            o.call(reqwest::Method::POST, "/api/v5/account/set-position-mode", Some(&json!({"posMode": "net_mode"})), true)
                .await
                .context("okx: net position mode (close every position first)")?;
        }
        Ok(o)
    }

    /// Measures the venue clock; returns venue − local (ms).
    pub async fn sync_clock(&self) -> Result<i64> {
        let t0 = now_ms();
        let d = self.call_once(reqwest::Method::GET, "/api/v5/public/time", None, false).await?;
        let t1 = now_ms();
        let venue = num(&d[0]["ts"]) as i64;
        if venue <= 0 {
            bail!("okx time: {d}");
        }
        let skew = venue - (t0 + t1) / 2;
        self.skew.store(skew, Ordering::Relaxed);
        Ok(skew)
    }

    pub fn skew(&self) -> i64 {
        self.skew.load(Ordering::Relaxed)
    }

    /// 50102 (timestamp expired) / 50112 (invalid timestamp): our clock
    /// drifted; measure it again and retry once.
    async fn call(&self, method: reqwest::Method, path_query: &str, body: Option<&Value>, signed: bool) -> Result<Value> {
        match self.call_once(method.clone(), path_query, body, signed).await {
            Err(e)
                if signed && {
                    let m = format!("{e:#}");
                    m.contains("okx 50102") || m.contains("okx 50112")
                } =>
            {
                self.sync_clock().await?;
                self.call_once(method, path_query, body, signed).await
            }
            r => r,
        }
    }

    /// Places an order over the socket, or over REST while that is down. An
    /// answer that never came is an error like a lost REST one: the caller
    /// looks the order up by its clOrdId.
    async fn create(&self, body: &Value, code: i64) -> Result<Value> {
        let id = body["clOrdId"].as_str().unwrap_or("");
        let mut arg = body.clone();
        if let Some(a) = arg.as_object_mut() {
            a.remove("instId");
            a.insert("instIdCode".into(), json!(code));
        }
        let sent = if code > 0 {
            self.wire.call(id, &json!({"id": id, "op": "order", "args": [arg]}), Duration::from_secs(2)).await
        } else {
            Sent::Down
        };
        match sent {
            Sent::Down => self.call(reqwest::Method::POST, "/api/v5/trade/order", Some(body), true).await,
            Sent::Lost => bail!("okx order socket: timed out"),
            Sent::Answer(v) => data(&v),
        }
    }

    async fn call_once(&self, method: reqwest::Method, path_query: &str, body: Option<&Value>, signed: bool) -> Result<Value> {
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let mut req = self.http.request(method.clone(), format!("{}{path_query}", self.cfg.url)).header("Content-Type", "application/json");
        if self.cfg.demo {
            req = req.header("x-simulated-trading", "1");
        }
        if signed {
            let ts = iso(now_ms() + self.skew.load(Ordering::Relaxed));
            let sig = sign(&self.cfg.secret, &format!("{ts}{}{path_query}{body}", method.as_str()));
            req = req
                .header("OK-ACCESS-KEY", &self.cfg.key)
                .header("OK-ACCESS-SIGN", sig)
                .header("OK-ACCESS-TIMESTAMP", ts)
                .header("OK-ACCESS-PASSPHRASE", &self.cfg.passphrase);
        }
        if !body.is_empty() {
            req = req.body(body);
        }
        let resp = req.send().await.with_context(|| format!("{method} {path_query}"))?;
        let status = resp.status();
        let text = resp.text().await.context("read body")?;
        let v: Value = serde_json::from_str(&text)
            .with_context(|| format!("{method} {path_query}: HTTP {status}: {}", text.chars().take(200).collect::<String>()))?;
        data(&v)
    }

    /// The instrument of a leg's symbol, spot or swap.
    fn swap(&self, symbol: &str) -> Option<Swap> {
        if let Some(s) = spot_symbol(symbol) {
            return self.spots.read().ok()?.get(s).map(|s| s.inst);
        }
        self.swaps.read().ok()?.get(symbol).copied()
    }

    /// The coin of a spot symbol ("spot:X-USDT" → X).
    fn base(symbol: &str) -> Option<&str> {
        spot_symbol(symbol)?.split('-').next()
    }

    pub fn rules(&self, symbol: &str) -> Option<Rules> {
        let s = self.swap(symbol)?;
        Some(Rules { step: s.lot * s.ct, min_qty: s.min_sz * s.ct, min_notional: 0.0, tick: s.tick })
    }

    pub fn symbols(&self) -> Vec<String> {
        self.swaps.read().map(|r| r.keys().cloned().collect()).unwrap_or_default()
    }

    pub async fn refresh(&self) -> Result<()> {
        let d = self.call(reqwest::Method::GET, "/api/v5/public/instruments?instType=SWAP", None, false).await?;
        let s = parse_swaps(&d);
        if s.is_empty() {
            bail!("no swaps");
        }
        if self.cfg.spot {
            let d = self.call(reqwest::Method::GET, "/api/v5/public/instruments?instType=SPOT", None, false).await?;
            let s = parse_spots(&d);
            if s.is_empty() {
                bail!("no spot markets");
            }
            *self.spots.write().unwrap() = s;
        }
        *self.swaps.write().unwrap() = s;
        Ok(())
    }

    pub async fn prepare(&self, symbol: &str, lev: f64) -> Result<()> {
        let key = format!("{symbol}:{lev}");
        if self.leveraged.lock().unwrap().contains(&key) {
            return Ok(());
        }
        let body = json!({"instId": symbol, "lever": format!("{lev}"), "mgnMode": "cross"});
        self.call(reqwest::Method::POST, "/api/v5/account/set-leverage", Some(&body), true)
            .await
            .with_context(|| format!("okx leverage {symbol}"))?;
        self.leveraged.lock().unwrap().insert(key);
        Ok(())
    }

    pub async fn place(&self, o: &OrderSpec) -> Done {
        let Some(sw) = self.swap(&o.symbol) else { return Done::rejected(format!("{} is not traded on okx", o.symbol)) };
        let sz = fmt_step(o.qty / sw.ct, sw.lot, false);
        if sz.parse::<f64>().unwrap_or(0.0) <= 0.0 {
            return Done::rejected(format!("qty {} below one lot ({} contracts)", o.qty, sw.lot));
        }
        let spot = spot_symbol(&o.symbol);
        let mut body = json!({
            "instId": spot.unwrap_or(&o.symbol),
            "tdMode": if spot.is_some() { self.spot_td } else { "cross" },
            "side": if o.side == Side::Buy { "buy" } else { "sell" },
            "sz": sz,
            "clOrdId": o.client_id,
        });
        if o.reduce_only && spot.is_none() {
            body["reduceOnly"] = json!(true);
        }
        if !self.cfg.broker.is_empty() {
            body["tag"] = json!(self.cfg.broker);
        }
        match o.limit {
            Some(px) => {
                body["ordType"] = json!("ioc");
                body["px"] = json!(fmt_step(px, sw.tick, o.side == Side::Sell));
                // Past the venue's own price limit (spot: a fraction of a
                // percent off the market) it moves the price to the limit
                // instead of refusing the order.
                body["pxAmendType"] = json!("1");
            }
            None => {
                body["ordType"] = json!("market");
                if spot.is_some() {
                    body["tgtCcy"] = json!("base_ccy");
                }
            }
        }
        let pushed = self.orders.expect(&o.client_id);
        tokio::select! {
            biased;
            Ok(d) = pushed => d,
            d = self.send_and_read(o, &body) => d,
        }
    }

    /// Sends the order and reads its state over REST.
    async fn send_and_read(&self, o: &OrderSpec, body: &Value) -> Done {
        let code = self.swap(&o.symbol).map_or(0, |s| s.code);
        let mut order_id = String::new();
        for attempt in 0..4u64 {
            match self.create(body, code).await {
                Ok(d) => {
                    order_id = d[0]["ordId"].as_str().unwrap_or("").to_string();
                    break;
                }
                Err(e) => {
                    let msg = format!("{e:#}");
                    // 51016: duplicated clOrdId — an earlier attempt landed.
                    if msg.contains("51016") {
                        break;
                    }
                    if !retryable(&msg) || attempt == 3 {
                        if transient(&msg) {
                            break; // it may have left: look it up
                        }
                        return Done::rejected(msg);
                    }
                    tokio::time::sleep(Duration::from_millis(150 * (attempt + 1))).await;
                    if let Ok(Some(d)) = self.find(&o.symbol, &o.client_id).await {
                        return d;
                    }
                }
            }
        }
        // The stream tells first.
        let mut wait = Duration::from_millis(if self.orders.up() { 400 } else { 60 });
        for _ in 0..40 {
            tokio::time::sleep(wait).await;
            wait = (wait * 3 / 2).min(Duration::from_millis(1000));
            if let Ok(Some(mut d)) = self.find(&o.symbol, &o.client_id).await {
                if d.venue_order_id.is_empty() {
                    d.venue_order_id = order_id.clone();
                }
                return d;
            }
        }
        Done::unknown(order_id)
    }

    pub async fn find(&self, symbol: &str, client_id: &str) -> Result<Option<Done>> {
        let sw = self.swap(symbol).with_context(|| format!("{symbol} is not traded on okx"))?;
        let inst = spot_symbol(symbol).unwrap_or(symbol);
        match self.call(reqwest::Method::GET, &format!("/api/v5/trade/order?instId={inst}&clOrdId={client_id}"), None, true).await {
            Ok(d) => Ok(parse_order(&d[0], sw.ct, Self::base(symbol))),
            // 51603: order does not exist.
            Err(e) if format!("{e:#}").contains("51603") => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub async fn place_bracket(&self, b: &Bracket) -> Result<()> {
        let sw = self.swap(&b.symbol).with_context(|| format!("{} is not traded on okx", b.symbol))?;
        // Take profit and stop loss by the side of the position closed.
        let (tp, sl) = if b.side == Side::Sell { (b.up, b.down) } else { (b.down, b.up) };
        let px = |x: f64| fmt_step(x, sw.tick, x == b.up);
        let mut body = json!({
            "instId": b.symbol,
            "tdMode": "cross",
            "side": if b.side == Side::Buy { "buy" } else { "sell" },
            "ordType": "oco",
            "sz": fmt_step(b.qty / sw.ct, sw.lot, false),
            "reduceOnly": true,
            "tpTriggerPx": px(tp),
            "tpOrdPx": "-1",
            "tpTriggerPxType": "mark",
            "slTriggerPx": px(sl),
            "slOrdPx": "-1",
            "slTriggerPxType": "mark",
            "algoClOrdId": b.client_id,
        });
        if !self.cfg.broker.is_empty() {
            body["tag"] = json!(self.cfg.broker);
        }
        self.call(reqwest::Method::POST, "/api/v5/trade/order-algo", Some(&body), true).await?;
        Ok(())
    }

    pub async fn cancel_bracket(&self, symbol: &str, client_id: &str) -> Result<()> {
        // Cancelled by the venue's id, looked up by ours.
        let gone = |e: &anyhow::Error| {
            let m = format!("{e:#}");
            m.contains("51603") || m.to_lowercase().contains("exist")
        };
        let d = match self.call(reqwest::Method::GET, &format!("/api/v5/trade/order-algo?algoClOrdId={client_id}"), None, true).await {
            Ok(d) => d,
            Err(e) if gone(&e) => return Ok(()),
            Err(e) => return Err(e),
        };
        let Some(algo) = d[0]["algoId"].as_str() else { return Ok(()) };
        if d[0]["state"].as_str().is_some_and(|s| s != "live" && s != "pause") {
            return Ok(()); // fired or cancelled
        }
        match self.call(reqwest::Method::POST, "/api/v5/trade/cancel-algos", Some(&json!([{"instId": symbol, "algoId": algo}])), true).await
        {
            Err(e) if !gone(&e) => Err(e),
            _ => Ok(()),
        }
    }

    pub async fn brackets(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        let d = self.call(reqwest::Method::GET, "/api/v5/trade/orders-algo-pending?ordType=oco&instType=SWAP", None, true).await?;
        Ok(d.as_array()
            .into_iter()
            .flatten()
            .filter_map(|o| Some((o["instId"].as_str()?.to_string(), o["algoClOrdId"].as_str()?.to_string())))
            .filter(|(_, id)| id.starts_with(prefix))
            .collect())
    }

    pub async fn run_stream(&self, log: &dyn Log) {
        if self.cfg.stream.is_empty() {
            return std::future::pending().await;
        }
        let kinds: &[&str] = if self.cfg.spot { &["SWAP", "SPOT"] } else { &["SWAP"] };
        loop {
            let ts = ((now_ms() + self.skew()) / 1000).to_string();
            let on_message = |v: &Value| {
                if v["arg"]["channel"] != "orders" {
                    return;
                }
                for o in v["data"].as_array().into_iter().flatten() {
                    let mut sym = o["instId"].as_str().unwrap_or("").to_string();
                    if o["instType"] == "SPOT" {
                        sym.insert_str(0, SPOT_PREFIX);
                    }
                    if let (Some(id), Some(sw)) = (o["clOrdId"].as_str(), self.swap(&sym))
                        && let Some(d) = parse_order(o, sw.ct, Self::base(&sym))
                    {
                        self.orders.done(id, d);
                    }
                }
            };
            let p = stream::Proto {
                url: &self.cfg.stream,
                login: json!({"op": "login", "args": [{
                    "apiKey": self.cfg.key,
                    "passphrase": self.cfg.passphrase,
                    "timestamp": ts,
                    "sign": sign(&self.cfg.secret, &format!("{ts}GET/users/self/verify")),
                }]}),
                subscribe: Some(
                    json!({"op": "subscribe", "args": kinds.iter().map(|k| json!({"channel": "orders", "instType": k})).collect::<Vec<_>>()}),
                ),
                ping: "ping".into(),
                logged_in: |v| match v["event"].as_str() {
                    Some("login") => Some(v["code"] == "0"),
                    Some("error") => Some(false),
                    _ => None,
                },
                on_message: &on_message,
                wire: Some((&self.wire, "id")),
            };
            if let Err(e) = stream::run(p, &self.orders).await {
                log.warn("okx order stream", &format!("{e:#}"));
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }

    pub async fn positions(&self) -> Result<Vec<VenuePosition>> {
        let d = self.call(reqwest::Method::GET, "/api/v5/account/positions?instType=SWAP", None, true).await?;
        let mut out = parse_positions(&d, &self.swaps.read().unwrap());
        if self.cfg.spot {
            let d = self.call(reqwest::Method::GET, "/api/v5/account/balance", None, true).await?;
            out.extend(parse_coins(&d[0]["details"], &self.spots.read().unwrap()));
        }
        Ok(out)
    }

    /// The best bid of a spot market ("spot:X-USDT"): what the coins held
    /// there sell for.
    pub async fn spot_bid(&self, symbol: &str) -> Result<f64> {
        let id = spot_symbol(symbol).with_context(|| format!("{symbol}: not a spot market"))?;
        let d = self.call(reqwest::Method::GET, &format!("/api/v5/market/ticker?instId={id}"), None, false).await?;
        positive_bid(num(&d[0]["bidPx"]), symbol)
    }

    pub async fn balance(&self) -> Result<Balance> {
        let d = self.call(reqwest::Method::GET, "/api/v5/account/balance?ccy=USDT", None, true).await?;
        let u = &d[0]["details"][0];
        let avail = if num(&u["availEq"]) > 0.0 { num(&u["availEq"]) } else { num(&u["availBal"]) };
        Ok(Balance { wallet: num(&u["cashBal"]), equity: num(&u["eq"]), available: avail, upnl: num(&u["upl"]), spot_free: None })
    }

    pub async fn perms(&self) -> Result<Perms> {
        let d = self.call(reqwest::Method::GET, "/api/v5/account/config", None, true).await?;
        Ok(parse_perms(&d[0]))
    }
}

pub fn parse_swaps(data: &Value) -> HashMap<String, Swap> {
    let mut out = HashMap::new();
    for i in data.as_array().into_iter().flatten() {
        if i["state"] != "live" || i["settleCcy"] != "USDT" || i["ctType"] != "linear" {
            continue;
        }
        let Some(id) = i["instId"].as_str() else { continue };
        let ct = num(&i["ctVal"]) * num(&i["ctMult"]).max(1.0);
        let code = num(&i["instIdCode"]) as i64;
        out.insert(id.to_string(), Swap { ct, lot: num(&i["lotSz"]), min_sz: num(&i["minSz"]), tick: num(&i["tickSz"]), code });
    }
    out
}

pub fn parse_spots(data: &Value) -> HashMap<String, Spot> {
    data.as_array()
        .into_iter()
        .flatten()
        .filter(|i| i["state"] == "live" && i["quoteCcy"] == "USDT")
        .filter_map(|i| {
            let inst = Swap {
                ct: 1.0,
                lot: num(&i["lotSz"]),
                min_sz: num(&i["minSz"]),
                tick: num(&i["tickSz"]),
                code: num(&i["instIdCode"]) as i64,
            };
            Some((i["instId"].as_str()?.to_string(), Spot { base: i["baseCcy"].as_str()?.to_string(), inst }))
        })
        .collect()
}

/// The account's coins that have a spot market, as holdings of it.
pub fn parse_coins(details: &Value, spots: &HashMap<String, Spot>) -> Vec<VenuePosition> {
    details
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let qty = num(&c["cashBal"]);
            let id = format!("{}-USDT", c["ccy"].as_str()?);
            if qty <= 0.0 || !spots.contains_key(&id) {
                return None;
            }
            Some(VenuePosition { symbol: format!("{SPOT_PREFIX}{id}"), qty, mark_px: num(&c["eqUsd"]) / qty, ..VenuePosition::default() })
        })
        .collect()
}

/// An order row's final state in base units; None while it is live. `base`:
/// the coin of a spot order.
pub fn parse_order(o: &Value, ct: f64, base: Option<&str>) -> Option<Done> {
    let filled = num(&o["accFillSz"]) * ct;
    let status = match o["state"].as_str()? {
        "filled" => Status::Filled,
        "canceled" | "mmp_canceled" if filled > 0.0 => Status::Partial,
        "canceled" | "mmp_canceled" => Status::Cancelled,
        _ => return None, // live, partially_filled
    };
    let d = Done {
        status: Some(status),
        filled,
        // avgPx is per contract unit of the base: the same price per coin.
        avg_px: num(&o["avgPx"]),
        // OKX reports a paid fee as negative.
        fee: -num(&o["fee"]),
        venue_order_id: o["ordId"].as_str().unwrap_or("").to_string(),
        error: String::new(),
    };
    Some(match base {
        Some(b) => {
            let (coin, fee) = (o["feeCcy"].as_str().unwrap_or("USDT"), d.fee);
            d.with_spot_fees(b, std::iter::once((coin, fee)))
        }
        None => d,
    })
}

pub fn parse_positions(d: &Value, swaps: &HashMap<String, Swap>) -> Vec<VenuePosition> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let id = p["instId"].as_str()?;
            let ct = swaps.get(id)?.ct;
            let pos = num(&p["pos"]);
            if pos == 0.0 {
                return None;
            }
            Some(VenuePosition {
                symbol: id.to_string(),
                qty: pos * ct,
                entry_px: num(&p["avgPx"]),
                mark_px: num(&p["markPx"]),
                liq_px: num(&p["liqPx"]),
                upnl: num(&p["upl"]),
            })
        })
        .collect()
}

/// account/config → the key's rights.
pub fn parse_perms(c: &Value) -> Perms {
    let perm = c["perm"].as_str().unwrap_or("");
    let has = |p: &str| perm.split(',').any(|x| x.trim() == p);
    Perms {
        trade: has("trade"),
        spot: has("trade"),
        withdraw: has("withdraw"),
        ip_bound: !c["ip"].as_str().unwrap_or("").trim().is_empty(),
        expires_ms: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_signature_is_base64_hmac_over_ts_method_path_body() {
        let s = sign("secret", "2020-12-08T09:08:57.715ZPOST/api/v5/trade/order{\"a\":1}");
        assert_eq!(s, "cXvTUzl0V0XhQJkjaVisE3UYVcwzXpgT3sN1lLA7kcg=");
    }

    #[test]
    fn timestamps_are_iso_with_millis() {
        assert_eq!(iso(1_607_418_537_715), "2020-12-08T09:08:57.715Z");
        assert_eq!(iso(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso(1_709_208_000_001), "2024-02-29T12:00:00.001Z");
    }

    #[test]
    fn swaps_orders_positions_and_perms_parse() {
        let d: Value = serde_json::from_str(
            r#"[{"instId":"PEPE-USDT-SWAP","state":"live","settleCcy":"USDT","ctType":"linear","ctVal":"10000000","ctMult":"1","lotSz":"0.1","minSz":"0.1","tickSz":"0.0000000001"},
                {"instId":"BTC-USD-SWAP","state":"live","settleCcy":"BTC","ctType":"inverse","ctVal":"100","ctMult":"1","lotSz":"1","minSz":"1","tickSz":"0.1"}]"#,
        )
        .unwrap();
        let s = parse_swaps(&d);
        assert_eq!(s.len(), 1);
        assert_eq!(s["PEPE-USDT-SWAP"].ct, 10_000_000.0);

        let o: Value =
            serde_json::from_str(r#"{"ordId":"9","state":"canceled","accFillSz":"0.3","avgPx":"0.0000035","fee":"-0.0021"}"#).unwrap();
        let d = parse_order(&o, 10_000_000.0, None).unwrap();
        assert_eq!((d.status, d.filled, d.fee), (Some(Status::Partial), 3_000_000.0, 0.0021));
        assert!(parse_order(&serde_json::from_str(r#"{"state":"live","accFillSz":"0"}"#).unwrap(), 1.0, None).is_none());

        let p: Value = serde_json::from_str(
            r#"[{"instId":"PEPE-USDT-SWAP","pos":"-2","avgPx":"0.0000035","markPx":"0.0000036","liqPx":"","upl":"-0.2"}]"#,
        )
        .unwrap();
        assert_eq!(parse_positions(&p, &s)[0].qty, -20_000_000.0);

        let c: Value = serde_json::from_str(r#"{"perm":"read_only,trade","ip":"1.2.3.4"}"#).unwrap();
        assert_eq!(parse_perms(&c), Perms { trade: true, spot: true, withdraw: false, ip_bound: true, expires_ms: 0 });
        let c: Value = serde_json::from_str(r#"{"perm":"read_only,withdraw,trade","ip":""}"#).unwrap();
        assert!(parse_perms(&c).withdraw);
    }

    #[test]
    fn a_spot_buy_brings_what_is_left_after_the_fee_in_the_coin() {
        let d: Value = serde_json::from_str(
            r#"[{"instId":"X-USDT","instType":"SPOT","baseCcy":"X","quoteCcy":"USDT","state":"live","ctVal":"","lotSz":"0.001","minSz":"10","tickSz":"0.00001","instIdCode":146569},
                {"instId":"Y-USDT","baseCcy":"Y","quoteCcy":"USDT","state":"preopen","lotSz":"1","minSz":"1","tickSz":"1"},
                {"instId":"X-BTC","baseCcy":"X","quoteCcy":"BTC","state":"live","lotSz":"1","minSz":"1","tickSz":"1"}]"#,
        )
        .unwrap();
        let s = parse_spots(&d);
        assert_eq!(s.len(), 1);
        assert_eq!(s["X-USDT"].inst, Swap { ct: 1.0, lot: 0.001, min_sz: 10.0, tick: 0.00001, code: 146_569 });

        let row = |v: &str| parse_order(&serde_json::from_str(v).unwrap(), 1.0, Some("X")).unwrap();
        let b = row(r#"{"state":"filled","accFillSz":"1000","avgPx":"0.05","fee":"-1","feeCcy":"X"}"#);
        assert_eq!((b.filled, b.avg_px), (999.0, 0.05));
        assert!((b.fee - 0.05).abs() < 1e-12);
        let d = row(r#"{"state":"filled","accFillSz":"999","avgPx":"0.05","fee":"-0.04995","feeCcy":"USDT"}"#);
        assert_eq!((d.filled, d.fee), (999.0, 0.04995));

        let w: Value = serde_json::from_str(
            r#"[{"ccy":"X","cashBal":"999","eqUsd":"49.95"},{"ccy":"USDT","cashBal":"250","eqUsd":"250"},{"ccy":"X2","cashBal":"1","eqUsd":"1"}]"#,
        )
        .unwrap();
        let p = parse_coins(&w, &s);
        assert_eq!((p.len(), p[0].symbol.as_str(), p[0].qty), (1, "spot:X-USDT", 999.0));
    }
}
