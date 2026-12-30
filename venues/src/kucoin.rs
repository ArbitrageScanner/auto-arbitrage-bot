//! KuCoin classic account: USDT perpetuals on api-futures (lots of
//! `multiplier` coins, cross margin, one-way mode) and USDT spot on the HF
//! endpoints of api.kucoin.com (no borrowing). Spot and futures are separate
//! accounts: each needs its own USDT. Brackets are two stop orders, market
//! on the mark price, reduce-only.
//!
//! Prices out of the venue's range are not moved there by the venue:
//! a futures limit past mark × (1 ± orderPriceRange) is refused (300011 /
//! 300012), a spot order whose fill would walk the book further than
//! `priceLimitRate` is cancelled unfilled (cancelReason 13). Either way the
//! order goes again inside the range under a new client id.
//!
//! No private stream: the futures order pushes carry neither fees nor
//! prices, so the state is read over REST either way (spot comes back done
//! from the synchronous endpoint).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use crate::stream::Orders;
use crate::{
    Aliases, BAND_RETRIES, Balance, Bracket, Created, Done, Errors, Log, OrderSpec, Perms, Rules, SPOT_PREFIX, Side, Status, VenuePosition,
    base64, fmt_step, hmac_sha256, into_band, now_ms, num, percent, place_and_read, positive_bid, resend_id, spot_symbol, transient,
};

pub const SPOT_URL: &str = "https://api.kucoin.com";
pub const FUT_URL: &str = "https://api-futures.kucoin.com";
/// Base level (VIP0): spot class A, perpetual.
pub const SPOT_TAKER: f64 = 0.001;
pub const PERP_TAKER: f64 = 0.0006;

#[derive(Clone, Debug)]
pub struct Config {
    pub spot_url: String,
    pub fut_url: String,
    pub key: String,
    pub secret: String,
    pub passphrase: String,
    /// Trade spot markets too.
    pub spot: bool,
}

/// One perpetual: sizes are lots of `ct` venue units (the units of its
/// ticker: 1000BONK).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Contract {
    pub ct: f64,
    pub min_lots: f64,
    pub tick: f64,
    pub taker: f64,
}

/// A spot market against USDT.
#[derive(Clone, Debug, PartialEq)]
pub struct Spot {
    pub base: String,
    pub rules: Rules,
    /// How far (fraction) a fill may walk the book from the touch.
    pub limit_rate: f64,
    pub taker: f64,
}

#[derive(Clone, Copy)]
enum Host {
    Spot,
    Futures,
}

pub struct Kucoin {
    cfg: Config,
    http: reqwest::Client,
    /// The passphrase as key version 3 sends it: signed.
    passphrase: String,
    contracts: RwLock<HashMap<String, Contract>>,
    spots: RwLock<HashMap<String, Spot>>,
    leveraged: Mutex<HashSet<String>>,
    skew: AtomicI64,
    orders: Orders,
    aliases: Aliases,
}

/// base64(HMAC-SHA256(secret, payload)).
pub fn sign(secret: &str, payload: &str) -> String {
    base64(&hmac_sha256(secret, payload))
}

/// The data of an answer; code 200000 is success.
fn data(v: &Value) -> Result<Value> {
    match v["code"].as_str() {
        Some("200000") => Ok(v["data"].clone()),
        Some(c) => bail!("kucoin {c}: {}", v["msg"].as_str().unwrap_or("")),
        None => bail!("kucoin: unexpected answer {v}"),
    }
}

/// Rate limits, busy and settling: the same client id may go again.
fn retryable(msg: &str) -> bool {
    transient(msg)
        || [
            "kucoin 429000",
            "kucoin 200002",
            "kucoin 500000",
            "kucoin 503000",
            "kucoin 504000",
            "kucoin 230005",
            "kucoin 300002",
            "kucoin 300015",
        ]
        .iter()
        .any(|c| msg.contains(c))
}

/// Refused before it reached the book: sent again even where the venue
/// does not refuse a client id twice (spot).
fn refused(msg: &str) -> bool {
    ["kucoin 429000", "kucoin 200002", "kucoin 1015"].iter().any(|c| msg.contains(c))
}

/// The client id is taken: an earlier attempt landed.
fn duplicate(msg: &str) -> bool {
    ["kucoin 300018", "kucoin 102426", "kucoin 106151"].iter().any(|c| msg.contains(c))
}

/// The venue does not know the order.
fn not_found(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    m.contains("not exist") || m.contains("not found") || m.contains("kucoin 106102")
}

/// The price in "Order price cannot be higher than 47364.7".
fn price_in(msg: &str) -> Option<f64> {
    let (_, tail) = msg.rsplit_once(" than ")?;
    tail.split_whitespace().next()?.trim_end_matches('.').parse::<f64>().ok().filter(|x| *x > 0.0)
}

impl Kucoin {
    pub async fn start(cfg: Config) -> Result<Kucoin> {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?;
        let passphrase = sign(&cfg.secret, &cfg.passphrase);
        let k = Kucoin {
            cfg,
            http,
            passphrase,
            contracts: RwLock::default(),
            spots: RwLock::default(),
            leveraged: Mutex::default(),
            skew: AtomicI64::new(0),
            orders: Orders::default(),
            aliases: Aliases::default(),
        };
        k.sync_clock().await.context("kucoin time")?;
        k.refresh().await.context("kucoin instruments")?;
        // One-way mode is set and read back before the first futures order
        // (330011 otherwise).
        let mode = |d: &Value| num(&d["positionMode"]) as i64;
        let d =
            k.call(Host::Futures, reqwest::Method::GET, "/api/v2/position/getPositionMode", None).await.context("kucoin position mode")?;
        if mode(&d) != 0 {
            k.call(Host::Futures, reqwest::Method::POST, "/api/v2/position/switchPositionMode", Some(&json!({"positionMode": "0"})))
                .await
                .context("kucoin: one-way mode (close every position first)")?;
            let d = k.call(Host::Futures, reqwest::Method::GET, "/api/v2/position/getPositionMode", None).await?;
            if mode(&d) != 0 {
                bail!("kucoin: the account stays in hedge mode");
            }
        }
        Ok(k)
    }

    /// The last measured venue − local clock (ms).
    pub fn skew(&self) -> i64 {
        self.skew.load(Ordering::Relaxed)
    }

    pub async fn sync_clock(&self) -> Result<i64> {
        let t0 = now_ms();
        let d = self.call_once(Host::Futures, reqwest::Method::GET, "/api/v1/timestamp", None, false).await?;
        let t1 = now_ms();
        let venue = num(&d) as i64;
        if venue <= 0 {
            bail!("kucoin time: {d}");
        }
        let skew = venue - (t0 + t1) / 2;
        self.skew.store(skew, Ordering::Relaxed);
        Ok(skew)
    }

    /// Signed; 400002 (our clock off by more than 5 s): measured again and
    /// sent once more.
    async fn call(&self, host: Host, method: reqwest::Method, path_query: &str, body: Option<&Value>) -> Result<Value> {
        match self.call_once(host, method.clone(), path_query, body, true).await {
            Err(e) if format!("{e:#}").contains("kucoin 400002") => {
                self.sync_clock().await?;
                self.call_once(host, method, path_query, body, true).await
            }
            r => r,
        }
    }

    async fn call_once(&self, host: Host, method: reqwest::Method, path_query: &str, body: Option<&Value>, signed: bool) -> Result<Value> {
        let base = match host {
            Host::Spot => &self.cfg.spot_url,
            Host::Futures => &self.cfg.fut_url,
        };
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let mut req = self.http.request(method.clone(), format!("{base}{path_query}")).header("Content-Type", "application/json");
        if signed {
            let ts = (now_ms() + self.skew.load(Ordering::Relaxed)).to_string();
            let sig = sign(&self.cfg.secret, &format!("{ts}{}{path_query}{body}", method.as_str()));
            req = req
                .header("KC-API-KEY", &self.cfg.key)
                .header("KC-API-SIGN", sig)
                .header("KC-API-TIMESTAMP", ts)
                .header("KC-API-PASSPHRASE", &self.passphrase)
                .header("KC-API-KEY-VERSION", "3");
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
        Some(Rules { step: c.ct, min_qty: c.min_lots * c.ct, min_notional: 0.0, tick: c.tick })
    }

    pub fn taker(&self, symbol: &str) -> f64 {
        if spot_symbol(symbol).is_some() {
            return self.spot(symbol).map_or(0.0, |s| s.taker);
        }
        self.contract(symbol).map_or(0.0, |c| c.taker)
    }

    pub fn symbols(&self) -> Vec<String> {
        self.contracts.read().map(|r| r.keys().cloned().collect()).unwrap_or_default()
    }

    pub async fn refresh(&self) -> Result<()> {
        let d = self.call_once(Host::Futures, reqwest::Method::GET, "/api/v1/contracts/active", None, false).await?;
        let c = parse_contracts(&d);
        if c.is_empty() {
            bail!("no contracts");
        }
        if self.cfg.spot {
            let d = self.call_once(Host::Spot, reqwest::Method::GET, "/api/v2/symbols", None, false).await?;
            let s = parse_spots(&d);
            if s.is_empty() {
                bail!("no spot markets");
            }
            *self.spots.write().unwrap() = s;
        }
        *self.contracts.write().unwrap() = c;
        Ok(())
    }

    /// Cross margin and the leverage of one symbol.
    pub async fn prepare(&self, symbol: &str, lev: f64) -> Result<()> {
        let key = format!("{symbol}:{lev}");
        if self.leveraged.lock().unwrap().contains(&key) {
            return Ok(());
        }
        let m = self.call(Host::Futures, reqwest::Method::GET, &format!("/api/v2/position/getMarginMode?symbol={symbol}"), None).await?;
        if m["marginMode"] != "CROSS" {
            self.call(
                Host::Futures,
                reqwest::Method::POST,
                "/api/v2/position/changeMarginMode",
                Some(&json!({"symbol": symbol, "marginMode": "CROSS"})),
            )
            .await
            .with_context(|| format!("kucoin cross margin {symbol}"))?;
        }
        self.call(
            Host::Futures,
            reqwest::Method::POST,
            "/api/v2/changeCrossUserLeverage",
            Some(&json!({"symbol": symbol, "leverage": format!("{lev}")})),
        )
        .await
        .with_context(|| format!("kucoin leverage {symbol}"))?;
        self.leveraged.lock().unwrap().insert(key);
        Ok(())
    }

    pub async fn place(&self, o: &OrderSpec) -> Done {
        let (spot, contract) = (self.spot(&o.symbol), self.contract(&o.symbol));
        let tick = match (&spot, contract) {
            (Some(s), _) => s.rules.tick,
            (None, Some(c)) => c.tick,
            _ => return Done::rejected(format!("{} is not traded on kucoin", o.symbol)),
        };
        let mut limit = o.limit;
        let mut id = o.client_id.clone();
        for n in 1..=BAND_RETRIES + 1 {
            let d = self.place_as(o, &id, limit).await;
            let Some(px) = limit else { return d };
            if n > BAND_RETRIES {
                return d;
            }
            let inside = match &spot {
                Some(s) if d.status == Some(Status::Cancelled) && d.error.contains("price protection") => self.spot_band(o, s, px).await,
                None if d.status == Some(Status::Rejected) && (d.error.contains("300011") || d.error.contains("300012")) => {
                    self.futures_band(o, px, &d.error, tick).await
                }
                _ => None,
            };
            let Some(px) = inside else { return d };
            id = resend_id(&o.client_id, n);
            self.aliases.set(&o.client_id, &id);
            limit = Some(px);
        }
        unreachable!()
    }

    /// A futures limit refused past the range: to its edge, as the refusal
    /// names it or the contract tells now.
    async fn futures_band(&self, o: &OrderSpec, px: f64, error: &str, tick: f64) -> Option<f64> {
        let edge = match price_in(error) {
            Some(x) if x > 0.0 => x,
            _ => {
                let c = self
                    .call_once(Host::Futures, reqwest::Method::GET, &format!("/api/v1/contracts/{}", o.symbol), None, false)
                    .await
                    .ok()?;
                num(&c[if o.side == Side::Buy { "buyLimit" } else { "sellLimit" }])
            }
        };
        let (lo, hi) = if o.side == Side::Buy { (0.0, edge) } else { (edge, 0.0) };
        into_band(o.side, px, lo, hi, tick)
    }

    /// A spot order cancelled for walking the book too far: again, no
    /// further than most of the allowed walk from the touch.
    async fn spot_band(&self, o: &OrderSpec, s: &Spot, px: f64) -> Option<f64> {
        let sym = spot_symbol(&o.symbol)?;
        let t = self
            .call_once(Host::Spot, reqwest::Method::GET, &format!("/api/v1/market/orderbook/level1?symbol={sym}"), None, false)
            .await
            .ok()?;
        let rate = if s.limit_rate > 0.0 { s.limit_rate } else { 0.03 } * 0.8;
        match o.side {
            Side::Buy => into_band(o.side, px, 0.0, num(&t["bestAsk"]) * (1.0 + rate), s.rules.tick),
            Side::Sell => into_band(o.side, px, num(&t["bestBid"]) * (1.0 - rate), 0.0, s.rules.tick),
        }
    }

    async fn place_as(&self, o: &OrderSpec, id: &str, limit: Option<f64>) -> Done {
        let side = if o.side == Side::Buy { "buy" } else { "sell" };
        let (body, spot) = match (self.spot(&o.symbol), self.contract(&o.symbol)) {
            (Some(s), _) => {
                let qty = fmt_step(o.qty, s.rules.step, false);
                if qty.parse::<f64>().unwrap_or(0.0) <= 0.0 {
                    return Done::rejected(format!("qty {} below the lot {}", o.qty, s.rules.step));
                }
                let mut b = json!({"clientOid": id, "symbol": spot_symbol(&o.symbol), "side": side, "size": qty});
                match limit {
                    Some(px) => {
                        b["type"] = json!("limit");
                        b["timeInForce"] = json!("IOC");
                        b["price"] = json!(fmt_step(px, s.rules.tick, o.side == Side::Sell));
                    }
                    None => b["type"] = json!("market"),
                }
                (b, true)
            }
            (None, Some(c)) => {
                let lots = fmt_step(o.qty / c.ct, 1.0, false).parse::<f64>().unwrap_or(0.0);
                if lots < c.min_lots.max(1.0) {
                    return Done::rejected(format!("qty {} below one lot ({} coins)", o.qty, c.ct));
                }
                let mut b = json!({
                    "clientOid": id,
                    "symbol": o.symbol,
                    "side": side,
                    "size": lots as i64,
                    "marginMode": "CROSS",
                    "positionSide": "BOTH",
                });
                if o.reduce_only {
                    b["reduceOnly"] = json!(true);
                }
                match limit {
                    Some(px) => {
                        b["type"] = json!("limit");
                        b["timeInForce"] = json!("IOC");
                        b["price"] = json!(fmt_step(px, c.tick, o.side == Side::Sell));
                    }
                    None => b["type"] = json!("market"),
                }
                (b, false)
            }
            _ => return Done::rejected(format!("{} is not traded on kucoin", o.symbol)),
        };
        let create = || async {
            if spot {
                // Answers once matching is over.
                let d = self.call(Host::Spot, reqwest::Method::POST, "/api/v1/hf/orders/sync", Some(&body)).await?;
                let order_id = d["orderId"].as_str().unwrap_or("").to_string();
                let done = if d["status"] == "done" { self.find_as(&o.symbol, id).await.ok().flatten() } else { None };
                Ok(Created { order_id, done })
            } else {
                let d = self.call(Host::Futures, reqwest::Method::POST, "/api/v1/orders", Some(&body)).await?;
                Ok(Created { order_id: d["orderId"].as_str().unwrap_or("").to_string(), done: None })
            }
        };
        // Futures refuse a client id twice (300018): anything may go again.
        // Spot is not documented to: only what was refused outright.
        let errors = if spot {
            Errors { duplicate, retryable: refused, unknown: |m| transient(m) || retryable(m) }
        } else {
            Errors { duplicate, retryable, unknown: transient }
        };
        place_and_read(self.orders.expect(id), self.orders.up(), errors, create, || self.find_as(&o.symbol, id)).await
    }

    pub async fn find(&self, symbol: &str, client_id: &str) -> Result<Option<Done>> {
        let id = self.aliases.get(client_id);
        self.find_as(symbol, &id).await
    }

    async fn find_as(&self, symbol: &str, id: &str) -> Result<Option<Done>> {
        if let Some(s) = self.spot(symbol) {
            let sym = spot_symbol(symbol).unwrap_or("");
            return match self
                .call(Host::Spot, reqwest::Method::GET, &format!("/api/v1/hf/orders/client-order/{}?symbol={sym}", percent(id)), None)
                .await
            {
                Ok(d) if d.is_null() => Ok(None),
                Ok(d) => Ok(parse_spot_order(&d, &s.base)),
                Err(e) if not_found(&format!("{e:#}")) => Ok(None),
                Err(e) => Err(e),
            };
        }
        let c = self.contract(symbol).with_context(|| format!("{symbol} is not traded on kucoin"))?;
        let d = match self
            .call(Host::Futures, reqwest::Method::GET, &format!("/api/v1/orders/byClientOid?clientOid={}", percent(id)), None)
            .await
        {
            Ok(d) if d.is_null() => return Ok(None),
            Ok(d) => d,
            Err(e) if not_found(&format!("{e:#}")) => return Ok(None),
            Err(e) => return Err(e),
        };
        let Some(mut done) = parse_futures_order(&d, c.ct) else { return Ok(None) };
        // Futures orders carry no fee: their fills do.
        if done.filled > 0.0 && !done.venue_order_id.is_empty() {
            let f = self.call(Host::Futures, reqwest::Method::GET, &format!("/api/v1/fills?orderId={}", done.venue_order_id), None).await?;
            done.fee = f["items"].as_array().into_iter().flatten().map(|x| num(&x["fee"])).sum();
        }
        Ok(Some(done))
    }

    /// Two stop orders on the mark price, market on trigger, reduce-only.
    pub async fn place_bracket(&self, b: &Bracket) -> Result<()> {
        let c = self.contract(&b.symbol).with_context(|| format!("{} is not traded on kucoin", b.symbol))?;
        let lots = fmt_step(b.qty / c.ct, 1.0, false).parse::<f64>().unwrap_or(0.0) as i64;
        for (up, px) in [(true, b.up), (false, b.down)] {
            let body = json!({
                "clientOid": format!("{}{}", b.client_id, if up { "u" } else { "d" }),
                "symbol": b.symbol,
                "side": if b.side == Side::Buy { "buy" } else { "sell" },
                "type": "market",
                "size": lots,
                "stop": if up { "up" } else { "down" },
                "stopPriceType": "MP",
                "stopPrice": fmt_step(px, c.tick, up),
                "reduceOnly": true,
                "marginMode": "CROSS",
                "positionSide": "BOTH",
            });
            match self.call(Host::Futures, reqwest::Method::POST, "/api/v1/orders", Some(&body)).await {
                Err(e) if !duplicate(&format!("{e:#}")) => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }

    /// `client_id`: the bracket's, or one order's as [`Self::brackets`] lists it.
    pub async fn cancel_bracket(&self, symbol: &str, client_id: &str) -> Result<()> {
        let ids = if client_id.ends_with(['u', 'd']) {
            vec![client_id.to_string()]
        } else {
            vec![format!("{client_id}u"), format!("{client_id}d")]
        };
        for id in ids {
            let path = format!("/api/v1/orders/client-order/{}?symbol={symbol}", percent(&id));
            match self.call(Host::Futures, reqwest::Method::DELETE, &path, None).await {
                // Fired, cancelled or never there.
                Err(e) if !not_found(&format!("{e:#}")) && !format!("{e:#}").contains("kucoin 100004") => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }

    pub async fn brackets(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        for page in 1..=20 {
            let d = self
                .call(Host::Futures, reqwest::Method::GET, &format!("/api/v1/stopOrders?currentPage={page}&pageSize=100"), None)
                .await?;
            for o in d["items"].as_array().into_iter().flatten() {
                if let (Some(sym), Some(id)) = (o["symbol"].as_str(), o["clientOid"].as_str())
                    && id.starts_with(prefix)
                {
                    out.push((sym.to_string(), id.to_string()));
                }
            }
            if page as f64 >= num(&d["totalPage"]) {
                break;
            }
        }
        Ok(out)
    }

    /// No stream (see the module): orders are read over REST.
    pub async fn run_stream(&self, _log: &dyn Log) {
        std::future::pending().await
    }

    pub async fn positions(&self) -> Result<Vec<VenuePosition>> {
        let d = self.call(Host::Futures, reqwest::Method::GET, "/api/v1/positions?currency=USDT", None).await?;
        let mut out = parse_positions(&d, &self.contracts.read().unwrap());
        if self.cfg.spot {
            let d = self.call(Host::Spot, reqwest::Method::GET, "/api/v1/accounts?type=trade", None).await?;
            out.extend(parse_coins(&d, &self.spots.read().unwrap()));
        }
        Ok(out)
    }

    /// The best bid of a spot market ("spot:X-USDT"): what the coins held
    /// there sell for.
    pub async fn spot_bid(&self, symbol: &str) -> Result<f64> {
        let id = spot_symbol(symbol).with_context(|| format!("{symbol}: not a spot market"))?;
        let path = format!("/api/v1/market/orderbook/level1?symbol={id}");
        let v = self.call_once(Host::Spot, reqwest::Method::GET, &path, None, false).await?;
        positive_bid(num(&v["bestBid"]), symbol)
    }

    /// The futures account and the spot account's USDT together: a spot and
    /// perpetual pair keeps USDT on both, and moving it between them is no deposit.
    pub async fn balance(&self) -> Result<Balance> {
        let f = self.call(Host::Futures, reqwest::Method::GET, "/api/v1/account-overview?currency=USDT", None).await?;
        let s = self.call(Host::Spot, reqwest::Method::GET, "/api/v1/accounts?type=trade&currency=USDT", None).await?;
        let usdt = || s.as_array().into_iter().flatten().filter(|a| a["currency"] == "USDT");
        let spot: f64 = usdt().map(|a| num(&a["balance"])).sum();
        let free: f64 = usdt().map(|a| num(&a["available"])).sum();
        Ok(Balance {
            wallet: num(&f["marginBalance"]) + spot,
            equity: num(&f["accountEquity"]) + spot,
            available: num(&f["availableBalance"]),
            upnl: num(&f["unrealisedPNL"]),
            spot_free: Some(free),
        })
    }

    pub async fn perms(&self) -> Result<Perms> {
        let d = self.call(Host::Spot, reqwest::Method::GET, "/api/v1/user/api-key", None).await?;
        Ok(parse_perms(&d))
    }
}

/// contracts/active → USDT-settled linear perpetuals that trade.
pub fn parse_contracts(d: &Value) -> HashMap<String, Contract> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter(|c| {
            c["type"] == "FFWCSX"
                && c["settleCurrency"] == "USDT"
                && c["isInverse"] != true
                && c["status"] == "Open"
                && c["marketStage"].as_str().is_none_or(|s| s == "NORMAL")
        })
        .filter_map(|c| {
            let ct = num(&c["multiplier"]);
            if ct <= 0.0 {
                return None;
            }
            let taker = num(&c["takerFeeRate"]).max(PERP_TAKER);
            let k = Contract { ct, min_lots: num(&c["lotSize"]).max(1.0), tick: num(&c["tickSize"]), taker };
            Some((c["symbol"].as_str()?.to_string(), k))
        })
        .collect()
}

/// symbols → USDT markets that trade. The fee class (A, B, C: 0.1, 0.2,
/// 0.3 %) and the symbol's coefficient make its taker fee.
pub fn parse_spots(d: &Value) -> HashMap<String, Spot> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter(|s| s["quoteCurrency"] == "USDT" && s["enableTrading"] == true)
        .filter_map(|s| {
            let rules = Rules {
                step: num(&s["baseIncrement"]),
                min_qty: num(&s["baseMinSize"]),
                min_notional: num(&s["minFunds"]),
                tick: num(&s["priceIncrement"]),
            };
            let class = num(&s["feeCategory"]).clamp(1.0, 3.0);
            let coef = if s["takerFeeCoefficient"].is_null() { 1.0 } else { num(&s["takerFeeCoefficient"]) };
            let spot = Spot {
                base: s["baseCurrency"].as_str()?.to_string(),
                rules,
                limit_rate: num(&s["priceLimitRate"]),
                taker: SPOT_TAKER * class * coef,
            };
            Some((s["symbol"].as_str()?.to_string(), spot))
        })
        .collect()
}

/// A spot order's final state; None while it is live. Its fee is in
/// `feeCurrency` (USDT on these markets: the coins arrive whole).
pub fn parse_spot_order(o: &Value, base: &str) -> Option<Done> {
    if o["active"] != false {
        return None;
    }
    let (filled, size) = (num(&o["dealSize"]), num(&o["size"]));
    let reason = num(&o["cancelReason"]) as i64;
    // Something left untraded: the size cancelled when told, else the flag.
    let rest = if o["cancelledSize"].is_null() { o["cancelExist"] == true } else { num(&o["cancelledSize"]) > 0.0 };
    let status = if filled > 0.0 && (!rest || (size > 0.0 && filled >= size * (1.0 - 1e-9))) {
        Status::Filled
    } else if filled > 0.0 {
        Status::Partial
    } else {
        Status::Cancelled
    };
    let d = Done {
        status: Some(status),
        filled,
        avg_px: if filled > 0.0 { num(&o["dealFunds"]) / filled } else { 0.0 },
        fee: num(&o["fee"]),
        venue_order_id: o["id"].as_str().unwrap_or("").to_string(),
        error: if reason == 13 { "price protection (cancelReason 13)".into() } else { String::new() },
    };
    let (coin, fee) = (o["feeCurrency"].as_str().unwrap_or("USDT"), d.fee);
    Some(d.with_spot_fees(base, std::iter::once((coin, fee))))
}

/// A futures order's final state in venue units; None while it is live.
/// The fee comes from its fills.
pub fn parse_futures_order(o: &Value, ct: f64) -> Option<Done> {
    if o["status"] != "done" && o["isActive"] != false {
        return None;
    }
    let lots = if o["filledSize"].is_null() { num(&o["dealSize"]) } else { num(&o["filledSize"]) };
    let filled = lots * ct;
    let status = if lots > 0.0 && lots >= num(&o["size"]) * (1.0 - 1e-9) {
        Status::Filled
    } else if lots > 0.0 {
        Status::Partial
    } else {
        Status::Cancelled
    };
    let value = if o["filledValue"].is_null() { num(&o["dealValue"]) } else { num(&o["filledValue"]) };
    let avg = num(&o["avgDealPrice"]);
    Some(Done {
        status: Some(status),
        filled,
        avg_px: if avg > 0.0 {
            avg
        } else if filled > 0.0 {
            value / filled
        } else {
            0.0
        },
        fee: 0.0,
        venue_order_id: o["id"].as_str().unwrap_or("").to_string(),
        error: String::new(),
    })
}

pub fn parse_positions(d: &Value, contracts: &HashMap<String, Contract>) -> Vec<VenuePosition> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let sym = p["symbol"].as_str()?;
            let lots = num(&p["currentQty"]);
            if lots == 0.0 {
                return None;
            }
            Some(VenuePosition {
                symbol: sym.to_string(),
                qty: lots * contracts.get(sym)?.ct,
                entry_px: num(&p["avgEntryPrice"]),
                mark_px: num(&p["markPrice"]),
                liq_px: num(&p["liquidationPrice"]),
                upnl: num(&p["unrealisedPnl"]),
            })
        })
        .collect()
}

/// Spot account coins that have a USDT market, as holdings of it.
pub fn parse_coins(d: &Value, spots: &HashMap<String, Spot>) -> Vec<VenuePosition> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter_map(|a| {
            let id = format!("{}-USDT", a["currency"].as_str()?);
            let qty = num(&a["balance"]);
            (qty > 0.0 && spots.contains_key(&id)).then(|| VenuePosition {
                symbol: format!("{SPOT_PREFIX}{id}"),
                qty,
                ..VenuePosition::default()
            })
        })
        .collect()
}

/// user/api-key → the key's rights. "Transfer" is taken for the right to
/// withdraw (InnerTransfer, between own accounts, is not).
pub fn parse_perms(d: &Value) -> Perms {
    let perm = d["permission"].as_str().unwrap_or("");
    let has = |p: &str| perm.split(',').any(|x| x.trim().eq_ignore_ascii_case(p));
    Perms {
        trade: has("Futures"),
        spot: has("Spot"),
        withdraw: has("Withdrawal") || has("Withdraw") || has("Transfer"),
        ip_bound: !d["ipWhitelist"].as_str().unwrap_or("").trim().is_empty(),
        expires_ms: num(&d["expiredAt"]) as i64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signatures_are_base64_hmac_and_the_passphrase_is_signed_too() {
        // The vectors computed for the docs' algorithm (kucoin.md §2).
        assert_eq!(sign("test-secret", "test-passphrase"), "UbgWiL7WdjQOVBl1OLuMgUbTl9VlKFsjFbLedtCDPrY=");
        assert_eq!(
            sign("test-secret", "1700000000000GET/api/v1/hf/orders/client-order/arb-1?symbol=BTC-USDT"),
            "p0VpV620qi3oEPcVSs0oSnJUkFwGPwOK7nCUIESEzHA="
        );
    }

    #[test]
    fn contracts_are_lots_of_their_multiplier_and_spot_fees_follow_the_class() {
        let d: Value = serde_json::from_str(
            r#"[{"symbol":"XBTUSDTM","type":"FFWCSX","settleCurrency":"USDT","isInverse":false,"status":"Open","marketStage":"NORMAL","multiplier":0.001,"lotSize":1,"tickSize":0.1,"takerFeeRate":0.0006},
                {"symbol":"1000BONKUSDTM","type":"FFWCSX","settleCurrency":"USDT","isInverse":false,"status":"Open","multiplier":1000,"lotSize":1,"tickSize":0.0000001,"takerFeeRate":0.0006},
                {"symbol":"XBTUSDCM","type":"FFWCSX","settleCurrency":"USDC","isInverse":false,"status":"Open","multiplier":0.001,"lotSize":1,"tickSize":0.1},
                {"symbol":"NEWUSDTM","type":"FFWCSX","settleCurrency":"USDT","isInverse":false,"status":"Open","marketStage":"PRE_MARKET","multiplier":1,"lotSize":1,"tickSize":0.1},
                {"symbol":"XBTMH26","type":"FFICSX","settleCurrency":"USDT","isInverse":false,"status":"Open","multiplier":0.001,"lotSize":1,"tickSize":0.1}]"#,
        )
        .unwrap();
        let c = parse_contracts(&d);
        assert_eq!(c.len(), 2);
        assert_eq!(c["XBTUSDTM"], Contract { ct: 0.001, min_lots: 1.0, tick: 0.1, taker: 0.0006 });
        assert_eq!(c["1000BONKUSDTM"].ct, 1000.0);

        let s: Value = serde_json::from_str(
            r#"[{"symbol":"BTC-USDT","baseCurrency":"BTC","quoteCurrency":"USDT","baseMinSize":"0.00001","baseIncrement":"0.00000001","priceIncrement":"0.1","priceLimitRate":"0.1","minFunds":"0.1","enableTrading":true,"feeCategory":1,"takerFeeCoefficient":"1.00"},
                {"symbol":"LYN-USDT","baseCurrency":"LYN","quoteCurrency":"USDT","baseMinSize":"1","baseIncrement":"0.0001","priceIncrement":"0.00001","priceLimitRate":"0.03","minFunds":"0.1","enableTrading":true,"feeCategory":3,"takerFeeCoefficient":"1.00"},
                {"symbol":"OFF-USDT","baseCurrency":"OFF","quoteCurrency":"USDT","enableTrading":false},
                {"symbol":"BTC-USDC","baseCurrency":"BTC","quoteCurrency":"USDC","enableTrading":true}]"#,
        )
        .unwrap();
        let s = parse_spots(&s);
        assert_eq!(s.len(), 2);
        assert_eq!(s["BTC-USDT"].rules, Rules { step: 0.00000001, min_qty: 0.00001, min_notional: 0.1, tick: 0.1 });
        assert!((s["BTC-USDT"].taker - 0.001).abs() < 1e-12 && (s["LYN-USDT"].taker - 0.003).abs() < 1e-12);
        assert_eq!(s["LYN-USDT"].limit_rate, 0.03);
    }

    #[test]
    fn spot_orders_read_back_with_the_fee_in_usdt() {
        // The docs' example: a market buy, done.
        let o: Value = serde_json::from_str(
            r#"{"id":"695f59478203450007f77322","symbol":"BTC-USDT","type":"market","side":"buy","price":"0","size":"0","funds":"0.1","dealSize":"0.00000111","dealFunds":"0.099942957","fee":"0.000099942957","feeCurrency":"USDT","cancelExist":true,"cancelledSize":"0","remainSize":"0","cancelReason":11,"active":false}"#,
        )
        .unwrap();
        let d = parse_spot_order(&o, "BTC").unwrap();
        assert_eq!((d.status, d.filled, d.venue_order_id.as_str()), (Some(Status::Filled), 0.00000111, "695f59478203450007f77322"));
        assert!((d.avg_px - 0.099942957 / 0.00000111).abs() < 1e-6 && (d.fee - 0.000099942957).abs() < 1e-15);

        let row = |v: &str| parse_spot_order(&serde_json::from_str(v).unwrap(), "X");
        let p = row(r#"{"active":false,"size":"10","dealSize":"4","dealFunds":"2","fee":"0.002","feeCurrency":"USDT","cancelExist":true,"cancelReason":1}"#).unwrap();
        assert_eq!((p.status, p.filled, p.avg_px), (Some(Status::Partial), 4.0, 0.5));
        let c = row(r#"{"active":false,"size":"10","dealSize":"0","dealFunds":"0","fee":"0","feeCurrency":"USDT","cancelExist":true,"cancelReason":13}"#).unwrap();
        assert_eq!(c.status, Some(Status::Cancelled));
        assert!(c.error.contains("price protection"));
        assert!(row(r#"{"active":true,"size":"10","dealSize":"0"}"#).is_none());
        // Paid in KCS: booked at the usual rate.
        let k =
            row(r#"{"active":false,"size":"10","dealSize":"10","dealFunds":"5","fee":"0.0003","feeCurrency":"KCS","cancelExist":false}"#)
                .unwrap();
        assert!(k.filled == 10.0 && (k.fee - 0.005).abs() < 1e-12, "{k:?}");
    }

    #[test]
    fn futures_orders_positions_and_perms_parse() {
        let o: Value = serde_json::from_str(
            r#"{"id":"250444645610336256","symbol":"XBTUSDTM","size":5,"filledSize":3,"filledValue":"135.3","avgDealPrice":"45100","status":"done","isActive":false,"cancelExist":true}"#,
        )
        .unwrap();
        let d = parse_futures_order(&o, 0.001).unwrap();
        assert_eq!((d.status, d.avg_px), (Some(Status::Partial), 45100.0));
        assert!((d.filled - 0.003).abs() < 1e-12);
        assert!(parse_futures_order(&serde_json::from_str(r#"{"status":"open","isActive":true,"size":1}"#).unwrap(), 1.0).is_none());
        let z = parse_futures_order(
            &serde_json::from_str(r#"{"status":"done","isActive":false,"size":1,"filledSize":0,"avgDealPrice":"0"}"#).unwrap(),
            1.0,
        );
        assert_eq!(z.unwrap().status, Some(Status::Cancelled));

        let mut cs = HashMap::new();
        cs.insert("XBTUSDTM".to_string(), Contract { ct: 0.001, min_lots: 1.0, tick: 0.1, taker: 0.0006 });
        let p: Value = serde_json::from_str(
            r#"[{"symbol":"XBTUSDTM","currentQty":-3,"avgEntryPrice":45000,"markPrice":45100,"liquidationPrice":60000,"unrealisedPnl":-0.3},{"symbol":"XBTUSDTM","currentQty":0}]"#,
        )
        .unwrap();
        let p = parse_positions(&p, &cs);
        assert_eq!(p.len(), 1);
        assert!((p[0].qty + 0.003).abs() < 1e-12 && p[0].mark_px == 45100.0);

        let k: Value = serde_json::from_str(r#"{"permission":"General,Futures,Spot","ipWhitelist":"1.2.3.4","expiredAt":null}"#).unwrap();
        assert_eq!(parse_perms(&k), Perms { trade: true, spot: true, withdraw: false, ip_bound: true, expires_ms: 0 });
        let k: Value = serde_json::from_str(r#"{"permission":"General,Futures,Spot,InnerTransfer,Transfer"}"#).unwrap();
        let k = parse_perms(&k);
        assert!(k.withdraw && !k.ip_bound);
    }

    #[test]
    fn the_edge_is_read_from_the_refusal() {
        assert_eq!(price_in("kucoin 300011: Order price cannot be higher than 47364.7"), Some(47364.7));
        assert_eq!(price_in("kucoin 300012: Order price cannot be lower than 0.00123."), Some(0.00123));
        assert_eq!(price_in("kucoin 300011: Order price cannot be higher than xxx"), None);
    }
}
