//! BingX: USDT perpetuals (sized in coins, cross margin, one-way mode) and
//! USDT spot (no borrowing). Spot and perpetuals are separate accounts,
//! each needs its own USDT. Every request is signed the same way: the
//! parameters sorted by name, in the query, with an HMAC-SHA256 after them.
//!
//! Neither market moves a limit past its band: perpetuals refuse it
//! (101211) past price × the symbol's trading-rule ratios, spot refuses it
//! (100440) past a band it does not publish. The order goes again inside
//! the band under a new client id: past the rule's edge on perpetuals,
//! halfway to the last trade on spot.
//!
//! Perpetuals refuse a client id twice (101481); spot does not say so, and
//! a spot request that may have landed is looked up, never sent again. An
//! endpoint asked too often is blocked for 300 s: the account set-up and the
//! trading rules go at a pace. Brackets are a stop and a take-profit on the
//! mark price, market, reduce-only, known by the venue's id (a client id on
//! them is not promised). The private stream is gzip frames: states are
//! read over REST.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::Value;

use crate::stream::Orders;
use crate::{
    Aliases, BAND_RETRIES, Balance, Bracket, Created, Done, Errors, Log, OrderSpec, Pace, Perms, Rules, SPOT_PREFIX, Side, Status,
    VenuePosition, fmt_step, get_json, halfway, hex, hmac_sha256, into_band, now_ms, num, place_and_read, positive_bid, resend_id,
    spot_symbol, transient,
};

pub const URL: &str = "https://open-api.bingx.com";
/// The base level; the account's perpetual rate is read at start.
pub const SPOT_TAKER: f64 = 0.001;
pub const PERP_TAKER: f64 = 0.0005;

#[derive(Clone, Debug)]
pub struct Config {
    pub url: String,
    pub key: String,
    pub secret: String,
    pub spot: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Contract {
    pub rules: Rules,
    /// Entries are taken (status 1, open over the API); else it only closes.
    pub open: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Spot {
    pub base: String,
    pub rules: Rules,
}

pub struct Bingx {
    cfg: Config,
    http: reqwest::Client,
    contracts: RwLock<HashMap<String, Contract>>,
    spots: RwLock<HashMap<String, Spot>>,
    prepared: Mutex<HashSet<String>>,
    perp_taker: Mutex<f64>,
    /// Bracket id → its stop orders (symbol, venue id).
    stops: Mutex<HashMap<String, Vec<(String, String)>>>,
    /// Symbol → the limit ratios (buy max, sell min) of its trading rules.
    bands: Mutex<HashMap<String, (f64, f64)>>,
    /// Trading rules: 5 requests in 10 s per address, all symbols.
    rules_pace: Pace,
    /// Margin mode: 2 a second.
    setup_pace: Pace,
    skew: AtomicI64,
    orders: Orders,
    aliases: Aliases,
}

/// The query a request signs and sends: its parameters sorted by name,
/// unencoded (no value of ours holds `[` or `{`, which would be encoded).
pub fn signed_query(params: &[(&str, String)], ts: i64) -> String {
    let mut p: Vec<(&str, String)> = params.to_vec();
    p.push(("timestamp", ts.to_string()));
    p.sort_by(|a, b| a.0.cmp(b.0));
    p.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&")
}

pub fn sign(secret: &str, query: &str) -> String {
    hex(&hmac_sha256(secret, query))
}

fn code_in(msg: &str, codes: &[&str]) -> bool {
    codes.iter().any(|c| msg.contains(&format!("bingx {c}:")))
}

/// Busy or a network fault: the request may have been taken.
const BUSY: &[&str] = &[
    "100500", "109500", "109501", "109701", "101500", "101505", "104500", "110200", "110500", "118500", "106500", "106551", "103200",
    "109702",
];

/// Perpetuals refuse a client id twice: busy answers may go again.
fn swap_retryable(msg: &str) -> bool {
    transient(msg) || msg.contains("HTTP 429") || code_in(msg, BUSY)
}

fn duplicate(msg: &str) -> bool {
    code_in(msg, &["101481", "109201"])
}

/// Spot: only an outright refusal goes again.
fn spot_refused(msg: &str) -> bool {
    msg.contains("HTTP 429")
}

fn unknown(msg: &str) -> bool {
    transient(msg) || msg.contains("HTTP 5") || code_in(msg, BUSY)
}

fn never(_: &str) -> bool {
    false
}

fn not_found(msg: &str) -> bool {
    code_in(msg, &["109421", "100404", "80016", "109404"]) || msg.contains("not exist")
}

impl Bingx {
    pub async fn start(cfg: Config) -> Result<Bingx> {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?;
        let b = Bingx {
            cfg,
            http,
            contracts: RwLock::default(),
            spots: RwLock::default(),
            prepared: Mutex::default(),
            perp_taker: Mutex::new(PERP_TAKER),
            stops: Mutex::default(),
            bands: Mutex::default(),
            rules_pace: Pace::new(Duration::from_millis(2500)),
            setup_pace: Pace::new(Duration::from_millis(600)),
            skew: AtomicI64::new(0),
            orders: Orders::default(),
            aliases: Aliases::default(),
        };
        b.sync_clock().await.context("bingx time")?;
        b.refresh().await.context("bingx instruments")?;
        let d = b.call(reqwest::Method::GET, "/openApi/swap/v1/positionSide/dual", &[]).await.context("bingx position mode")?;
        if d["data"]["dualSidePosition"].as_str() == Some("true") || d["data"]["dualSidePosition"] == true {
            b.call(reqwest::Method::POST, "/openApi/swap/v1/positionSide/dual", &[("dualSidePosition", "false".into())])
                .await
                .context("bingx: one-way mode (close every position and order first)")?;
        }
        if let Ok(c) = b.call(reqwest::Method::GET, "/openApi/swap/v2/user/commissionRate", &[]).await {
            let t = num(&c["data"]["commission"]["takerCommissionRate"]);
            if t > 0.0 {
                *b.perp_taker.lock().unwrap() = t;
            }
        }
        Ok(b)
    }

    /// The last measured venue − local clock (ms).
    pub fn skew(&self) -> i64 {
        self.skew.load(Ordering::Relaxed)
    }

    pub async fn sync_clock(&self) -> Result<i64> {
        let t0 = now_ms();
        let d = get_json(&self.http, &format!("{}/openApi/swap/v2/server/time", self.cfg.url)).await?;
        let t1 = now_ms();
        let venue = num(&d["data"]["serverTime"]) as i64;
        if venue <= 0 {
            bail!("bingx time: {d}");
        }
        let skew = venue - (t0 + t1) / 2;
        self.skew.store(skew, Ordering::Relaxed);
        Ok(skew)
    }

    /// Signed; a timestamp refused (our clock off): measured again, once more.
    async fn call(&self, method: reqwest::Method, path: &str, params: &[(&str, String)]) -> Result<Value> {
        match self.call_once(method.clone(), path, params).await {
            Err(e) if code_in(&format!("{e:#}"), &["100421", "109400"]) && format!("{e:#}").to_lowercase().contains("timestamp") => {
                self.sync_clock().await?;
                self.call_once(method, path, params).await
            }
            r => r,
        }
    }

    async fn call_once(&self, method: reqwest::Method, path: &str, params: &[(&str, String)]) -> Result<Value> {
        let q = signed_query(params, now_ms() + self.skew.load(Ordering::Relaxed));
        let url = format!("{}{path}?{q}&signature={}", self.cfg.url, sign(&self.cfg.secret, &q));
        let resp = self
            .http
            .request(method.clone(), url)
            .header("X-BX-APIKEY", &self.cfg.key)
            .send()
            .await
            .with_context(|| format!("{method} {path}"))?;
        let status = resp.status();
        let text = resp.text().await.context("read body")?;
        let v: Value = serde_json::from_str(&text)
            .with_context(|| format!("{method} {path}: HTTP {status}: {}", text.chars().take(200).collect::<String>()))
            .or_else(|e| if status.is_success() { Err(e) } else { Ok(Value::Null) })?;
        if !status.is_success() {
            bail!("bingx HTTP {}: {}", status.as_u16(), text.chars().take(200).collect::<String>());
        }
        if v.get("code").is_some_and(|c| num(c) != 0.0) {
            bail!("bingx {}: {}", v["code"], v["msg"].as_str().unwrap_or(""));
        }
        Ok(v)
    }

    async fn public(&self, path: &str, query: &str) -> Result<Value> {
        let url = format!("{}{path}?{query}", self.cfg.url);
        let v = get_json(&self.http, &url).await?;
        if v.get("code").is_some_and(|c| num(c) != 0.0) {
            bail!("bingx {}: {}", v["code"], v["msg"].as_str().unwrap_or(""));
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
        self.contract(symbol).map(|c| c.rules)
    }

    pub fn taker(&self, symbol: &str) -> f64 {
        if self.spot(symbol).is_some() {
            SPOT_TAKER
        } else if self.contract(symbol).is_some() {
            *self.perp_taker.lock().unwrap()
        } else {
            0.0
        }
    }

    pub fn symbols(&self) -> Vec<String> {
        self.contracts.read().map(|r| r.iter().filter(|(_, c)| c.open).map(|(k, _)| k.clone()).collect()).unwrap_or_default()
    }

    pub async fn refresh(&self) -> Result<()> {
        let c = parse_contracts(&self.public("/openApi/swap/v2/quote/contracts", "").await?);
        if c.is_empty() {
            bail!("no contracts");
        }
        if self.cfg.spot {
            let s = parse_spots(&self.public("/openApi/spot/v1/common/symbols", "").await?);
            if s.is_empty() {
                bail!("no spot markets");
            }
            *self.spots.write().unwrap() = s;
        }
        *self.contracts.write().unwrap() = c;
        Ok(())
    }

    /// Cross margin at this leverage, once per run.
    pub async fn prepare(&self, symbol: &str, lev: f64) -> Result<()> {
        let key = format!("{symbol}:{lev}");
        if self.prepared.lock().unwrap().contains(&key) {
            return Ok(());
        }
        let sym = || ("symbol", symbol.to_string());
        self.setup_pace.wait().await;
        let m = self
            .call(reqwest::Method::GET, "/openApi/swap/v2/trade/marginType", &[sym()])
            .await
            .with_context(|| format!("bingx margin mode {symbol}"))?;
        if m["data"]["marginType"].as_str() != Some("CROSSED") {
            self.setup_pace.wait().await;
            self.call(reqwest::Method::POST, "/openApi/swap/v2/trade/marginType", &[sym(), ("marginType", "CROSSED".into())])
                .await
                .with_context(|| format!("bingx cross margin {symbol}"))?;
        }
        self.setup_pace.wait().await;
        self.call(
            reqwest::Method::POST,
            "/openApi/swap/v2/trade/leverage",
            &[sym(), ("side", "BOTH".into()), ("leverage", format!("{}", lev.round() as i64))],
        )
        .await
        .with_context(|| format!("bingx leverage {symbol}"))?;
        self.prepared.lock().unwrap().insert(key);
        Ok(())
    }

    pub async fn place(&self, o: &OrderSpec) -> Done {
        let Some(rules) = self.rules(&o.symbol) else { return Done::rejected(format!("{} is not traded on bingx", o.symbol)) };
        let spot = spot_symbol(&o.symbol).is_some();
        let mut limit = o.limit;
        let mut id = o.client_id.clone();
        for n in 1..=BAND_RETRIES + 1 {
            let d = self.place_as(o, &id, limit).await;
            let Some(px) = limit else { return d };
            let refused = d.status == Some(Status::Rejected) && code_in(&d.error, if spot { &["100440"] } else { &["101211"] });
            if n > BAND_RETRIES || !refused {
                return d;
            }
            let moved = if spot { self.spot_band(o, px, rules.tick).await } else { self.perp_band(o, px, rules.tick).await };
            let Some(px) = moved else { return d };
            id = resend_id(&o.client_id, n);
            self.aliases.set(&o.client_id, &id);
            limit = Some(px);
        }
        unreachable!()
    }

    /// The trading rules' ratios around the mark price, most of the way
    /// out (which price the rule means is not said).
    async fn perp_band(&self, o: &OrderSpec, px: f64, tick: f64) -> Option<f64> {
        let cached = self.bands.lock().unwrap().get(&o.symbol).copied();
        let (buy_max, sell_min) = match cached {
            Some(b) => b,
            None => {
                self.rules_pace.wait().await;
                let r = self.public("/openApi/swap/v1/tradingRules", &format!("symbol={}&timestamp={}", o.symbol, now_ms())).await.ok()?;
                let b = (num(&r["data"]["buyMaxPrice"]), num(&r["data"]["sellMinPrice"]));
                if b.0 <= 1.0 || b.1 <= 0.0 || b.1 >= 1.0 {
                    return None;
                }
                self.bands.lock().unwrap().insert(o.symbol.clone(), b);
                b
            }
        };
        let m = self.public("/openApi/swap/v2/quote/premiumIndex", &format!("symbol={}", o.symbol)).await.ok()?;
        let mark = num(&m["data"]["markPrice"]);
        if mark <= 0.0 {
            return None;
        }
        into_band(o.side, px, mark * (1.0 - (1.0 - sell_min) * 0.8), mark * (1.0 + (buy_max - 1.0) * 0.8), tick)
    }

    /// Spot does not publish its band: halfway to the last trade.
    async fn spot_band(&self, o: &OrderSpec, px: f64, tick: f64) -> Option<f64> {
        let t = self.public("/openApi/spot/v2/ticker/price", &format!("symbol={}", spot_symbol(&o.symbol)?)).await.ok()?;
        halfway(o.side, px, num(&t["data"][0]["price"]), tick)
    }

    async fn place_as(&self, o: &OrderSpec, id: &str, limit: Option<f64>) -> Done {
        let side = if o.side == Side::Buy { "BUY" } else { "SELL" };
        if let Some(s) = self.spot(&o.symbol) {
            let qty = fmt_step(o.qty, s.rules.step, false);
            if qty.parse::<f64>().unwrap_or(0.0) <= 0.0 {
                return Done::rejected(format!("qty {} below the lot {}", o.qty, s.rules.step));
            }
            let mut p = vec![("symbol", s_sym(&o.symbol)), ("side", side.into()), ("quantity", qty), ("newClientOrderId", id.to_string())];
            match limit {
                Some(px) => p.extend([
                    ("type", "LIMIT".into()),
                    ("timeInForce", "IOC".into()),
                    ("price", fmt_step(px, s.rules.tick, o.side == Side::Sell)),
                ]),
                // A market buy is sized in USDT only.
                None if o.side == Side::Buy => return Done::rejected("bingx spot: a market buy needs a limit price"),
                None => p.push(("type", "MARKET".into())),
            }
            let errors = Errors { duplicate: never, retryable: spot_refused, unknown };
            let create = || async {
                let d = self.call(reqwest::Method::POST, "/openApi/spot/v1/trade/order", &p).await?;
                // The answer has no fee: an order that traded is read back.
                let done = parse_spot_order(&d["data"], &s.base).filter(|d| d.filled == 0.0);
                Ok(Created { order_id: id_of(&d["data"]["orderId"]), done })
            };
            return place_and_read(self.orders.expect(id), false, errors, create, || self.find_as(&o.symbol, id)).await;
        }
        let Some(c) = self.contract(&o.symbol) else { return Done::rejected(format!("{} is not traded on bingx", o.symbol)) };
        let qty = fmt_step(o.qty, c.rules.step, false);
        if qty.parse::<f64>().unwrap_or(0.0) < c.rules.min_qty {
            return Done::rejected(format!("qty {} below the minimum {}", o.qty, c.rules.min_qty));
        }
        let mut p = vec![
            ("symbol", o.symbol.clone()),
            ("side", side.into()),
            ("positionSide", "BOTH".into()),
            ("quantity", qty),
            ("clientOrderId", id.to_string()),
        ];
        match limit {
            Some(px) => p.extend([
                ("type", "LIMIT".into()),
                ("timeInForce", "IOC".into()),
                ("price", fmt_step(px, c.rules.tick, o.side == Side::Sell)),
            ]),
            None => p.push(("type", "MARKET".into())),
        }
        if o.reduce_only {
            p.push(("reduceOnly", "true".into()));
        }
        let errors = Errors { duplicate, retryable: swap_retryable, unknown };
        let create = || async {
            let d = self.call(reqwest::Method::POST, "/openApi/swap/v2/trade/order", &p).await?;
            let order = &d["data"]["order"];
            let order_id = order["orderID"].as_str().map_or_else(|| id_of(&order["orderId"]), str::to_string);
            let done = parse_swap_order(order).filter(|d| d.filled == 0.0);
            Ok(Created { order_id, done })
        };
        place_and_read(self.orders.expect(id), false, errors, create, || self.find_as(&o.symbol, id)).await
    }

    pub async fn find(&self, symbol: &str, client_id: &str) -> Result<Option<Done>> {
        let id = self.aliases.get(client_id);
        self.find_as(symbol, &id).await
    }

    async fn find_as(&self, symbol: &str, id: &str) -> Result<Option<Done>> {
        let (path, sym, base) = match self.spot(symbol) {
            Some(s) => ("/openApi/spot/v1/trade/query", s_sym(symbol), Some(s.base)),
            None => ("/openApi/swap/v2/trade/order", symbol.to_string(), None),
        };
        let r = self.call(reqwest::Method::GET, path, &[("symbol", sym), ("clientOrderId", id.to_string())]).await;
        let d = match r {
            Ok(d) => d,
            Err(e) if not_found(&format!("{e:#}")) => return Ok(None),
            Err(e) => return Err(e),
        };
        Ok(match base {
            Some(base) => parse_spot_order(&d["data"], &base),
            None => parse_swap_order(&d["data"]["order"]),
        })
    }

    /// A stop and a take-profit on the mark price, market, reduce-only.
    pub async fn place_bracket(&self, b: &Bracket) -> Result<()> {
        let c = self.contract(&b.symbol).with_context(|| format!("{} is not traded on bingx", b.symbol))?;
        let side = if b.side == Side::Buy { "BUY" } else { "SELL" };
        // A buy stops when the mark rises to its price, a sell when it falls.
        let (up, down) = if b.side == Side::Buy { ("STOP_MARKET", "TAKE_PROFIT_MARKET") } else { ("TAKE_PROFIT_MARKET", "STOP_MARKET") };
        let mut ids = Vec::new();
        for (kind, px, rnd_up, tag) in [(up, b.up, true, "u"), (down, b.down, false, "d")] {
            let p = [
                ("symbol", b.symbol.clone()),
                ("side", side.to_string()),
                ("positionSide", "BOTH".to_string()),
                ("type", kind.to_string()),
                ("stopPrice", fmt_step(px, c.rules.tick, rnd_up)),
                ("quantity", fmt_step(b.qty, c.rules.step, false)),
                ("workingType", "MARK_PRICE".to_string()),
                ("reduceOnly", "true".to_string()),
                ("clientOrderId", format!("{}{tag}", b.client_id)),
            ];
            let d = self.call(reqwest::Method::POST, "/openApi/swap/v2/trade/order", &p).await;
            if let Ok(d) = &d {
                let o = &d["data"]["order"];
                ids.push((b.symbol.clone(), o["orderID"].as_str().map_or_else(|| id_of(&o["orderId"]), str::to_string)));
                self.stops.lock().unwrap().insert(b.client_id.clone(), ids.clone());
            }
            d?;
        }
        Ok(())
    }

    /// `client_id`: a bracket's, or "#<order id>" as [`Self::brackets`] lists it.
    pub async fn cancel_bracket(&self, symbol: &str, client_id: &str) -> Result<()> {
        let ids = match client_id.strip_prefix('#') {
            Some(id) => vec![(symbol.to_string(), id.to_string())],
            None => self.stops.lock().unwrap().remove(client_id).unwrap_or_default(),
        };
        for (sym, id) in ids {
            match self.call(reqwest::Method::DELETE, "/openApi/swap/v2/trade/order", &[("symbol", sym), ("orderId", id)]).await {
                Err(e) if !not_found(&format!("{e:#}")) && !format!("{e:#}").contains("bingx 80018:") => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }

    /// Open reduce-only stops whose client id is ours or missing (it is not
    /// promised on stops): "#<order id>".
    pub async fn brackets(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        let d = self.call(reqwest::Method::GET, "/openApi/swap/v2/trade/openOrders", &[]).await?;
        Ok(parse_stops(&d["data"]["orders"], prefix))
    }

    /// No private stream here (gzip frames): states are read over REST.
    pub async fn run_stream(&self, _log: &dyn Log) {
        std::future::pending().await
    }

    pub async fn positions(&self) -> Result<Vec<VenuePosition>> {
        let d = self.call(reqwest::Method::GET, "/openApi/swap/v2/user/positions", &[]).await?;
        let mut out = parse_positions(&d["data"]);
        if self.cfg.spot {
            let d = self.call(reqwest::Method::GET, "/openApi/spot/v1/account/balance", &[]).await?;
            out.extend(parse_coins(&d["data"], &self.spots.read().unwrap()));
        }
        Ok(out)
    }

    /// The best bid of a spot market ("spot:X-USDT"): what the coins held
    /// there sell for.
    pub async fn spot_bid(&self, symbol: &str) -> Result<f64> {
        let id = spot_symbol(symbol).with_context(|| format!("{symbol}: not a spot market"))?;
        let v = self.public("/openApi/spot/v1/ticker/24hr", &format!("symbol={id}&timestamp={}", now_ms())).await?;
        positive_bid(num(&v["data"][0]["bidPrice"]), symbol)
    }

    /// The perpetual account and the spot account's USDT together.
    pub async fn balance(&self) -> Result<Balance> {
        let f = self.call(reqwest::Method::GET, "/openApi/swap/v3/user/balance", &[]).await?;
        let s = self.call(reqwest::Method::GET, "/openApi/spot/v1/account/balance", &[]).await?;
        let usdt = || s["data"]["balances"].as_array().into_iter().flatten().filter(|b| b["asset"] == "USDT");
        let spot: f64 = usdt().map(|b| num(&b["free"]) + num(&b["locked"])).sum();
        let free: f64 = usdt().map(|b| num(&b["free"])).sum();
        let u = f["data"].as_array().and_then(|a| a.iter().find(|x| x["asset"] == "USDT")).cloned().unwrap_or(Value::Null);
        let upnl = num(&u["unrealizedProfit"]);
        Ok(Balance {
            wallet: num(&u["balance"]) + spot,
            equity: num(&u["equity"]) + spot,
            available: num(&u["availableMargin"]),
            upnl,
            spot_free: Some(free),
        })
    }

    pub async fn perms(&self) -> Result<Perms> {
        let d = self.call(reqwest::Method::GET, "/openApi/v1/account/apiPermissions", &[]).await?;
        parse_perms(&d)
    }
}

/// "spot:BTC-USDT" → "BTC-USDT".
fn s_sym(symbol: &str) -> String {
    spot_symbol(symbol).unwrap_or(symbol).to_string()
}

/// An order id as text (they pass 2^53: kept whole).
fn id_of(v: &Value) -> String {
    v.as_str().map_or_else(|| if v.is_null() { String::new() } else { v.to_string() }, str::to_string)
}

fn decimals(n: f64) -> f64 {
    10f64.powi(-(n as i32))
}

/// swap/v2/quote/contracts → perpetuals that trade (1) or only close (25).
pub fn parse_contracts(d: &Value) -> HashMap<String, Contract> {
    d["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|c| [1.0, 25.0].contains(&num(&c["status"])) && c["currency"].as_str().is_none_or(|q| q == "USDT"))
        .filter_map(|c| {
            let step = decimals(num(&c["quantityPrecision"]));
            let rules = Rules {
                step,
                min_qty: num(&c["tradeMinQuantity"]).max(step),
                min_notional: num(&c["tradeMinUSDT"]),
                tick: decimals(num(&c["pricePrecision"])),
            };
            let open = num(&c["status"]) == 1.0 && c["apiStateOpen"].as_str() != Some("false") && c["apiStateOpen"] != false;
            Some((c["symbol"].as_str()?.to_string(), Contract { rules, open }))
        })
        .collect()
}

/// spot/v1/common/symbols → USDT pairs open both ways over the API.
pub fn parse_spots(d: &Value) -> HashMap<String, Spot> {
    d["data"]["symbols"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|s| num(&s["status"]) == 1.0 && s["apiStateBuy"] != false && s["apiStateSell"] != false)
        .filter_map(|s| {
            let sym = s["symbol"].as_str()?;
            let base = sym.strip_suffix("-USDT")?;
            let step = num(&s["stepSize"]);
            let rules = Rules { step, min_qty: step, min_notional: num(&s["minNotional"]), tick: num(&s["tickSize"]) };
            (step > 0.0 && rules.tick > 0.0).then(|| (sym.to_string(), Spot { base: base.to_string(), rules }))
        })
        .collect()
}

/// A final state from what traded; None while live. IOC remainders are
/// cancelled at once: a partial fill is final.
fn final_state(status: &str, filled: f64) -> Option<Status> {
    Some(match status {
        "FILLED" => Status::Filled,
        "PARTIALLYFILLED" | "PARTIALLY_FILLED" => Status::Partial,
        "CANCELLED" | "CANCELED" | "EXPIRED" | "FAILED" if filled > 0.0 => Status::Partial,
        "CANCELLED" | "CANCELED" | "EXPIRED" => Status::Cancelled,
        "FAILED" => Status::Rejected,
        _ => return None,
    })
}

/// A perpetual order (create answer or query); the fee is the commission
/// (negative when paid).
pub fn parse_swap_order(o: &Value) -> Option<Done> {
    let filled = num(&o["executedQty"]);
    let status = final_state(o["status"].as_str()?, filled)?;
    let avg = num(&o["avgPrice"]);
    let avg = if avg > 0.0 {
        avg
    } else if filled > 0.0 {
        num(&o["cumQuote"]) / filled
    } else {
        0.0
    };
    Some(Done {
        status: Some(status),
        filled,
        avg_px: if filled > 0.0 { avg } else { 0.0 },
        fee: -num(&o["commission"]),
        venue_order_id: o["orderID"].as_str().map_or_else(|| id_of(&o["orderId"]), str::to_string),
        error: if status == Status::Rejected { "the venue failed the order".into() } else { String::new() },
    })
}

/// A spot order; its fee (negative when paid) is in `feeAsset`: the coin
/// on a buy.
pub fn parse_spot_order(o: &Value, base: &str) -> Option<Done> {
    let filled = num(&o["executedQty"]);
    let status = final_state(o["status"].as_str()?, filled)?;
    let d = Done {
        status: Some(status),
        filled,
        avg_px: if filled > 0.0 { num(&o["cummulativeQuoteQty"]) / filled } else { 0.0 },
        fee: 0.0,
        venue_order_id: id_of(&o["orderId"]),
        error: if status == Status::Rejected { "the venue failed the order".into() } else { String::new() },
    };
    let fee = -num(&o["fee"]);
    let asset = o["feeAsset"].as_str().unwrap_or("USDT");
    Some(d.with_spot_fees(base, std::iter::once((asset, fee)).filter(|(_, f)| *f != 0.0)))
}

/// Open reduce-only stops on the mark price: ours by the client id, or
/// with none.
pub fn parse_stops(orders: &Value, prefix: &str) -> Vec<(String, String)> {
    orders
        .as_array()
        .into_iter()
        .flatten()
        .filter(|o| matches!(o["type"].as_str(), Some("STOP_MARKET" | "TAKE_PROFIT_MARKET")))
        .filter(|o| o["reduceOnly"] == true || o["closePosition"] == "true" || o["closePosition"] == true)
        .filter(|o| o["clientOrderId"].as_str().is_none_or(|c| c.is_empty() || c.starts_with(prefix)))
        .filter_map(|o| Some((o["symbol"].as_str()?.to_string(), format!("#{}", id_of(&o["orderId"])))))
        .collect()
}

/// Signed coins: the side named, else the amount's own sign.
pub fn parse_positions(d: &Value) -> Vec<VenuePosition> {
    d.as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let amt = num(&p["positionAmt"]);
            if amt == 0.0 {
                return None;
            }
            let qty = match p["positionSide"].as_str() {
                Some("SHORT") => -amt.abs(),
                Some("LONG") => amt.abs(),
                _ => amt,
            };
            Some(VenuePosition {
                symbol: p["symbol"].as_str()?.to_string(),
                qty,
                entry_px: num(&p["avgPrice"]),
                mark_px: num(&p["markPrice"]),
                liq_px: num(&p["liquidationPrice"]),
                upnl: num(&p["unrealizedProfit"]),
            })
        })
        .collect()
}

pub fn parse_coins(d: &Value, spots: &HashMap<String, Spot>) -> Vec<VenuePosition> {
    d["balances"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|b| {
            let sym = format!("{}-USDT", b["asset"].as_str()?);
            let qty = num(&b["free"]) + num(&b["locked"]);
            (qty > 0.0 && spots.contains_key(&sym)).then(|| VenuePosition {
                symbol: format!("{SPOT_PREFIX}{sym}"),
                qty,
                ..VenuePosition::default()
            })
        })
        .collect()
}

/// apiPermissions, a bare object: 1 spot, 2 read, 3 perpetuals, 4 transfer,
/// 5 withdraw; the IP list empty = any address. No expiry is told.
pub fn parse_perms(d: &Value) -> Result<Perms> {
    let Some(p) = d["permissions"].as_array() else { bail!("bingx key permissions: {d}") };
    let has = |n: f64| p.iter().any(|x| num(x) == n);
    let ip_bound = d["ipAddresses"].as_array().is_some_and(|a| a.iter().any(|x| x.as_str().is_some_and(|s| !s.is_empty())));
    Ok(Perms { trade: has(3.0), spot: has(1.0), withdraw: has(5.0), ip_bound, expires_ms: 0 })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_sign_the_sorted_query() {
        let q = signed_query(&[("symbol", "BTC-USDT".into()), ("recvWindow", "0".into())], 1696751141337);
        assert_eq!(q, "recvWindow=0&symbol=BTC-USDT&timestamp=1696751141337");
        // The docs' example, signed with their placeholder secret.
        assert_eq!(sign("SECRET_KEY", &q), "fe041f159118c90ac13eab4d32f9e2d75b80ca6fe17ca8acd290aba864753ce2");
    }

    #[test]
    fn instruments_parse() {
        let d: Value = serde_json::from_str(
            r#"{"code":0,"data":[{"symbol":"BTC-USDT","size":"0.0001","quantityPrecision":4,"pricePrecision":1,"tradeMinQuantity":0.0001,"tradeMinUSDT":2,"currency":"USDT","status":1,"apiStateOpen":"true","apiStateClose":"true"},
                {"symbol":"NCSKMSFT2USD-USDT","quantityPrecision":2,"pricePrecision":2,"tradeMinQuantity":0.01,"tradeMinUSDT":2,"currency":"USDT","status":25,"apiStateOpen":"true"},
                {"symbol":"OFF-USDT","quantityPrecision":0,"pricePrecision":4,"currency":"USDT","status":0}]}"#,
        )
        .unwrap();
        let c = parse_contracts(&d);
        assert_eq!(c.len(), 2);
        assert_eq!(c["BTC-USDT"], Contract { rules: Rules { step: 0.0001, min_qty: 0.0001, min_notional: 2.0, tick: 0.1 }, open: true });
        assert!(!c["NCSKMSFT2USD-USDT"].open, "a paused contract only closes");

        let s: Value = serde_json::from_str(
            r#"{"code":0,"data":{"symbols":[{"symbol":"FTT-USDT","minNotional":1,"status":1,"tickSize":0.0001,"stepSize":0.001,"apiStateSell":true,"apiStateBuy":true},
                {"symbol":"NOBUY-USDT","minNotional":1,"status":1,"tickSize":0.01,"stepSize":1,"apiStateSell":true,"apiStateBuy":false},
                {"symbol":"FTT-USDC","minNotional":1,"status":1,"tickSize":0.0001,"stepSize":0.001}]}}"#,
        )
        .unwrap();
        let s = parse_spots(&s);
        assert_eq!(s.len(), 1);
        assert_eq!(
            s["FTT-USDT"],
            Spot { base: "FTT".into(), rules: Rules { step: 0.001, min_qty: 0.001, min_notional: 1.0, tick: 0.0001 } }
        );
    }

    #[test]
    fn orders_parse_in_both_spellings() {
        // The docs' create answer: final, nothing traded, the id past 2^53.
        let d: Value = serde_json::from_str(
            r#"{"orderId":1800000000000000001,"orderID":"1800000000000000001","symbol":"OPENEDEN-USDT","status":"CANCELLED","avgPrice":"0.00000","executedQty":"0.00"}"#,
        )
        .unwrap();
        let o = parse_swap_order(&d).unwrap();
        assert_eq!((o.status, o.filled, o.venue_order_id.as_str()), (Some(Status::Cancelled), 0.0, "1800000000000000001"));
        // A query: the number kept whole, the fee charged (negative).
        let d: Value = serde_json::from_str(
            r#"{"orderId":1800000000000000512,"status":"PARTIALLYFILLED","executedQty":"0.0030","avgPrice":"90000.0","cumQuote":"270","commission":"-0.135"}"#,
        )
        .unwrap();
        let o = parse_swap_order(&d).unwrap();
        assert_eq!((o.status, o.venue_order_id.as_str()), (Some(Status::Partial), "1800000000000000512"));
        assert!((o.filled - 0.003).abs() < 1e-12 && (o.avg_px - 90000.0).abs() < 1e-9 && (o.fee - 0.135).abs() < 1e-12);
        assert!(parse_swap_order(&serde_json::from_str(r#"{"status":"NEW","executedQty":"0"}"#).unwrap()).is_none());
        assert_eq!(
            parse_swap_order(&serde_json::from_str(r#"{"status":"FAILED","executedQty":"0"}"#).unwrap()).unwrap().status,
            Some(Status::Rejected)
        );

        // A spot buy: the fee comes out of the coins bought.
        let d: Value = serde_json::from_str(
            r#"{"symbol":"SUI-USDT","orderId":1800000000000000512,"executedQty":"5","cummulativeQuoteQty":"17.3235","status":"FILLED","fee":"-0.005","feeAsset":"SUI"}"#,
        )
        .unwrap();
        let o = parse_spot_order(&d, "SUI").unwrap();
        assert_eq!(o.status, Some(Status::Filled));
        assert!((o.filled - 4.995).abs() < 1e-12 && (o.avg_px - 3.4647).abs() < 1e-9 && (o.fee - 0.005 * 3.4647).abs() < 1e-12);
        let d: Value = serde_json::from_str(
            r#"{"orderId":7,"executedQty":"2","cummulativeQuoteQty":"20","status":"CANCELED","fee":"-0.02","feeAsset":"USDT"}"#,
        )
        .unwrap();
        let o = parse_spot_order(&d, "X").unwrap();
        assert_eq!((o.status, o.fee), (Some(Status::Partial), 0.02));
        assert!(parse_spot_order(&serde_json::from_str(r#"{"status":"PENDING","executedQty":"0"}"#).unwrap(), "X").is_none());
    }

    #[test]
    fn positions_stops_and_perms_parse() {
        let d: Value = serde_json::from_str(
            r#"[{"symbol":"FLOAT-USDT","positionAmt":"27000","positionSide":"SHORT","avgPrice":"0.001479","markPrice":"0.001473","liquidationPrice":0,"unrealizedProfit":"-0.1667"},
                {"symbol":"BTC-USDT","positionAmt":"-0.002","positionSide":"BOTH","avgPrice":"90000"},
                {"symbol":"ETH-USDT","positionAmt":"0","positionSide":"BOTH"}]"#,
        )
        .unwrap();
        let p = parse_positions(&d);
        assert_eq!(p.len(), 2);
        assert_eq!((p[0].qty, p[1].qty), (-27000.0, -0.002));

        let o: Value = serde_json::from_str(
            r#"[{"symbol":"BTC-USDT","orderId":1800000000000000001,"type":"STOP_MARKET","reduceOnly":true,"clientOrderId":"old6763x1u"},
                {"symbol":"BTC-USDT","orderId":2,"type":"TAKE_PROFIT_MARKET","reduceOnly":true,"clientOrderId":""},
                {"symbol":"BTC-USDT","orderId":3,"type":"STOP_MARKET","reduceOnly":true,"clientOrderId":"someone-else"},
                {"symbol":"BTC-USDT","orderId":4,"type":"LIMIT","reduceOnly":true,"clientOrderId":"old1"}]"#,
        )
        .unwrap();
        assert_eq!(
            parse_stops(&o, "old"),
            vec![("BTC-USDT".to_string(), "#1800000000000000001".to_string()), ("BTC-USDT".to_string(), "#2".to_string())]
        );

        let k =
            parse_perms(&serde_json::from_str(r#"{"apiKey":"","permissions":[1,2,3],"ipAddresses":["192.0.2.1"],"note":"x"}"#).unwrap())
                .unwrap();
        assert_eq!(k, Perms { trade: true, spot: true, withdraw: false, ip_bound: true, expires_ms: 0 });
        let k = parse_perms(&serde_json::from_str(r#"{"permissions":[2,3,5],"ipAddresses":[]}"#).unwrap()).unwrap();
        assert!(k.trade && !k.spot && k.withdraw && !k.ip_bound);
        assert!(parse_perms(&serde_json::from_str("{}").unwrap()).is_err(), "an empty answer is no answer");
    }
}
