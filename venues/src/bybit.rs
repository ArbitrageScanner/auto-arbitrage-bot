//! Bybit V5, USDT perpetuals (category linear) and USDT spot (category
//! spot, no borrowing), unified account, one-way mode (positionIdx 0). Orders are IOC limits or markets; the final state
//! comes over the private stream, or is read back by orderLinkId. Brackets
//! are conditional reduce-only market orders triggered by the mark price.
//!
//! Mainnet `https://api.bybit.com`; Demo Trading `https://api-demo.bybit.com`
//! trades against the real mainnet book.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use ring::hmac;
use serde_json::{Value, json};

use crate::stream::{self, Orders, Sent, Wire};
use crate::{
    Balance, Bracket, Done, Log, OrderSpec, Perms, Rules, SPOT_PREFIX, Side, Status, VenuePosition, fmt_step, now_ms, parse_iso_ms,
    positive_bid, spot_symbol, transient,
};

pub const URL: &str = "https://api.bybit.com";
pub const DEMO_URL: &str = "https://api-demo.bybit.com";
pub const STREAM: &str = "wss://stream.bybit.com/v5/private";
pub const DEMO_STREAM: &str = "wss://stream-demo.bybit.com/v5/private";
/// Order entry; Demo Trading has none.
pub const TRADE: &str = "wss://stream.bybit.com/v5/trade";
const RECV_WINDOW: &str = "5000";

#[derive(Clone, Debug)]
pub struct Config {
    pub url: String,
    pub key: String,
    pub secret: String,
    /// The private WebSocket; empty = none (REST only).
    pub stream: String,
    /// The order-entry WebSocket; empty = orders go over REST.
    pub trade: String,
    /// Trade spot markets too.
    pub spot: bool,
    /// Broker id sent as the Referer of every request; empty = none.
    pub broker: String,
}

/// A spot market against USDT.
#[derive(Clone, Debug, PartialEq)]
pub struct Spot {
    pub base: String,
    pub rules: Rules,
}

pub struct Bybit {
    cfg: Config,
    http: reqwest::Client,
    rules: RwLock<HashMap<String, Rules>>,
    /// By the venue's symbol.
    spots: RwLock<HashMap<String, Spot>>,
    leveraged: Mutex<HashSet<String>>,
    /// Venue clock minus ours (ms).
    skew: AtomicI64,
    orders: Orders,
    wire: Wire,
}

pub fn sign(secret: &str, payload: &str) -> String {
    let k = hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes());
    hmac::sign(&k, payload.as_bytes()).as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// Bybit answers 200 with a retCode; anything but 0 is an error.
fn result(v: Value) -> Result<Value> {
    match v["retCode"].as_i64() {
        Some(0) => Ok(v["result"].clone()),
        Some(code) => bail!("bybit {code}: {}", v["retMsg"].as_str().unwrap_or("")),
        None => bail!("bybit: unexpected answer {v}"),
    }
}

fn num(v: &Value) -> f64 {
    v.as_str().and_then(|s| s.parse::<f64>().ok()).or_else(|| v.as_f64()).unwrap_or(0.0)
}

/// Rate limits and server-side hiccups: retrying with the same orderLinkId is safe.
fn retryable(msg: &str) -> bool {
    transient(msg) || ["bybit 10006", "bybit 10016", "bybit 10002", "bybit 10429"].iter().any(|c| msg.contains(c))
}

impl Bybit {
    /// Reads the lot rules and the venue clock, sets one-way mode.
    pub async fn start(cfg: Config) -> Result<Bybit> {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?;
        let b = Bybit {
            cfg,
            http,
            rules: RwLock::default(),
            spots: RwLock::default(),
            leveraged: Mutex::default(),
            skew: AtomicI64::new(0),
            orders: Orders::default(),
            wire: Wire::default(),
        };
        b.sync_clock().await.context("bybit time")?;
        b.refresh().await.context("bybit instruments")?;
        if let Err(e) = b.post("/v5/position/switch-mode", &json!({"category": "linear", "coin": "USDT", "mode": 0})).await {
            let msg = format!("{e:#}");
            // 110025: already in that mode.
            if !msg.contains("110025") && !msg.to_lowercase().contains("not modified") {
                return Err(e.context("bybit: one-way mode"));
            }
        }
        // A price past the venue's own limit (spot: 0.5 % off the market)
        // is moved to the limit; by default spot orders are refused.
        for category in ["linear", "spot"] {
            if category == "spot" && !b.cfg.spot {
                continue;
            }
            b.post("/v5/account/set-limit-px-action", &json!({"category": category, "modifyEnable": true}))
                .await
                .with_context(|| format!("bybit: {category} price limit behaviour"))?;
        }
        Ok(b)
    }

    /// Measures the venue clock; returns venue − local (ms). Every signed
    /// request carries the local time plus this.
    pub async fn sync_clock(&self) -> Result<i64> {
        let t0 = now_ms();
        let r = self.get_once("/v5/market/time", "", false).await?;
        let t1 = now_ms();
        let venue = num(&r["timeNano"]) / 1e6;
        if venue <= 0.0 {
            bail!("bybit time: {r}");
        }
        let skew = venue as i64 - (t0 + t1) / 2;
        self.skew.store(skew, Ordering::Relaxed);
        Ok(skew)
    }

    pub fn skew(&self) -> i64 {
        self.skew.load(Ordering::Relaxed)
    }

    fn ts(&self) -> String {
        (now_ms() + self.skew.load(Ordering::Relaxed)).to_string()
    }

    /// 10002: our timestamp is outside the venue's window (the clock
    /// drifted): measure it again and retry once.
    async fn get(&self, path: &str, query: &str, signed: bool) -> Result<Value> {
        match self.get_once(path, query, signed).await {
            Err(e) if signed && format!("{e:#}").contains("bybit 10002") => {
                self.sync_clock().await?;
                self.get_once(path, query, signed).await
            }
            r => r,
        }
    }

    async fn post(&self, path: &str, body: &Value) -> Result<Value> {
        match self.post_once(path, body).await {
            Err(e) if format!("{e:#}").contains("bybit 10002") => {
                self.sync_clock().await?;
                self.post_once(path, body).await
            }
            r => r,
        }
    }

    /// Creates an order over the order socket, or over REST while that is
    /// down. An answer that never came is an error like a lost REST one: the
    /// caller looks the order up by its orderLinkId.
    async fn create(&self, body: &Value) -> Result<Value> {
        let id = body["orderLinkId"].as_str().unwrap_or("");
        let mut msg = json!({
            "reqId": id,
            "header": {"X-BAPI-TIMESTAMP": self.ts(), "X-BAPI-RECV-WINDOW": RECV_WINDOW},
            "op": "order.create",
            "args": [body],
        });
        if !self.cfg.broker.is_empty() {
            msg["header"]["Referer"] = json!(self.cfg.broker);
        }
        match self.wire.call(id, &msg, Duration::from_secs(2)).await {
            Sent::Down => self.post("/v5/order/create", body).await,
            Sent::Lost => bail!("bybit order socket: timed out"),
            Sent::Answer(v) => match v["retCode"].as_i64() {
                Some(0) => Ok(v["data"].clone()),
                Some(10002) => {
                    self.sync_clock().await?;
                    self.post("/v5/order/create", body).await
                }
                c => bail!("bybit {}: {}", c.unwrap_or(-1), v["retMsg"].as_str().unwrap_or("")),
            },
        }
    }

    async fn get_once(&self, path: &str, query: &str, signed: bool) -> Result<Value> {
        let url = if query.is_empty() { format!("{}{path}", self.cfg.url) } else { format!("{}{path}?{query}", self.cfg.url) };
        let mut req = self.http.get(url);
        if signed {
            let ts = self.ts();
            let sig = sign(&self.cfg.secret, &format!("{ts}{}{RECV_WINDOW}{query}", self.cfg.key));
            req = req
                .header("X-BAPI-API-KEY", &self.cfg.key)
                .header("X-BAPI-TIMESTAMP", ts)
                .header("X-BAPI-RECV-WINDOW", RECV_WINDOW)
                .header("X-BAPI-SIGN", sig);
            if !self.cfg.broker.is_empty() {
                req = req.header("Referer", &self.cfg.broker);
            }
        }
        let resp = req.send().await.with_context(|| format!("GET {path}"))?;
        let status = resp.status();
        let body = resp.text().await.context("read body")?;
        let v: Value = serde_json::from_str(&body)
            .with_context(|| format!("GET {path}: HTTP {status}: {}", body.chars().take(200).collect::<String>()))?;
        result(v)
    }

    async fn post_once(&self, path: &str, body: &Value) -> Result<Value> {
        let body = body.to_string();
        let ts = self.ts();
        let sig = sign(&self.cfg.secret, &format!("{ts}{}{RECV_WINDOW}{body}", self.cfg.key));
        let mut req = self
            .http
            .post(format!("{}{path}", self.cfg.url))
            .header("Content-Type", "application/json")
            .header("X-BAPI-API-KEY", &self.cfg.key)
            .header("X-BAPI-TIMESTAMP", ts)
            .header("X-BAPI-RECV-WINDOW", RECV_WINDOW)
            .header("X-BAPI-SIGN", sig);
        if !self.cfg.broker.is_empty() {
            req = req.header("Referer", &self.cfg.broker);
        }
        let resp = req.body(body).send().await.with_context(|| format!("POST {path}"))?;
        let status = resp.status();
        let text = resp.text().await.context("read body")?;
        let v: Value = serde_json::from_str(&text)
            .with_context(|| format!("POST {path}: HTTP {status}: {}", text.chars().take(200).collect::<String>()))?;
        result(v)
    }

    pub fn rules(&self, symbol: &str) -> Option<Rules> {
        if let Some(s) = spot_symbol(symbol) {
            return self.spots.read().ok()?.get(s).map(|s| s.rules);
        }
        self.rules.read().ok()?.get(symbol).copied()
    }

    pub fn symbols(&self) -> Vec<String> {
        self.rules.read().map(|r| r.keys().filter(|s| s.ends_with("USDT")).cloned().collect()).unwrap_or_default()
    }

    pub async fn refresh(&self) -> Result<()> {
        let mut out = HashMap::new();
        let mut cursor = String::new();
        loop {
            let q = if cursor.is_empty() {
                "category=linear&limit=1000".to_string()
            } else {
                format!("category=linear&limit=1000&cursor={}", percent(&cursor))
            };
            let r = self.get("/v5/market/instruments-info", &q, false).await?;
            out.extend(parse_rules(&r["list"]));
            cursor = r["nextPageCursor"].as_str().unwrap_or("").to_string();
            if cursor.is_empty() {
                break;
            }
        }
        if out.is_empty() {
            bail!("no instruments");
        }
        if self.cfg.spot {
            // Spot comes in one page.
            let r = self.get("/v5/market/instruments-info", "category=spot", false).await?;
            let s = parse_spots(&r["list"]);
            if s.is_empty() {
                bail!("no spot markets");
            }
            *self.spots.write().unwrap() = s;
        }
        *self.rules.write().unwrap() = out;
        Ok(())
    }

    pub async fn prepare(&self, symbol: &str, lev: f64) -> Result<()> {
        let key = format!("{symbol}:{lev}");
        if self.leveraged.lock().unwrap().contains(&key) {
            return Ok(());
        }
        let l = format!("{lev}");
        let body = json!({"category": "linear", "symbol": symbol, "buyLeverage": l, "sellLeverage": l});
        if let Err(e) = self.post("/v5/position/set-leverage", &body).await {
            // 110043: leverage not modified.
            if !format!("{e:#}").contains("110043") {
                return Err(e.context(format!("bybit leverage {symbol}")));
            }
        }
        self.leveraged.lock().unwrap().insert(key);
        Ok(())
    }

    pub async fn place(&self, o: &OrderSpec) -> Done {
        let Some(r) = self.rules(&o.symbol) else { return Done::rejected(format!("{} is not traded on bybit", o.symbol)) };
        let qty = fmt_step(o.qty, r.step, false);
        if qty.parse::<f64>().unwrap_or(0.0) <= 0.0 {
            return Done::rejected(format!("qty {} below the lot {}", o.qty, r.step));
        }
        let side = if o.side == Side::Buy { "Buy" } else { "Sell" };
        let mut body = match spot_symbol(&o.symbol) {
            // Own money only; market orders in coins too.
            Some(s) => json!({
                "category": "spot",
                "symbol": s,
                "side": side,
                "qty": qty,
                "isLeverage": 0,
                "marketUnit": "baseCoin",
                "orderLinkId": o.client_id,
            }),
            None => json!({
                "category": "linear",
                "symbol": o.symbol,
                "side": side,
                "qty": qty,
                "positionIdx": 0,
                "orderLinkId": o.client_id,
                "reduceOnly": o.reduce_only,
            }),
        };
        match o.limit {
            Some(px) => {
                // Inside our limit: a buy rounds down, a sell up.
                body["orderType"] = json!("Limit");
                body["timeInForce"] = json!("IOC");
                body["price"] = json!(fmt_step(px, r.tick, o.side == Side::Sell));
            }
            None => body["orderType"] = json!("Market"),
        }
        let pushed = self.orders.expect(&o.client_id);
        let mut d = tokio::select! {
            biased;
            Ok(d) = pushed => d,
            d = self.send_and_read(o, &body) => d,
        };
        // Asked only after a spot sell that got nothing: was it the price
        // limit that moved it over the market?
        if d.status == Some(Status::Cancelled)
            && d.filled <= 0.0
            && d.error.is_empty()
            && o.side == Side::Sell
            && let (Some(s), Some(px)) = (spot_symbol(&o.symbol), o.limit)
            && let Ok(v) = self.get("/v5/market/price-limit", &format!("category=spot&symbol={s}"), false).await
            && let Some(why) = under_the_limit(&v, px)
        {
            d.error = why;
        }
        d
    }

    /// Sends the order and reads its state over REST.
    async fn send_and_read(&self, o: &OrderSpec, body: &Value) -> Done {
        let mut order_id = String::new();
        for attempt in 0..4u64 {
            match self.create(body).await {
                Ok(v) => {
                    order_id = v["orderId"].as_str().unwrap_or("").to_string();
                    break;
                }
                Err(e) => {
                    let msg = format!("{e:#}");
                    // 110072, spot 170141: the orderLinkId exists: an
                    // earlier attempt landed.
                    if msg.contains("110072") || msg.contains("170141") {
                        break;
                    }
                    if !retryable(&msg) || attempt == 3 {
                        // A network error may still have placed it.
                        if transient(&msg) {
                            break;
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
        // IOC and market orders end within moments; the stream tells first.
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

    /// The coin of a spot symbol ("spot:XUSDT" → X).
    fn base(&self, symbol: &str) -> Option<String> {
        let s = spot_symbol(symbol)?;
        Some(self.spots.read().ok()?.get(s).map_or_else(|| s.trim_end_matches("USDT").to_string(), |x| x.base.clone()))
    }

    pub async fn find(&self, symbol: &str, client_id: &str) -> Result<Option<Done>> {
        let (category, sym) = spot_symbol(symbol).map_or(("linear", symbol), |s| ("spot", s));
        let base = self.base(symbol);
        let q = format!("category={category}&symbol={sym}&orderLinkId={client_id}");
        for path in ["/v5/order/realtime", "/v5/order/history"] {
            let r = self.get(path, &q, true).await?;
            if let Some(o) = r["list"].as_array().and_then(|l| l.first()) {
                return Ok(parse_order(o, base.as_deref()));
            }
        }
        Ok(None)
    }

    /// Two conditional orders, one per side.
    pub async fn place_bracket(&self, b: &Bracket) -> Result<()> {
        let r = self.rules(&b.symbol).with_context(|| format!("{} is not traded on bybit", b.symbol))?;
        for (up, px) in [(true, b.up), (false, b.down)] {
            let body = json!({
                "category": "linear",
                "symbol": b.symbol,
                "side": if b.side == Side::Buy { "Buy" } else { "Sell" },
                "orderType": "Market",
                "qty": fmt_step(b.qty, r.step, false),
                "positionIdx": 0,
                "triggerPrice": fmt_step(px, r.tick, up),
                // 1: triggers when the price rises to it, 2: falls.
                "triggerDirection": if up { 1 } else { 2 },
                "triggerBy": "MarkPrice",
                "reduceOnly": true,
                "closeOnTrigger": true,
                "orderLinkId": format!("{}{}", b.client_id, if up { "u" } else { "d" }),
            });
            match self.post("/v5/order/create", &body).await {
                Err(e) if !format!("{e:#}").contains("110072") => return Err(e),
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
            let body = json!({"category": "linear", "symbol": symbol, "orderLinkId": id});
            match self.post("/v5/order/cancel", &body).await {
                // 110001: no such active order (fired or gone).
                Err(e) if !format!("{e:#}").contains("110001") => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }

    pub async fn brackets(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        let mut cursor = String::new();
        loop {
            let mut q = "category=linear&settleCoin=USDT&orderFilter=StopOrder&limit=50".to_string();
            if !cursor.is_empty() {
                q.push_str(&format!("&cursor={}", percent(&cursor)));
            }
            let r = self.get("/v5/order/realtime", &q, true).await?;
            let rows = r["list"].as_array().cloned().unwrap_or_default();
            for o in &rows {
                if let (Some(sym), Some(id)) = (o["symbol"].as_str(), o["orderLinkId"].as_str())
                    && id.starts_with(prefix)
                {
                    out.push((sym.to_string(), id.to_string()));
                }
            }
            cursor = r["nextPageCursor"].as_str().unwrap_or("").to_string();
            if cursor.is_empty() || rows.is_empty() {
                return Ok(out);
            }
        }
    }

    pub async fn run_stream(&self, log: &dyn Log) {
        tokio::join!(self.run_orders(log), self.run_trade(log));
    }

    fn login(&self) -> Value {
        let expires = now_ms() + self.skew() + 10_000;
        json!({"op": "auth", "args": [self.cfg.key, expires, sign(&self.cfg.secret, &format!("GET/realtime{expires}"))]})
    }

    /// The socket orders leave over.
    async fn run_trade(&self, log: &dyn Log) {
        if self.cfg.trade.is_empty() {
            return std::future::pending().await;
        }
        loop {
            let p = stream::Proto {
                url: &self.cfg.trade,
                login: self.login(),
                subscribe: None,
                ping: r#"{"op":"ping"}"#.into(),
                logged_in: |v| (v["op"] == "auth").then(|| v["retCode"] == 0),
                on_message: &|_| {},
                wire: Some((&self.wire, "reqId")),
            };
            if let Err(e) = stream::run(p, &self.orders).await {
                log.warn("bybit order socket", &format!("{e:#}"));
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }

    async fn run_orders(&self, log: &dyn Log) {
        if self.cfg.stream.is_empty() {
            return std::future::pending().await;
        }
        loop {
            let on_message = |v: &Value| {
                if v["topic"] != "order" {
                    return;
                }
                for o in v["data"].as_array().into_iter().flatten() {
                    let base = (o["category"] == "spot")
                        .then(|| self.base(&format!("{SPOT_PREFIX}{}", o["symbol"].as_str().unwrap_or(""))))
                        .flatten();
                    if let (Some(id), Some(d)) = (o["orderLinkId"].as_str(), parse_order(o, base.as_deref())) {
                        self.orders.done(id, d);
                    }
                }
            };
            let p = stream::Proto {
                url: &self.cfg.stream,
                login: self.login(),
                subscribe: Some(json!({"op": "subscribe", "args": ["order"]})),
                ping: r#"{"op":"ping"}"#.into(),
                logged_in: |v| (v["op"] == "auth").then(|| v["success"] == true),
                on_message: &on_message,
                wire: None,
            };
            if let Err(e) = stream::run(p, &self.orders).await {
                log.warn("bybit order stream", &format!("{e:#}"));
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }

    pub async fn positions(&self) -> Result<Vec<VenuePosition>> {
        let mut out = Vec::new();
        let mut cursor = String::new();
        loop {
            let mut q = "category=linear&settleCoin=USDT&limit=200".to_string();
            if !cursor.is_empty() {
                q.push_str(&format!("&cursor={}", percent(&cursor)));
            }
            let r = self.get("/v5/position/list", &q, true).await?;
            out.extend(parse_positions(&r["list"]));
            cursor = r["nextPageCursor"].as_str().unwrap_or("").to_string();
            if cursor.is_empty() {
                break;
            }
        }
        if self.cfg.spot {
            let r = self.get("/v5/account/wallet-balance", "accountType=UNIFIED", true).await?;
            out.extend(parse_coins(&r["list"][0]["coin"], &self.spots.read().unwrap()));
        }
        Ok(out)
    }

    /// The best bid of a spot market ("spot:XUSDT"): what the coins held
    /// there sell for.
    pub async fn spot_bid(&self, symbol: &str) -> Result<f64> {
        let id = spot_symbol(symbol).with_context(|| format!("{symbol}: not a spot market"))?;
        let r = self.get("/v5/market/tickers", &format!("category=spot&symbol={id}"), false).await?;
        positive_bid(num(&r["list"][0]["bid1Price"]), symbol)
    }

    pub async fn balance(&self) -> Result<Balance> {
        let r = self.get("/v5/account/wallet-balance", "accountType=UNIFIED", true).await?;
        let acc = &r["list"][0];
        let usdt = acc["coin"].as_array().and_then(|cs| cs.iter().find(|x| x["coin"] == "USDT")).cloned().unwrap_or(Value::Null);
        Ok(Balance {
            wallet: num(&usdt["walletBalance"]),
            equity: num(&usdt["equity"]),
            available: num(&acc["totalAvailableBalance"]),
            upnl: num(&usdt["unrealisedPnl"]),
            spot_free: None,
        })
    }

    pub async fn perms(&self) -> Result<Perms> {
        let r = self.get("/v5/user/query-api", "", true).await?;
        Ok(parse_perms(&r))
    }
}

fn percent(s: &str) -> String {
    s.bytes()
        .map(|b| if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") })
        .collect()
}

/// What to tell a person about a sell at `px` that the venue's lowest sell
/// price forbids; None when it does not.
pub fn under_the_limit(v: &Value, px: f64) -> Option<String> {
    let least = num(&v["sellLmt"]);
    (least > px).then(|| format!("Bybit сейчас не принимает продажу дешевле {least}"))
}

/// instruments-info rows → rules by symbol (trading ones only).
pub fn parse_rules(list: &Value) -> HashMap<String, Rules> {
    let mut out = HashMap::new();
    for i in list.as_array().into_iter().flatten() {
        if i["status"].as_str() != Some("Trading") {
            continue;
        }
        let Some(sym) = i["symbol"].as_str() else { continue };
        out.insert(
            sym.to_string(),
            Rules {
                step: num(&i["lotSizeFilter"]["qtyStep"]),
                min_qty: num(&i["lotSizeFilter"]["minOrderQty"]),
                min_notional: num(&i["lotSizeFilter"]["minNotionalValue"]),
                tick: num(&i["priceFilter"]["tickSize"]),
            },
        );
    }
    out
}

/// instruments-info rows of category spot → USDT markets by symbol.
pub fn parse_spots(list: &Value) -> HashMap<String, Spot> {
    list.as_array()
        .into_iter()
        .flatten()
        .filter(|i| i["status"] == "Trading" && i["quoteCoin"] == "USDT")
        .filter_map(|i| {
            let l = &i["lotSizeFilter"];
            let rules = Rules {
                step: num(&l["basePrecision"]),
                min_qty: num(&l["minOrderQty"]),
                min_notional: num(&l["minOrderAmt"]),
                tick: num(&i["priceFilter"]["tickSize"]),
            };
            Some((i["symbol"].as_str()?.to_string(), Spot { base: i["baseCoin"].as_str()?.to_string(), rules }))
        })
        .collect()
}

/// The wallet's coins that have a spot market, as holdings of it.
pub fn parse_coins(coins: &Value, spots: &HashMap<String, Spot>) -> Vec<VenuePosition> {
    coins
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let qty = num(&c["walletBalance"]);
            let sym = spots.iter().find(|(_, s)| c["coin"] == s.base.as_str())?.0;
            let mark_px = if qty > 0.0 { num(&c["usdValue"]) / qty } else { return None };
            Some(VenuePosition { symbol: format!("{SPOT_PREFIX}{sym}"), qty, mark_px, ..VenuePosition::default() })
        })
        .collect()
}

/// An order row's final state; None while it is still live. `base`: the coin
/// of a spot order.
pub fn parse_order(o: &Value, base: Option<&str>) -> Option<Done> {
    let filled = num(&o["cumExecQty"]);
    let status = match o["orderStatus"].as_str()? {
        "Filled" => Status::Filled,
        "PartiallyFilledCanceled" => Status::Partial,
        "Cancelled" | "Deactivated" if filled > 0.0 => Status::Partial,
        "Cancelled" | "Deactivated" => Status::Cancelled,
        "Rejected" => Status::Rejected,
        _ => return None, // New, PartiallyFilled, Untriggered
    };
    let value = num(&o["cumExecValue"]);
    let d = Done {
        status: Some(status),
        filled,
        avg_px: if filled > 0.0 { value / filled } else { 0.0 },
        fee: num(&o["cumExecFee"]),
        venue_order_id: o["orderId"].as_str().unwrap_or("").to_string(),
        error: if status == Status::Rejected { o["rejectReason"].as_str().unwrap_or("").to_string() } else { String::new() },
    };
    let Some(base) = base else {
        // cumExecFee is being retired for contracts as well.
        return Some(match o["cumFeeDetail"].get("USDT") {
            Some(v) => Done { fee: num(v), ..d },
            None => d,
        });
    };
    // Fees by coin; older rows carry one figure, in the coin received.
    let by_coin: Vec<(&str, f64)> = o["cumFeeDetail"].as_object().into_iter().flatten().map(|(c, v)| (c.as_str(), num(v))).collect();
    if by_coin.is_empty() {
        let coin = if o["side"] == "Buy" { base } else { "USDT" };
        let fee = d.fee;
        return Some(d.with_spot_fees(base, std::iter::once((coin, fee))));
    }
    Some(d.with_spot_fees(base, by_coin.into_iter()))
}

pub fn parse_positions(list: &Value) -> Vec<VenuePosition> {
    list.as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let size = num(&p["size"]);
            if size <= 0.0 {
                return None;
            }
            let sign = if p["side"] == "Sell" { -1.0 } else { 1.0 };
            Some(VenuePosition {
                symbol: p["symbol"].as_str()?.to_string(),
                qty: sign * size,
                entry_px: num(&p["avgPrice"]),
                mark_px: num(&p["markPrice"]),
                liq_px: num(&p["liqPrice"]),
                upnl: num(&p["unrealisedPnl"]),
            })
        })
        .collect()
}

/// query-api → what the key may do.
pub fn parse_perms(r: &Value) -> Perms {
    let has = |group: &str| r["permissions"][group].as_array().is_some_and(|a| !a.is_empty());
    let read_only = r["readOnly"].as_i64() == Some(1);
    let withdraw = r["permissions"]["Wallet"].as_array().is_some_and(|a| a.iter().any(|x| x == "Withdraw"));
    let ips: Vec<&str> = r["ips"].as_array().into_iter().flatten().filter_map(|x| x.as_str()).collect();
    Perms {
        trade: !read_only && (has("ContractTrade") || has("Derivatives")),
        spot: !read_only && has("Spot"),
        withdraw,
        ip_bound: !ips.is_empty() && !ips.contains(&"*"),
        expires_ms: r["expiredAt"].as_str().and_then(parse_iso_ms).unwrap_or(0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_signature_is_hex_hmac_sha256() {
        let s = sign("secret", "1658385579423XXXXXXXXXX5000category=option&symbol=BTC-29JUL22-25000-C");
        assert_eq!(s, "346ec833b10fca76e56518fe6b643e26a949e7193e54e0b9ed9fe5c70a2d58b0");
    }

    #[test]
    fn rules_orders_positions_and_perms_parse() {
        let list: Value = serde_json::from_str(
            r#"[{"symbol":"1000PEPEUSDT","status":"Trading","priceFilter":{"tickSize":"0.0000010"},
                 "lotSizeFilter":{"minOrderQty":"100","qtyStep":"100","minNotionalValue":"5"}},
                {"symbol":"OLDUSDT","status":"Closed","priceFilter":{"tickSize":"0.1"},"lotSizeFilter":{"minOrderQty":"1","qtyStep":"1"}}]"#,
        )
        .unwrap();
        let r = parse_rules(&list);
        assert_eq!(r.len(), 1);
        assert_eq!(r["1000PEPEUSDT"], Rules { step: 100.0, min_qty: 100.0, min_notional: 5.0, tick: 0.000001 });

        let o: Value = serde_json::from_str(
            r#"{"orderId":"x1","orderStatus":"PartiallyFilledCanceled","cumExecQty":"300","cumExecValue":"1.05","cumExecFee":"0.000578"}"#,
        )
        .unwrap();
        let d = parse_order(&o, None).unwrap();
        assert_eq!((d.status, d.filled, d.venue_order_id.as_str()), (Some(Status::Partial), 300.0, "x1"));
        assert!((d.avg_px - 0.0035).abs() < 1e-12);
        assert!(parse_order(&serde_json::from_str(r#"{"orderStatus":"New","cumExecQty":"0"}"#).unwrap(), None).is_none());

        let p: Value = serde_json::from_str(
            r#"[{"symbol":"BTCUSDT","side":"Sell","size":"0.01","avgPrice":"90000","markPrice":"90100","liqPrice":"120000","unrealisedPnl":"-1"},
                {"symbol":"ETHUSDT","side":"","size":"0","avgPrice":"0","markPrice":"3000","liqPrice":"","unrealisedPnl":"0"}]"#,
        )
        .unwrap();
        let p = parse_positions(&p);
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].qty, -0.01);

        let k: Value = serde_json::from_str(
            r#"{"readOnly":0,"ips":["1.2.3.4"],"permissions":{"ContractTrade":["Order","Position"],"Wallet":["AccountTransfer"],"Spot":[]}}"#,
        )
        .unwrap();
        assert_eq!(parse_perms(&k), Perms { trade: true, spot: false, withdraw: false, ip_bound: true, expires_ms: 0 });
        let k: Value =
            serde_json::from_str(r#"{"readOnly":0,"ips":["*"],"expiredAt":"2026-03-01T00:00:00Z","permissions":{"ContractTrade":["Order"],"Wallet":["Withdraw"]}}"#).unwrap();
        let p = parse_perms(&k);
        assert!(p.withdraw && !p.ip_bound);
        assert_eq!(p.expires_ms, parse_iso_ms("2026-03-01T00:00:00Z").unwrap());
    }

    #[test]
    fn a_spot_buy_brings_what_is_left_after_the_fee_in_the_coin() {
        let list: Value = serde_json::from_str(
            r#"[{"symbol":"XUSDT","baseCoin":"X","quoteCoin":"USDT","status":"Trading","priceFilter":{"tickSize":"0.00001"},
                 "lotSizeFilter":{"basePrecision":"0.01","minOrderQty":"0.1","minOrderAmt":"5"}},
                {"symbol":"XUSDC","baseCoin":"X","quoteCoin":"USDC","status":"Trading","priceFilter":{},"lotSizeFilter":{}}]"#,
        )
        .unwrap();
        let s = parse_spots(&list);
        assert_eq!(s.len(), 1);
        assert_eq!(s["XUSDT"].rules, Rules { step: 0.01, min_qty: 0.1, min_notional: 5.0, tick: 0.00001 });

        let row = |v: &str| parse_order(&serde_json::from_str(v).unwrap(), Some("X")).unwrap();
        let buy = r#"{"orderStatus":"Filled","side":"Buy","cumExecQty":"1000","cumExecValue":"50""#;
        for d in [row(&format!(r#"{buy},"cumFeeDetail":{{"X":"1"}},"cumExecFee":"9"}}"#)), row(&format!(r#"{buy},"cumExecFee":"1"}}"#))] {
            assert_eq!((d.filled, d.avg_px), (999.0, 0.05));
            assert!((d.fee - 0.05).abs() < 1e-12, "{d:?}");
        }
        let d =
            row(r#"{"orderStatus":"Filled","side":"Sell","cumExecQty":"999","cumExecValue":"49.95","cumFeeDetail":{"USDT":"0.04995"}}"#);
        assert_eq!((d.filled, d.fee), (999.0, 0.04995));
        // Paid in the venue's discount token: booked at the usual rate.
        let d = row(r#"{"orderStatus":"Filled","side":"Buy","cumExecQty":"1000","cumExecValue":"50","cumFeeDetail":{"MNT":"0.03"}}"#);
        assert!(d.filled == 1000.0 && (d.fee - 0.05).abs() < 1e-12, "{d:?}");

        let w: Value = serde_json::from_str(
            r#"[{"coin":"X","walletBalance":"999","usdValue":"49.95"},{"coin":"USDT","walletBalance":"250"},{"coin":"NOPE","walletBalance":"1"}]"#,
        )
        .unwrap();
        let p = parse_coins(&w, &s);
        assert_eq!((p.len(), p[0].symbol.as_str(), p[0].qty), (1, "spot:XUSDT", 999.0));
        assert!((p[0].mark_px - 0.05).abs() < 1e-12);
    }

    #[test]
    fn a_sell_under_the_venues_lowest_price_is_explained() {
        let v = json!({"symbol": "INITUSDT", "buyLmt": "0.22622", "sellLmt": "0.18465", "ts": "1798458513218"});
        assert!(under_the_limit(&v, 0.17).unwrap().contains("0.18465"));
        assert_eq!(under_the_limit(&v, 0.19), None);
        assert_eq!(under_the_limit(&json!({}), 0.19), None);
    }
}
