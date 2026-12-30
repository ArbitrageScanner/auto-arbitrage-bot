//! Exchange accounts over their private APIs: lot rules, IOC/market orders
//! that return their final state, reduce-only brackets, positions, balance
//! and the key's permissions, the private order stream, spot and perpetuals.
//! A "spot:SYM" symbol is the venue's spot market; its holdings are reported
//! as positions of that symbol.
//!
//! Self-contained: the bot's only exchange code, with no other dependency
//! on the server's code.

pub mod bingx;
pub mod bybit;
pub mod gate;
pub mod kucoin;
pub mod mexc;
pub mod okx;
pub mod stream;

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

/// Prefix of spot symbols (`spot:BTCUSDT`); other symbols are perpetuals.
pub const SPOT_PREFIX: &str = "spot:";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn sign(self) -> f64 {
        match self {
            Side::Buy => 1.0,
            Side::Sell => -1.0,
        }
    }

    pub fn opposite(self) -> Side {
        match self {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        }
    }
}

/// The final state of an order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    /// The whole quantity traded.
    Filled,
    /// Part traded, the rest was cancelled (IOC).
    Partial,
    /// Nothing traded (IOC found no price inside the limit).
    Cancelled,
    /// The venue refused the order.
    Rejected,
}

/// Where the adapters report trouble they recover from by themselves (a
/// dropped order stream): the caller's logger.
pub trait Log: Send + Sync {
    fn warn(&self, msg: &str, err: &str);
}

/// A [`Log`] that prints to stderr.
pub struct Stderr;

impl Log for Stderr {
    fn warn(&self, msg: &str, err: &str) {
        eprintln!("WARN {msg}: {err}");
    }
}

/// What a spot fee in a third coin (a venue's discount token) is booked as:
/// this fraction of the order.
const SPOT_FEE: f64 = 0.001;

/// The venue's name of a spot leg's symbol ("spot:XUSDT" → "XUSDT"); None
/// for a contract.
pub fn spot_symbol(symbol: &str) -> Option<&str> {
    symbol.strip_prefix(SPOT_PREFIX)
}

/// A spot bid as a price: a market without bids (or an answer without
/// one) has none, which must not value coins at 0.
pub fn positive_bid(bid: f64, symbol: &str) -> Result<f64> {
    if bid.is_finite() && bid > 0.0 { Ok(bid) } else { bail!("{symbol}: no bid") }
}

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

/// Lot rules of a symbol in base units (contracts already multiplied out).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Rules {
    pub step: f64,
    pub min_qty: f64,
    /// Quote; 0 = none.
    pub min_notional: f64,
    pub tick: f64,
}

impl Rules {
    /// `q` down to a multiple of the step.
    pub fn floor(&self, q: f64) -> f64 {
        if self.step > 0.0 { (q / self.step + 1e-9).floor() * self.step } else { q }
    }

    /// Whether `q` at `px` may be sent as an opening order.
    pub fn tradable(&self, q: f64, px: f64) -> bool {
        q > 0.0 && q + 1e-12 >= self.min_qty && (self.min_notional <= 0.0 || px <= 0.0 || q * px + 1e-9 >= self.min_notional)
    }
}

/// `x` rounded to a multiple of `step` (down, or up with `up`), printed
/// without float noise.
pub fn fmt_step(x: f64, step: f64, up: bool) -> String {
    if step <= 0.0 {
        return format!("{x}");
    }
    let n = x / step;
    let n = if up { (n - 1e-9).ceil() } else { (n + 1e-9).floor() };
    format!("{:.*}", step_decimals(step), n * step)
}

fn step_decimals(step: f64) -> usize {
    let s = format!("{step}");
    if let Some((_, e)) = s.split_once("e-") {
        return e.parse().unwrap_or(10);
    }
    s.split_once('.').map_or(0, |(_, d)| d.trim_end_matches('0').len())
}

/// An order as the venue gets it.
#[derive(Clone, Debug, PartialEq)]
pub struct OrderSpec {
    /// Our id on the venue; also the key for looking it up.
    pub client_id: String,
    pub symbol: String,
    pub side: Side,
    /// Base units, already on the lot.
    pub qty: f64,
    /// IOC limit; None = market.
    pub limit: Option<f64>,
    pub reduce_only: bool,
}

/// An order's final state.
#[derive(Clone, Debug, PartialEq)]
pub struct Done {
    /// None: the venue did not tell (it may have traded).
    pub status: Option<Status>,
    pub filled: f64,
    pub avg_px: f64,
    /// Quote, positive = paid.
    pub fee: f64,
    pub venue_order_id: String,
    pub error: String,
}

impl Done {
    pub fn rejected(error: impl Into<String>) -> Done {
        Done { status: Some(Status::Rejected), filled: 0.0, avg_px: 0.0, fee: 0.0, venue_order_id: String::new(), error: error.into() }
    }

    pub fn unknown(order_id: String) -> Done {
        Done {
            status: None,
            filled: 0.0,
            avg_px: 0.0,
            fee: 0.0,
            venue_order_id: order_id,
            error: "the venue did not report a final state".into(),
        }
    }

    /// A spot order's fee by coin. A buy's is kept in the coin bought: what
    /// arrived is less than what traded, and the fee is booked at the
    /// order's own price.
    fn with_spot_fees<'a>(mut self, base: &str, fees: impl Iterator<Item = (&'a str, f64)>) -> Done {
        let (filled, px) = (self.filled, self.avg_px);
        self.fee = 0.0;
        for (coin, fee) in fees {
            if coin == base {
                self.filled -= fee;
                self.fee += fee * px;
            } else if coin == "USDT" {
                self.fee += fee;
            } else if fee != 0.0 {
                self.fee += filled * px * SPOT_FEE;
            }
        }
        self
    }
}

/// A reduce-only market order at either of two mark prices: both legs of a
/// hedge carry one at the same distance, so a move that fires one fires
/// the other too and no leg is left alone.
#[derive(Clone, Debug, PartialEq)]
pub struct Bracket {
    /// Ids derive from it; letters and digits.
    pub client_id: String,
    pub symbol: String,
    /// The closing side: sell for a long leg, buy for a short one.
    pub side: Side,
    pub qty: f64,
    pub up: f64,
    pub down: f64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct VenuePosition {
    pub symbol: String,
    /// Signed base units.
    pub qty: f64,
    pub entry_px: f64,
    pub mark_px: f64,
    pub liq_px: f64,
    pub upnl: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Balance {
    pub wallet: f64,
    pub equity: f64,
    pub available: f64,
    pub upnl: f64,
    /// Free USDT of a separate spot wallet (KuCoin, MEXC, Gate, BingX): what
    /// a spot buy can pay. None on a unified account (Bybit, OKX).
    pub spot_free: Option<f64>,
}

/// What the API key may do.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Perms {
    pub trade: bool,
    pub spot: bool,
    pub withdraw: bool,
    pub ip_bound: bool,
    /// 0 = never.
    pub expires_ms: i64,
}

/// One exchange account.
pub enum Venue {
    Bybit(bybit::Bybit),
    Okx(okx::Okx),
    Kucoin(kucoin::Kucoin),
    Mexc(mexc::Mexc),
    Gate(gate::Gate),
    Bingx(bingx::Bingx),
}

macro_rules! each {
    ($self:ident, $v:ident => $e:expr) => {
        match $self {
            Venue::Bybit($v) => $e,
            Venue::Okx($v) => $e,
            Venue::Kucoin($v) => $e,
            Venue::Mexc($v) => $e,
            Venue::Gate($v) => $e,
            Venue::Bingx($v) => $e,
        }
    };
}

/// Taker fees at the base level, (spot, perpetual), as fractions; None for
/// a venue without an adapter here. What the strategies price an exchange's
/// trades at, at least.
pub fn taker_fees(exchange: &str) -> Option<(f64, f64)> {
    Some(match exchange {
        "kucoin" => (kucoin::SPOT_TAKER, kucoin::PERP_TAKER),
        "mexc" => (mexc::SPOT_TAKER, mexc::PERP_TAKER),
        "gate" => (gate::SPOT_TAKER, gate::PERP_TAKER),
        "bingx" => (bingx::SPOT_TAKER, bingx::PERP_TAKER),
        _ => return None,
    })
}

impl Venue {
    /// The exchange's name, as the screener spells it.
    pub fn name(&self) -> &'static str {
        match self {
            Venue::Bybit(_) => "bybit",
            Venue::Okx(_) => "okx",
            Venue::Kucoin(_) => "kucoin",
            Venue::Mexc(_) => "mexc",
            Venue::Gate(_) => "gate",
            Venue::Bingx(_) => "bingx",
        }
    }

    /// The taker fee of one market (fraction); 0 = not known here.
    pub fn taker(&self, symbol: &str) -> f64 {
        match self {
            Venue::Bybit(_) | Venue::Okx(_) => 0.0,
            Venue::Kucoin(v) => v.taker(symbol),
            Venue::Mexc(v) => v.taker(symbol),
            Venue::Gate(v) => v.taker(symbol),
            Venue::Bingx(v) => v.taker(symbol),
        }
    }

    /// Whether a buy's fee comes out of the coins bought (less arrives than
    /// traded): spot, except where the venue takes it in USDT (KuCoin).
    pub fn coin_fee(&self, symbol: &str) -> bool {
        spot_symbol(symbol).is_some() && !matches!(self, Venue::Kucoin(_))
    }

    pub fn rules(&self, symbol: &str) -> Option<Rules> {
        each!(self, v => v.rules(symbol))
    }

    /// The contracts (no spot markets).
    pub fn symbols(&self) -> Vec<String> {
        each!(self, v => v.symbols())
    }

    /// Reloads the lot rules (new listings).
    pub async fn refresh(&self) -> Result<()> {
        each!(self, v => v.refresh().await)
    }

    /// Measures the venue clock again; returns venue − local (ms).
    pub async fn sync(&self) -> Result<i64> {
        each!(self, v => v.sync_clock().await)
    }

    /// The last measured venue − local clock (ms).
    pub fn skew(&self) -> i64 {
        each!(self, v => v.skew())
    }

    /// Sets the symbol's leverage once per run (spot has none).
    pub async fn prepare(&self, symbol: &str, leverage: f64) -> Result<()> {
        if spot_symbol(symbol).is_some() {
            return Ok(());
        }
        each!(self, v => v.prepare(symbol, leverage).await)
    }

    /// Sends the order and waits for its final state. Never fails: errors
    /// come back as a rejected (nothing left us) or unknown (it may have
    /// left) state.
    pub async fn place(&self, o: &OrderSpec) -> Done {
        each!(self, v => v.place(o).await)
    }

    /// The final state of an order sent earlier; None = live still, or the
    /// venue does not know it.
    pub async fn find(&self, symbol: &str, client_id: &str) -> Result<Option<Done>> {
        each!(self, v => v.find(symbol, client_id).await)
    }

    pub async fn place_bracket(&self, b: &Bracket) -> Result<()> {
        each!(self, v => v.place_bracket(b).await)
    }

    pub async fn cancel_bracket(&self, symbol: &str, client_id: &str) -> Result<()> {
        each!(self, v => v.cancel_bracket(symbol, client_id).await)
    }

    /// Open brackets whose id starts with `prefix`: (symbol, client id).
    pub async fn brackets(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        each!(self, v => v.brackets(prefix).await)
    }

    /// Open contracts and, on an account that trades spot, the coins held.
    pub async fn positions(&self) -> Result<Vec<VenuePosition>> {
        each!(self, v => v.positions().await)
    }

    pub async fn balance(&self) -> Result<Balance> {
        each!(self, v => v.balance().await)
    }

    /// The best bid of a spot market ("spot:…"): what coins held there
    /// sell for. The balance counts only USDT, so this values the rest.
    pub async fn spot_bid(&self, symbol: &str) -> Result<f64> {
        each!(self, v => v.spot_bid(symbol).await)
    }

    pub async fn perms(&self) -> Result<Perms> {
        each!(self, v => v.perms().await)
    }

    /// Keeps the private order stream up; never returns.
    pub async fn run_stream(&self, log: &dyn Log) {
        each!(self, v => v.run_stream(log).await)
    }
}

/// A number the venue sent as a string or as a number; 0 when neither.
pub fn num(v: &serde_json::Value) -> f64 {
    v.as_str().and_then(|s| s.trim().parse::<f64>().ok()).or_else(|| v.as_f64()).unwrap_or(0.0)
}

/// Query-string encoding of one value (RFC 3986 unreserved kept).
/// GET, the answer read as JSON.
pub async fn get_json(http: &reqwest::Client, url: &str) -> Result<serde_json::Value> {
    let resp = http.get(url).send().await.with_context(|| url.to_string())?;
    let status = resp.status();
    let text = resp.text().await.context("read body")?;
    serde_json::from_str(&text).with_context(|| format!("{url}: HTTP {status}: {}", text.chars().take(200).collect::<String>()))
}

pub fn percent(s: &str) -> String {
    s.bytes()
        .map(|b| if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") })
        .collect()
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn hmac_sha256(secret: &str, payload: &str) -> Vec<u8> {
    let k = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
    ring::hmac::sign(&k, payload.as_bytes()).as_ref().to_vec()
}

pub fn base64(b: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(b)
}

/// What sending an order once brought back.
pub struct Created {
    /// The venue's id; empty when it did not say.
    pub order_id: String,
    /// The final state, when the answer already carries it (an IOC that
    /// ended within the request).
    pub done: Option<Done>,
}

/// How a venue's errors read: the order is already there (an earlier
/// attempt landed); a retry with the same client id is safe (the venue
/// refused it, or refuses a client id twice); the order may have left and
/// is looked up, never sent again.
pub struct Errors {
    pub duplicate: fn(&str) -> bool,
    pub retryable: fn(&str) -> bool,
    pub unknown: fn(&str) -> bool,
}

/// Sends an order and waits for its final state: pushed by the stream
/// (`pushed`), carried by the answer, or read back by the client id. Never
/// fails: errors come back as a rejected (nothing left us) or unknown (it
/// may have left) state. The same course as OKX's and Bybit's.
pub async fn place_and_read<C, CF, F, FF>(
    pushed: tokio::sync::oneshot::Receiver<Done>,
    stream_up: bool,
    errors: Errors,
    create: C,
    find: F,
) -> Done
where
    C: Fn() -> CF,
    CF: Future<Output = Result<Created>>,
    F: Fn() -> FF,
    FF: Future<Output = Result<Option<Done>>>,
{
    let read = async {
        let mut order_id = String::new();
        for attempt in 0..4u64 {
            match create().await {
                Ok(c) => {
                    if let Some(d) = c.done {
                        return d;
                    }
                    order_id = c.order_id;
                    break;
                }
                Err(e) => {
                    let msg = format!("{e:#}");
                    if (errors.duplicate)(&msg) {
                        break;
                    }
                    if (errors.unknown)(&msg) && !(errors.retryable)(&msg) {
                        break;
                    }
                    if !(errors.retryable)(&msg) || attempt == 3 {
                        // A network error may still have placed it.
                        if transient(&msg) || (errors.unknown)(&msg) {
                            break;
                        }
                        return Done::rejected(msg);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(150 * (attempt + 1))).await;
                    if let Ok(Some(d)) = find().await {
                        return d;
                    }
                }
            }
        }
        // IOC and market orders end within moments; the stream tells first.
        let mut wait = std::time::Duration::from_millis(if stream_up { 400 } else { 60 });
        for _ in 0..40 {
            tokio::time::sleep(wait).await;
            wait = (wait * 3 / 2).min(std::time::Duration::from_millis(1000));
            if let Ok(Some(mut d)) = find().await {
                if d.venue_order_id.is_empty() {
                    d.venue_order_id = order_id.clone();
                }
                return d;
            }
        }
        Done::unknown(order_id)
    };
    tokio::select! {
        biased;
        Ok(d) = pushed => d,
        d = read => d,
    }
}

/// The client ids orders were sent again under. A venue that refuses a
/// limit past its price band (instead of moving it there, as OKX and Bybit
/// do when told to) gets the order again inside the band, under a new id:
/// these venues never take an id twice. Lookups by the first id go to the
/// last one.
#[derive(Default)]
pub struct Aliases(std::sync::Mutex<std::collections::HashMap<String, String>>);

impl Aliases {
    pub fn set(&self, id: &str, alias: &str) {
        if let Ok(mut m) = self.0.lock() {
            if m.len() > 10_000 {
                m.clear();
            }
            m.insert(id.to_string(), alias.to_string());
        }
    }

    /// The id the order last went out under.
    pub fn get(&self, id: &str) -> String {
        self.0.lock().ok().and_then(|m| m.get(id).cloned()).unwrap_or_else(|| id.to_string())
    }
}

/// How many times a limit refused for its price band is sent again.
pub const BAND_RETRIES: usize = 2;

/// The id of the `n`-th resend (1, 2, …) of an order refused for its price.
pub fn resend_id(client_id: &str, n: usize) -> String {
    format!("{client_id}r{n}")
}

/// A limit brought inside the venue's band [lo, hi] (a buy no higher than
/// `hi`, a sell no lower than `lo`), a little inside the edge and on the
/// tick; None when it is not past the edge (nothing to move).
pub fn into_band(side: Side, limit: f64, lo: f64, hi: f64, tick: f64) -> Option<f64> {
    // Edges are exclusive on some venues; a tenth of a basis point in.
    const IN: f64 = 1e-4;
    let px = match side {
        Side::Buy if hi > 0.0 && limit >= hi => hi * (1.0 - IN),
        Side::Sell if lo > 0.0 && limit <= lo => lo * (1.0 + IN),
        _ => return None,
    };
    let px = fmt_step(px, tick, side == Side::Sell).parse::<f64>().ok()?;
    (px > 0.0 && px != limit).then_some(px)
}

/// Where a refused limit goes when the venue does not publish its band:
/// halfway from the limit to the last trade (still on the order's side of
/// it), on the tick.
pub fn halfway(side: Side, limit: f64, last: f64, tick: f64) -> Option<f64> {
    if last <= 0.0 {
        return None;
    }
    let px = fmt_step((limit + last) / 2.0, tick, side == Side::Sell).parse::<f64>().ok()?;
    let inward = match side {
        Side::Buy => px < limit && px >= last,
        Side::Sell => px > limit && px <= last,
    };
    inward.then_some(px)
}

/// Requests to one endpoint kept at least `gap` apart: venues that block an
/// endpoint for minutes once it is asked too often (BingX: 300 s).
pub struct Pace {
    gap: std::time::Duration,
    next: tokio::sync::Mutex<tokio::time::Instant>,
}

impl Pace {
    pub fn new(gap: std::time::Duration) -> Pace {
        Pace { gap, next: tokio::sync::Mutex::new(tokio::time::Instant::now()) }
    }

    pub async fn wait(&self) {
        let mut next = self.next.lock().await;
        let now = tokio::time::Instant::now();
        if *next > now {
            tokio::time::sleep_until(*next).await;
        }
        *next = (*next).max(now) + self.gap;
    }
}

/// "2025-12-01T10:20:30Z" (optional fraction) → unix ms; None if unreadable.
pub fn parse_iso_ms(s: &str) -> Option<i64> {
    let s = s.trim().trim_end_matches('Z');
    let (date, time) = s.split_once('T')?;
    let mut d = date.split('-').map(|x| x.parse::<i64>());
    let (y, m, day) = (d.next()?.ok()?, d.next()?.ok()?, d.next()?.ok()?);
    let (hms, frac) = time.split_once('.').unwrap_or((time, ""));
    let mut t = hms.split(':').map(|x| x.parse::<i64>());
    let (h, mi, sec) = (t.next()?.ok()?, t.next()?.ok()?, t.next()?.ok()?);
    let ms = if frac.is_empty() { 0 } else { format!("{:0<3}", &frac[..frac.len().min(3)]).parse::<i64>().ok()? };
    // Days from civil (H. Hinnant).
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400_000 + h * 3_600_000 + mi * 60_000 + sec * 1000 + ms)
}

/// Whether an error message from a venue looks like a rate limit or a
/// transient failure that a retry with the same client id may fix.
pub fn transient(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    ["too many", "rate limit", "timed out", "timeout", "connect", "error sending", "read body"].iter().any(|x| m.contains(x))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_round_and_print_cleanly() {
        assert_eq!(fmt_step(57_142.857, 100.0, false), "57100");
        assert_eq!(fmt_step(0.0123456, 0.001, false), "0.012");
        assert_eq!(fmt_step(0.0035004, 0.000001, true), "0.003501");
        assert_eq!(fmt_step(3.0, 0.1, false), "3.0");
        assert_eq!(fmt_step(0.00000123456, 1e-8, false), "0.00000123");
    }

    #[test]
    fn a_limit_past_the_band_is_moved_just_inside_it() {
        // A buy over the top comes down under it, on the tick (down).
        assert_eq!(into_band(Side::Buy, 1.20, 0.9, 1.10, 0.001), Some(1.099));
        // A sell under the bottom comes up over it, on the tick (up).
        assert_eq!(into_band(Side::Sell, 0.80, 0.90, 1.1, 0.001), Some(0.901));
        // Inside already, or no band known: nothing to move.
        assert_eq!(into_band(Side::Buy, 1.05, 0.9, 1.10, 0.001), None);
        assert_eq!(into_band(Side::Sell, 0.80, 0.0, 1.1, 0.001), None);
        // Halfway to the last trade, never past it.
        assert_eq!(halfway(Side::Sell, 0.97, 1.0, 0.001), Some(0.985));
        assert_eq!(halfway(Side::Buy, 1.03, 1.0, 0.01), Some(1.01));
        assert_eq!(halfway(Side::Buy, 1.0, 1.0, 0.01), None);
        assert_eq!(resend_id("mt1x2", 1), "mt1x2r1");
    }

    #[test]
    fn iso_times_parse() {
        assert_eq!(parse_iso_ms("2020-12-08T09:08:57.715Z"), Some(1_607_418_537_715));
        assert_eq!(parse_iso_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_iso_ms("2024-02-29T12:00:00.1Z"), Some(1_709_208_000_100));
        assert_eq!(parse_iso_ms("garbage"), None);
    }
}
