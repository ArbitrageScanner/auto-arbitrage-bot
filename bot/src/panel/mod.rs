//! The bot's local panel: settings, keys, limits, what the bot holds and
//! does, pause / resume / close all. Served by the bot itself on
//! config.toml's panel.listen (127.0.0.1:8787); from another computer
//! through an SSH tunnel, never open on the network.
//!
//! Protection, besides listening on loopback only:
//! - a password (the vault's, keys.rs); the first setup also wants the
//!   code from the bot's log, so a page alone cannot claim a fresh bot;
//! - failed logins slow down: after five, a wait that doubles up to 15 min;
//! - sessions: a random token in an HttpOnly, SameSite=Strict cookie,
//!   30 min idle, 12 h at most;
//! - only Host names of this machine (DNS rebinding), and every request
//!   that changes something carries X-Autoarb (other sites' pages cannot
//!   send it without a CORS preflight, which is never allowed);
//! - a strict Content-Security-Policy, no framing, no caching of /api;
//! - keys go in and never come out: the panel sees their first characters.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::time::Instant;

use crate::app::{self, App, Phase};
use crate::config::{self, EXCHANGES, Exchange};
use crate::keys::{self, KeyPair, Vault};
use crate::{clock, control, exchanges};

const IDLE: Duration = Duration::from_secs(30 * 60);
const MAX_AGE: Duration = Duration::from_secs(12 * 3600);
const COOKIE: &str = "autoarb_session";
/// The header every changing request carries.
pub const CSRF_HEADER: &str = "x-autoarb";

struct Session {
    created: Instant,
    seen: Instant,
}

#[derive(Default)]
struct Throttle {
    fails: u32,
    until: Option<Instant>,
}

impl Throttle {
    fn wait(&self) -> Option<Duration> {
        self.until.and_then(|u| u.checked_duration_since(Instant::now()))
    }

    fn failed(&mut self) {
        self.fails += 1;
        if self.fails >= 5 {
            let secs = (30u64 << (self.fails - 5).min(5)).min(15 * 60);
            self.until = Some(Instant::now() + Duration::from_secs(secs));
        }
    }

    fn passed(&mut self) {
        *self = Throttle::default();
    }
}

pub struct Panel {
    app: Arc<App>,
    sessions: Mutex<HashMap<String, Session>>,
    throttle: Mutex<Throttle>,
    /// Host header values taken (host:port).
    hosts: Vec<String>,
}

pub async fn bind(listen: &str) -> Result<TcpListener> {
    let addr: SocketAddr = listen.parse().with_context(|| format!("panel.listen {listen:?}: host:port"))?;
    if !addr.ip().is_loopback() {
        eprintln!(
            "WARNING: the panel listens on {addr}, not on this machine only. Anyone who reaches it can try the password; prefer 127.0.0.1 and an SSH tunnel"
        );
    }
    TcpListener::bind(addr).await.with_context(|| format!("panel: listen on {addr}"))
}

fn hosts(listen: &str) -> Vec<String> {
    let port = listen.rsplit(':').next().unwrap_or("8787");
    let mut h: Vec<String> = ["127.0.0.1", "localhost", "[::1]"].iter().map(|n| format!("{n}:{port}")).collect();
    if let Ok(a) = listen.parse::<SocketAddr>()
        && !a.ip().is_unspecified()
    {
        h.push(a.to_string());
    }
    h
}

pub async fn serve(app: Arc<App>, listener: TcpListener) -> Result<()> {
    let listen = listener.local_addr().map(|a| a.to_string()).unwrap_or_else(|_| app.cfg.panel.listen.clone());
    let panel = Arc::new(Panel { hosts: hosts(&listen), app, sessions: Mutex::default(), throttle: Mutex::default() });
    axum::serve(listener, router(panel)).await.context("panel")
}

pub fn router(panel: Arc<Panel>) -> Router {
    Router::new()
        .route("/", get(|| async { asset("text/html; charset=utf-8", include_str!("assets/index.html")) }))
        .route("/app.js", get(|| async { asset("text/javascript; charset=utf-8", include_str!("assets/app.js")) }))
        .route("/app.css", get(|| async { asset("text/css; charset=utf-8", include_str!("assets/app.css")) }))
        .route("/logos/{name}", get(logo))
        .route(
            "/Inter.woff2",
            get(|| async {
                let font: &'static [u8] = include_bytes!("assets/Inter.woff2");
                ([(header::CONTENT_TYPE, "font/woff2"), (header::CACHE_CONTROL, "max-age=604800")], font).into_response()
            }),
        )
        .route("/api/state", get(state))
        .route("/api/setup", post(setup))
        .route("/api/login", post(login))
        .route("/api/logout", post(logout))
        .route("/api/overview", get(overview))
        .route("/api/settings", get(get_settings).put(put_settings))
        .route("/api/keys/{name}", put(put_key).delete(delete_key))
        .route("/api/check/{name}", post(check_key))
        .route("/api/apply", post(apply))
        .route("/api/control", post(control_cmd))
        .route("/api/password", post(password))
        .route("/api/mode", post(mode))
        .layer(middleware::from_fn_with_state(panel.clone(), guard))
        .with_state(panel)
}

fn asset(ctype: &'static str, body: &'static str) -> Response {
    ([(header::CONTENT_TYPE, ctype)], body).into_response()
}

async fn logo(Path(name): Path<String>) -> Response {
    let png: &'static [u8] = match name.as_str() {
        "bybit.png" => include_bytes!("assets/logos/bybit.png"),
        "okx.png" => include_bytes!("assets/logos/okx.png"),
        "kucoin.png" => include_bytes!("assets/logos/kucoin.png"),
        "mexc.png" => include_bytes!("assets/logos/mexc.png"),
        "gate.png" => include_bytes!("assets/logos/gate.png"),
        "bingx.png" => include_bytes!("assets/logos/bingx.png"),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    // Some of the exchanges' logos are JPEGs.
    let ctype = if png.starts_with(&[0xff, 0xd8]) { "image/jpeg" } else { "image/png" };
    ([(header::CONTENT_TYPE, ctype), (header::CACHE_CONTROL, "max-age=86400")], png).into_response()
}

/// Host and CSRF checks, the security headers.
async fn guard(State(p): State<Arc<Panel>>, req: Request, next: Next) -> Response {
    let host = req.headers().get(header::HOST).and_then(|h| h.to_str().ok()).unwrap_or("");
    if !p.hosts.iter().any(|h| h.eq_ignore_ascii_case(host)) {
        return (StatusCode::MISDIRECTED_REQUEST, "open the panel as http://127.0.0.1:<port>/").into_response();
    }
    let changes = !matches!(*req.method(), Method::GET | Method::HEAD);
    if changes && req.headers().get(CSRF_HEADER).is_none() {
        return err(StatusCode::FORBIDDEN, "csrf", "request without the panel's header");
    }
    if changes
        && let Some(o) = req.headers().get(header::ORIGIN).and_then(|h| h.to_str().ok())
        && !p.hosts.iter().any(|h| o.eq_ignore_ascii_case(&format!("http://{h}")))
    {
        return err(StatusCode::FORBIDDEN, "csrf", "another site's request");
    }
    let api = req.uri().path().starts_with("/api/");
    let mut r = next.run(req).await;
    let h = r.headers_mut();
    let set = |h: &mut HeaderMap, k: &'static str, v: &'static str| {
        h.insert(k, HeaderValue::from_static(v));
    };
    set(
        h,
        "content-security-policy",
        "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; font-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
    );
    set(h, "x-frame-options", "DENY");
    set(h, "x-content-type-options", "nosniff");
    set(h, "referrer-policy", "no-referrer");
    set(h, "cross-origin-opener-policy", "same-origin");
    set(h, "cross-origin-resource-policy", "same-origin");
    if api {
        set(h, "cache-control", "no-store");
    }
    r
}

fn err(status: StatusCode, code: &str, msg: &str) -> Response {
    (status, axum::Json(json!({ "error": code, "message": msg }))).into_response()
}

fn ok(v: Value) -> Response {
    axum::Json(v).into_response()
}

fn token() -> String {
    let mut b = [0u8; 32];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut b).expect("rng");
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn cookie_token(h: &HeaderMap) -> Option<String> {
    h.get_all(header::COOKIE).iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(';')).find_map(|kv| {
        let (k, v) = kv.trim().split_once('=')?;
        (k == COOKIE).then(|| v.to_string())
    })
}

impl Panel {
    fn authed(&self, h: &HeaderMap) -> bool {
        let Some(t) = cookie_token(h) else { return false };
        let mut s = self.sessions.lock().unwrap();
        let now = Instant::now();
        s.retain(|_, x| now.duration_since(x.seen) < IDLE && now.duration_since(x.created) < MAX_AGE);
        match s.get_mut(&t) {
            Some(x) => {
                x.seen = now;
                true
            }
            None => false,
        }
    }

    fn open_session(&self, mut r: Response) -> Response {
        let t = token();
        let now = Instant::now();
        self.sessions.lock().unwrap().insert(t.clone(), Session { created: now, seen: now });
        let c = format!("{COOKIE}={t}; HttpOnly; SameSite=Strict; Path=/; Max-Age={}", MAX_AGE.as_secs());
        r.headers_mut().insert(header::SET_COOKIE, HeaderValue::from_str(&c).expect("cookie"));
        r
    }

    /// Refuses while failed attempts make us wait.
    fn throttled(&self) -> Option<Response> {
        let w = self.throttle.lock().unwrap().wait()?;
        let mut r = err(StatusCode::TOO_MANY_REQUESTS, "throttled", &format!("too many wrong attempts: wait {} s", w.as_secs() + 1));
        r.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from(w.as_secs() + 1));
        Some(r)
    }
}

macro_rules! authed {
    ($p:expr, $h:expr) => {
        if !$p.authed(&$h) {
            return err(StatusCode::UNAUTHORIZED, "login", "log in");
        }
    };
}

/// Runs Argon2 work off the async threads.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.expect("blocking task")
}

async fn state(State(p): State<Arc<Panel>>, h: HeaderMap) -> Response {
    let master = keys::master().ok().flatten().is_some();
    ok(json!({
        "phase": p.app.phase(),
        "authed": p.authed(&h),
        "auto_available": master,
        "version": env!("CARGO_PKG_VERSION"),
        "protocol": autoarb_proto::VERSION,
    }))
}

#[derive(Deserialize)]
struct SetupReq {
    code: String,
    password: String,
    #[serde(default)]
    auto: bool,
}

async fn setup(State(p): State<Arc<Panel>>, axum::Json(r): axum::Json<SetupReq>) -> Response {
    if let Some(t) = p.throttled() {
        return t;
    }
    if p.app.phase() != Phase::Setup || Vault::exists(&p.app.cfg.secrets_path()) {
        return err(StatusCode::CONFLICT, "set_up", "the bot is set up already: log in");
    }
    let code = r.code.trim().to_uppercase().replace(' ', "");
    if !same(code.as_bytes(), p.app.setup_code.as_bytes()) {
        p.throttle.lock().unwrap().failed();
        return err(StatusCode::FORBIDDEN, "code", "wrong setup code: it is in the bot's log");
    }
    let master = match (r.auto, keys::master()) {
        (false, _) => None,
        (true, Ok(Some(m))) => Some(m),
        (true, Ok(None)) => return err(StatusCode::BAD_REQUEST, "no_master", "the auto mode needs AUTOARB_MASTER_FILE (see the guide)"),
        (true, Err(e)) => return err(StatusCode::BAD_REQUEST, "no_master", &format!("{e:#}")),
    };
    let path = p.app.cfg.secrets_path();
    let res = blocking(move || Vault::create(&path, &r.password, master.as_deref().map(|m| m.as_str()))).await;
    match res {
        Ok(v) => {
            p.throttle.lock().unwrap().passed();
            p.app.state.lock().unwrap().vault = Some(v);
            p.app.wake.notify_one();
            p.open_session(ok(json!({ "ok": true })))
        }
        Err(e) => err(StatusCode::BAD_REQUEST, "password", &format!("{e:#}")),
    }
}

#[derive(Deserialize)]
struct PasswordReq {
    password: String,
}

async fn login(State(p): State<Arc<Panel>>, axum::Json(r): axum::Json<PasswordReq>) -> Response {
    if let Some(t) = p.throttled() {
        return t;
    }
    let path = p.app.cfg.secrets_path();
    if !Vault::exists(&path) {
        return err(StatusCode::CONFLICT, "setup", "set the bot up first");
    }
    let app = p.app.clone();
    let good = blocking(move || -> Result<bool> {
        let mut s = app.state.lock().unwrap();
        if let Some(v) = &s.vault {
            return Ok(v.check_password(&r.password));
        }
        // Locked: the password opens the keys too.
        match Vault::unlock(&path, "password", &r.password)? {
            Ok(v) => {
                s.vault = Some(v);
                s.error = String::new();
                Ok(true)
            }
            Err(_) => Ok(false),
        }
    })
    .await;
    match good {
        Ok(true) => {
            p.throttle.lock().unwrap().passed();
            p.app.wake.notify_one();
            p.open_session(ok(json!({ "ok": true })))
        }
        Ok(false) => {
            p.throttle.lock().unwrap().failed();
            err(StatusCode::UNAUTHORIZED, "password", "wrong password")
        }
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, "vault", &format!("{e:#}")),
    }
}

async fn logout(State(p): State<Arc<Panel>>, h: HeaderMap) -> Response {
    if let Some(t) = cookie_token(&h) {
        p.sessions.lock().unwrap().remove(&t);
    }
    let mut r = ok(json!({ "ok": true }));
    r.headers_mut().insert(header::SET_COOKIE, HeaderValue::from_static("autoarb_session=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0"));
    r
}

async fn overview(State(p): State<Arc<Panel>>, h: HeaderMap) -> Response {
    authed!(p, h);
    let pending = p.app.pending();
    let s = p.app.state.lock().unwrap();
    let missing = s.vault.as_ref().map(|v| app::missing(&s.settings, v.secrets())).unwrap_or_default();
    let (snapshot, link, running) = match &s.bot {
        Some(b) => {
            let snap = b.journal.latest_snapshot().map(|e| json!({ "ts_ms": e.ts_ms, "data": e.event }));
            let link = json!({
                "up": b.link_up.load(std::sync::atomic::Ordering::Relaxed),
                "account": *b.link_account.lock().unwrap(),
                "offset_ms": clock::offset(),
                "rtt_ms": clock::rtt(),
            });
            (snap, link, b.running())
        }
        None => (None, json!({ "up": false }), 0),
    };
    let events: Vec<Value> = p.app.recent.lock().unwrap().iter().rev().take(150).map(|e| json!(e)).collect();
    ok(json!({
        "phase": s.phase,
        "error": s.error,
        "warnings": s.warnings,
        "missing": missing,
        "pending": pending,
        "auto": s.vault.as_ref().map(|v| v.auto()),
        "server_url": s.settings.server_url,
        "exchanges": s.settings.exchanges(),
        "states": s.exchanges,
        "link": link,
        "running_plans": running,
        "snapshot": snapshot,
        "events": events,
        "now_ms": crate::venue::now_ms(),
    }))
}

async fn get_settings(State(p): State<Arc<Panel>>, h: HeaderMap) -> Response {
    authed!(p, h);
    let s = p.app.state.lock().unwrap();
    let keys = s.vault.as_ref().map(|v| {
        let sec = v.secrets();
        let ex: serde_json::Map<String, Value> = sec.exchanges.iter().map(|(k, x)| (k.clone(), json!(x.hint()))).collect();
        json!({ "api_key": !sec.api_key.is_empty(), "exchanges": ex })
    });
    ok(json!({
        "settings": {
            "server_url": s.settings.server_url,
            "limits": s.settings.limits,
            "exchanges": s.settings.exchanges(),
        },
        "keys": keys,
        "auto": s.vault.as_ref().map(|v| v.auto()),
        "auto_available": keys::master().ok().flatten().is_some(),
        "all_exchanges": EXCHANGES,
        "passphrase": EXCHANGES.iter().filter(|x| config::has_passphrase(x)).collect::<Vec<_>>(),
        "min_password": keys::MIN_PASSWORD,
    }))
}

#[derive(Deserialize)]
struct SettingsReq {
    server_url: String,
    limits: config::LimitsCfg,
    exchanges: Vec<String>,
}

async fn put_settings(State(p): State<Arc<Panel>>, h: HeaderMap, axum::Json(r): axum::Json<SettingsReq>) -> Response {
    authed!(p, h);
    let mut s = p.app.state.lock().unwrap();
    let mut next = s.settings.clone();
    next.server_url = r.server_url.trim().to_string();
    next.limits = r.limits;
    // Test servers and broker ids stay as the file has them.
    next.exchanges =
        r.exchanges.iter().map(|x| (x.clone(), s.settings.exchanges.get(x).cloned().unwrap_or_else(Exchange::default))).collect();
    match p.app.cfg.save_settings(&next) {
        Ok(()) => {
            s.settings = next;
            drop(s);
            p.app.wake.notify_one();
            ok(json!({ "ok": true }))
        }
        Err(e) => err(StatusCode::BAD_REQUEST, "settings", &format!("{e:#}")),
    }
}

#[derive(Deserialize)]
struct KeyReq {
    key: String,
    #[serde(default)]
    secret: String,
    #[serde(default)]
    passphrase: String,
}

impl KeyReq {
    fn pair(&self, name: &str) -> std::result::Result<KeyPair, &'static str> {
        let (key, secret, passphrase) = (self.key.trim(), self.secret.trim(), self.passphrase.trim());
        if key.is_empty() || secret.is_empty() {
            return Err("key and secret are both needed");
        }
        if config::has_passphrase(name) && passphrase.is_empty() {
            return Err("this exchange's key has a passphrase too");
        }
        Ok(KeyPair { key: key.into(), secret: secret.into(), passphrase: passphrase.into() })
    }
}

async fn put_key(State(p): State<Arc<Panel>>, h: HeaderMap, Path(name): Path<String>, axum::Json(r): axum::Json<KeyReq>) -> Response {
    authed!(p, h);
    let mut s = p.app.state.lock().unwrap();
    let Some(v) = s.vault.as_mut() else { return err(StatusCode::CONFLICT, "locked", "unlock first") };
    let res = if name == "api" {
        let k = r.key.trim().to_string();
        if k.is_empty() {
            return err(StatusCode::BAD_REQUEST, "key", "the API key is empty");
        }
        v.update(|x| x.api_key = k)
    } else if EXCHANGES.contains(&name.as_str()) {
        match r.pair(&name) {
            Ok(pair) => v.update(|x| {
                x.exchanges.insert(name.clone(), pair);
            }),
            Err(m) => return err(StatusCode::BAD_REQUEST, "key", m),
        }
    } else {
        return err(StatusCode::NOT_FOUND, "exchange", "no such exchange");
    };
    drop(s);
    p.app.wake.notify_one();
    match res {
        Ok(()) => ok(json!({ "ok": true })),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, "vault", &format!("{e:#}")),
    }
}

async fn delete_key(State(p): State<Arc<Panel>>, h: HeaderMap, Path(name): Path<String>) -> Response {
    authed!(p, h);
    let mut s = p.app.state.lock().unwrap();
    if s.settings.exchanges.contains_key(&name) {
        return err(StatusCode::CONFLICT, "traded", "stop trading on this exchange first (settings), then remove its key");
    }
    let Some(v) = s.vault.as_mut() else { return err(StatusCode::CONFLICT, "locked", "unlock first") };
    match v.update(|x| {
        x.exchanges.remove(&name);
    }) {
        Ok(()) => ok(json!({ "ok": true })),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, "vault", &format!("{e:#}")),
    }
}

/// Starts the exchange with the given key (or the stored one) and reports
/// what the key may do and what the account holds. Saves nothing.
async fn check_key(State(p): State<Arc<Panel>>, h: HeaderMap, Path(name): Path<String>, body: Option<axum::Json<KeyReq>>) -> Response {
    authed!(p, h);
    if !EXCHANGES.contains(&name.as_str()) {
        return err(StatusCode::NOT_FOUND, "exchange", "no such exchange");
    }
    let (pair, x) = {
        let s = p.app.state.lock().unwrap();
        let x = s.settings.exchanges.get(&name).cloned().unwrap_or_default();
        let given = body.as_ref().filter(|b| !b.key.trim().is_empty()).map(|b| b.pair(&name));
        let pair = match given {
            Some(Ok(k)) => k,
            Some(Err(m)) => return err(StatusCode::BAD_REQUEST, "key", m),
            None => match s.vault.as_ref().and_then(|v| v.secrets().exchanges.get(&name).cloned()) {
                Some(k) => k,
                None => return err(StatusCode::BAD_REQUEST, "key", "no key stored for this exchange"),
            },
        };
        (pair, x)
    };
    let c = tokio::time::timeout(Duration::from_secs(30), exchanges::try_key(&name, &x, &pair)).await;
    match c {
        Ok(c) => ok(json!(c)),
        Err(_) => err(StatusCode::GATEWAY_TIMEOUT, "timeout", "the exchange did not answer in 30 s"),
    }
}

async fn apply(State(p): State<Arc<Panel>>, h: HeaderMap) -> Response {
    authed!(p, h);
    match p.app.request_apply() {
        Ok(()) => ok(json!({ "ok": true })),
        Err(e) => err(StatusCode::CONFLICT, "busy", &format!("{e:#}")),
    }
}

#[derive(Deserialize)]
struct ControlReq {
    cmd: String,
}

async fn control_cmd(State(p): State<Arc<Panel>>, h: HeaderMap, axum::Json(r): axum::Json<ControlReq>) -> Response {
    authed!(p, h);
    if !matches!(r.cmd.as_str(), "pause" | "resume" | "close-all") {
        return err(StatusCode::BAD_REQUEST, "cmd", "pause, resume or close-all");
    }
    let bot = p.app.state.lock().unwrap().bot.clone();
    let Some(bot) = bot else { return err(StatusCode::CONFLICT, "not_running", "the bot is not trading now") };
    let text = control::run(&bot, &r.cmd).await;
    ok(json!({ "ok": true, "text": text }))
}

#[derive(Deserialize)]
struct NewPasswordReq {
    current: String,
    new: String,
}

async fn password(State(p): State<Arc<Panel>>, h: HeaderMap, axum::Json(r): axum::Json<NewPasswordReq>) -> Response {
    authed!(p, h);
    if let Some(t) = p.throttled() {
        return t;
    }
    let app = p.app.clone();
    let res = blocking(move || -> std::result::Result<(), (StatusCode, String)> {
        let mut s = app.state.lock().unwrap();
        let v = s.vault.as_mut().ok_or((StatusCode::CONFLICT, "unlock first".to_string()))?;
        if !v.check_password(&r.current) {
            return Err((StatusCode::UNAUTHORIZED, "wrong current password".into()));
        }
        v.set_password(&r.new).map_err(|e| (StatusCode::BAD_REQUEST, format!("{e:#}")))
    })
    .await;
    match res {
        Ok(()) => {
            // Every other session ends with the old password.
            let keep = cookie_token(&h);
            p.sessions.lock().unwrap().retain(|t, _| Some(t) == keep.as_ref());
            ok(json!({ "ok": true }))
        }
        Err((StatusCode::UNAUTHORIZED, m)) => {
            p.throttle.lock().unwrap().failed();
            err(StatusCode::UNAUTHORIZED, "password", &m)
        }
        Err((st, m)) => err(st, "password", &m),
    }
}

#[derive(Deserialize)]
struct ModeReq {
    auto: bool,
    password: String,
}

async fn mode(State(p): State<Arc<Panel>>, h: HeaderMap, axum::Json(r): axum::Json<ModeReq>) -> Response {
    authed!(p, h);
    if let Some(t) = p.throttled() {
        return t;
    }
    let master = match (r.auto, keys::master()) {
        (false, _) => None,
        (true, Ok(Some(m))) => Some(m),
        (true, Ok(None)) => return err(StatusCode::BAD_REQUEST, "no_master", "the auto mode needs AUTOARB_MASTER_FILE (see the guide)"),
        (true, Err(e)) => return err(StatusCode::BAD_REQUEST, "no_master", &format!("{e:#}")),
    };
    let app = p.app.clone();
    let res = blocking(move || -> std::result::Result<(), (StatusCode, String)> {
        let mut s = app.state.lock().unwrap();
        let v = s.vault.as_mut().ok_or((StatusCode::CONFLICT, "unlock first".to_string()))?;
        if !v.check_password(&r.password) {
            return Err((StatusCode::UNAUTHORIZED, "wrong password".into()));
        }
        v.set_master(master.as_deref().map(|m| m.as_str())).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))
    })
    .await;
    match res {
        Ok(()) => ok(json!({ "ok": true })),
        Err((StatusCode::UNAUTHORIZED, m)) => {
            p.throttle.lock().unwrap().failed();
            err(StatusCode::UNAUTHORIZED, "password", &m)
        }
        Err((st, m)) => err(st, "mode", &m),
    }
}

/// Constant-time equality.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}
