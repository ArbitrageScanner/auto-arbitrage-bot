//! The panel over a real socket: setup, login, the guards, settings and
//! keys; the core starts on simulated exchanges.

use std::sync::Arc;
use std::time::Duration;

use autoarb_bot::app::{App, Phase};
use autoarb_bot::config::Config;
use autoarb_bot::panel;
use reqwest::StatusCode;
use serde_json::{Value, json};

struct T {
    app: Arc<App>,
    base: String,
    http: reqwest::Client,
    dir: std::path::PathBuf,
}

impl Drop for T {
    fn drop(&mut self) {
        self.app.stop();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn start(name: &str) -> T {
    let dir = std::env::temp_dir().join(format!("autoarb-panel-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = Config::load(&dir.join("config.toml")).unwrap();
    let app = App::new(cfg).unwrap();
    let l = panel::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", l.local_addr().unwrap().port());
    tokio::spawn(panel::serve(app.clone(), l));
    tokio::spawn({
        let app = app.clone();
        async move { app.supervise().await }
    });
    let http = reqwest::Client::builder().cookie_store(true).build().unwrap();
    T { app, base, http, dir }
}

impl T {
    async fn get(&self, path: &str) -> (StatusCode, Value) {
        let r = self.http.get(format!("{}{path}", self.base)).send().await.unwrap();
        (r.status(), r.json().await.unwrap_or(Value::Null))
    }

    async fn send(&self, method: reqwest::Method, path: &str, body: Value) -> (StatusCode, Value) {
        let r = self.http.request(method, format!("{}{path}", self.base)).header(panel::CSRF_HEADER, "1").json(&body).send().await.unwrap();
        (r.status(), r.json().await.unwrap_or(Value::Null))
    }

    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        self.send(reqwest::Method::POST, path, body).await
    }

    async fn until(&self, phase: Phase) {
        for _ in 0..200 {
            if self.app.phase() == phase {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("phase {:?}, wanted {phase:?}", self.app.phase());
    }

    async fn set_up(&self) {
        self.until(Phase::Setup).await;
        let code = self.app.setup_code.clone();
        let (st, _) = self.post("/api/setup", json!({ "code": code, "password": "a long password" })).await;
        assert_eq!(st, StatusCode::OK);
    }
}

#[tokio::test]
async fn setup_needs_the_code_from_the_log_and_then_logs_in() {
    let t = start("setup").await;
    t.until(Phase::Setup).await;
    assert_eq!(t.get("/api/state").await.1["phase"], "setup");
    assert_eq!(t.get("/api/overview").await.0, StatusCode::UNAUTHORIZED);
    let (st, b) = t.post("/api/setup", json!({ "code": "AAAA-BBBB", "password": "a long password" })).await;
    assert_eq!((st, b["error"].as_str()), (StatusCode::FORBIDDEN, Some("code")));
    let code = t.app.setup_code.clone();
    let (st, _) = t.post("/api/setup", json!({ "code": code, "password": "short" })).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "a short password");
    t.set_up().await;
    // Logged in by the setup; no API key yet, so the core waits.
    t.until(Phase::Stopped).await;
    let (st, o) = t.get("/api/overview").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(o["missing"], json!(["api_key", "exchanges"]));
    assert_eq!(t.post("/api/setup", json!({ "code": code, "password": "another long one" })).await.0, StatusCode::CONFLICT);
}

#[tokio::test]
async fn keys_go_in_and_only_their_first_characters_come_out() {
    let t = start("keys").await;
    t.set_up().await;
    assert_eq!(t.send(reqwest::Method::PUT, "/api/keys/api", json!({ "key": "arb_live_0123456789" })).await.0, StatusCode::OK);
    let (st, b) = t.send(reqwest::Method::PUT, "/api/keys/okx", json!({ "key": "okx-key-123", "secret": "okx-secret-value" })).await;
    assert_eq!((st, b["error"].as_str()), (StatusCode::BAD_REQUEST, Some("key")), "OKX wants a passphrase");
    let pair = json!({ "key": "okx-key-123", "secret": "okx-secret-value", "passphrase": "pp-value" });
    assert_eq!(t.send(reqwest::Method::PUT, "/api/keys/okx", pair).await.0, StatusCode::OK);
    let (_, s) = t.get("/api/settings").await;
    assert_eq!(s["keys"]["api_key"], true);
    assert_eq!(s["keys"]["exchanges"]["okx"], "okx-…");
    let text = s.to_string();
    for secret in ["arb_live_0123456789", "okx-secret-value", "pp-value", "okx-key-123"] {
        assert!(!text.contains(secret), "{secret} came out");
    }
    let raw = std::fs::read_to_string(t.app.cfg.secrets_path()).unwrap();
    assert!(!raw.contains("okx-secret-value") && !raw.contains("arb_live"));

    // Trading on OKX: everything is there now.
    let settings = json!({ "server_url": "wss://example.test/v1/autoarb/ws", "limits": { "max_leg_usdt": 50.0, "max_total_usdt": 500.0, "max_positions": 3, "max_leverage": 3.0, "daily_loss_usdt": 20.0 }, "exchanges": ["okx"] });
    assert_eq!(t.send(reqwest::Method::PUT, "/api/settings", settings.clone()).await.0, StatusCode::OK);
    assert_eq!(t.get("/api/overview").await.1["missing"], json!([]));
    assert_eq!(t.send(reqwest::Method::DELETE, "/api/keys/okx", json!({})).await.0, StatusCode::CONFLICT, "traded");
    let mut bad = settings;
    bad["limits"]["max_total_usdt"] = json!(10.0);
    assert_eq!(t.send(reqwest::Method::PUT, "/api/settings", bad).await.0, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn wrong_passwords_slow_the_login_down_and_a_lock_needs_the_password() {
    let t = start("login").await;
    t.set_up().await;
    t.post("/api/logout", json!({})).await;
    assert_eq!(t.get("/api/overview").await.0, StatusCode::UNAUTHORIZED);
    for _ in 0..5 {
        assert_eq!(t.post("/api/login", json!({ "password": "not the password" })).await.0, StatusCode::UNAUTHORIZED);
    }
    // Five wrong: even the right one waits now.
    assert_eq!(t.post("/api/login", json!({ "password": "a long password" })).await.0, StatusCode::TOO_MANY_REQUESTS);

    // A restart in the manual mode: locked until the password is given.
    let t2 = {
        let cfg = Config::load(&t.dir.join("config.toml")).unwrap();
        let app = App::new(cfg).unwrap();
        let l = panel::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://127.0.0.1:{}", l.local_addr().unwrap().port());
        tokio::spawn(panel::serve(app.clone(), l));
        tokio::spawn({
            let app = app.clone();
            async move { app.supervise().await }
        });
        T { app, base, http: reqwest::Client::builder().cookie_store(true).build().unwrap(), dir: t.dir.join("unused") }
    };
    t2.until(Phase::Locked).await;
    assert_eq!(t2.post("/api/login", json!({ "password": "a long password" })).await.0, StatusCode::OK);
    t2.until(Phase::Stopped).await;
}

#[tokio::test]
async fn foreign_hosts_and_requests_without_the_header_are_refused() {
    let t = start("guards").await;
    t.set_up().await;
    let url = format!("{}/api/state", t.base);
    // DNS rebinding: the right address under another name.
    let r = t.http.get(&url).header("Host", "evil.example:80").send().await.unwrap();
    assert_eq!(r.status(), StatusCode::MISDIRECTED_REQUEST);
    // A form from another site cannot add the header.
    let r = t.http.post(format!("{}/api/control", t.base)).json(&json!({ "cmd": "close-all" })).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::FORBIDDEN);
    let r = t
        .http
        .post(format!("{}/api/control", t.base))
        .header(panel::CSRF_HEADER, "1")
        .header("Origin", "http://evil.example")
        .json(&json!({ "cmd": "close-all" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::FORBIDDEN);
    let r = t.http.get(format!("{}/", t.base)).send().await.unwrap();
    let csp = r.headers()["content-security-policy"].to_str().unwrap().to_string();
    assert!(csp.contains("default-src 'none'") && csp.contains("frame-ancestors 'none'"), "{csp}");
    assert_eq!(r.headers()["x-frame-options"], "DENY");
    // The cookie is not for scripts nor for other sites.
    let r = t.post("/api/logout", json!({})).await;
    assert_eq!(r.0, StatusCode::OK);
    let r = t
        .http
        .post(format!("{}/api/login", t.base))
        .header(panel::CSRF_HEADER, "1")
        .json(&json!({ "password": "a long password" }))
        .send()
        .await
        .unwrap();
    let c = r.headers()["set-cookie"].to_str().unwrap().to_string();
    assert!(c.contains("HttpOnly") && c.contains("SameSite=Strict"), "{c}");
}

/// The whole path a client takes: keys and exchanges in the panel start the
/// core by themselves; changed limits wait for Apply, which restarts the
/// core with them; a start that fails leaves the bot stopped with the
/// reason on the page.
#[tokio::test]
async fn saved_settings_start_the_core_and_apply_restarts_it() {
    use autoarb_bot::app::Starter;
    use autoarb_bot::exchanges::Started;
    use autoarb_bot::venue::Venue;
    use autoarb_bot::venue::sim::Sim;
    use autoarb_proto::{ExchangeState, Perms};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    let t = start("supervise").await;
    let starts: Arc<Mutex<Vec<f64>>> = Arc::default();
    let fail = Arc::new(AtomicBool::new(false));
    let starter: Starter = {
        let (starts, fail) = (starts.clone(), fail.clone());
        Arc::new(move |settings, secrets| {
            let (starts, fail) = (starts.clone(), fail.clone());
            Box::pin(async move {
                assert_eq!(secrets.api_key, "arb_client");
                starts.lock().unwrap().push(settings.limits.max_leg_usdt);
                if fail.load(Ordering::Relaxed) {
                    anyhow::bail!("okx: boom");
                }
                let mut m = std::collections::HashMap::new();
                let mut states = Vec::new();
                for x in settings.exchanges() {
                    m.insert(x.to_string(), Arc::new(Venue::Sim(Sim::new(x))));
                    let perms = Perms { read: true, trade: true, spot: true, ..Perms::default() };
                    states.push(ExchangeState { exchange: x.to_string(), ready: true, error: String::new(), perms });
                }
                Ok(Started { venues: Arc::new(m), states, warnings: vec![], streams: vec![] })
            })
        })
    };
    t.app.set_starter(starter);
    t.set_up().await;
    t.until(Phase::Stopped).await;
    let (_, ov) = t.get("/api/overview").await;
    assert_eq!(ov["missing"], json!(["api_key", "exchanges"]));

    let put = reqwest::Method::PUT;
    let (_, set) = t.get("/api/settings").await;
    let mut limits = set["settings"]["limits"].clone();
    // Nobody listens there: the link keeps retrying, the core runs.
    let settings =
        |limits: &Value| json!({ "server_url": "ws://127.0.0.1:9/v1/autoarb/ws", "limits": limits, "exchanges": ["okx", "bybit"] });
    assert_eq!(t.send(put.clone(), "/api/settings", settings(&limits)).await.0, StatusCode::OK);
    let (_, ov) = t.get("/api/overview").await;
    assert_eq!(ov["missing"], json!(["api_key", "key:bybit", "key:okx"]));
    assert_eq!(t.send(put.clone(), "/api/keys/api", json!({ "key": "arb_client" })).await.0, StatusCode::OK);
    assert_eq!(t.send(put.clone(), "/api/keys/bybit", json!({ "key": "k1", "secret": "s1" })).await.0, StatusCode::OK);
    assert_eq!(t.send(put.clone(), "/api/keys/okx", json!({ "key": "k2", "secret": "s2", "passphrase": "p" })).await.0, StatusCode::OK);
    t.until(Phase::Running).await;
    assert_eq!(starts.lock().unwrap().len(), 1);
    let (_, ov) = t.get("/api/overview").await;
    assert_eq!(ov["pending"], json!(false));
    assert_eq!(ov["states"].as_array().unwrap().len(), 2);

    // New limits are saved but wait for Apply.
    limits["max_leg_usdt"] = json!(123.0);
    assert_eq!(t.send(put.clone(), "/api/settings", settings(&limits)).await.0, StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(starts.lock().unwrap().len(), 1);
    assert_eq!(t.get("/api/overview").await.1["pending"], json!(true));
    assert_eq!(t.post("/api/apply", json!({})).await.0, StatusCode::OK);
    for _ in 0..300 {
        if starts.lock().unwrap().len() == 2 && t.app.phase() == Phase::Running {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(*starts.lock().unwrap(), vec![100.0, 123.0]);
    assert_eq!(t.get("/api/overview").await.1["pending"], json!(false));

    // A failing start: stopped, the reason shown, Apply tries again.
    fail.store(true, Ordering::Relaxed);
    assert_eq!(t.post("/api/apply", json!({})).await.0, StatusCode::OK);
    t.until(Phase::Stopped).await;
    let (_, ov) = t.get("/api/overview").await;
    assert!(ov["error"].as_str().unwrap().contains("boom"), "{ov}");
    fail.store(false, Ordering::Relaxed);
    assert_eq!(t.post("/api/apply", json!({})).await.0, StatusCode::OK);
    t.until(Phase::Running).await;
    assert_eq!(starts.lock().unwrap().len(), 4);
}
