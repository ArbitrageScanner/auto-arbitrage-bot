//! The link against a fake server whose clock runs an hour ahead of this
//! machine: the bot must take the server's deadlines on the server's clock,
//! resend unacknowledged events after a reconnect, and back off when the
//! server says another bot took the key.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use autoarb_bot::bot::Bot;
use autoarb_bot::journal::Journal;
use autoarb_bot::link::Link;
use autoarb_bot::state::Store;
use autoarb_bot::venue::sim::Sim;
use autoarb_bot::venue::{Rules, Venue, now_ms};
use autoarb_proto::*;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

const AHEAD: i64 = 3_600_000;

fn server_now() -> i64 {
    now_ms() + AHEAD
}

fn bot(dir: &std::path::Path) -> Arc<Bot> {
    let r = Rules { step: 0.1, min_qty: 0.1, min_notional: 0.0, tick: 0.0001 };
    let a = Sim::new("okx");
    let b = Sim::new("bybit");
    a.list("ZETA-USDT-SWAP", r, 0.2500, 0.2510, 1e9);
    b.list("ZETAUSDT", r, 0.2560, 0.2570, 1e9);
    let mut m = HashMap::new();
    m.insert("okx".to_string(), Arc::new(Venue::Sim(a)));
    m.insert("bybit".to_string(), Arc::new(Venue::Sim(b)));
    let limits = Limits {
        max_leg_usdt: 1000.0,
        max_total_usdt: 3000.0,
        max_positions: 3,
        max_leverage: 5.0,
        daily_loss_usdt: 0.0,
        exchanges: vec!["okx".into(), "bybit".into()],
    };
    Bot::new(Arc::new(m), limits, Store::new(dir), Journal::open(dir, Box::new(|_| {})).unwrap()).unwrap()
}

fn open_cmd(plan: u64, deadline_ms: i64) -> Command {
    let leg = |ex: &str, sym: &str, side, limit| Leg {
        exchange: ex.into(),
        symbol: sym.into(),
        side,
        qty: 100.0,
        limit,
        stop: None,
        leverage: None,
    };
    Command::Open(Open {
        plan,
        pos: plan,
        deadline_ms,
        mode: OpenMode::Sequential,
        legs: [leg("okx", "ZETA-USDT-SWAP", Side::Buy, 0.2515), leg("bybit", "ZETAUSDT", Side::Sell, 0.2555)],
        first: 0,
        hedge_gap_pct: None,
        hedge_window_ms: 100,
        retry_every_ms: 20,
        strategy: String::new(),
    })
}

type Ws = tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>;

async fn send(ws: &mut Ws, c: &Command) {
    ws.send(Message::text(serde_json::to_string(c).unwrap())).await.unwrap();
}

/// Reads events until `want` matches one; answers pings on the way.
async fn until(ws: &mut Ws, want: impl Fn(&Envelope) -> bool) -> Envelope {
    loop {
        let m = tokio::time::timeout(Duration::from_secs(5), ws.next()).await.expect("bot silent").unwrap().unwrap();
        let Message::Text(t) = m else { continue };
        let e: Envelope = serde_json::from_str(&t).unwrap();
        if let Event::Ping { bot_ms } = e.event {
            send(ws, &Command::Pong { bot_ms, server_ms: server_now() }).await;
        }
        if want(&e) {
            return e;
        }
    }
}

#[tokio::test]
async fn the_link_runs_on_the_servers_clock_and_resends_after_a_reconnect() {
    let dir = std::env::temp_dir().join(format!("autoarb-link-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let bot = bot(&dir);
    bot.tick().await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/autoarb/ws", listener.local_addr().unwrap());
    let link = Link { url, api_key: "arb_test".into(), exchanges: vec![], tls: None };
    let task = tokio::spawn(link.run(bot.clone()));

    // Session 1.
    let (tcp, _) = listener.accept().await.unwrap();
    let mut ws = tokio_tungstenite::accept_hdr_async(tcp, |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
        assert_eq!(req.headers()["X-API-KEY"], "arb_test");
        Ok(resp)
    })
    .await
    .unwrap();
    let hello = until(&mut ws, |e| matches!(e.event, Event::Hello(_))).await;
    let Event::Hello(h) = hello.event else { unreachable!() };
    assert_eq!(h.proto, VERSION);
    assert_eq!(h.journal.len(), 24);
    send(&mut ws, &Command::Welcome(Welcome { server_ms: server_now(), resume_from: 0, account: "t".into() })).await;
    // The first ping comes at once; its pong syncs the clock.
    until(&mut ws, |e| matches!(e.event, Event::Ping { .. })).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(bot.ready());
    assert!((bot.clocks().server_offset_ms - AHEAD).abs() < 200, "{:?}", bot.clocks());

    // A deadline one second ahead on the server's clock is an hour ahead
    // of this machine's: the bot must still take it…
    send(&mut ws, &open_cmd(1, server_now() + 1000)).await;
    let done = until(&mut ws, |e| matches!(&e.event, Event::Done(d) if d.plan == 1)).await;
    let Event::Done(d) = &done.event else { unreachable!() };
    assert_eq!(d.outcome, Outcome::Opened);
    // …and events are stamped on the server's clock.
    assert!((done.ts_ms - server_now()).abs() < 1000, "{} vs {}", done.ts_ms, server_now());
    // A deadline already past on the server's clock (still far in this
    // machine's future) is refused.
    send(&mut ws, &open_cmd(2, server_now() - 1)).await;
    let r = until(&mut ws, |e| matches!(&e.event, Event::Rejected { plan: 2, .. })).await;
    assert!(matches!(r.event, Event::Rejected { reason: Reject::Expired, .. }));
    // Ack only up to the open's accepted event; drop the link.
    let acked = 1;
    send(&mut ws, &Command::Ack { seq: acked }).await;
    let last = r.seq;
    drop(ws);

    // Session 2: the server says it has seq 1; everything after comes again.
    let (tcp, _) = listener.accept().await.unwrap();
    let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
    until(&mut ws, |e| matches!(e.event, Event::Hello(_))).await;
    send(&mut ws, &Command::Welcome(Welcome { server_ms: server_now(), resume_from: acked, account: "t".into() })).await;
    let first = until(&mut ws, |e| e.seq > 0).await;
    assert_eq!(first.seq, acked + 1, "resent from right after the server's last");
    until(&mut ws, |e| e.seq == last).await;

    // The server hands the key to another bot.
    ws.close(Some(CloseFrame { code: CloseCode::from(CLOSE_REPLACED), reason: "replaced".into() })).await.unwrap();
    for _ in 0..100 {
        if std::fs::read_to_string(dir.join("journal/events.jsonl")).unwrap().contains("link_refused") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let log = std::fs::read_to_string(dir.join("journal/events.jsonl")).unwrap();
    assert!(log.contains("another bot connected with this API key; next try in 60 s"), "{log}");
    task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A CA and a certificate it signed for localhost: (CA PEM, leaf DER, leaf key DER).
fn test_ca() -> (String, Vec<u8>, Vec<u8>) {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    let ca_key = KeyPair::generate().unwrap();
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = p.self_signed(&ca_key).unwrap();
    let key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["localhost".to_string()]).unwrap().signed_by(&key, &ca, &ca_key).unwrap();
    (ca.pem(), leaf.der().to_vec(), key.serialize_der())
}

#[tokio::test]
async fn over_tls_the_bot_trusts_only_the_servers_own_ca() {
    use tokio_rustls::rustls;
    let dir = std::env::temp_dir().join(format!("autoarb-link-tls-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let bot = bot(&dir);
    let (ca, leaf, key) = test_ca();
    let (other_ca, _, _) = test_ca();
    std::fs::write(dir.join("ca.pem"), &ca).unwrap();
    std::fs::write(dir.join("other.pem"), &other_ca).unwrap();
    let server = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![leaf.into()], rustls::pki_types::PrivateKeyDer::Pkcs8(key.into()))
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));

    // A bot that trusts another CA does not get through the handshake.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("wss://localhost:{}/v1/autoarb/ws", listener.local_addr().unwrap().port());
    let tls = Some(autoarb_bot::link::tls_trusting(&dir.join("other.pem")).unwrap());
    let task = tokio::spawn(Link { url: url.clone(), api_key: "arb_test".into(), exchanges: vec![], tls }.run(bot.clone()));
    let (tcp, _) = listener.accept().await.unwrap();
    assert!(acceptor.accept(tcp).await.is_err(), "a stranger's certificate was taken");
    task.abort();

    // With the server's CA it connects and says hello, the key inside TLS.
    let tls = Some(autoarb_bot::link::tls_trusting(&dir.join("ca.pem")).unwrap());
    let task = tokio::spawn(Link { url, api_key: "arb_test".into(), exchanges: vec![], tls }.run(bot.clone()));
    let (tcp, _) = listener.accept().await.unwrap();
    let tls = acceptor.accept(tcp).await.unwrap();
    let mut ws = tokio_tungstenite::accept_hdr_async(tls, |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
        assert_eq!(req.headers()["X-API-KEY"], "arb_test");
        Ok(resp)
    })
    .await
    .unwrap();
    let m = tokio::time::timeout(Duration::from_secs(5), ws.next()).await.expect("bot silent").unwrap().unwrap();
    let Message::Text(t) = m else { panic!("{m:?}") };
    let e: Envelope = serde_json::from_str(&t).unwrap();
    assert!(matches!(e.event, Event::Hello(_)), "{e:?}");
    task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_ca_file_without_certificates_is_refused() {
    let dir = std::env::temp_dir().join(format!("autoarb-test-ca-empty-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("empty.pem"), "not a certificate\n").unwrap();
    assert!(autoarb_bot::link::tls_trusting(&dir.join("empty.pem")).is_err());
    assert!(autoarb_bot::link::tls_trusting(&dir.join("missing.pem")).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}
