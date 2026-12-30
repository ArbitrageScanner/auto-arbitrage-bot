//! The link to our server: one WebSocket, our API key in the X-API-KEY
//! header of the upgrade request. On connect the bot says Hello (with its
//! journal id and clocks), the server answers Welcome with the last event
//! seq it has for that journal, the bot resends the rest. A ping goes out at
//! once and every 10 s: the first pong fixes the server's clock, and only
//! then are opens taken. Reconnects with backoff forever.
//!
//! The server closes with a reason code when retrying soon is pointless:
//! another bot took over the key, the bot is too old, access was denied.
//! Each is an alert and a longer wait.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use autoarb_proto::{CLOSE_DENIED, CLOSE_REPLACED, CLOSE_UPGRADE, Command, Envelope, Event, ExchangeState, Hello, Level, VERSION};
use futures_util::{SinkExt, StreamExt};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

use crate::bot::Bot;
use crate::clock;

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

pub struct Link {
    pub url: String,
    pub api_key: String,
    pub exchanges: Vec<ExchangeState>,
    /// TLS for wss:// with only these roots (the server's own CA); None =
    /// the public roots.
    pub tls: Option<Arc<rustls::ClientConfig>>,
}

/// A TLS client that trusts only the CA certificates in `pem`.
pub fn tls_trusting(pem: &std::path::Path) -> Result<Arc<rustls::ClientConfig>> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let mut roots = rustls::RootCertStore::empty();
    let mut n = 0;
    for c in CertificateDer::pem_file_iter(pem).with_context(|| format!("read {}", pem.display()))? {
        roots
            .add(c.with_context(|| format!("parse {}", pem.display()))?)
            .with_context(|| format!("{}: not a CA certificate", pem.display()))?;
        n += 1;
    }
    if n == 0 {
        bail!("{}: no certificate", pem.display());
    }
    // ring: the only provider built in (the same as the venues' HTTPS).
    let cfg = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    Ok(Arc::new(cfg))
}

const PING_EVERY: Duration = Duration::from_secs(10);
/// No message from the server for this long: the link is dead.
const SILENCE: Duration = Duration::from_secs(35);
/// Server clock this far from the system clock: tell the client to fix NTP
/// (the bot itself does not care, it never uses the system clock for this).
const SKEW_WARN_MS: i64 = 5_000;

/// Why the server ended the session, when it said.
#[derive(Debug)]
enum Ended {
    Replaced,
    Upgrade(String),
    Denied(String),
}

impl std::fmt::Display for Ended {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Ended::Replaced => write!(f, "another bot connected with this API key"),
            Ended::Upgrade(r) => write!(f, "the server needs a newer bot: {r}"),
            Ended::Denied(r) => write!(f, "access denied: {r}"),
        }
    }
}

impl std::error::Error for Ended {}

async fn connect(
    req: tokio_tungstenite::tungstenite::handshake::client::Request,
    tls: Option<Arc<rustls::ClientConfig>>,
) -> std::result::Result<(Ws, tokio_tungstenite::tungstenite::handshake::client::Response), WsError> {
    match tls {
        Some(c) => tokio_tungstenite::connect_async_tls_with_config(req, None, false, Some(tokio_tungstenite::Connector::Rustls(c))).await,
        None => tokio_tungstenite::connect_async(req).await,
    }
}

fn ended(code: u16, reason: &str) -> Option<Ended> {
    match code {
        CLOSE_REPLACED => Some(Ended::Replaced),
        CLOSE_UPGRADE => Some(Ended::Upgrade(reason.to_string())),
        CLOSE_DENIED => Some(Ended::Denied(reason.to_string())),
        _ => None,
    }
}

impl Link {
    /// Runs forever.
    pub async fn run(self, bot: Arc<Bot>) {
        let mut backoff = Duration::from_secs(1);
        let mut down_since: Option<Instant> = None;
        let mut alerted = false;
        let mut skew_warned = false;
        let mut last_end = String::new();
        loop {
            let started = Instant::now();
            let r = self.session(&bot, &mut down_since, &mut alerted, &mut skew_warned).await;
            if started.elapsed() > Duration::from_secs(60) {
                backoff = Duration::from_secs(1);
            }
            let mut wait = backoff;
            match r {
                Ok(()) => eprintln!("link: closed by the server"),
                Err(e) => match e.downcast_ref::<Ended>() {
                    Some(end) => {
                        wait = match end {
                            Ended::Replaced => Duration::from_secs(60),
                            Ended::Upgrade(_) => Duration::from_secs(600),
                            Ended::Denied(_) => Duration::from_secs(300),
                        };
                        let text = end.to_string();
                        if text != last_end {
                            bot.alert(Level::Critical, "link_refused", format!("{text}; next try in {} s", wait.as_secs()), None);
                            last_end = text;
                        }
                    }
                    None => eprintln!("link: {e:#}"),
                },
            }
            let since = *down_since.get_or_insert_with(Instant::now);
            if !alerted && since.elapsed() > Duration::from_secs(60) {
                alerted = true;
                bot.alert(
                    Level::Critical,
                    "link_down",
                    "no link to the server for a minute: no new trades; open positions keep their stops on the exchanges".into(),
                    None,
                );
            }
            tokio::time::sleep(wait).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }

    async fn session(&self, bot: &Arc<Bot>, down_since: &mut Option<Instant>, alerted: &mut bool, skew_warned: &mut bool) -> Result<()> {
        let mut req = self.url.as_str().into_client_request().context("server url")?;
        req.headers_mut().insert("X-API-KEY", HeaderValue::from_str(&self.api_key).context("api key")?);
        req.headers_mut().insert("User-Agent", HeaderValue::from_static(concat!("autoarb-bot/", env!("CARGO_PKG_VERSION"))));
        let ws = match tokio::time::timeout(Duration::from_secs(15), connect(req, self.tls.clone())).await {
            Err(_) => bail!("connect timeout"),
            Ok(Err(WsError::Http(resp))) => {
                let st = resp.status().as_u16();
                let body =
                    resp.body().as_ref().map(|b| String::from_utf8_lossy(b).chars().take(200).collect::<String>()).unwrap_or_default();
                if st == 401 || st == 402 || st == 403 {
                    return Err(Ended::Denied(format!("HTTP {st} {body}")).into());
                }
                bail!("connect: HTTP {st} {body}");
            }
            Ok(Err(e)) => return Err(e).context("connect"),
            Ok(Ok((ws, _))) => ws,
        };
        let (mut tx, mut rx) = ws.split();

        let hello = Envelope {
            seq: 0,
            ts_ms: clock::stamp(),
            event: Event::Hello(Hello {
                proto: VERSION,
                bot_version: env!("CARGO_PKG_VERSION").into(),
                journal: bot.journal.id().to_string(),
                last_seq: bot.journal.last_seq(),
                exchanges: self.exchanges.clone(),
                limits: bot.limits.clone(),
                clock: bot.clocks(),
            }),
        };
        tx.send(Message::text(serde_json::to_string(&hello)?)).await?;
        let welcome = loop {
            let m = tokio::time::timeout(Duration::from_secs(15), rx.next()).await.context("no welcome")?;
            match m {
                Some(Ok(Message::Text(t))) => match serde_json::from_str::<Command>(&t) {
                    Ok(Command::Welcome(w)) => break w,
                    Ok(other) => bail!("expected welcome, got {other:?}"),
                    Err(e) => bail!("bad welcome {t}: {e}"),
                },
                Some(Ok(Message::Close(f))) => {
                    if let Some(f) = &f
                        && let Some(end) = ended(u16::from(f.code), &f.reason)
                    {
                        return Err(end.into());
                    }
                    bail!("server closed: {f:?}");
                }
                Some(Ok(_)) => continue,
                Some(Err(e)) => return Err(e.into()),
                None => bail!("closed before welcome"),
            }
        };
        clock::welcome(welcome.server_ms);
        if welcome.resume_from > bot.journal.last_seq() {
            // The server has more than we ever wrote: it confused journals.
            // Say so; resending everything we have is still right.
            bot.alert(
                Level::Warn,
                "journal_mismatch",
                format!(
                    "the server has events to {} of journal {}, the bot only to {}",
                    welcome.resume_from,
                    bot.journal.id(),
                    bot.journal.last_seq()
                ),
                None,
            );
        }
        bot.journal.ack(welcome.resume_from.min(bot.journal.last_seq()));
        let resume = welcome.resume_from.min(bot.journal.last_seq());
        eprintln!("link: up as {:?}, server has events to {resume}, {} to resend", welcome.account, bot.journal.after(resume).len());
        if *alerted {
            bot.alert(Level::Info, "link_up", "the link to the server is back".into(), None);
        }
        *down_since = None;
        *alerted = false;
        *bot.link_account.lock().unwrap() = welcome.account.clone();
        bot.link_up.store(true, std::sync::atomic::Ordering::Relaxed);
        let r = self.serve(bot, &mut tx, &mut rx, resume, skew_warned).await;
        bot.link_up.store(false, std::sync::atomic::Ordering::Relaxed);
        r
    }

    async fn serve(
        &self,
        bot: &Arc<Bot>,
        tx: &mut futures_util::stream::SplitSink<Ws, Message>,
        rx: &mut futures_util::stream::SplitStream<Ws>,
        resume: u64,
        skew_warned: &mut bool,
    ) -> Result<()> {
        let mut sent = resume;
        // The first tick fires at once: the clock is measured right away.
        let mut ping = tokio::time::interval(PING_EVERY);
        let mut heard = Instant::now();
        loop {
            // Registered before draining, so an event pushed meanwhile wakes us.
            let changed = bot.journal.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            for e in bot.journal.after(sent) {
                tx.send(Message::text(serde_json::to_string(&e)?)).await?;
                sent = e.seq;
            }
            if let Some(s) = bot.journal.take_snapshot() {
                tx.send(Message::text(serde_json::to_string(&s)?)).await?;
            }
            tokio::select! {
                m = rx.next() => {
                    heard = Instant::now();
                    match m {
                        Some(Ok(Message::Text(t))) => match serde_json::from_str::<Command>(&t) {
                            Ok(Command::Ack { seq }) => bot.journal.ack(seq),
                            Ok(Command::Pong { bot_ms, server_ms }) => {
                                clock::pong(bot_ms, server_ms);
                                bot.mark_synced();
                                let off = clock::offset();
                                if !*skew_warned && off.abs() > SKEW_WARN_MS {
                                    *skew_warned = true;
                                    bot.alert(
                                        Level::Warn,
                                        "clock_skew",
                                        format!("this server's clock is {} s off; the bot compensates, but fix time sync (NTP)", off / 1000),
                                        None,
                                    );
                                }
                            }
                            Ok(Command::Welcome(_)) => {}
                            Ok(cmd) => bot.handle(cmd),
                            Err(e) => eprintln!("link: unreadable command ({e}): {}", t.chars().take(300).collect::<String>()),
                        },
                        Some(Ok(Message::Ping(p))) => tx.send(Message::Pong(p)).await?,
                        Some(Ok(Message::Close(f))) => {
                            if let Some(f) = &f
                                && f.code != CloseCode::Normal
                                && let Some(end) = ended(u16::from(f.code), &f.reason)
                            {
                                return Err(end.into());
                            }
                            eprintln!("link: close {f:?}");
                            return Ok(());
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => return Err(e.into()),
                        None => return Ok(()),
                    }
                }
                _ = &mut changed => {}
                _ = ping.tick() => {
                    if heard.elapsed() > SILENCE {
                        bail!("the server is silent");
                    }
                    let p = Envelope { seq: 0, ts_ms: clock::stamp(), event: Event::Ping { bot_ms: clock::mono_ms() } };
                    tx.send(Message::text(serde_json::to_string(&p)?)).await?;
                }
            }
        }
    }
}
