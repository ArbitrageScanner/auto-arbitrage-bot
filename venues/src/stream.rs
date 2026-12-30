//! Final order states pushed over a venue's private WebSocket. A placed
//! order is known done one way after it traded; asking over REST takes a
//! round trip more on each try. The stream only speeds things up: an order
//! it misses is still read back over REST.
//!
//! Orders leave over a socket too ([`Wire`]): the same round trip as REST at
//! its best, without REST's slow tail.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

use crate::Done;

/// Orders waited for, by client id.
#[derive(Default)]
pub struct Orders {
    waiting: Mutex<HashMap<String, oneshot::Sender<Done>>>,
    up: AtomicBool,
}

impl Orders {
    /// Registers before the order leaves, so a push cannot be missed.
    pub fn expect(&self, client_id: &str) -> oneshot::Receiver<Done> {
        let (tx, rx) = oneshot::channel();
        if let Ok(mut w) = self.waiting.lock() {
            w.retain(|_, t| !t.is_closed());
            w.insert(client_id.to_string(), tx);
        }
        rx
    }

    pub fn done(&self, client_id: &str, d: Done) {
        if let Some(tx) = self.waiting.lock().ok().and_then(|mut w| w.remove(client_id)) {
            let _ = tx.send(d);
        }
    }

    /// Whether the stream is subscribed now.
    pub fn up(&self) -> bool {
        self.up.load(Ordering::Relaxed)
    }
}

/// What became of a request sent over the socket.
#[derive(Debug)]
pub enum Sent {
    /// No socket: nothing left.
    Down,
    /// It left and no answer came: it may have been done.
    Lost,
    Answer(Value),
}

/// Requests over a logged-in socket, answers matched by id.
#[derive(Default)]
pub struct Wire {
    tx: Mutex<Option<mpsc::UnboundedSender<String>>>,
    waiting: Mutex<HashMap<String, oneshot::Sender<Value>>>,
}

impl Wire {
    pub async fn call(&self, id: &str, msg: &Value, wait: Duration) -> Sent {
        let (tx, rx) = oneshot::channel();
        {
            let Ok(out) = self.tx.lock() else { return Sent::Down };
            let (Some(out), Ok(mut w)) = (out.as_ref(), self.waiting.lock()) else { return Sent::Down };
            w.retain(|_, t| !t.is_closed());
            w.insert(id.to_string(), tx);
            if out.send(msg.to_string()).is_err() {
                w.remove(id);
                return Sent::Down;
            }
        }
        match tokio::time::timeout(wait, rx).await {
            Ok(Ok(v)) => Sent::Answer(v),
            _ => Sent::Lost,
        }
    }

    fn answer(&self, id: &str, v: &Value) -> bool {
        match self.waiting.lock().ok().and_then(|mut w| w.remove(id)) {
            Some(tx) => tx.send(v.clone()).is_ok(),
            None => false,
        }
    }

    fn open(&self, tx: mpsc::UnboundedSender<String>) {
        if let Ok(mut t) = self.tx.lock() {
            *t = Some(tx);
        }
    }

    /// Whoever waits learns at once that no answer will come.
    fn close(&self) {
        if let Ok(mut t) = self.tx.lock() {
            *t = None;
        }
        if let Ok(mut w) = self.waiting.lock() {
            w.clear();
        }
    }
}

/// What a venue's stream needs: a login, a subscription, a ping and how to
/// read a message.
pub struct Proto<'a> {
    pub url: &'a str,
    pub login: Value,
    /// None: a socket for requests only.
    pub subscribe: Option<Value>,
    pub ping: String,
    /// Some(true): logged in; Some(false): refused; None: not a login answer.
    pub logged_in: fn(&Value) -> Option<bool>,
    pub on_message: &'a (dyn Fn(&Value) + Sync),
    /// Requests go out here, their answers come by this field.
    pub wire: Option<(&'a Wire, &'static str)>,
}

/// One connection, until it breaks.
pub async fn run(p: Proto<'_>, orders: &Orders) -> Result<()> {
    let (wire, sub) = (p.wire, p.subscribe.is_some());
    let r = session(p, orders).await;
    if sub {
        orders.up.store(false, Ordering::Relaxed);
    }
    if let Some((w, _)) = wire {
        w.close();
    }
    r
}

async fn session(p: Proto<'_>, orders: &Orders) -> Result<()> {
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(15), tokio_tungstenite::connect_async(p.url))
        .await
        .context("connect: timed out")?
        .context("connect")?;
    ws.send(Message::text(p.login.to_string())).await.context("login")?;
    let mut ping = tokio::time::interval(Duration::from_secs(15));
    ping.tick().await;
    let mut heard = tokio::time::Instant::now();
    let (tx, mut out) = mpsc::unbounded_channel::<String>();
    loop {
        tokio::select! {
            _ = ping.tick() => {
                if heard.elapsed() > Duration::from_secs(40) {
                    bail!("silent for 40 s");
                }
                ws.send(Message::text(p.ping.clone())).await.context("ping")?;
            }
            Some(m) = out.recv() => ws.send(Message::text(m)).await.context("send")?,
            m = ws.next() => {
                let m = m.context("closed")?.context("read")?;
                heard = tokio::time::Instant::now();
                let Message::Text(t) = m else { continue };
                let Ok(v) = serde_json::from_str::<Value>(t.as_str()) else { continue }; // "pong"
                match (p.logged_in)(&v) {
                    Some(true) => {
                        if let Some(s) = &p.subscribe {
                            ws.send(Message::text(s.to_string())).await.context("subscribe")?;
                            orders.up.store(true, Ordering::Relaxed);
                        }
                        if let Some((w, _)) = p.wire {
                            w.open(tx.clone());
                        }
                    }
                    Some(false) => bail!("login refused: {v}"),
                    None => {
                        let answered = p.wire.is_some_and(|(w, f)| v[f].as_str().is_some_and(|id| w.answer(id, &v)));
                        if !answered {
                            (p.on_message)(&v);
                        }
                    }
                }
            }
        }
    }
}
