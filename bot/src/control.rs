//! The client's controls of a running bot: a Unix socket in the data
//! directory (only the bot's user can open it), one command per connection:
//! `pause`, `resume`, `close-all`, `status`, and `adopt` with a JSON
//! [`AdoptRequest`] on the same line. They work without our server.
//! `docker exec autoarb autoarb-bot close-all` reaches it inside the
//! container. The local page and TG buttons (later) call the same functions.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};

use serde::{Deserialize, Serialize};

use crate::bot::{Adopt, Bot};

/// Positions to take into the book (see [`Bot::adopt`]).
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct AdoptRequest {
    /// Id prefix of the brackets to take over as the legs' stops.
    #[serde(default)]
    pub stops: String,
    pub positions: Vec<Adopt>,
}

pub fn socket(data_dir: &Path) -> PathBuf {
    data_dir.join("control.sock")
}

/// Serves the socket until the process ends.
pub async fn serve(bot: Arc<Bot>, path: PathBuf) -> Result<()> {
    let _ = std::fs::remove_file(&path);
    let l = UnixListener::bind(&path).with_context(|| format!("bind {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
    }
    loop {
        let (sock, _) = l.accept().await?;
        let bot = bot.clone();
        tokio::spawn(async move {
            if let Err(e) = handle(bot, sock).await {
                eprintln!("control: {e:#}");
            }
        });
    }
}

async fn handle(bot: Arc<Bot>, sock: UnixStream) -> Result<()> {
    let (r, mut w) = sock.into_split();
    let mut line = String::new();
    BufReader::new(r).read_line(&mut line).await?;
    let answer = run(&bot, line.trim()).await;
    w.write_all(answer.as_bytes()).await?;
    w.write_all(b"\n").await?;
    Ok(())
}

/// One control command → the text answer.
pub async fn run(bot: &Bot, cmd: &str) -> String {
    match cmd {
        "pause" => {
            bot.pause(true);
            "paused: no new trades; open positions stay".into()
        }
        "resume" => {
            bot.pause(false);
            "resumed".into()
        }
        "close-all" => bot.close_all().await,
        "status" => {
            let ps = bot.positions();
            let mut out = vec![format!("{} positions, {} plans running", ps.len(), bot.running())];
            for p in ps {
                let legs: Vec<String> = p.legs.iter().map(|l| format!("{} {} {:?} {}", l.exchange, l.symbol, l.side, l.held)).collect();
                out.push(format!("  {} {}: {}", p.pos, p.strategy, legs.join(" | ")));
            }
            out.join("\n")
        }
        c if c.starts_with("adopt ") => match serde_json::from_str::<AdoptRequest>(&c[6..]) {
            Ok(r) => {
                let res = bot.adopt(&r.positions, &r.stops).await;
                let ok = res.iter().filter(|r| r.is_ok()).count();
                let mut out = vec![format!("{ok} of {} taken", res.len())];
                out.extend(res.into_iter().map(|r| match r {
                    Ok(l) => format!("  {l}"),
                    Err(e) => format!("  refused {e}"),
                }));
                out.join("\n")
            }
            Err(e) => format!("adopt: {e}"),
        },
        other => format!("unknown command {other:?}: pause, resume, close-all, status, adopt"),
    }
}

/// Sends a command to the running bot. Err if no bot listens.
pub async fn send(path: &Path, cmd: &str) -> Result<String> {
    let sock = match UnixStream::connect(path).await {
        Ok(s) => s,
        Err(e) if matches!(e.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused) => {
            bail!("no running bot at {}", path.display())
        }
        Err(e) => return Err(e).with_context(|| format!("connect {}", path.display())),
    };
    let (r, mut w) = sock.into_split();
    w.write_all(format!("{cmd}\n").as_bytes()).await?;
    let mut out = String::new();
    let mut lines = BufReader::new(r).lines();
    while let Some(l) = lines.next_line().await? {
        out.push_str(&l);
        out.push('\n');
    }
    Ok(out.trim_end().to_string())
}
