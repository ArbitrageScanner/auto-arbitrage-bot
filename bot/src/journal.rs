//! The event journal: every event worth keeping gets the next `seq`, is
//! appended to `journal/events.jsonl` and stays in memory until the server
//! acknowledges it. After a restart the unacknowledged tail is read back and
//! resent. The file is also the client's local trade log: rotated files are
//! kept, not deleted.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use autoarb_proto::{Envelope, Event};
use tokio::sync::Notify;

/// Rotate when the file is past this and everything in it is acknowledged.
const ROTATE_BYTES: u64 = 64 << 20;

struct Inner {
    file: File,
    size: u64,
    next_seq: u64,
    acked: u64,
    unacked: VecDeque<Envelope>,
    /// The latest unjournaled snapshot, sent when the link is up.
    snapshot: Option<Envelope>,
    /// The latest snapshot, kept for the panel.
    latest: Option<Envelope>,
}

pub struct Journal {
    dir: PathBuf,
    /// Random id of this journal (see Hello::journal).
    id: String,
    inner: Mutex<Inner>,
    /// Woken on every new event.
    pub changed: Notify,
    /// Each journaled event is also printed by this (the log, TG later).
    tap: Box<dyn Fn(&Envelope) + Send + Sync>,
}

impl Journal {
    pub fn open(dir: &Path, tap: Box<dyn Fn(&Envelope) + Send + Sync>) -> Result<Journal> {
        let dir = dir.join("journal");
        std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        let id = match std::fs::read_to_string(dir.join("id")) {
            Ok(s) if !s.trim().is_empty() => s.trim().to_string(),
            _ => {
                let mut b = [0u8; 12];
                ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut b).map_err(|_| anyhow::anyhow!("rng"))?;
                let id: String = b.iter().map(|x| format!("{x:02x}")).collect();
                std::fs::write(dir.join("id"), &id).with_context(|| format!("write {}/id", dir.display()))?;
                // A new journal: an old acked pointer means nothing for it.
                let _ = std::fs::remove_file(dir.join("acked"));
                id
            }
        };
        let acked = std::fs::read_to_string(dir.join("acked")).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0u64);
        let path = dir.join("events.jsonl");
        let mut unacked = VecDeque::new();
        let mut last = acked;
        if let Ok(f) = File::open(&path) {
            for line in BufReader::new(f).lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                // A torn last line after a crash is skipped.
                let Ok(e) = serde_json::from_str::<Envelope>(&line) else { continue };
                last = last.max(e.seq);
                if e.seq > acked {
                    unacked.push_back(e);
                }
            }
        }
        let file = OpenOptions::new().create(true).append(true).open(&path).with_context(|| format!("open {}", path.display()))?;
        let size = file.metadata().map(|m| m.len()).unwrap_or(0);
        Ok(Journal {
            dir,
            id,
            inner: Mutex::new(Inner { file, size, next_seq: last + 1, acked, unacked, snapshot: None, latest: None }),
            changed: Notify::new(),
            tap,
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// Journals an event; returns its envelope.
    pub fn push(&self, event: Event) -> Envelope {
        let env = {
            let mut j = self.inner.lock().unwrap();
            let env = Envelope { seq: j.next_seq, ts_ms: crate::clock::stamp(), event };
            j.next_seq += 1;
            let mut line = serde_json::to_string(&env).unwrap_or_default();
            line.push('\n');
            if let Err(e) = j.file.write_all(line.as_bytes()).and_then(|_| j.file.flush()) {
                eprintln!("journal write failed: {e}");
            }
            j.size += line.len() as u64;
            j.unacked.push_back(env.clone());
            env
        };
        (self.tap)(&env);
        self.changed.notify_waiters();
        env
    }

    /// Keeps the latest snapshot for the link (not journaled).
    pub fn snapshot(&self, event: Event) {
        let env = Envelope { seq: 0, ts_ms: crate::clock::stamp(), event };
        {
            let mut i = self.inner.lock().unwrap();
            i.latest = Some(env.clone());
            i.snapshot = Some(env);
        }
        self.changed.notify_waiters();
    }

    /// The latest snapshot, whether the link took it or not.
    pub fn latest_snapshot(&self) -> Option<Envelope> {
        self.inner.lock().unwrap().latest.clone()
    }

    pub fn take_snapshot(&self) -> Option<Envelope> {
        self.inner.lock().unwrap().snapshot.take()
    }

    pub fn last_seq(&self) -> u64 {
        self.inner.lock().unwrap().next_seq - 1
    }

    /// Unacknowledged events after `after`.
    pub fn after(&self, after: u64) -> Vec<Envelope> {
        self.inner.lock().unwrap().unacked.iter().filter(|e| e.seq > after).cloned().collect()
    }

    pub fn unacked(&self) -> usize {
        self.inner.lock().unwrap().unacked.len()
    }

    /// The server stored everything up to `seq`.
    pub fn ack(&self, seq: u64) {
        let mut j = self.inner.lock().unwrap();
        if seq <= j.acked {
            return;
        }
        j.acked = seq.min(j.next_seq - 1);
        while j.unacked.front().is_some_and(|e| e.seq <= seq) {
            j.unacked.pop_front();
        }
        let _ = std::fs::write(self.dir.join("acked"), j.acked.to_string());
        if j.size > ROTATE_BYTES && j.unacked.is_empty() {
            let path = self.dir.join("events.jsonl");
            let old = self.dir.join(format!("events-{}.jsonl", j.acked));
            if std::fs::rename(&path, &old).is_ok()
                && let Ok(f) = OpenOptions::new().create(true).append(true).open(&path)
            {
                j.file = f;
                j.size = 0;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unacked_events_survive_a_restart() {
        let dir = std::env::temp_dir().join(format!("autoarb-journal-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let j = Journal::open(&dir, Box::new(|_| {})).unwrap();
            for p in 1..=3 {
                j.push(Event::Accepted { plan: p });
            }
            j.ack(2);
            assert_eq!(j.after(0).len(), 1);
        }
        let j = Journal::open(&dir, Box::new(|_| {})).unwrap();
        let id = j.id().to_string();
        assert_eq!(id.len(), 24);
        assert_eq!(j.last_seq(), 3);
        let left = j.after(0);
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].event, Event::Accepted { plan: 3 });
        assert_eq!(j.push(Event::Accepted { plan: 4 }).seq, 4);
        drop(j);
        assert_eq!(Journal::open(&dir, Box::new(|_| {})).unwrap().id(), id, "the id is kept");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
