//! Time without trusting the client's clock.
//!
//! - Intervals (hedge windows, retries, silence) run on the monotonic clock:
//!   a jump of the system clock does not stretch or cut them.
//! - The server's time is an anchor (monotonic instant, server ms) taken
//!   from ping/pong, plus the monotonic time since; the system clock is not
//!   involved, so deadlines hold even if it jumps.
//! - Venue requests are signed with the venue's own time (each venue keeps
//!   its offset, see venue::*::sync_clock).
//! - Events are stamped with the server's time once it is known, so the
//!   server sees one timeline whatever the client's clock says.

use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use crate::venue::now_ms;

fn start() -> Instant {
    static START: OnceLock<Instant> = OnceLock::new();
    *START.get_or_init(Instant::now)
}

/// Monotonic ms since the process started (pings carry it as bot_ms).
pub fn mono_ms() -> i64 {
    start().elapsed().as_millis() as i64
}

#[derive(Clone, Copy)]
struct Anchor {
    at: Instant,
    server_ms: i64,
    rtt: i64,
    /// From a pong (true) or only from the welcome (false: one-way
    /// latency off).
    measured: bool,
}

static SERVER: Mutex<Option<Anchor>> = Mutex::new(None);

/// A rough anchor from the welcome; kept only until the first pong.
pub fn welcome(server_ms: i64) {
    let mut s = SERVER.lock().unwrap();
    if s.is_none_or(|a| !a.measured) {
        *s = Some(Anchor { at: Instant::now(), server_ms, rtt: 0, measured: false });
    }
}

/// A ping came back: the server stamped `server_ms` about half a round trip
/// ago. Keeps the sample with the shortest trip, or any after a minute.
pub fn pong(bot_mono_ms: i64, server_ms: i64) {
    let rtt = (mono_ms() - bot_mono_ms).max(0);
    let mut s = SERVER.lock().unwrap();
    let take = match *s {
        Some(a) if a.measured => rtt * 2 <= a.rtt * 3 || a.at.elapsed().as_secs() > 60,
        _ => true,
    };
    if take {
        *s = Some(Anchor { at: Instant::now(), server_ms: server_ms + rtt / 2, rtt, measured: true });
    }
}

/// The server's time now; None before the welcome.
pub fn server_now() -> Option<i64> {
    SERVER.lock().unwrap().map(|a| a.server_ms + a.at.elapsed().as_millis() as i64)
}

/// A pong has been measured: deadlines are exact to half a round trip.
pub fn synced() -> bool {
    SERVER.lock().unwrap().is_some_and(|a| a.measured)
}

pub fn rtt() -> i64 {
    SERVER.lock().unwrap().map_or(0, |a| a.rtt)
}

/// Server clock − system clock (ms); 0 before the welcome.
pub fn offset() -> i64 {
    server_now().map_or(0, |s| s - now_ms())
}

/// The time events are stamped with: the server's when known.
pub fn stamp() -> i64 {
    server_now().unwrap_or_else(now_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_server_clock_follows_the_best_pong() {
        // The server runs 12.345 s ahead of this machine.
        let ahead = now_ms() + 12_345;
        pong(mono_ms(), ahead);
        assert!(synced());
        assert!((offset() - 12_345).abs() < 50, "{}", offset());
        // A slower round trip does not replace a fast one.
        pong(mono_ms() - 10_000, 1);
        assert!((offset() - 12_345).abs() < 50);
        // A welcome does not override a measured anchor.
        welcome(7);
        assert!(server_now().unwrap() > 1_000_000);
    }
}
