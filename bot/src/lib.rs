//! The auto-arbitrage bot as a library: the binary in main.rs wires it to
//! the configuration, the keys and the server link; tests drive it with
//! simulated venues.

pub mod app;
pub mod bot;
pub mod clock;
pub mod config;
pub mod control;
pub mod exchanges;
pub mod journal;
pub mod keys;
pub mod link;
pub mod panel;
pub mod state;
pub mod venue;
