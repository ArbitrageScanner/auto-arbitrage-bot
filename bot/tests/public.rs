//! Public venue endpoints, live: `cargo test -- --ignored`. No keys needed.

use autoarb_bot::venue::{bybit, okx};
use serde_json::Value;

async fn get(url: &str) -> Value {
    reqwest::get(url).await.unwrap().json().await.unwrap()
}

#[tokio::test]
#[ignore]
async fn bybit_instruments_parse() {
    let v = get(&format!("{}/v5/market/instruments-info?category=linear&limit=1000", bybit::URL)).await;
    let r = bybit::parse_rules(&v["result"]["list"]);
    assert!(r.len() > 300, "{}", r.len());
    let btc = r["BTCUSDT"];
    assert!(btc.step > 0.0 && btc.min_qty > 0.0 && btc.tick > 0.0, "{btc:?}");
    let v = get(&format!("{}/v5/market/instruments-info?category=spot&limit=1000", bybit::URL)).await;
    let s = bybit::parse_spots(&v["result"]["list"]);
    assert!(s.len() > 300 && s.contains_key("BTCUSDT"), "{}", s.len());
}

#[tokio::test]
#[ignore]
async fn okx_swaps_parse() {
    let v = get(&format!("{}/api/v5/public/instruments?instType=SWAP", okx::URL)).await;
    let s = okx::parse_swaps(&v["data"]);
    assert!(s.len() > 200, "{}", s.len());
    let btc = s["BTC-USDT-SWAP"];
    assert!(btc.ct > 0.0 && btc.lot > 0.0, "{btc:?}");
    let v = get(&format!("{}/api/v5/public/instruments?instType=SPOT", okx::URL)).await;
    let s = okx::parse_spots(&v["data"]);
    assert!(s.len() > 200 && s.contains_key("BTC-USDT"), "{}", s.len());
}
