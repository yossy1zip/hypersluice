use axum::{http::StatusCode, routing::post, Router};
use hypersluice::{router, Relay};
use std::sync::{
    atomic::{AtomicU16, AtomicU64, Ordering},
    Arc,
};

async fn fake_upstream(calls: Arc<AtomicU64>, status: Arc<AtomicU16>) -> String {
    let app = Router::new().route(
        "/info",
        post(move |_b: axum::body::Bytes| {
            let calls = calls.clone();
            let status = status.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(80)).await;
                let s = status.load(Ordering::SeqCst);
                (StatusCode::from_u16(s).unwrap(), "{\"BTC\":\"100\"}")
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{a}/info")
}

async fn start_relay(up: String) -> String {
    let relay = Relay::new(up);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, router(relay)).await.unwrap() });
    format!("http://{a}")
}

#[tokio::test]
async fn coalesce_cache_stale_and_exchange_block() {
    let calls = Arc::new(AtomicU64::new(0));
    let status = Arc::new(AtomicU16::new(200));
    let up = fake_upstream(calls.clone(), status.clone()).await;
    let base = start_relay(up).await;
    let c = reqwest::Client::new();
    let body = "{\"type\":\"allMids\"}";
    let mut hs = vec![];
    for i in 0..10 {
        let c = c.clone();
        let u = format!("{base}/research/t{i}/info");
        hs.push(tokio::spawn(async move {
            c.post(u).body(body).send().await.unwrap().status()
        }));
    }
    for h in hs {
        assert_eq!(h.await.unwrap(), 200);
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "10 concurrent same reads -> 1 upstream"
    );
    // Same query hits cache regardless of lane
    let r = c
        .post(format!("{base}/paper/x/info"))
        .body("{\"type\":\"allMids\"}")
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-relay"], "hit");
    // Signed / order payloads are rejected
    let r = c
        .post(format!("{base}/live/x/info"))
        .body("{\"action\":{\"type\":\"order\"},\"nonce\":1}")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    // After TTL expires and upstream returns 429: non-live lanes get stale cache, live lane gets 429
    // (research uses a 5s TTL for allMids, so verify stale fallback on signal's 1s TTL)
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    status.store(429, Ordering::SeqCst);
    let r = c
        .post(format!("{base}/signal/x/info"))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["x-relay"], "stale");
    // Research is still within its 5s TTL and returns a cache hit without hitting upstream
    let r = c
        .post(format!("{base}/research/x/info"))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-relay"], "hit");
    // x-fresh: 1 refuses stale fallback and returns 429 when upstream cannot be queried
    let r = c
        .post(format!("{base}/signal/x/info"))
        .header("x-fresh", "1")
        .header("x-max-wait", "0.5")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_ne!(r.headers()["x-relay"], "stale");
    assert_eq!(r.status(), 429);
    let r = c
        .post(format!("{base}/live/x/info"))
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 429);
    assert!(r.headers().get("retry-after").is_some());
    // Receiving a 429 pauses upstream calls even if upstream recovers
    status.store(200, Ordering::SeqCst);
    let n0 = calls.load(Ordering::SeqCst);
    let ub = "{\"type\":\"clearinghouseState\",\"user\":\"0xabc\"}";
    let r = c
        .post(format!("{base}/live/x/info"))
        .header("x-max-wait", "0.2")
        .body(ub)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 429);
    assert_eq!(calls.load(Ordering::SeqCst), n0);
    let st: serde_json::Value = c
        .get(format!("{base}/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(st["lanes"]["research"]["coalesced"].as_u64().unwrap() >= 9);
    // Live user-account reads are never cached (verified on a separate relay instance)
    let base2 = start_relay(fake_upstream(calls.clone(), status.clone()).await).await;
    let n0 = calls.load(Ordering::SeqCst);
    for _ in 0..2 {
        assert_eq!(
            c.post(format!("{base2}/live/x/info"))
                .body(ub)
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst) - n0, 2);
}

#[test]
fn ttl_closed_candles_long() {
    use hypersluice::{ttl, Lane};
    let now = 1_800_000_000_000i64;
    let v = serde_json::json!({"type":"candleSnapshot","req":{"coin":"BTC","interval":"1h","startTime":now-86_400_000,"endTime":now-7_200_000}});
    assert_eq!(ttl(&v, Lane::Research, now), 86400.0);
    let v = serde_json::json!({"type":"candleSnapshot","req":{"coin":"BTC","interval":"1h","startTime":now-86_400_000,"endTime":now}});
    assert_eq!(ttl(&v, Lane::Research, now), 15.0);
    assert_eq!(ttl(&v, Lane::Live, now), 1.0);
}

#[test]
fn ttl_paper_research_longer_live_signal_unchanged() {
    // Paper and research use longer TTLs; live and signal stay at 2.0 / 1.0 / 0.5s.
    use hypersluice::{ttl, Lane};
    let now = 1_800_000_000_000i64;
    let cases = [
        (
            serde_json::json!({"type":"metaAndAssetCtxs"}),
            [2.0, 2.0, 10.0, 30.0],
        ),
        (
            serde_json::json!({"type":"metaAndAssetCtxs","dex":"xyz"}),
            [2.0, 2.0, 10.0, 30.0],
        ),
        (
            serde_json::json!({"type":"spotMetaAndAssetCtxs"}),
            [2.0, 2.0, 10.0, 30.0],
        ),
        (serde_json::json!({"type":"allMids"}), [1.0, 1.0, 2.0, 5.0]),
        (
            serde_json::json!({"type":"l2Book","coin":"BTC"}),
            [0.5, 0.5, 1.0, 3.0],
        ),
        (serde_json::json!({"type":"meta"}), [60.0, 60.0, 60.0, 60.0]),
        (
            serde_json::json!({"type":"recentTrades","coin":"BTC"}),
            [1.0, 1.0, 1.0, 1.0],
        ),
    ];
    for (v, want) in cases {
        for (lane, w) in [Lane::Live, Lane::Signal, Lane::Paper, Lane::Research]
            .into_iter()
            .zip(want)
        {
            assert_eq!(ttl(&v, lane, now), w, "{v} {lane:?}");
        }
    }
}

#[test]
fn candle_key_aligns_to_bars() {
    use hypersluice::cache_key;
    let h = 3_600_000i64;
    let a = serde_json::json!({"type":"candleSnapshot","req":{"coin":"BTC","interval":"1h","startTime":11*h+5,"endTime":20*h+100}});
    let b = serde_json::json!({"req":{"endTime":20*h+999_999,"startTime":11*h,"interval":"1h","coin":"BTC"},"type":"candleSnapshot"});
    assert_eq!(cache_key(&a), cache_key(&b));
    let c = serde_json::json!({"type":"candleSnapshot","req":{"coin":"BTC","interval":"1h","startTime":12*h+1,"endTime":20*h}});
    assert_ne!(cache_key(&a), cache_key(&c));
}

#[tokio::test]
async fn candle_store_serves_closed_history_and_fetches_tail() {
    use axum::{routing::post, Router};
    use std::sync::atomic::{AtomicU64, Ordering};
    let calls = Arc::new(AtomicU64::new(0));
    let c2 = calls.clone();
    // Mock upstream returning 1h bars for the requested range
    let app = Router::new().route("/info", post(move |b: axum::body::Bytes| {
        let c2 = c2.clone();
        async move {
            c2.fetch_add(1, Ordering::SeqCst);
            let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
            let (s, e) = (v["req"]["startTime"].as_i64().unwrap(), v["req"]["endTime"].as_i64().unwrap());
            let w = 3_600_000i64;
            let mut t = s / w * w;
            let mut out = vec![];
            while t <= e { out.push(serde_json::json!({"t": t, "T": t + w - 1, "s": "BTC", "i": "1h", "o": "1", "c": "2", "h": "3", "l": "0", "v": "9", "n": 1})); t += w; }
            serde_json::to_string(&out).unwrap()
        }
    }));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let base = start_relay(format!("http://{a}/info")).await;
    let c = reqwest::Client::new();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let q = |s: i64, e: i64| {
        format!("{{\"type\":\"candleSnapshot\",\"req\":{{\"coin\":\"BTC\",\"interval\":\"1h\",\"startTime\":{s},\"endTime\":{e}}}}}")
    };
    let full: serde_json::Value = c
        .post(format!("{base}/research/a/info"))
        .body(q(now - 48 * 3_600_000, now))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // Shifted window: closed bars come from store, only the open tail hits upstream
    let r = c
        .post(format!("{base}/research/b/info"))
        .body(q(now - 24 * 3_600_000 + 7, now + 5))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-relay"], "store");
    let part: serde_json::Value = r.json().await.unwrap();
    let fa = full.as_array().unwrap();
    let pa = part.as_array().unwrap();
    assert_eq!(pa.last(), fa.last());
    assert_eq!(pa.len(), 25);
    assert!(calls.load(Ordering::SeqCst) <= 2);
    // Fully closed historical range -> zero upstream calls
    let n = calls.load(Ordering::SeqCst);
    let r = c
        .post(format!("{base}/paper/c/info"))
        .body(q(now - 40 * 3_600_000, now - 10 * 3_600_000))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-relay"], "store");
    assert_eq!(calls.load(Ordering::SeqCst), n);
}

#[test]
fn upstream_429_pauses_all_lanes() {
    // An upstream 429 pauses all lanes for Retry-After.
    use hypersluice::{Budget, BudgetAnswer, Lane};
    let b = Budget::new();
    assert!(matches!(
        b.acquire(2, 0, Lane::Research),
        BudgetAnswer::Allowed
    ));
    let d = b.report_429(Some("15".into()));
    assert_eq!(d, 15.0);
    for lane in [Lane::Live, Lane::Signal, Lane::Paper, Lane::Research] {
        match b.acquire(2, 0, lane) {
            BudgetAnswer::Wait { wait_s, reason } => {
                assert_eq!(reason, "local_429_pause");
                assert!(wait_s > 14.0);
            }
            _ => panic!("allowed request during local 429 pause"),
        }
    }
    // Missing or small Retry-After defaults to 10s
    let b = Budget::new();
    assert_eq!(b.report_429(None), 10.0);
    assert_eq!(b.report_429(Some("1".into())), 10.0);
}

#[test]
fn research_floor_under_signal_load() {
    // Even when signal/paper exceeds 3/8 of the cap, research is allowed
    // up to RESEARCH_FLOOR_W under the 3/4 ceiling before falling back to the 3/8 cap.
    use hypersluice::{Budget, BudgetAnswer, Lane, LIVE_CAP, RESEARCH_FLOOR_W};
    let live = LIVE_CAP.load(std::sync::atomic::Ordering::Relaxed);
    let b = Budget::new();
    // Consume between 3/8 and 3/4 with signal traffic
    let fill = live * 3 / 4 - RESEARCH_FLOOR_W - 10;
    assert!(fill > live * 3 / 8);
    assert!(matches!(
        b.acquire(fill, 0, Lane::Signal),
        BudgetAnswer::Allowed
    ));
    // Research succeeds up to its guaranteed floor
    let mut got = 0;
    while got + 20 <= RESEARCH_FLOOR_W {
        assert!(
            matches!(b.acquire(20, 0, Lane::Research), BudgetAnswer::Allowed),
            "got={got}"
        );
        got += 20;
    }
    // Above the floor, research falls back to the 3/8 cap
    match b.acquire(20, 0, Lane::Research) {
        BudgetAnswer::Wait { reason, .. } => assert_eq!(reason, "local_weight"),
        _ => panic!("allowed research request above floor under load"),
    }
    // Signal can still use the remaining headroom up to 3/4
    assert!(matches!(
        b.acquire(10, 0, Lane::Signal),
        BudgetAnswer::Allowed
    ));
}
