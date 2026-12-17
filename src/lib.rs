//! Local HTTP relay for Hyperliquid read-only `/info` requests.
//!
//! Clients point their `/info` requests to `http://127.0.0.1:18877/<lane>/<caller>/info`
//! (or set an SDK base URL to `http://127.0.0.1:18877/<lane>/<caller>`).
//! Lanes are prioritized as `live > signal > paper > research`.
//! Signed or order-placement payloads (`/exchange`, `action`, `signature`) are rejected.
//!
//! Rate-limit weight is tracked via an in-process 60-second sliding window
//! to share one IP's 1,200/min budget across local processes.
//!
//! Run tests with: `cargo test`
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use serde_json::{json, Map, Value};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::OnceCell;

pub fn now_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub enum Lane {
    Live,
    Signal,
    Paper,
    Research,
}

impl Lane {
    pub fn parse(s: &str) -> Option<Lane> {
        Some(match s {
            "live" => Lane::Live,
            "signal" => Lane::Signal,
            "paper" => Lane::Paper,
            "research" => Lane::Research,
            _ => return None,
        })
    }
    pub fn name(self) -> &'static str {
        ["live", "signal", "paper", "research"][self as usize]
    }
    /// Default maximum time (seconds) to wait for rate-limit budget.
    /// Live requests fail fast; lower-priority lanes queue longer.
    pub fn max_wait(self) -> f64 {
        [1.0, 5.0, 30.0, 90.0][self as usize]
    }
    /// Extra age (seconds) beyond TTL allowed for stale fallback on upstream errors or 429s.
    /// Disabled (0.0) for the live lane.
    pub fn stale_ok(self) -> f64 {
        [0.0, 3.0, 30.0, 600.0][self as usize]
    }
    pub fn all() -> [Lane; 4] {
        [Lane::Live, Lane::Signal, Lane::Paper, Lane::Research]
    }
}

const SMALL_INFO: &[&str] = &[
    "allMids",
    "clearinghouseState",
    "spotClearinghouseState",
    "l2Book",
    "orderStatus",
    "exchangeStatus",
];
const LIST_INFO: &[(&str, u64)] = &[
    ("recentTrades", 1000),
    ("historicalOrders", 2000),
    ("userFills", 2000),
    ("userFillsByTime", 2000),
    ("fundingHistory", 500),
    ("userFunding", 500),
    ("userNonFundingLedgerUpdates", 500),
    ("nonUserFundingUpdates", 500),
    ("twapHistory", 10000),
    ("userTwapSliceFills", 10000),
    ("userTwapSliceFillsByTime", 10000),
    ("delegatorHistory", 10000),
    ("delegatorRewards", 10000),
    ("validatorStats", 10000),
];
const USER_TYPES: &[&str] = &[
    "clearinghouseState",
    "spotClearinghouseState",
    "openOrders",
    "frontendOpenOrders",
    "userFills",
    "userFillsByTime",
    "userFunding",
    "orderStatus",
    "userFees",
    "portfolio",
    "userNonFundingLedgerUpdates",
    "historicalOrders",
    "userRateLimit",
    "subAccounts",
    "userRole",
    "userVaultEquities",
    "delegatorSummary",
    "delegations",
    "userTwapSliceFills",
    "userTwapSliceFillsByTime",
    "twapHistory",
    "activeAssetData",
    "maxBuilderFee",
    "referral",
    "extraAgents",
    "userToMultiSigSigners",
    "spotDeployState",
];

fn typ(v: &Value) -> &str {
    v.get("type").and_then(|t| t.as_str()).unwrap_or("")
}

/// Base request weight according to Hyperliquid `/info` rate-limit rules.
pub fn request_weight(v: &Value) -> u64 {
    let t = typ(v);
    if SMALL_INFO.contains(&t) {
        2
    } else if t == "userRole" {
        60
    } else {
        20
    }
}

fn interval_ms(iv: &str) -> Option<i64> {
    if iv.len() < 2 {
        return None;
    }
    let (n, u) = iv.split_at(iv.len() - 1);
    let n: i64 = n.parse().ok()?;
    let unit = match u {
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        "w" => 604800,
        "M" => 28 * 86400,
        _ => return None,
    };
    Some(n * unit * 1000)
}

/// Conservative estimate of extra response weight to reserve before calling upstream.
pub fn response_reserve(v: &Value) -> u64 {
    let t = typ(v);
    if t == "candleSnapshot" {
        let req = &v["req"];
        let mut count: i64 = 5000;
        if let (Some(w), Some(s), Some(e)) = (
            req["interval"].as_str().and_then(interval_ms),
            req["startTime"].as_i64(),
            req["endTime"].as_i64(),
        ) {
            count = count.min(((e - s) / w + 1).max(0));
        }
        return (count / 60) as u64;
    }
    LIST_INFO
        .iter()
        .find(|(k, _)| *k == t)
        .map(|(_, n)| n / 20)
        .unwrap_or(0)
}

/// Actual extra response weight calculated from the upstream JSON array length.
pub fn response_extra(v: &Value, resp: &Value) -> u64 {
    let t = typ(v);
    let Some(arr) = resp.as_array() else { return 0 };
    if t == "candleSnapshot" {
        (arr.len() / 60) as u64
    } else if LIST_INFO.iter().any(|(k, _)| *k == t) {
        (arr.len() / 20) as u64
    } else {
        0
    }
}

pub fn is_user(v: &Value) -> bool {
    USER_TYPES.contains(&typ(v)) || v.get("user").is_some()
}

/// Cache TTL in seconds (0 disables caching).
/// Closed historical candles and funding history are immutable and cached for 24 hours.
pub fn ttl(v: &Value, lane: Lane, now_ms: i64) -> f64 {
    let t = typ(v);
    let user = is_user(v);
    if user && lane == Lane::Live {
        return 0.0;
    }
    match t {
        "meta"
        | "spotMeta"
        | "perpDexs"
        | "perpDeployAuctionStatus"
        | "spotPairDeployAuctionStatus" => 60.0,
        // Use longer TTLs for paper and research lanes; keep live and signal short.
        "metaAndAssetCtxs" | "spotMetaAndAssetCtxs" => match lane {
            Lane::Research => 30.0,
            Lane::Paper => 10.0,
            _ => 2.0,
        },
        "allMids" => match lane {
            Lane::Research => 5.0,
            Lane::Paper => 2.0,
            _ => 1.0,
        },
        "l2Book" => match lane {
            Lane::Research => 3.0,
            Lane::Paper => 1.0,
            _ => 0.5,
        },
        "predictedFundings" => 10.0,
        "exchangeStatus" => 5.0,
        "candleSnapshot" => {
            let req = &v["req"];
            match (
                req["interval"].as_str().and_then(interval_ms),
                req["endTime"].as_i64(),
            ) {
                (Some(w), Some(e)) if e + w < now_ms - 5_000 => 86400.0,
                _ => match lane {
                    Lane::Research => 15.0,
                    Lane::Paper => 3.0,
                    _ => 1.0,
                },
            }
        }
        "fundingHistory" => match v["endTime"].as_i64() {
            Some(e) if e < now_ms - 3_600_000 => 86400.0,
            _ => 10.0,
        },
        "userFees" | "vaultDetails" => 60.0,
        _ => 1.0,
    }
}

pub fn canonical(v: &Value) -> Value {
    match v {
        Value::Object(m) => {
            let mut keys: Vec<_> = m.keys().cloned().collect();
            keys.sort();
            let mut out = Map::new();
            for k in keys {
                out.insert(k.clone(), canonical(&m[&k]));
            }
            Value::Object(out)
        }
        Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
        x => x.clone(),
    }
}

/// Builds a canonical cache key for a request payload.
/// For `candleSnapshot`, `startTime` and `endTime` are floored to interval boundaries
/// so equivalent bar ranges share a cache entry while upstream still receives the original payload.
pub fn cache_key(v: &Value) -> String {
    let mut c = canonical(v);
    if typ(v) == "candleSnapshot" {
        if let Some(req) = c.get_mut("req").and_then(|r| r.as_object_mut()) {
            if let Some(w) = req
                .get("interval")
                .and_then(|x| x.as_str())
                .and_then(interval_ms)
            {
                if let Some(s) = req.get("startTime").and_then(|x| x.as_i64()) {
                    req.insert("startTime".into(), json!(s.div_euclid(w) * w));
                }
                if let Some(e) = req.get("endTime").and_then(|x| x.as_i64()) {
                    req.insert("endTime".into(), json!(e.div_euclid(w) * w));
                }
            }
        }
    }
    c.to_string()
}

pub fn clean_caller(s: &str) -> String {
    let c: String = s
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        .take(48)
        .collect();
    if c.is_empty() {
        "unknown".into()
    } else {
        c
    }
}

// ---------------- Budget ----------------

pub enum BudgetAnswer {
    Allowed,
    Wait { wait_s: f64, reason: String },
}

/// Minimum guaranteed per-minute weight for the research lane at the 3/4 ceiling
/// before falling back to the 3/8 cap in the 60-second sliding window.
pub const RESEARCH_FLOOR_W: u64 = 60;
/// Per-minute weight cap for the live lane in the 60-second sliding window
/// (signal and paper use 3/4; research uses 3/8 above `RESEARCH_FLOOR_W`).
pub static LIVE_CAP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(400);

/// In-process 60-second sliding-window rate-limit budget tracker.
#[derive(Default)]
pub struct Budget {
    window: Mutex<VecDeque<(f64, u64, Lane)>>,
    /// Timestamp until which all lanes pause after receiving an upstream 429.
    pub block_until: Mutex<f64>,
}

impl Budget {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn acquire(&self, weight: u64, reserve: u64, lane: Lane) -> BudgetAnswer {
        let total = weight + reserve;
        let now = now_s();
        let block = *self.block_until.lock().unwrap();
        if now < block {
            return BudgetAnswer::Wait {
                wait_s: (block - now).max(0.05),
                reason: "local_429_pause".into(),
            };
        }
        let mut q = self.window.lock().unwrap();
        while q.front().is_some_and(|e| e.0 + 60.0 <= now) {
            q.pop_front();
        }
        let used: u64 = q.iter().map(|e| e.1).sum();
        let live = LIVE_CAP.load(std::sync::atomic::Ordering::Relaxed);
        // Allow research up to RESEARCH_FLOOR_W at the 3/4 ceiling so it is not starved by signal/paper traffic;
        // once above that floor, enforce the stricter 3/8 cap.
        let research_used: u64 = q
            .iter()
            .filter(|e| e.2 == Lane::Research)
            .map(|e| e.1)
            .sum();
        let cap = match lane {
            Lane::Live => live,
            Lane::Research if research_used + total > RESEARCH_FLOOR_W => live * 3 / 8,
            _ => live * 3 / 4,
        };
        if used + total <= cap {
            q.push_back((now, total, lane));
            BudgetAnswer::Allowed
        } else {
            let wait = q.front().map(|e| e.0 + 60.0 - now).unwrap_or(1.0).max(0.05);
            BudgetAnswer::Wait {
                wait_s: wait,
                reason: "local_weight".into(),
            }
        }
    }
    pub fn extra(&self, extra: u64, lane: Lane) {
        if extra > 0 {
            self.window
                .lock()
                .unwrap()
                .push_back((now_s(), extra, lane));
        }
    }
    pub fn report_429(&self, retry_after: Option<String>) -> f64 {
        // Pause all lanes for Retry-After (clamped to 10..=120s).
        let d = retry_after
            .as_deref()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .unwrap_or(10.0)
            .clamp(10.0, 120.0);
        let mut b = self.block_until.lock().unwrap();
        *b = b.max(now_s() + d);
        d
    }
}

// ---------------- Stats ----------------

#[derive(Default, Clone, Debug)]
pub struct Counters {
    pub req: u64,
    pub hit: u64,
    pub stale: u64,
    pub coalesced: u64,
    pub upstream: u64,
    pub u429: u64,
    pub err: u64,
    pub denied: u64,
    pub weight: u64,
}

#[derive(Default)]
pub struct Stats {
    pub by: HashMap<(Lane, String, String), Counters>,
    pub lat_ms: HashMap<Lane, Vec<f32>>,
    pub up_lat_ms: HashMap<Lane, Vec<f32>>,
}

pub fn pct(v: &mut [f32], q: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    let i = ((v.len() as f64 - 1.0) * q).round() as usize;
    v[i] as f64
}

impl Stats {
    fn c(&mut self, lane: Lane, caller: &str, t: &str) -> &mut Counters {
        self.by
            .entry((lane, caller.to_string(), t.to_string()))
            .or_default()
    }
    /// Drains per-minute counters and latency samples into a JSONL record and InfluxDB line protocol entries.
    pub fn drain(&mut self, ts: i64) -> (Value, Vec<String>) {
        let mut rows = vec![];
        let mut lines = vec![];
        let mut per_lc: HashMap<(Lane, String), Counters> = HashMap::new();
        for ((lane, caller, t), c) in self.by.drain() {
            rows.push(
                json!({"lane": lane.name(), "caller": caller, "type": t, "req": c.req, "hit": c.hit,
                "stale": c.stale, "coalesced": c.coalesced, "upstream": c.upstream, "u429": c.u429,
                "err": c.err, "denied": c.denied, "weight": c.weight}),
            );
            let a = per_lc.entry((lane, caller)).or_default();
            a.req += c.req;
            a.hit += c.hit;
            a.stale += c.stale;
            a.coalesced += c.coalesced;
            a.upstream += c.upstream;
            a.u429 += c.u429;
            a.err += c.err;
            a.denied += c.denied;
            a.weight += c.weight;
        }
        for ((lane, caller), c) in per_lc {
            lines.push(format!(
                "hypersluice,lane={},caller={} req={}i,hit={}i,stale={}i,coalesced={}i,upstream={}i,u429={}i,err={}i,denied={}i,weight={}i {}",
                lane.name(), caller, c.req, c.hit, c.stale, c.coalesced, c.upstream, c.u429, c.err, c.denied, c.weight, ts
            ));
        }
        let mut lat = Map::new();
        for lane in Lane::all() {
            let mut a = self.lat_ms.remove(&lane).unwrap_or_default();
            let mut u = self.up_lat_ms.remove(&lane).unwrap_or_default();
            if a.is_empty() && u.is_empty() {
                continue;
            }
            let (p50, p99, n) = (pct(&mut a, 0.5), pct(&mut a, 0.99), a.len());
            let (up50, up99, un) = (pct(&mut u, 0.5), pct(&mut u, 0.99), u.len());
            lat.insert(lane.name().into(), json!({"n": n, "p50_ms": p50, "p99_ms": p99, "up_n": un, "up_p50_ms": up50, "up_p99_ms": up99}));
            lines.push(format!(
                "hypersluice_lat,lane={} n={}i,p50_ms={:.3},p99_ms={:.3},up_n={}i,up_p50_ms={:.3},up_p99_ms={:.3} {}",
                lane.name(), n, p50, p99, un, up50, up99, ts
            ));
        }
        (json!({"t": ts, "rows": rows, "lat": lat}), lines)
    }
}

// ---------------- Relay ----------------

#[derive(Clone)]
pub struct Entry {
    pub body: Bytes,
    pub at: Instant,
}

#[derive(Clone, Debug)]
pub struct Fail {
    pub status: u16,
    pub reason: String,
    pub retry_after: f64,
}

type Outcome = Result<Bytes, Fail>;

pub struct Relay {
    pub upstream: String,
    pub http: reqwest::Client,
    pub budget: Budget,
    pub cache: Mutex<HashMap<String, Entry>>,
    pub cache_bytes: Mutex<usize>,
    pub inflight: Mutex<HashMap<String, Arc<OnceCell<Outcome>>>>,
    /// Per-request-type exponential backoff on upstream 5xx/timeouts: type -> (until, consecutive_failures).
    pub backoff: Mutex<HashMap<String, (f64, u32)>>,
    pub stats: Mutex<Stats>,
    pub totals: Mutex<HashMap<Lane, Counters>>,
    pub cache_cap_bytes: usize,
    /// In-memory store of closed candles per (coin, interval).
    /// Closed bars are immutable, so paper and research lanes only fetch the trailing open bar upstream.
    pub candles: Mutex<HashMap<String, Series>>,
}

#[derive(Default)]
pub struct Series {
    pub c: std::collections::BTreeMap<i64, String>,
    pub lo: i64,
    pub hi: i64,
}

const CANDLE_CAP: usize = 1_500_000;

fn series_key(req: &Value) -> String {
    let mut r = canonical(req);
    if let Some(m) = r.as_object_mut() {
        m.remove("startTime");
        m.remove("endTime");
    }
    r.to_string()
}

impl Relay {
    pub fn new(upstream: String) -> Arc<Self> {
        Arc::new(Relay {
            upstream,
            http: reqwest::Client::builder()
                .pool_max_idle_per_host(16)
                .tcp_nodelay(true)
                .timeout(Duration::from_secs(15))
                .build()
                .unwrap(),
            budget: Budget::new(),
            cache: Mutex::new(HashMap::new()),
            cache_bytes: Mutex::new(0),
            inflight: Mutex::new(HashMap::new()),
            backoff: Mutex::new(HashMap::new()),
            stats: Mutex::new(Stats::default()),
            totals: Mutex::new(HashMap::new()),
            cache_cap_bytes: 768 << 20,
            candles: Mutex::new(HashMap::new()),
        })
    }

    fn count(&self, lane: Lane, caller: &str, t: &str, f: impl Fn(&mut Counters)) {
        f(self.stats.lock().unwrap().c(lane, caller, t));
        f(self.totals.lock().unwrap().entry(lane).or_default());
    }

    fn cached(&self, key: &str) -> Option<Entry> {
        self.cache.lock().unwrap().get(key).cloned()
    }

    fn store(&self, key: String, body: Bytes) {
        let n = body.len();
        let mut c = self.cache.lock().unwrap();
        let mut b = self.cache_bytes.lock().unwrap();
        if let Some(old) = c.insert(
            key,
            Entry {
                body,
                at: Instant::now(),
            },
        ) {
            *b -= old.body.len();
        }
        *b += n;
        if *b > self.cache_cap_bytes {
            let mut v: Vec<_> = c
                .iter()
                .map(|(k, e)| (e.at, k.clone(), e.body.len()))
                .collect();
            v.sort_by_key(|x| x.0);
            for (_, k, len) in v {
                if *b <= self.cache_cap_bytes * 3 / 4 {
                    break;
                }
                c.remove(&k);
                *b -= len;
            }
        }
    }

    /// Extracts closed candles from an upstream `candleSnapshot` response and extends the covered `[lo, hi]` range.
    pub fn feed_candles(&self, v: &Value, body: &Bytes, now_ms: i64) {
        let req = &v["req"];
        let (Some(w), Some(s), Some(e)) = (
            req["interval"].as_str().and_then(interval_ms),
            req["startTime"].as_i64(),
            req["endTime"].as_i64(),
        ) else {
            return;
        };
        let Ok(arr) = serde_json::from_slice::<Vec<Value>>(body) else {
            return;
        };
        if arr.len() >= 5000 {
            return; // Truncated response at the 5,000-bar limit; coverage is unknown.
        }
        let last_closed = (now_ms - 2000).div_euclid(w) * w - w;
        let (lo, hi) = (s.div_euclid(w) * w, e.div_euclid(w) * w);
        let hi = hi.min(last_closed);
        if hi < lo {
            return;
        }
        let mut st = self.candles.lock().unwrap();
        if st.values().map(|x| x.c.len()).sum::<usize>() > CANDLE_CAP {
            st.clear();
        }
        let ser = st.entry(series_key(req)).or_default();
        if ser.c.is_empty() && ser.lo == 0 && ser.hi == 0 {
            (ser.lo, ser.hi) = (lo, hi);
        } else if lo <= ser.hi + w && hi + w >= ser.lo {
            ser.lo = ser.lo.min(lo);
            ser.hi = ser.hi.max(hi);
        } else if hi > ser.hi {
            ser.c.clear();
            (ser.lo, ser.hi) = (lo, hi);
        } else {
            return;
        }
        for c in arr {
            if let Some(t) = c["t"].as_i64() {
                if (lo..=hi).contains(&t) {
                    ser.c.insert(t, c.to_string());
                }
            }
        }
    }

    /// Serves a `candleSnapshot` request from the closed-candle store when covered, fetching only the open tail upstream.
    async fn candle_from_store(
        self: &Arc<Self>,
        lane: Lane,
        caller: &str,
        v: &Value,
        max_wait: Option<f64>,
    ) -> Option<(StatusCode, &'static str, Bytes, f64)> {
        let req = v.get("req")?;
        let w = interval_ms(req["interval"].as_str()?)?;
        let (s, e) = (req["startTime"].as_i64()?, req["endTime"].as_i64()?);
        let now_ms = (now_s() * 1000.0) as i64;
        let (s_al, e_al) = (s.div_euclid(w) * w, e.div_euclid(w) * w);
        if e_al < s_al || (e_al - s_al) / w + 1 > 5000 {
            return None;
        }
        let last_closed = (now_ms - 2000).div_euclid(w) * w - w;
        let closed_end = e_al.min(last_closed);
        let mut parts: Vec<String> = {
            let st = self.candles.lock().unwrap();
            let ser = st.get(&series_key(req))?;
            if closed_end >= s_al && !(ser.lo <= s_al && ser.hi >= closed_end) {
                return None;
            }
            if closed_end >= s_al {
                ser.c
                    .range(s_al..=closed_end)
                    .map(|(_, x)| x.clone())
                    .collect()
            } else {
                vec![]
            }
        };
        if e_al <= closed_end {
            self.count(lane, caller, "candleSnapshot", |c| c.hit += 1);
        } else {
            let mut tv = v.clone();
            tv["req"]["startTime"] = json!(closed_end.max(s_al - w) + w);
            let (code, how, body, retry) = self
                .handle_cached(lane, caller, &tv, "candleSnapshot", max_wait, false)
                .await;
            if code != StatusCode::OK {
                return Some((code, how, body, retry));
            }
            let arr: Vec<Value> = serde_json::from_slice(&body).ok()?;
            for c in arr {
                let t = c["t"].as_i64()?;
                if t > closed_end && (s_al..=e_al).contains(&t) {
                    parts.push(c.to_string());
                }
            }
        }
        Some((
            StatusCode::OK,
            "store",
            Bytes::from(format!("[{}]", parts.join(","))),
            0.0,
        ))
    }

    /// Evicts cache entries older than 24 hours plus the maximum stale grace window.
    pub fn sweep(&self) {
        let mut c = self.cache.lock().unwrap();
        let mut b = self.cache_bytes.lock().unwrap();
        let before = c.len();
        c.retain(|_, e| {
            let keep = e.at.elapsed().as_secs_f64() < 86400.0 + 600.0;
            if !keep {
                *b -= e.body.len();
            }
            keep
        });
        let _ = before;
    }

    pub async fn handle(
        self: &Arc<Self>,
        lane: Lane,
        caller: &str,
        body: &[u8],
        max_wait: Option<f64>,
    ) -> (StatusCode, &'static str, Bytes, f64) {
        self.handle_opts(lane, caller, body, max_wait, false).await
    }

    /// Handles a request. When `fresh` is true (`x-fresh: 1`), stale fallback is disabled
    /// and the request waits up to `max_wait` for budget to fetch from upstream.
    pub async fn handle_opts(
        self: &Arc<Self>,
        lane: Lane,
        caller: &str,
        body: &[u8],
        max_wait: Option<f64>,
        fresh: bool,
    ) -> (StatusCode, &'static str, Bytes, f64) {
        let t0 = Instant::now();
        let r = self.handle_inner(lane, caller, body, max_wait, fresh).await;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        self.stats
            .lock()
            .unwrap()
            .lat_ms
            .entry(lane)
            .or_default()
            .push(ms as f32);
        r
    }

    async fn handle_inner(
        self: &Arc<Self>,
        lane: Lane,
        caller: &str,
        body: &[u8],
        max_wait: Option<f64>,
        fresh: bool,
    ) -> (StatusCode, &'static str, Bytes, f64) {
        let v: Value = match serde_json::from_slice(body) {
            Ok(v @ Value::Object(_)) => v,
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    "bad",
                    Bytes::from_static(b"{\"error\":\"bad_json\"}"),
                    0.0,
                )
            }
        };
        if v.get("action").is_some() || v.get("signature").is_some() {
            // Never relay signed or order/exchange payloads.
            return (
                StatusCode::FORBIDDEN,
                "bad",
                Bytes::from_static(b"{\"error\":\"exchange_not_relayed\"}"),
                0.0,
            );
        }
        let t = typ(&v).to_string();
        self.count(lane, caller, &t, |c| c.req += 1);
        if t == "candleSnapshot" && matches!(lane, Lane::Research | Lane::Paper) {
            if let Some(r) = self.candle_from_store(lane, caller, &v, max_wait).await {
                return r;
            }
        }
        self.handle_cached(lane, caller, &v, &t, max_wait, fresh)
            .await
    }

    async fn handle_cached(
        self: &Arc<Self>,
        lane: Lane,
        caller: &str,
        v: &Value,
        t: &str,
        max_wait: Option<f64>,
        fresh: bool,
    ) -> (StatusCode, &'static str, Bytes, f64) {
        let (v, t) = (v.clone(), t.to_string());
        let now_ms = (now_s() * 1000.0) as i64;
        let ttl = ttl(&v, lane, now_ms);
        let key = cache_key(&v);
        let cached = self.cached(&key);
        if let Some(e) = &cached {
            if ttl > 0.0 && e.at.elapsed().as_secs_f64() < ttl {
                self.count(lane, caller, &t, |c| c.hit += 1);
                return (StatusCode::OK, "hit", e.body.clone(), 0.0);
            }
        }
        let stale = |relay: &Relay, f: &Fail| -> Option<(StatusCode, &'static str, Bytes, f64)> {
            if fresh {
                return None;
            }
            let e = cached.as_ref()?;
            if e.at.elapsed().as_secs_f64() < ttl.max(1.0) + lane.stale_ok() && lane != Lane::Live {
                relay.count(lane, caller, &t, |c| c.stale += 1);
                let _ = f;
                Some((StatusCode::OK, "stale", e.body.clone(), 0.0))
            } else {
                None
            }
        };
        // Per-type backoff on recent upstream 5xx/timeouts (never applied to the live lane).
        if lane != Lane::Live {
            let bo = self.backoff.lock().unwrap().get(&t).copied();
            if let Some((until, _)) = bo {
                let wait = until - now_s();
                if wait > 0.0 {
                    let f = Fail {
                        status: 503,
                        reason: "backoff".into(),
                        retry_after: wait,
                    };
                    if let Some(r) = stale(self, &f) {
                        return r;
                    }
                    self.count(lane, caller, &t, |c| c.denied += 1);
                    return fail_resp(&f);
                }
            }
        }
        // Coalesce identical in-flight requests into a single upstream call (except live account reads).
        let fkey = if lane == Lane::Live && is_user(&v) {
            format!("{}|{}|{}", lane.name(), key, now_ms ^ (rand_u32() as i64))
        } else {
            // Keep `fresh` requests in a separate coalescing slot so they do not piggyback on a 0-wait stale-capable leader.
            format!(
                "{}|{}{}",
                lane.name(),
                if fresh { "fresh|" } else { "" },
                key
            )
        };
        let cell = {
            let mut m = self.inflight.lock().unwrap();
            m.entry(fkey.clone())
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .clone()
        };
        let leader = std::sync::atomic::AtomicBool::new(false);
        let out = cell
            .get_or_init(|| {
                leader.store(true, std::sync::atomic::Ordering::Relaxed);
                // When a usable stale entry exists on a non-live lane, do not block waiting for budget (stale-while-revalidate).
                let has_stale = lane != Lane::Live
                    && !fresh
                    && cached.as_ref().is_some_and(|e| {
                        e.at.elapsed().as_secs_f64() < ttl.max(1.0) + lane.stale_ok()
                    });
                self.fetch(
                    lane,
                    caller,
                    &v,
                    &t,
                    if has_stale {
                        0.0
                    } else {
                        max_wait.unwrap_or(lane.max_wait())
                    },
                )
            })
            .await
            .clone();
        if leader.load(std::sync::atomic::Ordering::Relaxed) {
            self.inflight.lock().unwrap().remove(&fkey);
            if let Ok(b) = &out {
                if lane != Lane::Live || !is_user(&v) {
                    self.store(key.clone(), b.clone());
                }
                if t == "candleSnapshot" {
                    self.feed_candles(&v, b, now_ms);
                }
            }
        } else {
            self.count(lane, caller, &t, |c| c.coalesced += 1);
        }
        match out {
            Ok(b) => (
                StatusCode::OK,
                if leader.into_inner() {
                    "miss"
                } else {
                    "coalesced"
                },
                b,
                0.0,
            ),
            Err(f) => {
                if let Some(r) = stale(self, &f) {
                    return r;
                }
                fail_resp(&f)
            }
        }
    }

    async fn fetch(&self, lane: Lane, caller: &str, v: &Value, t: &str, max_wait: f64) -> Outcome {
        let weight = request_weight(v);
        let reserve = response_reserve(v);
        let deadline = now_s() + max_wait;
        loop {
            match self.budget.acquire(weight, reserve, lane) {
                BudgetAnswer::Allowed => break,
                BudgetAnswer::Wait { wait_s, reason } => {
                    let left = deadline - now_s();
                    if left <= 0.0 {
                        self.count(lane, caller, t, |c| c.denied += 1);
                        return Err(Fail {
                            status: 429,
                            reason: format!("budget_{reason}"),
                            retry_after: wait_s.max(0.5),
                        });
                    }
                    // Sleep at least 10ms without clamp() since `left` can be smaller than 0.01.
                    tokio::time::sleep(Duration::from_secs_f64(wait_s.min(left).max(0.01))).await;
                }
            }
        }
        self.count(lane, caller, t, |c| {
            c.upstream += 1;
            c.weight += weight
        });
        let t0 = Instant::now();
        let r = self
            .http
            .post(&self.upstream)
            .header("Content-Type", "application/json")
            .body(v.to_string())
            .send()
            .await;
        let r = match r {
            Ok(r) => r,
            Err(e) => {
                self.budget.extra(reserve, lane);
                self.count(lane, caller, t, |c| c.err += 1);
                let wait = self.bump_backoff(t);
                return Err(Fail {
                    status: 504,
                    reason: format!("upstream_io {}", e.without_url()),
                    retry_after: wait,
                });
            }
        };
        let status = r.status().as_u16();
        let retry_after = r
            .headers()
            .get("retry-after")
            .and_then(|h| h.to_str().ok())
            .map(String::from);
        let bytes = r.bytes().await;
        self.stats
            .lock()
            .unwrap()
            .up_lat_ms
            .entry(lane)
            .or_default()
            .push((t0.elapsed().as_secs_f64() * 1000.0) as f32);
        if status == 429 {
            self.count(lane, caller, t, |c| c.u429 += 1);
            let d = self.budget.report_429(retry_after);
            return Err(Fail {
                status: 429,
                reason: "upstream_429".into(),
                retry_after: d,
            });
        }
        let bytes = match bytes {
            Ok(b) if (200..300).contains(&status) => b,
            _ => {
                self.count(lane, caller, t, |c| c.err += 1);
                if status >= 500 || status == 0 {
                    let wait = self.bump_backoff(t);
                    return Err(Fail {
                        status: 502,
                        reason: format!("upstream_{status}"),
                        retry_after: wait,
                    });
                }
                // Do not trigger backoff on 4xx client errors; return status as-is.
                return Err(Fail {
                    status,
                    reason: "upstream_4xx".into(),
                    retry_after: 0.0,
                });
            }
        };
        let extra = serde_json::from_slice::<Value>(&bytes)
            .map(|resp| response_extra(v, &resp))
            .unwrap_or(reserve);
        self.budget.extra(extra, lane);
        if extra > 0 {
            self.count(lane, caller, t, |c| c.weight += extra);
        }
        self.backoff.lock().unwrap().remove(t);
        Ok(bytes)
    }

    fn bump_backoff(&self, t: &str) -> f64 {
        let mut m = self.backoff.lock().unwrap();
        let e = m.entry(t.to_string()).or_insert((0.0, 0));
        e.1 += 1;
        let d = (0.5 * 2f64.powi(e.1.min(6) as i32)).min(30.0);
        e.0 = now_s() + d;
        d
    }

    pub fn status(&self) -> Value {
        let tot = self.totals.lock().unwrap();
        let mut lanes = Map::new();
        for (l, c) in tot.iter() {
            let hit_rate = if c.req > 0 {
                (c.hit + c.coalesced + c.stale) as f64 / c.req as f64
            } else {
                0.0
            };
            lanes.insert(l.name().into(), json!({"req": c.req, "hit": c.hit, "stale": c.stale, "coalesced": c.coalesced,
                "upstream": c.upstream, "u429": c.u429, "err": c.err, "denied": c.denied, "weight": c.weight, "hit_rate": hit_rate}));
        }
        json!({"lanes": lanes, "cache_n": self.cache.lock().unwrap().len(), "cache_bytes": *self.cache_bytes.lock().unwrap(),
               "backoff": self.backoff.lock().unwrap().iter()
               .filter(|(_, v)| v.0 > now_s()).map(|(k, v)| (k.clone(), json!(v.0 - now_s()))).collect::<Map<_, _>>()})
    }
}

fn rand_u32() -> u32 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(now_s().to_bits());
    h.finish() as u32
}

fn fail_resp(f: &Fail) -> (StatusCode, &'static str, Bytes, f64) {
    let body = json!({"error": f.reason, "retry_after": f.retry_after}).to_string();
    (
        StatusCode::from_u16(f.status).unwrap_or(StatusCode::BAD_GATEWAY),
        "fail",
        Bytes::from(body),
        f.retry_after,
    )
}

// ---------------- HTTP ----------------

async fn info_path(
    State(r): State<Arc<Relay>>,
    Path((lane, caller)): Path<(String, String)>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(lane) = Lane::parse(&lane) else {
        return (StatusCode::NOT_FOUND, "{\"error\":\"lane\"}").into_response();
    };
    serve(r, lane, &clean_caller(&caller), &h, body).await
}

async fn info_hdr(State(r): State<Arc<Relay>>, h: HeaderMap, body: Bytes) -> Response {
    let lane = h
        .get("x-lane")
        .and_then(|v| v.to_str().ok())
        .and_then(Lane::parse)
        .unwrap_or(Lane::Research);
    let caller = clean_caller(
        h.get("x-caller")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("unknown"),
    );
    serve(r, lane, &caller, &h, body).await
}

async fn serve(r: Arc<Relay>, lane: Lane, caller: &str, h: &HeaderMap, body: Bytes) -> Response {
    let max_wait = h
        .get("x-max-wait")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<f64>().ok());
    let fresh = h
        .get("x-fresh")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| s == "1");
    let (code, how, b, retry) = r.handle_opts(lane, caller, &body, max_wait, fresh).await;
    let mut resp = (code, b).into_response();
    let hd = resp.headers_mut();
    hd.insert("content-type", HeaderValue::from_static("application/json"));
    hd.insert("x-relay", HeaderValue::from_static(how));
    if retry > 0.0 {
        if let Ok(v) = HeaderValue::from_str(&format!("{}", retry.ceil() as u64)) {
            hd.insert("retry-after", v);
        }
    }
    resp
}

pub fn router(r: Arc<Relay>) -> Router {
    Router::new()
        .route("/info", post(info_hdr))
        .route("/{lane}/{caller}/info", post(info_path))
        .route("/health", get(|| async { "ok" }))
        .route(
            "/stats",
            get(|State(r): State<Arc<Relay>>| async move { axum::Json(r.status()) }),
        )
        .with_state(r)
}
