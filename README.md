# hypersluice

A rate-limit-aware local proxy for Hyperliquid's read-only `/info` API: priority lanes, a shared weight bucket, caching and request coalescing.

[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![CI](https://github.com/yossy1zip/hypersluice/actions/workflows/ci.yml/badge.svg)](https://github.com/yossy1zip/hypersluice/actions/workflows/ci.yml)
[![Rust 2021](https://img.shields.io/badge/rust-2021%20edition-orange.svg)](https://www.rust-lang.org/)

```mermaid
flowchart LR
    subgraph Clients["Local bots & scripts"]
        L["live bots"]
        S["signal workers"]
        P["paper traders"]
        R["research & backtests"]
    end

    subgraph Sluice["hypersluice (127.0.0.1:18877)"]
        direction TB
        Q["Priority lanes: live > signal > paper > research"]
        C["Cache, closed-candle store & in-flight coalescing"]
        B["60s weight bucket (live 100% | signal & paper 75% | research 37.5% + 60/min floor)"]
        Q --> C
        C -- "cache miss" --> B
    end

    HL["Hyperliquid /info (1,200 weight/min per IP)"]

    L --> Q
    S --> Q
    P --> Q
    R --> Q
    B --> HL
```

## Why

Hyperliquid enforces an IP-based rate limit of 1,200 weight per minute across `/info` requests, plus extra weight proportional to response array length on endpoints like `candleSnapshot` and fill history.

When live bots, signal workers, paper runners, and ad-hoc backtests run on the same host, each process sees only its own traffic. A burst of historical candle downloads from a research script can drain the shared IP quota and leave live state checks hitting `429 Too Many Requests`.

`hypersluice` sits on loopback in front of those processes. It tracks weight in one place, reserves headroom for higher-priority lanes, collapses identical in-flight calls, and serves short-lived market snapshots and immutable history from memory.

## Quick start

Requires Rust (2021 edition).

**1. Build**

```bash
cargo build --release
```

**2. Run**

```bash
./target/release/hypersluice --listen 127.0.0.1:18877 --live-cap 1000
```

**3. Query through a lane**

```bash
curl -i -X POST http://127.0.0.1:18877/signal/monitor/info \
  -H "Content-Type: application/json" \
  -d '{"type":"allMids"}'
```

## How it meters traffic

### Priority lanes

Every request enters one of four lanes: `live > signal > paper > research`.

`--live-cap` sets the 60-second sliding-window ceiling for `live` (clamped to `50..=1150`, default `400`). Each lower lane gets a smaller share of that bucket so background traffic slows down before live bots are affected:

| Lane | 60s window ceiling | Default max wait | Stale fallback grace |
| --- | --- | --- | --- |
| `live` | 100% of cap | 1s | Disabled (0s) |
| `signal` | 75% of cap | 5s | 3s |
| `paper` | 75% of cap | 30s | 30s |
| `research` | 37.5% of cap (75% up to 60/min floor) | 90s | 600s |

The 60 weight/min floor for `research` keeps background jobs moving slowly even when `signal` and `paper` occupy the middle band.

### Weight accounting, caching, and backoff

- **Weight**: Reserves base weight (`2` for `allMids`, `l2Book`, `clearinghouseState`, `spotClearinghouseState`, `orderStatus`, `exchangeStatus`; `60` for `userRole`; `20` for all other types) plus a conservative response-size estimate, then reconciles against actual array length (`len / 60` for `candleSnapshot`, `len / 20` for list endpoints).
- **Coalescing**: Identical concurrent requests on the same lane share one upstream call (`x-relay: coalesced`). JSON keys are canonicalized and `candleSnapshot` timestamps are floored to bar boundaries. Live user-account reads are never cached or coalesced.
- **Caching & candle store**: In-memory cache (up to 768 MiB) with per-type, per-lane TTLs (`0.5s`–`60s` for live market data, `24h` for closed candles and old `fundingHistory`). For `paper` and `research` `candleSnapshot` calls, closed bars are stored per `(coin, interval)` so overlapping queries only fetch the trailing open bar upstream (`x-relay: store`).
- **429 & 5xx handling**: An upstream `429` pauses all lanes for `Retry-After` (clamped to `10..=120s`). Upstream `5xx` errors and timeouts trigger per-type exponential backoff (`1s` to `30s`) on non-`live` lanes; `4xx` responses pass through as-is. Non-`live` lanes fall back to expired cache within `stale_ok` (`x-relay: stale`) unless the caller sends `x-fresh: 1`.

## Configuration

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `127.0.0.1:18877` | Loopback socket address to bind. Non-loopback addresses are rejected. |
| `--upstream` | `https://api.hyperliquid.xyz/info` | Upstream Hyperliquid `/info` URL. |
| `--live-cap` | `400` | Per-minute weight cap for `live` in the 60-second sliding window (`50..=1150`). |
| `--stats-dir` | `./hypersluice-stats` | Directory for `stats_1m.jsonl` and `status.json`. |
| `--influx` | *(empty)* | Optional InfluxDB v1 write URL for per-minute metrics (`hypersluice`, `hypersluice_lat`). |

### HTTP routes and headers

Send `/info` requests to either:

- `POST /<lane>/<caller>/info` (works directly as an SDK base URL: `http://127.0.0.1:18877/<lane>/<caller>`)
- `POST /info` with `x-lane` (defaults to `research`) and `x-caller` (defaults to `unknown`)

| Header | Direction | Purpose |
| --- | --- | --- |
| `x-max-wait` | Request | Override the lane's default budget wait timeout in seconds (e.g. `2.5`). |
| `x-fresh` | Request | Set to `1` to disable stale cache fallback. |
| `x-relay` | Response | Outcome tag: `hit`, `miss`, `coalesced`, `stale`, `store`, `fail`, or `bad`. |
| `retry-after` | Response | Suggested retry delay in seconds on `429` or `503`. |

Utility endpoints: `GET /health` returns `ok`; `GET /stats` returns JSON counters, cache size, and active backoffs.

## Client examples

### curl

```bash
# Market mids on the signal lane
curl -i -X POST http://127.0.0.1:18877/signal/monitor/info \
  -H "Content-Type: application/json" \
  -d '{"type":"allMids"}'

# Fresh funding snapshot on the research lane (no stale fallback, 15s wait budget)
curl -i -X POST http://127.0.0.1:18877/research/collector/info \
  -H "Content-Type: application/json" \
  -H "x-fresh: 1" \
  -H "x-max-wait: 15" \
  -d '{"type":"predictedFundings"}'

# Health check and live stats
curl http://127.0.0.1:18877/health
curl http://127.0.0.1:18877/stats
```

### Python

With `requests`:

```python
import requests

SLUICE = "http://127.0.0.1:18877"

resp = requests.post(
    f"{SLUICE}/paper/backtest/info",
    json={"type": "l2Book", "coin": "BTC"},
    headers={"x-max-wait": "10"},
    timeout=15,
)
resp.raise_for_status()
print(resp.headers.get("x-relay"), resp.json()["coin"])
```

With the official `hyperliquid-python-sdk` (read-only `Info` client):

```python
from hyperliquid.info import Info

info = Info(base_url="http://127.0.0.1:18877/live/mybot", skip_ws=True)
mids = info.all_mids()
```

Keep order placement (`Exchange`) pointed directly at Hyperliquid's official URL.

## FAQ

**Does `hypersluice` bypass Hyperliquid's rate limits?**
No. It only distributes a single IP's official Hyperliquid rate-limit quota across local processes; it is not a tool for increasing or bypassing that quota.

**Can I route `/exchange` or signed order payloads through it?**
No. Any JSON body containing `action` or `signature` is rejected with `403 Forbidden` (`{"error":"exchange_not_relayed"}`). Keep signing and order submission pointed directly at Hyperliquid.

**What should `--live-cap` be set to?**
The default (`400`) is conservative for hosts where other processes still talk to Hyperliquid directly. If every `/info` caller on the IP goes through `hypersluice`, raising it to `1000`–`1100` uses most of the 1,200/min quota while keeping a small buffer.

**Why does `--listen` refuse non-loopback addresses, and does the cache survive restarts?**
`hypersluice` has no built-in authentication or TLS, so binding is restricted to loopback by design. Both the response cache and the closed-candle store live purely in RAM and start empty after a restart.

## License

Dual-licensed under either of:

- MIT License ([LICENSE-MIT](LICENSE-MIT))
- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))

at your option.
