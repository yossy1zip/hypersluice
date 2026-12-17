//! HTTP relay server for Hyperliquid public `/info` requests (see `lib.rs` for details).
use clap::Parser;
use hypersluice::{now_s, router, Relay};
use std::{io::Write, net::SocketAddr, path::PathBuf, time::Duration};

#[derive(Parser)]
#[command(
    name = "hypersluice",
    about = "Rate-limited local HTTP relay for Hyperliquid public /info requests"
)]
struct Cli {
    /// Loopback address to bind the HTTP server to
    #[arg(long, default_value = "127.0.0.1:18877")]
    listen: SocketAddr,
    /// Upstream Hyperliquid /info endpoint URL
    #[arg(long, default_value = "https://api.hyperliquid.xyz/info")]
    upstream: String,
    /// Directory for per-minute stats and status snapshots
    #[arg(long, default_value = "./hypersluice-stats")]
    stats_dir: PathBuf,
    /// Optional InfluxDB v1 write endpoint (leave empty to disable)
    #[arg(long, default_value = "")]
    influx: String,
    /// Per-minute weight cap for the live lane in the 60-second sliding window (signal and paper use 3/4, research uses 3/8)
    #[arg(long, default_value_t = 400)]
    live_cap: u64,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    if !cli.listen.ip().is_loopback() {
        return Err("listen must be loopback".into());
    }
    hypersluice::LIVE_CAP.store(
        cli.live_cap.clamp(50, 1150),
        std::sync::atomic::Ordering::Relaxed,
    );
    let relay = Relay::new(cli.upstream);
    std::fs::create_dir_all(&cli.stats_dir)?;
    let r2 = relay.clone();
    let dir = cli.stats_dir.clone();
    let influx = cli.influx.clone();
    tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let mut sweep_n = 0u32;
        loop {
            let now = now_s();
            let next = (now / 60.0).floor() * 60.0 + 60.0;
            tokio::time::sleep(Duration::from_secs_f64(next - now)).await;
            let ts = next as i64 - 60;
            let (row, lines) = r2.stats.lock().unwrap().drain(ts);
            let mut row = row;
            row["status"] = r2.status();
            if let Ok(mut f) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("stats_1m.jsonl"))
            {
                let _ = writeln!(f, "{row}");
            }
            let _ = std::fs::write(dir.join("status.json"), r2.status().to_string());
            if !influx.is_empty() && !lines.is_empty() {
                let _ = http.post(&influx).body(lines.join("\n")).send().await;
            }
            sweep_n += 1;
            if sweep_n.is_multiple_of(5) {
                r2.sweep();
            }
        }
    });
    let listener = tokio::net::TcpListener::bind(cli.listen).await?;
    axum::serve(listener, router(relay)).await?;
    Ok(())
}
