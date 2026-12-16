//! `quantum-scrape` — two scrapes of `fluxor-collect` → a JSON baseline record.
//!
//! A checked-in, dependency-free runner, so baselines are reproducible and
//! cross-project comparable. The node exports its telemetry ring to
//! `fluxor-collect`, which serves it as Prometheus text; this reads that at
//! window start and end, computes counter deltas + final gauges, and writes
//! a JSON record carrying the provenance a baseline has to be read against:
//! git SHA, config hash, target, run id, and workload parameters.
//!
//! Usage:
//!   quantum-scrape --host 127.0.0.1:9464 --window 12 \
//!       --config examples/rig/pi5_kafka_bench.yaml --target pi5 \
//!       --label kafka-produce --workload "conns=64,acks=all" \
//!       --out tests/hardware/baselines/kafka-produce-$(date +%Y%m%d).json
//!
//! Any unknown/missing flag prints usage. `--out -` writes JSON to stdout.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use quantum_bench::{fnv1a64, http_get, json_str, JsonObj, Snapshot};

struct Args {
    host: String,
    path: String,
    window_secs: u64,
    config: Option<String>,
    target: String,
    label: String,
    workload: String,
    out: String,
}

fn usage() -> ! {
    eprintln!(
        "quantum-scrape --host <addr:port> [--window N] [--path /metrics]\n\
         \x20  [--config <yaml>] [--target <name>] [--label <name>]\n\
         \x20  [--workload <k=v,...>] [--out <file|->]"
    );
    std::process::exit(2);
}

fn parse_args() -> Args {
    let mut a = Args {
        host: String::new(),
        path: "/metrics".to_string(),
        window_secs: 10,
        config: None,
        target: "linux".to_string(),
        label: "run".to_string(),
        workload: String::new(),
        out: "-".to_string(),
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut next = || it.next().unwrap_or_else(|| usage());
        match flag.as_str() {
            "--host" => a.host = next(),
            "--path" => a.path = next(),
            "--window" => a.window_secs = next().parse().unwrap_or_else(|_| usage()),
            "--config" => a.config = Some(next()),
            "--target" => a.target = next(),
            "--label" => a.label = next(),
            "--workload" => a.workload = next(),
            "--out" => a.out = next(),
            "-h" | "--help" => usage(),
            other => {
                eprintln!("unknown flag: {other}");
                usage();
            }
        }
    }
    if a.host.is_empty() {
        usage();
    }
    a
}

fn git_sha() -> String {
    // Keep the benchmark tool independent of repository state. CI/release
    // automation can inject provenance without the runner invoking Git.
    std::env::var("BUILD_GIT_SHA").unwrap_or_else(|_| "unknown".to_string())
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// A failed scrape is a hard error: substituting an empty snapshot would turn
/// the window deltas into full lifetime counters while still exiting 0,
/// silently poisoning the baseline record.
fn scrape(host: &str, path: &str, which: &str) -> Snapshot {
    let body = http_get(host, path, Duration::from_secs(5)).unwrap_or_else(|e| {
        eprintln!("[scrape] {which} scrape http error: {e}");
        std::process::exit(1);
    });
    match Snapshot::parse(&String::from_utf8_lossy(&body)) {
        Ok(snapshot) => snapshot,
        Err(e) => {
            eprintln!("[scrape] {which} scrape parse error: {e}");
            std::process::exit(1);
        }
    }
}

fn main() {
    let a = parse_args();

    let config_hash = a
        .config
        .as_ref()
        .and_then(|p| std::fs::read(p).ok())
        .map(|b| format!("{:016x}", fnv1a64(&b)))
        .unwrap_or_else(|| "none".to_string());

    eprintln!("[scrape] start window: {} ({}s)", a.host, a.window_secs);
    let start = scrape(&a.host, &a.path, "start");
    // Emitted as `elapsed_secs`: the real inter-sample interval is the sleep
    // plus the end scrape's HTTP round-trip, so downstream rate math must
    // divide the deltas by this, not by the nominal `window_secs`.
    let window_start = Instant::now();
    std::thread::sleep(Duration::from_secs(a.window_secs));
    let end = scrape(&a.host, &a.path, "end");
    let elapsed_secs = window_start.elapsed().as_secs_f64();
    eprintln!(
        "[scrape] end window: {} start-records, {} end-records",
        start.by_series.len(),
        end.by_series.len()
    );

    // Totals as how far they moved in the window, levels as they ended.
    let metric_objs: Vec<String> = end
        .by_series
        .iter()
        .map(|(series, &(kind, value))| {
            let moved = if kind.is_total() {
                end.delta(&start, series)
            } else {
                value
            };
            JsonObj::new()
                .str("series", series)
                .str("kind", kind.name())
                .num("start", start.get(series).unwrap_or(0))
                .num("end", value)
                .num("delta_or_value", moved)
                .render()
        })
        .collect();
    let metrics_arr = format!("[{}]", metric_objs.join(","));

    let record = JsonObj::new()
        .str("schema", "quantum-bench/2")
        .str("label", &a.label)
        .str("target", &a.target)
        .str("host", &a.host)
        .str("build_git_sha", &git_sha())
        .str("config", a.config.as_deref().unwrap_or(""))
        .str("config_hash", &config_hash)
        .num("run_id_unix", now_unix())
        .num("window_secs", a.window_secs)
        .num("elapsed_secs", format!("{elapsed_secs:.3}"))
        .str("workload", &a.workload)
        .num("start_record_count", start.by_series.len())
        .num("end_record_count", end.by_series.len())
        .raw("metrics", metrics_arr)
        .render();

    if a.out == "-" {
        println!("{record}");
    } else {
        match std::fs::write(&a.out, format!("{record}\n")) {
            Ok(()) => eprintln!("[scrape] wrote {}", a.out),
            Err(e) => {
                eprintln!("[scrape] write {}: {e}", json_str(&a.out));
                std::process::exit(1);
            }
        }
    }
}
