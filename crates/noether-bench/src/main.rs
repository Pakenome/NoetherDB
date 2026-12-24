//! Measures the latency of the storage, inside this process and without a network.
//!
//! ```text
//! cargo run --release -p noether-bench -- --rate 2000 --get 95 --put 5
//! ```

use std::ops::Bound;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use std::{env, fs, io, thread};

use noether_bench::{Load, Outcome, run, variation};
use noether_storage::{Db, MAX_SCAN, MAX_VALUE, Namespace, Options};

const HELP: &str = "\
Measures the latency of the storage at a constant rate.

  --rate N         operations per second [1000]
  --get N          share of reads of one key [50]
  --put N          share of writes that replace a value [50]
  --scan N         share of range scans [0]
  --scan-items N   items per scan [100]
  --threads N      operations in progress at once [64]
  --keys N         keys in the database [1000000]
  --value N        bytes per value [100]
  --cache-pages N  pages of 4 KiB in memory [65536]
  --log-mib N      largest size of the log [1024]
  --warmup N       seconds before measuring [30]
  --seconds N      seconds measured [30]
  --runs N         runs [3]
  --dir PATH       where to create the temporary database [system default]";

const KINDS: [&str; 3] = ["get", "put", "scan"];
const PERCENTILES: [f64; 3] = [50.0, 99.0, 99.9];
/// Above this, runs differ too much to compare anything with them.
const MAX_VARIATION: f64 = 0.10;

type Failure = Box<dyn std::error::Error + Send + Sync>;

struct Settings {
    rate: u64,
    shares: [u64; 3],
    scan_items: usize,
    threads: usize,
    keys: u64,
    value: usize,
    cache_pages: usize,
    log_mib: u64,
    warmup: u64,
    seconds: u64,
    runs: usize,
    dir: PathBuf,
}

fn main() -> ExitCode {
    if env::args().any(|arg| arg == "--help") {
        println!("{HELP}");
        return ExitCode::SUCCESS;
    }
    match parse(env::args().skip(1)).and_then(|settings| measure(&settings)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<Settings, Failure> {
    let mut s = Settings {
        rate: 1000,
        shares: [50, 50, 0],
        scan_items: 100,
        threads: 64,
        keys: 1_000_000,
        value: 100,
        cache_pages: 65536,
        log_mib: 1024,
        warmup: 30,
        seconds: 30,
        runs: 3,
        dir: env::temp_dir(),
    };
    while let Some(name) = args.next() {
        let value = args.next().ok_or(format!("{name} needs a value"))?;
        if name == "--dir" {
            s.dir = value.into();
            continue;
        }
        let n: u64 = value
            .parse()
            .map_err(|_| format!("{name} needs a number"))?;
        match &name[..] {
            "--rate" => s.rate = n,
            "--get" => s.shares[0] = n,
            "--put" => s.shares[1] = n,
            "--scan" => s.shares[2] = n,
            "--scan-items" => s.scan_items = n as usize,
            "--threads" => s.threads = n as usize,
            "--keys" => s.keys = n,
            "--value" => s.value = n as usize,
            "--cache-pages" => s.cache_pages = n as usize,
            "--log-mib" => s.log_mib = n,
            "--warmup" => s.warmup = n,
            "--seconds" => s.seconds = n,
            "--runs" => s.runs = n as usize,
            _ => return Err(format!("unknown option {name}; see --help").into()),
        }
    }
    let valid = [
        ("--rate", (1..=10_000_000).contains(&s.rate)),
        ("--threads", (1..=4096).contains(&s.threads)),
        ("--keys", (1..=1 << 40).contains(&s.keys)),
        ("--value", s.value <= MAX_VALUE),
        ("--scan-items", (1..=MAX_SCAN).contains(&s.scan_items)),
        ("--log-mib", (1..=1 << 20).contains(&s.log_mib)),
        ("--warmup", s.warmup <= 86400),
        ("--seconds", (1..=86400).contains(&s.seconds)),
        ("--runs", (1..=100).contains(&s.runs)),
        ("the shares", s.shares.iter().all(|n| *n <= 1000)),
        ("the shares", s.shares.iter().sum::<u64>() > 0),
    ];
    match valid.iter().find(|(_, valid)| !valid) {
        Some((what, _)) => Err(format!("{what}: value out of range").into()),
        None => Ok(s),
    }
}

/// Directory that is removed at the end, even after an error.
struct Temporary(PathBuf);

impl Drop for Temporary {
    fn drop(&mut self) {
        if let Err(e) = fs::remove_dir_all(&self.0) {
            eprintln!("could not remove {}: {e}", self.0.display());
        }
    }
}

fn measure(s: &Settings) -> Result<(), Failure> {
    let name = format!("noether-bench-{}", std::process::id());
    // Fails if it exists, so nothing that was already there is removed.
    let dir = s.dir.join(name);
    fs::create_dir(&dir)?;
    let dir = Temporary(dir);
    let mut options = Options::default();
    options.cache_pages = s.cache_pages;
    options.max_log_size = s.log_mib << 20;
    let db = Db::open(dir.0.join("db"), options)?;
    let space = db.create_namespace(b"bench")?;
    fill(s, &space)?;
    db.checkpoint()?;

    let load = Load {
        rate: s.rate,
        threads: s.threads,
        warmup: Duration::from_secs(s.warmup),
        duration: Duration::from_secs(s.seconds),
        grace: Duration::from_secs(10),
    };
    let mut outcomes = Vec::new();
    for number in 0..s.runs {
        eprintln!("run {} of {}", number + 1, s.runs);
        let seed = mix(number as u64 + 1);
        let outcome = run(&load, KINDS.len(), |n| operate(s, &space, seed ^ mix(n)))?;
        outcomes.push(outcome);
    }
    report(s, &load, &outcomes);
    db.close()?;
    Ok(())
}

/// Every key is written once, as fast as possible.
fn fill(s: &Settings, space: &Namespace) -> Result<(), Failure> {
    let start = Instant::now();
    let next = AtomicU64::new(0);
    thread::scope(|scope| {
        let work = || -> Result<(), Failure> {
            loop {
                let n = next.fetch_add(1, Ordering::Relaxed);
                if n >= s.keys {
                    return Ok(());
                }
                space.put(&key(n), &value(s.value, n))?;
            }
        };
        let threads: Vec<_> = (0..s.threads.max(64)).map(|_| scope.spawn(work)).collect();
        for thread in threads {
            thread
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
        }
        Ok::<_, Failure>(())
    })?;
    eprintln!("wrote {} keys in {:.1?}", s.keys, start.elapsed());
    Ok(())
}

/// One operation, chosen by a random number. Returns its position in [`KINDS`].
fn operate(s: &Settings, space: &Namespace, random: u64) -> Result<usize, Failure> {
    let mut choice = random % s.shares.iter().sum::<u64>();
    let mut kind = 0;
    while choice >= s.shares[kind] {
        choice -= s.shares[kind];
        kind += 1;
    }
    // Another part of the randomness, so that the key does not depend on the kind.
    let n = mix(random) % s.keys;
    match kind {
        0 => match space.get(&key(n))? {
            Some(found) if found.len() == s.value => {}
            _ => return Err(io::Error::other("a key does not have its value").into()),
        },
        1 => space.put(&key(n), &value(s.value, random))?,
        _ => {
            let from = key(n);
            let found = space.range_scan(
                Bound::Included(&from),
                Bound::Unbounded,
                s.scan_items,
                usize::MAX,
            )?;
            if found.items.is_empty() {
                return Err(io::Error::other("a scan did not find its first key").into());
            }
        }
    }
    Ok(kind)
}

/// Spread over the whole tree, whatever the order of `n`.
fn key(n: u64) -> [u8; 16] {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&mix(n).to_be_bytes());
    key[8..].copy_from_slice(&n.to_be_bytes());
    key
}

fn value(len: usize, seed: u64) -> Vec<u8> {
    let words = (0..).flat_map(|i| mix(seed.wrapping_add(i)).to_le_bytes());
    words.take(len).collect()
}

/// Spreads the bits of a number (SplitMix64).
fn mix(n: u64) -> u64 {
    let mut z = n.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn report(s: &Settings, load: &Load, outcomes: &[Outcome]) {
    println!(
        "rate {}/s, get/put/scan {}/{}/{}, {} items per scan, {} threads",
        s.rate, s.shares[0], s.shares[1], s.shares[2], s.scan_items, s.threads
    );
    println!(
        "{} keys, values of {} bytes, cache of {} pages, log of {} MiB",
        s.keys, s.value, s.cache_pages, s.log_mib
    );
    println!(
        "{} runs of {} s, after {} s of warmup\n",
        s.runs, s.seconds, s.warmup
    );
    if cfg!(debug_assertions) {
        println!("**Not reliable:** built without --release.\n");
    }

    println!("| Run | Operation | Count | p50 | p99 | p99.9 | Max |");
    println!("| --- | --- | --- | --- | --- | --- | --- |");
    for (i, outcome) in outcomes.iter().enumerate() {
        let delay = ("delay before start", &outcome.delay);
        let kinds = KINDS.into_iter().zip(&outcome.latency);
        for (name, histogram) in kinds.chain([delay]) {
            if histogram.is_empty() {
                continue;
            }
            let [p50, p99, p999] = PERCENTILES.map(|p| millis(histogram.value_at_percentile(p)));
            println!(
                "| {} | {name} | {} | {p50:.3} ms | {p99:.3} ms | {p999:.3} ms | {:.3} ms |",
                i + 1,
                histogram.len(),
                millis(histogram.max())
            );
        }
    }

    println!("\n| Run | Planned | Finished | Rate | Sustained |");
    println!("| --- | --- | --- | --- | --- |");
    for (i, outcome) in outcomes.iter().enumerate() {
        println!(
            "| {} | {} | {} | {:.0}/s | {} |",
            i + 1,
            outcome.planned,
            outcome.finished,
            outcome.rate(),
            yes(outcome.is_sustained(load))
        );
    }

    println!("\nMean of the runs, and how much they varied: (largest - smallest) / mean.\n");
    println!("| Operation | p50 | p99 | p99.9 | Variation | Reliable |");
    println!("| --- | --- | --- | --- | --- | --- |");
    let sustained = outcomes.iter().all(|outcome| outcome.is_sustained(load));
    for (kind, name) in KINDS.iter().enumerate() {
        if s.shares[kind] == 0 {
            continue;
        }
        let summary = PERCENTILES.map(|p| {
            let value = |o: &Outcome| millis(o.latency[kind].value_at_percentile(p));
            let values: Vec<f64> = outcomes.iter().map(value).collect();
            let mean = values.iter().sum::<f64>() / values.len() as f64;
            (mean, variation(&values))
        });
        let widest = summary.iter().map(|(_, v)| *v).fold(0.0, f64::max);
        let reliable =
            sustained && outcomes.len() >= 3 && widest <= MAX_VARIATION && !cfg!(debug_assertions);
        let cells = summary.map(|(mean, v)| format!("{mean:.3} ms ({:.0}%)", v * 100.0));
        println!(
            "| {name} | {} | {:.0}% | {} |",
            cells.join(" | "),
            widest * 100.0,
            yes(reliable)
        );
    }
}

fn millis(nanos: u64) -> f64 {
    nanos as f64 / 1e6
}

fn yes(yes: bool) -> &'static str {
    if yes { "yes" } else { "no" }
}
