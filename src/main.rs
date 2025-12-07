use std::{
    fs,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use clap::Parser;
use futures::stream::{self, StreamExt};
use reqwest::{
    header::{HeaderName, HeaderValue},
    Client, Method,
};

#[derive(Parser, Debug)]
#[command(name = "fetch-bench", about = "Measure how fast the server returns a file")]
struct Args {
    /// URL to the file you want to fetch
    #[arg(short, long)]
    url: String,

    /// Total number of requests to make
    #[arg(short = 'n', long, default_value_t = 10)]
    requests: usize,

    /// Maximum number of in-flight requests
    #[arg(short = 'c', long, default_value_t = 4)]
    concurrency: usize,

    /// HTTP method (GET, HEAD, POST, PUT, DELETE, ...)
    #[arg(short = 'X', long, default_value = "GET")]
    method: String,

    /// Extra header, repeatable, e.g. -H "X-Foo: bar"
    #[arg(short = 'H', long = "header")]
    header: Vec<String>,

    /// Inline request body (POST/PUT/PATCH)
    #[arg(short = 'd', long)]
    data: Option<String>,

    /// Request body from file
    #[arg(long = "data-file")]
    data_file: Option<PathBuf>,

    /// Per-request timeout in seconds
    #[arg(long, default_value_t = 30)]
    timeout_secs: u64,

    /// Skip TLS certificate validation (useful for local testing)
    #[arg(long, default_value_t = false)]
    insecure: bool,
}

#[derive(Debug)]
struct Sample {
    total: Duration,
    to_headers: Duration,
    headers_to_first_byte: Duration,
    download: Duration,
    bytes: u64,
    start_offset: Duration,
    end_offset: Duration,
}

#[derive(Debug)]
struct StatsMs {
    avg: f64,
    p50: f64,
    p95: f64,
    max: f64,
}

#[derive(Clone)]
struct PreparedRequest {
    method: Method,
    headers: Vec<(HeaderName, HeaderValue)>,
    body: Option<Bytes>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    run(args).await
}

async fn run(args: Args) -> Result<()> {
    if args.requests == 0 {
        bail!("requests must be greater than zero");
    }

    if args.data.is_some() && args.data_file.is_some() {
        bail!("use only one of --data or --data-file");
    }

    let method: Method = args
        .method
        .parse()
        .with_context(|| format!("parsing method {}", args.method))?;

    let headers = parse_headers(&args.header)?;

    let body = if let Some(data) = args.data {
        Some(Bytes::from(data))
    } else if let Some(path) = args.data_file {
        let raw = fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
        Some(Bytes::from(raw))
    } else {
        None
    };

    let prepared = Arc::new(PreparedRequest {
        method: method.clone(),
        headers,
        body,
    });

    let concurrency = args.concurrency.max(1).min(args.requests);
    let client = Client::builder()
        .danger_accept_invalid_certs(args.insecure)
        .timeout(Duration::from_secs(args.timeout_secs))
        .build()
        .context("building HTTP client")?;

    println!(
        "Hitting {} {} with {} total requests (concurrency {})",
        method, args.url, args.requests, concurrency
    );

    let overall_start = Instant::now();
    let results = stream::iter(0..args.requests)
        .map(|_| {
            let client = client.clone();
            let url = args.url.clone();
            let prepared = prepared.clone();
            let base = overall_start;
            async move { fetch_once(&client, &url, &prepared, base).await }
        })
        .buffer_unordered(concurrency)
        .collect::<Vec<_>>()
        .await;

    let mut samples = Vec::new();
    let mut failures = Vec::new();

    for result in results {
        match result {
            Ok(sample) => samples.push(sample),
            Err(err) => failures.push(err),
        }
    }

    let total_time = overall_start.elapsed();

    if !failures.is_empty() {
        eprintln!("Failures: {}", failures.len());
        for err in failures.iter().take(3) {
            eprintln!("  - {}", err);
        }
        if failures.len() > 3 {
            eprintln!("  ... {} more", failures.len() - 3);
        }
    }

    if samples.is_empty() {
        bail!("all requests failed");
    }

    let total_bytes: u64 = samples.iter().map(|s| s.bytes).sum();
    let dur_secs = total_time.as_secs_f64().max(0.000_001);
    let throughput_mb = bytes_per_sec_to_mb_s(total_bytes, dur_secs);
    let throughput_kb = bytes_per_sec_to_kb_s(total_bytes, dur_secs);
    let throughput_gb = bytes_per_sec_to_gb_s(total_bytes, dur_secs);
    let avg_bytes = total_bytes as f64 / samples.len() as f64;

    let total_stats = stats_ms(&samples.iter().map(|s| s.total).collect::<Vec<_>>());
    let headers_stats = stats_ms(&samples.iter().map(|s| s.to_headers).collect::<Vec<_>>());
    let first_byte_stats =
        stats_ms(&samples.iter().map(|s| s.headers_to_first_byte).collect::<Vec<_>>());
    let download_stats = stats_ms(&samples.iter().map(|s| s.download).collect::<Vec<_>>());
    let max_parallel = compute_max_parallel(&samples);

    println!(
        "\nCompleted {} of {} requests in {:.2}s",
        samples.len(),
        args.requests,
        total_time.as_secs_f64()
    );
    println!(
        "Total data: {} B ({:.3} KB, {:.3} MB)",
        total_bytes,
        bytes_to_kb(total_bytes),
        bytes_to_mb(total_bytes)
    );
    println!(
        "Overall throughput: {:.3} GB/s, {:.3} MB/s ({:.1} KB/s)",
        throughput_gb, throughput_mb, throughput_kb
    );
    println!(
        "Avg payload per request: {:.1} B ({:.4} KB)",
        avg_bytes,
        avg_bytes / 1024.0
    );
    println!(
        "Observed max concurrency: {} (requested {})",
        max_parallel, concurrency
    );
    print_stats("Total latency (req->done)", &total_stats);
    print_stats("Headers latency (req->response headers)", &headers_stats);
    print_stats("First byte after headers", &first_byte_stats);
    print_stats("Download time", &download_stats);

    if concurrency > 1 {
        let target = concurrency as f64 * 0.7;
        if (max_parallel as f64) < target {
            eprintln!(
                "Warning: observed concurrency {} is well below requested {}, requests may be running serially",
                max_parallel, concurrency
            );
        }
    }

    Ok(())
}

async fn fetch_once(
    client: &Client,
    url: &str,
    prepared: &PreparedRequest,
    base: Instant,
) -> Result<Sample> {
    let start = Instant::now();
    let mut request = client.request(prepared.method.clone(), url);
    for (name, value) in &prepared.headers {
        request = request.header(name, value);
    }
    if let Some(body) = &prepared.body {
        // Ignore bodies for HEAD, as most servers discard them.
        if prepared.method != Method::HEAD {
            request = request.body(body.clone());
        }
    }

    let response = request.send().await.with_context(|| format!("request to {}", url))?;
    let headers_done = Instant::now();
    let status = response.status();
    if !status.is_success() {
        bail!("{} returned status {}", url, status);
    }

    let mut bytes = 0u64;
    let mut stream = response.bytes_stream();
    let mut first_byte_time: Option<Instant> = None;
    while let Some(chunk) = stream.next().await {
        let data = chunk.context("reading response body")?;
        if first_byte_time.is_none() {
            first_byte_time = Some(Instant::now());
        }
        bytes += data.len() as u64;
    }

    let end = Instant::now();
    let to_headers = headers_done.duration_since(start);
    let first_byte_instant = first_byte_time.unwrap_or(headers_done);
    let headers_to_first_byte = first_byte_instant.duration_since(headers_done);
    let download = end.duration_since(first_byte_instant);

    Ok(Sample {
        total: end.duration_since(start),
        to_headers,
        headers_to_first_byte,
        download,
        bytes,
        start_offset: start
            .checked_duration_since(base)
            .unwrap_or_else(|| Duration::from_secs(0)),
        end_offset: end
            .checked_duration_since(base)
            .unwrap_or_else(|| Duration::from_secs(0)),
    })
}

fn percentile_ms(latencies: &[f64], percentile: f64) -> f64 {
    if latencies.is_empty() {
        return 0.0;
    }

    let idx = ((latencies.len() as f64 - 1.0) * percentile)
        .round()
        .clamp(0.0, (latencies.len() - 1) as f64) as usize;
    latencies[idx]
}

fn bytes_to_mb(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

fn bytes_per_sec_to_mb_s(bytes: u64, seconds: f64) -> f64 {
    if seconds <= 0.0 {
        return 0.0;
    }
    bytes_to_mb(bytes) / seconds
}

fn bytes_to_kb(bytes: u64) -> f64 {
    bytes as f64 / 1024.0
}

fn bytes_per_sec_to_kb_s(bytes: u64, seconds: f64) -> f64 {
    if seconds <= 0.0 {
        return 0.0;
    }
    bytes_to_kb(bytes) / seconds
}

fn bytes_to_gb(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0 * 1024.0)
}

fn bytes_per_sec_to_gb_s(bytes: u64, seconds: f64) -> f64 {
    if seconds <= 0.0 {
        return 0.0;
    }
    bytes_to_gb(bytes) / seconds
}

fn stats_ms(durations: &[Duration]) -> StatsMs {
    if durations.is_empty() {
        return StatsMs {
            avg: 0.0,
            p50: 0.0,
            p95: 0.0,
            max: 0.0,
        };
    }

    let mut values: Vec<f64> = durations
        .iter()
        .map(|d| d.as_secs_f64() * 1000.0)
        .collect();
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let avg = values.iter().sum::<f64>() / values.len() as f64;
    let p50 = percentile_ms(&values, 0.50);
    let p95 = percentile_ms(&values, 0.95);
    let max = *values.last().unwrap_or(&0.0);

    StatsMs { avg, p50, p95, max }
}

fn print_stats(label: &str, stats: &StatsMs) {
    println!(
        "{}: avg {:.2} ms, p50 {:.2} ms, p95 {:.2} ms, max {:.2} ms",
        label, stats.avg, stats.p50, stats.p95, stats.max
    );
}

fn compute_max_parallel(samples: &[Sample]) -> usize {
    if samples.is_empty() {
        return 0;
    }
    let mut events: Vec<(Duration, i32)> = Vec::with_capacity(samples.len() * 2);
    for s in samples {
        events.push((s.start_offset, 1));
        events.push((s.end_offset, -1));
    }
    events.sort_by(|a, b| {
        match a.0.cmp(&b.0) {
            std::cmp::Ordering::Equal => b.1.cmp(&a.1), // start (+1) before end (-1) when equal
            other => other,
        }
    });

    let mut current = 0i32;
    let mut max = 0i32;
    for (_, delta) in events {
        current += delta;
        if current > max {
            max = current;
        }
    }
    max.max(0) as usize
}

fn parse_headers(raw_headers: &[String]) -> Result<Vec<(HeaderName, HeaderValue)>> {
    let mut headers = Vec::new();
    for raw in raw_headers {
        let (name_raw, value_raw) = raw
            .split_once(':')
            .ok_or_else(|| anyhow!("invalid header '{}', expected Key: Value", raw))?;
        let name = HeaderName::from_bytes(name_raw.trim().as_bytes())
            .with_context(|| format!("invalid header name '{}'", name_raw.trim()))?;
        let value = HeaderValue::from_str(value_raw.trim())
            .with_context(|| format!("invalid header value '{}'", value_raw.trim()))?;
        headers.push((name, value));
    }
    Ok(headers)
}
