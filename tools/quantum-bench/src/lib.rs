//! Shared logic for the quantum off-DUT benchmark harness, mirroring
//! clustor-bench: parsing
//! `fluxor-collect`'s Prometheus text, a minimal HTTP/1.1 client, a hand-rolled
//! JSON writer, and a log-linear latency histogram with
//! coordinated-omission-aware percentiles. Std-only, no external crates, so it
//! builds on an offline driver host.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// What a reading is, from its family's `# TYPE` line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Counter,
    Gauge,
    /// One of a histogram's `_bucket`, `_count` or `_sum` series, each a
    /// running total.
    Histogram,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
            Kind::Histogram => "histogram",
        }
    }

    /// Whether two scrapes are read as a difference.
    pub fn is_total(self) -> bool {
        self != Kind::Gauge
    }
}

/// One scrape of `fluxor-collect`'s Prometheus text, keyed by series: the
/// metric's name with its labels, as the text spells them.
#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub by_series: BTreeMap<String, (Kind, i64)>,
}

impl Snapshot {
    /// Read the text. A line that is neither a comment nor a sample of a
    /// family whose `# TYPE` came first is an error: it is not this format.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut by_series = BTreeMap::new();
        let mut family = ("", Kind::Gauge);
        for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let (name, kind) = rest
                    .split_once(' ')
                    .ok_or_else(|| format!("bad TYPE line: {line}"))?;
                let kind = match kind {
                    "counter" => Kind::Counter,
                    "gauge" => Kind::Gauge,
                    "histogram" => Kind::Histogram,
                    other => return Err(format!("unknown kind {other:?}: {line}")),
                };
                family = (name, kind);
                continue;
            }
            if line.starts_with('#') {
                continue;
            }
            let (series, value) = line
                .rsplit_once(' ')
                .ok_or_else(|| format!("bad sample line: {line}"))?;
            if family.0.is_empty() || !series.starts_with(family.0) {
                return Err(format!("a sample with no TYPE line: {line}"));
            }
            let value: f64 = value
                .parse()
                .map_err(|e| format!("bad value ({e}): {line}"))?;
            by_series.insert(series.to_string(), (family.1, value as i64));
        }
        Ok(Snapshot { by_series })
    }

    pub fn get(&self, series: &str) -> Option<i64> {
        self.by_series.get(series).map(|&(_, v)| v)
    }

    /// How far a running total moved between two scrapes (clamped at 0, so
    /// a restarted node's reset reads as 0 and not as a negative spike).
    pub fn delta(&self, start: &Snapshot, series: &str) -> i64 {
        let end = self.get(series).unwrap_or(0);
        let beg = start.get(series).unwrap_or(0);
        end.saturating_sub(beg).max(0)
    }
}

/// Minimal HTTP/1.1 GET. Returns the response body bytes. Honours
/// `Content-Length`; falls back to read-to-EOF if absent.
pub fn http_get(addr: &str, path: &str, timeout: Duration) -> Result<Vec<u8>, String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| format!("set_write_timeout: {e}"))?;
    let req =
        format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nAccept: */*\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write request: {e}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;
    split_http_body(&raw)
}

/// Minimal HTTP/1.1 POST with a binary body. Returns the response status code
/// and body. Used by the load generator to drive `/propose`.
pub fn http_post(
    addr: &str,
    path: &str,
    body: &[u8],
    timeout: Duration,
) -> Result<(u16, Vec<u8>), String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| format!("set_write_timeout: {e}"))?;
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\nContent-Type: application/octet-stream\r\n\r\n",
        body.len()
    )
    .into_bytes();
    req.extend_from_slice(body);
    stream
        .write_all(&req)
        .map_err(|e| format!("write request: {e}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;
    let status = parse_status(&raw)?;
    let body = split_http_body(&raw)?;
    Ok((status, body))
}

fn parse_status(raw: &[u8]) -> Result<u16, String> {
    // "HTTP/1.1 NNN ..."
    let line_end = raw.iter().position(|&b| b == b'\r').unwrap_or(raw.len());
    let line = std::str::from_utf8(&raw[..line_end]).map_err(|_| "non-utf8 status line")?;
    line.split(' ')
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("unparseable status line: {line:?}"))
}

fn split_http_body(raw: &[u8]) -> Result<Vec<u8>, String> {
    // Find the CRLFCRLF header/body separator.
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("no header/body separator in HTTP response")?;
    Ok(raw[sep + 4..].to_vec())
}

/// Log-linear latency histogram (microseconds). 64 buckets per power-of-two
/// decade from 1 µs upward; enough resolution for p50/p99/p999 on a request
/// stream without an external HdrHistogram dependency.
pub struct LatencyHist {
    /// buckets[i] counts samples whose value falls in [bound(i), bound(i+1)).
    buckets: Vec<u64>,
    count: u64,
    min: u64,
    max: u64,
    sum: u128,
}

const SUB_BITS: u32 = 6; // 64 sub-buckets per octave
const SUB: usize = 1 << SUB_BITS;

impl Default for LatencyHist {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHist {
    pub fn new() -> Self {
        // 40 octaves × SUB covers ~1 µs .. ~10^12 µs — far past any real RTT.
        LatencyHist {
            buckets: vec![0; 40 * SUB],
            count: 0,
            min: u64::MAX,
            max: 0,
            sum: 0,
        }
    }

    fn bucket_of(us: u64) -> usize {
        if us < SUB as u64 {
            return us as usize;
        }
        let octave = 63 - us.leading_zeros(); // floor(log2(us))
        let sub = (us >> (octave - SUB_BITS)) as usize & (SUB - 1);
        (octave as usize - SUB_BITS as usize + 1) * SUB + sub
    }

    fn value_at(idx: usize) -> u64 {
        if idx < SUB {
            return idx as u64;
        }
        let octave = (idx / SUB) as u32 + SUB_BITS - 1;
        let sub = (idx % SUB) as u64;
        (1u64 << octave) + (sub << (octave - SUB_BITS))
    }

    pub fn record(&mut self, us: u64) {
        let i = Self::bucket_of(us).min(self.buckets.len() - 1);
        self.buckets[i] += 1;
        self.count += 1;
        self.min = self.min.min(us);
        self.max = self.max.max(us);
        self.sum += us as u128;
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn percentile(&self, p: f64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let target = ((self.count as f64) * p / 100.0).ceil() as u64;
        let mut seen = 0u64;
        for (i, &c) in self.buckets.iter().enumerate() {
            seen += c;
            if seen >= target {
                return Self::value_at(i);
            }
        }
        self.max
    }

    pub fn mean(&self) -> u64 {
        if self.count == 0 {
            0
        } else {
            (self.sum / self.count as u128) as u64
        }
    }

    pub fn min(&self) -> u64 {
        if self.count == 0 {
            0
        } else {
            self.min
        }
    }

    pub fn max(&self) -> u64 {
        self.max
    }

    /// Merge another histogram into this one (per-thread → global).
    pub fn merge(&mut self, other: &LatencyHist) {
        for (i, &c) in other.buckets.iter().enumerate() {
            self.buckets[i] += c;
        }
        self.count += other.count;
        if other.count > 0 {
            self.min = self.min.min(other.min);
            self.max = self.max.max(other.max);
            self.sum += other.sum;
        }
    }
}

/// Minimal JSON object builder — emits a flat/nested object without pulling in
/// serde. Values are pre-formatted strings (numbers, quoted strings, nested
/// objects), so callers control escaping via [`json_str`].
#[derive(Default)]
pub struct JsonObj {
    fields: Vec<(String, String)>,
}

impl JsonObj {
    pub fn new() -> Self {
        JsonObj::default()
    }

    pub fn num(mut self, key: &str, v: impl ToString) -> Self {
        self.fields.push((key.to_string(), v.to_string()));
        self
    }

    pub fn str(mut self, key: &str, v: &str) -> Self {
        self.fields.push((key.to_string(), json_str(v)));
        self
    }

    pub fn raw(mut self, key: &str, v: String) -> Self {
        self.fields.push((key.to_string(), v));
        self
    }

    pub fn render(&self) -> String {
        let mut s = String::from("{");
        for (i, (k, v)) in self.fields.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&json_str(k));
            s.push(':');
            s.push_str(v);
        }
        s.push('}');
        s
    }
}

/// Quote + escape a string as a JSON string literal.
pub fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// FNV-1a 64-bit hash — stable config-hash for the JSON baseline metadata,
/// without a crypto dependency.
pub fn fnv1a64(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &str = "\
# TYPE fluxor_apply_index gauge
fluxor_apply_index{module=\"consensus\",module_index=\"7\"} 4001
# TYPE fluxor_commit_advances_total counter
fluxor_commit_advances_total{module=\"consensus\",module_index=\"7\"} 100
# TYPE fluxor_fsync_latency_us histogram
fluxor_fsync_latency_us_bucket{module=\"durability\",module_index=\"8\",le=\"+Inf\"} 9
";

    #[test]
    fn reads_each_kind_by_its_series() {
        let s = Snapshot::parse(TEXT).unwrap();
        let kinds: Vec<_> = s.by_series.values().copied().collect();
        assert_eq!(
            kinds,
            [
                (Kind::Gauge, 4001),
                (Kind::Counter, 100),
                (Kind::Histogram, 9)
            ]
        );
    }

    #[test]
    fn refuses_what_is_not_the_text_format() {
        assert!(Snapshot::parse("fluxor_apply_index 1").is_err());
        assert!(Snapshot::parse("# TYPE a gauge\na").is_err());
        assert!(Snapshot::parse("# TYPE a gauge\na x").is_err());
        assert!(Snapshot::parse("# TYPE a thermometer\na 1").is_err());
    }

    #[test]
    fn a_total_that_went_back_reads_as_no_movement() {
        let series = "fluxor_commit_advances_total{module=\"consensus\",module_index=\"7\"}";
        let start = Snapshot::parse(TEXT).unwrap();
        let reset = Snapshot::parse(&TEXT.replace("} 100", "} 50")).unwrap();
        let later = Snapshot::parse(&TEXT.replace("} 100", "} 130")).unwrap();
        assert_eq!(reset.delta(&start, series), 0);
        assert_eq!(later.delta(&start, series), 30);
    }
}
