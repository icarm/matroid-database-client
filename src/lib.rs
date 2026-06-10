//! Shared building blocks for the matroid-database-client binaries.
//!
//! The pipeline pulls every chunk of the matroid enumeration through two
//! concurrent stages connected by a bounded mpsc channel:
//!   A. download (N concurrent HTTP fetches, ordered)
//!   B. streaming xz-decompress + sz-decode (blocking worker), emitting
//!      fixed-size [`MatroidBatch`] items.
//!
//! Streaming the xz output directly into the sz decoder avoids ever holding
//! a whole source chunk's matroid lines in memory — source chunks deep in
//! the dataset can contain hundreds of millions of matroids.

use anyhow::{anyhow, Context, Result};
use futures::stream::{self, StreamExt};
use serde::Deserialize;
use std::io::{Read, Write};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

pub const BASE_URL: &str = "https://matroid-enumeration.icarm.workers.dev";
pub const PREFIX: &str = "n10r05";
pub const USER_AGENT: &str = "matroid-database-client/0.1 (rust)";
/// C(10, 5) — every matroid line is this many '0'/'*' characters.
pub const LINE_LEN: usize = 252;
/// Default number of matroids per pipeline batch.
pub const DEFAULT_BATCH_SIZE: usize = 16_384;

/// A source chunk as far as the pipeline cares: where to fetch it, and how
/// many matroids it contains. Constructed from either the legacy
/// `metadata.json` (workers.dev) or a v2 `manifest.json` (matroids.icarm.cloud).
#[derive(Clone, Debug)]
pub struct ChunkMeta {
    pub url: String,
    pub matroid_count: u64,
    /// Expected sha256 (hex) of the compressed object bytes, when the manifest
    /// provides it (legacy `metadata.json` does; v2 `manifest.json` does not).
    /// [`download`] verifies the downloaded bytes against this.
    pub sha256: Option<String>,
}

pub fn make_client() -> Result<reqwest::Client> {
    // Force HTTP/1.1. Against Cloudflare's edge (Worker proxy *and* the public
    // R2 bucket) we intermittently get an h2 RST_STREAM with PROTOCOL_ERROR
    // ("stream error received: unspecific protocol error detected") mid-body
    // under sustained concurrent downloads. HTTP/1.1 uses separate keep-alive
    // connections instead of multiplexed streams, which avoids that failure
    // mode entirely. (The download retry remains as a backstop.)
    Ok(reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .http1_only()
        .build()?)
}

/// Default base for object downloads: the Worker proxy at `{BASE_URL}/objects`.
pub const OBJECT_BASE_URL: &str = "https://matroid-enumeration.icarm.workers.dev/objects";
/// Public R2 bucket base: objects served directly, bypassing the Worker. Use
/// this for bulk downloads to avoid pinning a Worker invocation per transfer.
pub const PUBLIC_BUCKET_URL: &str = "https://matroid-enumeration-bucket.icarm.cloud";

/// Convenience: the URL of the legacy n10r05 `metadata.json`.
pub fn legacy_metadata_url() -> String {
    format!("{BASE_URL}/metadata.json")
}

#[derive(Deserialize)]
struct LegacyEntry {
    chunk_id: u32,
    hash: String,
    matroid_count: u64,
}

/// Sort legacy entries by chunk id and expand each to an object URL of the form
/// `{object_base}/{PREFIX}/{chunk_id:06}-{hash}`. Pass [`OBJECT_BASE_URL`] to
/// route through the Worker proxy, or [`PUBLIC_BUCKET_URL`] to download objects
/// directly from R2.
fn legacy_to_chunks(mut legacy: Vec<LegacyEntry>, object_base: &str) -> Vec<ChunkMeta> {
    legacy.sort_by_key(|c| c.chunk_id);
    legacy
        .into_iter()
        .map(|c| ChunkMeta {
            url: format!("{}/{}/{:06}-{}", object_base, PREFIX, c.chunk_id, c.hash),
            matroid_count: c.matroid_count,
            sha256: Some(c.hash),
        })
        .collect()
}

/// Load a legacy `metadata.json` from `manifest_url` and expand each entry to an
/// object URL under `object_base` (see [`legacy_to_chunks`]).
pub async fn load_metadata(
    client: &reqwest::Client,
    manifest_url: &str,
    object_base: &str,
) -> Result<Vec<ChunkMeta>> {
    let legacy: Vec<LegacyEntry> = client
        .get(manifest_url)
        .send()
        .await
        .with_context(|| format!("GET {manifest_url}"))?
        .error_for_status()
        .with_context(|| format!("status from {manifest_url}"))?
        .json()
        .await
        .with_context(|| format!("parse {manifest_url}"))?;
    Ok(legacy_to_chunks(legacy, object_base))
}

/// Load a legacy `metadata.json` from a local file instead of fetching it.
/// Lets a driver download the (large) manifest once and reuse it across many
/// `rechunk` invocations. Object URLs are built under `object_base`.
pub fn load_metadata_from_path(
    path: &std::path::Path,
    object_base: &str,
) -> Result<Vec<ChunkMeta>> {
    let file = std::fs::File::open(path)
        .with_context(|| format!("open metadata file {}", path.display()))?;
    let reader = std::io::BufReader::new(file);
    let legacy: Vec<LegacyEntry> = serde_json::from_reader(reader)
        .with_context(|| format!("parse metadata file {}", path.display()))?;
    Ok(legacy_to_chunks(legacy, object_base))
}

/// Deserialize a u64 that the manifest may encode as either a JSON number or
/// a decimal string (newer manifests serialize counts as strings, e.g.
/// `"count":"100000000"`, since they can exceed JS's safe-integer range).
fn u64_from_number_or_string<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum NumberOrString {
        Number(u64),
        String(String),
    }
    match NumberOrString::deserialize(deserializer)? {
        NumberOrString::Number(v) => Ok(v),
        NumberOrString::String(s) => s.parse().map_err(D::Error::custom),
    }
}

/// Load a v2 `manifest.json` (e.g.
/// `https://matroids.icarm.cloud/enumeration/n13r03/manifest.json`).
/// The manifest already lists absolute chunk URLs in order, so we just
/// project the fields we care about.
pub async fn load_v2_manifest(
    client: &reqwest::Client,
    manifest_url: &str,
) -> Result<Vec<ChunkMeta>> {
    #[derive(Deserialize)]
    struct V2Chunk {
        url: String,
        #[serde(deserialize_with = "u64_from_number_or_string")]
        count: u64,
    }
    #[derive(Deserialize)]
    struct V2Manifest {
        chunks: Vec<V2Chunk>,
    }
    let manifest: V2Manifest = client
        .get(manifest_url)
        .send()
        .await
        .with_context(|| format!("GET {manifest_url}"))?
        .error_for_status()
        .with_context(|| format!("status from {manifest_url}"))?
        .json()
        .await
        .with_context(|| format!("parse manifest at {manifest_url}"))?;
    let chunks = manifest
        .chunks
        .into_iter()
        .map(|c| ChunkMeta { url: c.url, matroid_count: c.count, sha256: None })
        .collect();
    Ok(chunks)
}

/// Maximum number of attempts (1 initial + retries) per chunk download.
pub const DOWNLOAD_MAX_ATTEMPTS: u32 = 5;
/// Base backoff between download retries; doubles each attempt.
pub const DOWNLOAD_BASE_DELAY_MS: u64 = 500;

/// A download error tagged with whether it's worth retrying.
enum DownloadError {
    /// Transient (transport hiccup, 408/429, 5xx): retry with backoff.
    Retryable(anyhow::Error),
    /// Permanent (4xx other than 408/429): give up immediately.
    Fatal(anyhow::Error),
}

/// Lowercase hex encoding of a byte slice.
fn to_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// A single download attempt. Transport errors, retryable HTTP statuses, and
/// sha256 mismatches are classified as [`DownloadError::Retryable`]; other
/// non-success statuses are [`DownloadError::Fatal`]. When `chunk.sha256` is
/// set, the downloaded bytes are verified against it (a mismatch means a
/// corrupt transfer, which is worth re-fetching).
async fn download_once(
    client: &reqwest::Client,
    chunk: &ChunkMeta,
) -> Result<Vec<u8>, DownloadError> {
    let url = &chunk.url;
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| DownloadError::Retryable(anyhow::Error::new(e).context(format!("GET {url}"))))?;
    let status = resp.status();
    if !status.is_success() {
        let err = anyhow!("status {status} from {url}");
        // 408 Request Timeout and 429 Too Many Requests are transient, as is
        // anything 5xx; other 4xx (404, 403, ...) won't fix themselves.
        return Err(
            if status.is_server_error() || status == 408 || status == 429 {
                DownloadError::Retryable(err)
            } else {
                DownloadError::Fatal(err)
            },
        );
    }
    let bytes = resp.bytes().await.map_err(|e| {
        DownloadError::Retryable(anyhow::Error::new(e).context(format!("body from {url}")))
    })?;
    let bytes = bytes.to_vec();

    if let Some(expected) = &chunk.sha256 {
        use sha2::{Digest, Sha256};
        let got = to_hex(&Sha256::digest(&bytes));
        if !got.eq_ignore_ascii_case(expected) {
            return Err(DownloadError::Retryable(anyhow!(
                "sha256 mismatch for {url}: expected {expected}, got {got} ({} bytes)",
                bytes.len()
            )));
        }
    }
    Ok(bytes)
}

/// Download a chunk, retrying transient failures (transport errors, 408/429,
/// 5xx) up to [`DOWNLOAD_MAX_ATTEMPTS`] times with exponential backoff. This
/// makes long runs robust to the occasional HTTP/2 stream/protocol hiccup that
/// would otherwise abort a whole slice.
pub async fn download(client: &reqwest::Client, chunk: &ChunkMeta) -> Result<Vec<u8>> {
    let url = &chunk.url;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        match download_once(client, chunk).await {
            Ok(bytes) => return Ok(bytes),
            Err(DownloadError::Fatal(e)) => return Err(e),
            Err(DownloadError::Retryable(e)) => {
                if attempt >= DOWNLOAD_MAX_ATTEMPTS {
                    return Err(e).with_context(|| {
                        format!("download {url} failed after {attempt} attempts")
                    });
                }
                let delay = DOWNLOAD_BASE_DELAY_MS << (attempt - 1);
                eprintln!(
                    "download attempt {attempt}/{DOWNLOAD_MAX_ATTEMPTS} for {url} failed: {e:#}; \
                     retrying in {delay}ms"
                );
                tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            }
        }
    }
}

pub fn bits_for(mut max_val: u32) -> u32 {
    if max_val == 0 {
        return 1;
    }
    let mut b = 0u32;
    while max_val > 0 {
        b += 1;
        max_val >>= 1;
    }
    b
}

/// A bit reader over any [`Read`] source. The first byte is consumed lazily on
/// the first `read_bits` call. Wrap the source in a `BufReader` for speed —
/// every byte triggers a separate `read_exact` call.
pub struct StreamingBitReader<R> {
    reader: R,
    buf: u8,
    bit_pos: i32,
}

impl<R: Read> StreamingBitReader<R> {
    pub fn new(reader: R) -> Self {
        Self { reader, buf: 0, bit_pos: -1 }
    }

    #[inline]
    pub fn read_bits(&mut self, n: u32) -> std::io::Result<u32> {
        let mut v = 0u32;
        for _ in 0..n {
            if self.bit_pos < 0 {
                let mut b = [0u8; 1];
                self.reader.read_exact(&mut b)?;
                self.buf = b[0];
                self.bit_pos = 7;
            }
            v = (v << 1) | (((self.buf >> self.bit_pos) as u32) & 1);
            self.bit_pos -= 1;
        }
        Ok(v)
    }
}

/// A (sub-)chunk of decoded matroids.
///
/// `data` holds `count * line_len` bytes — each `line_len`-byte slice is one
/// matroid string of `0`/`*` characters with no separators.
pub struct MatroidBatch {
    pub line_len: usize,
    pub count: u32,
    pub data: Vec<u8>,
}

impl MatroidBatch {
    /// Slice of the `i`'th matroid line (no newline).
    pub fn line(&self, i: usize) -> &[u8] {
        let start = i * self.line_len;
        &self.data[start..start + self.line_len]
    }
}

/// Stream xz-decompression and sz-decoding together, calling `emit` once per
/// batch of up to `batch_size` matroids. Return `false` from `emit` to stop
/// decoding cleanly (e.g., downstream channel closed).
pub fn decode_xz_sz_streaming<F>(
    xz_bytes: &[u8],
    batch_size: usize,
    mut emit: F,
) -> Result<()>
where
    F: FnMut(MatroidBatch) -> bool,
{
    let decoder = xz2::read::XzDecoder::new(xz_bytes);
    let mut reader = std::io::BufReader::with_capacity(1 << 16, decoder);

    let mut hdr = [0u8; 12];
    reader.read_exact(&mut hdr).context("read sz header")?;
    let line_len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
    let count = u64::from_le_bytes(hdr[4..12].try_into().unwrap());
    if line_len == 0 || count == 0 {
        return Ok(());
    }

    let batch_size = batch_size.max(1);
    let mut prev = vec![0u8; line_len];
    reader.read_exact(&mut prev).context("read first sz line")?;

    let mut batch_data: Vec<u8> = Vec::with_capacity(batch_size * line_len);
    let mut batch_count: u32 = 0;

    let push_line =
        |line: &[u8], batch_data: &mut Vec<u8>, batch_count: &mut u32, emit: &mut F| -> bool {
            batch_data.extend_from_slice(line);
            *batch_count += 1;
            if (*batch_count as usize) >= batch_size {
                let cont = emit(MatroidBatch {
                    line_len,
                    count: *batch_count,
                    data: std::mem::take(batch_data),
                });
                *batch_count = 0;
                batch_data.reserve(batch_size * line_len);
                cont
            } else {
                true
            }
        };

    if !push_line(&prev, &mut batch_data, &mut batch_count, &mut emit) {
        return Ok(());
    }

    if count > 1 {
        let b_bits = bits_for(line_len as u32);
        let sentinel = line_len as u32;
        let mut br = StreamingBitReader::new(reader);
        let mut cur = prev;
        for _ in 0..count - 1 {
            loop {
                let pos = br.read_bits(b_bits)?;
                if pos == sentinel {
                    break;
                }
                let p = pos as usize;
                cur[p] = if cur[p] == b'*' { b'0' } else { b'*' };
            }
            if !push_line(&cur, &mut batch_data, &mut batch_count, &mut emit) {
                return Ok(());
            }
        }
    }

    if batch_count > 0 {
        emit(MatroidBatch {
            line_len,
            count: batch_count,
            data: batch_data,
        });
    }
    Ok(())
}

/// The pipeline plus its output receiver and task handles.
pub struct Pipeline {
    pub recv: mpsc::Receiver<MatroidBatch>,
    pub download: JoinHandle<Result<()>>,
    pub decode: JoinHandle<Result<()>>,
}

/// Build the pipeline. The download stage runs up to `buffer` concurrent HTTP
/// fetches and preserves chunk order. The decode stage streams batches of up
/// to `batch_size` matroids.
pub fn build_pipeline(
    client: Arc<reqwest::Client>,
    chunks: Vec<ChunkMeta>,
    buffer: usize,
    batch_size: usize,
) -> Pipeline {
    let buffer = buffer.max(1);
    let batch_size = batch_size.max(1);
    let (xz_tx, mut xz_rx) = mpsc::channel::<Vec<u8>>(4);
    let (batch_tx, batch_rx) = mpsc::channel::<MatroidBatch>(4);

    let download_task = tokio::spawn(async move {
        let stream = stream::iter(chunks.into_iter())
            .map(move |chunk| {
                let client = client.clone();
                async move { download(&client, &chunk).await }
            })
            .buffered(buffer);
        let mut stream = std::pin::pin!(stream);
        while let Some(item) = stream.next().await {
            let bytes = item?;
            if xz_tx.send(bytes).await.is_err() {
                break;
            }
        }
        Ok::<_, anyhow::Error>(())
    });

    let decode_task = tokio::spawn(async move {
        while let Some(xz_bytes) = xz_rx.recv().await {
            if batch_tx.is_closed() {
                break;
            }
            let local_tx = batch_tx.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                decode_xz_sz_streaming(&xz_bytes, batch_size, |batch| {
                    local_tx.blocking_send(batch).is_ok()
                })
            })
            .await??;
        }
        Ok::<_, anyhow::Error>(())
    });

    Pipeline {
        recv: batch_rx,
        download: download_task,
        decode: decode_task,
    }
}

/// Streaming writer for the sz format wrapped in xz compression.
///
/// The total matroid count must be known up front (the sz header stores it),
/// which is fine for the rechunk binary because we know each output chunk's
/// size from the global matroid count.
pub struct SzXzWriter<W: Write> {
    encoder: xz2::write::XzEncoder<W>,
    line_len: usize,
    b_bits: u32,
    first_line: bool,
    prev: Vec<u8>,
    bit_buf: u8,
    bit_pos: i32,
    finished: bool,
}

impl<W: Write> SzXzWriter<W> {
    /// Create a new writer, emitting the sz header eagerly.
    ///
    /// `xz_threads = 1` uses the default single-threaded encoder. Larger
    /// values switch to liblzma's multi-threaded encoder (equivalent to
    /// `xz -T N`), which parallelizes compression at the cost of slightly
    /// more memory per thread.
    pub fn new(
        writer: W,
        line_len: usize,
        count: u64,
        xz_level: u32,
        xz_threads: u32,
    ) -> Result<Self> {
        let mut encoder = if xz_threads > 1 {
            let stream = xz2::stream::MtStreamBuilder::new()
                .preset(xz_level)
                .threads(xz_threads)
                .check(xz2::stream::Check::Crc64)
                .encoder()
                .context("build multi-threaded xz encoder")?;
            xz2::write::XzEncoder::new_stream(writer, stream)
        } else {
            xz2::write::XzEncoder::new(writer, xz_level)
        };
        let line_len_u32: u32 = line_len.try_into().context("line_len overflow")?;
        encoder.write_all(&line_len_u32.to_le_bytes())?;
        encoder.write_all(&count.to_le_bytes())?;
        Ok(Self {
            encoder,
            line_len,
            b_bits: bits_for(line_len_u32),
            first_line: true,
            prev: Vec::with_capacity(line_len),
            bit_buf: 0,
            bit_pos: 7,
            finished: false,
        })
    }

    /// Bits per diff position for this writer (`bits_for(line_len)`).
    pub fn pos_bits(&self) -> u32 {
        self.b_bits
    }

    /// Sentinel value ending the diff list for a single matroid.
    pub fn sentinel(&self) -> u32 {
        self.line_len as u32
    }

    /// Write the first-line literal. Must be called once before any diffs.
    pub fn write_first_line(&mut self, line: &[u8]) -> Result<()> {
        if !self.first_line {
            return Err(anyhow!("first_line already written"));
        }
        if line.len() != self.line_len {
            return Err(anyhow!(
                "line length mismatch: got {}, expected {}",
                line.len(),
                self.line_len
            ));
        }
        self.encoder.write_all(line)?;
        self.prev.clear();
        self.prev.extend_from_slice(line);
        self.first_line = false;
        Ok(())
    }

    /// Emit one diff position (as `pos_bits()` MSB-first) and flip that bit
    /// in the internal `prev`, keeping the writer's state aligned with a
    /// matroid one bit-flip ahead.
    pub fn write_diff_pos(&mut self, pos: u32) -> Result<()> {
        if self.first_line {
            return Err(anyhow!("first_line must be written before diffs"));
        }
        if (pos as usize) >= self.line_len {
            return Err(anyhow!("diff pos {pos} out of range"));
        }
        self.write_bits(pos, self.b_bits)?;
        let p = pos as usize;
        self.prev[p] = if self.prev[p] == b'*' { b'0' } else { b'*' };
        Ok(())
    }

    /// Emit the sentinel value ending the current matroid's diff list.
    pub fn end_line(&mut self) -> Result<()> {
        if self.first_line {
            return Err(anyhow!("first_line must be written before end_line"));
        }
        self.write_bits(self.line_len as u32, self.b_bits)?;
        Ok(())
    }

    /// High-level: emit a complete matroid line. Equivalent to
    /// `write_first_line` for the first call, else computes diffs vs the
    /// previous line and emits them with a sentinel.
    pub fn write_line(&mut self, line: &[u8]) -> Result<()> {
        if line.len() != self.line_len {
            return Err(anyhow!(
                "line length mismatch: got {}, expected {}",
                line.len(),
                self.line_len
            ));
        }
        if self.first_line {
            return self.write_first_line(line);
        }
        for i in 0..self.line_len {
            if line[i] != self.prev[i] {
                self.write_bits(i as u32, self.b_bits)?;
            }
        }
        self.write_bits(self.line_len as u32, self.b_bits)?;
        self.prev.copy_from_slice(line);
        Ok(())
    }

    fn write_bits(&mut self, val: u32, n: u32) -> Result<()> {
        for i in (0..n).rev() {
            if ((val >> i) & 1) != 0 {
                self.bit_buf |= 1 << self.bit_pos;
            }
            if self.bit_pos == 0 {
                self.encoder.write_all(&[self.bit_buf])?;
                self.bit_buf = 0;
                self.bit_pos = 7;
            } else {
                self.bit_pos -= 1;
            }
        }
        Ok(())
    }

    /// Flush trailing partial byte, finalize the xz stream, and return the
    /// underlying writer.
    pub fn finish(mut self) -> Result<W> {
        if !self.first_line && self.bit_pos < 7 {
            self.encoder.write_all(&[self.bit_buf])?;
        }
        self.finished = true;
        let w = self.encoder.finish().context("xz finalize")?;
        Ok(w)
    }
}
