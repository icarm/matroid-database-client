//! Pipelined Rust iterator over the matroid enumeration dataset.
//!
//! Three concurrent stages connected by bounded channels:
//!   A. download (N concurrent HTTP fetches, ordered)
//!   B. xz decompress (blocking worker)
//!   C. sz decode    (blocking worker)
//! A writer task flushes decoded text to stdout.

use anyhow::{anyhow, Context, Result};
use clap::Parser;
use futures::stream::{self, StreamExt};
use serde::Deserialize;
use std::io::{BufWriter, Read, Write};
use std::sync::Arc;
use tokio::sync::mpsc;

const BASE_URL: &str = "https://matroid-enumeration.icarm.workers.dev";
const PREFIX: &str = "n10r05";
const USER_AGENT: &str = "matroid-iterator/0.1 (rust)";

#[derive(Deserialize)]
struct ChunkMeta {
    chunk_id: u32,
    hash: String,
}

#[derive(Parser, Debug)]
#[command(about = "Iterate every matroid enumerated by matroid-enumeration-app")]
struct Args {
    /// First chunk_id to emit.
    #[arg(long, default_value_t = 0)]
    start: u32,
    /// Stop before this chunk_id.
    #[arg(long)]
    end: Option<u32>,
    /// How many chunks to keep buffered ahead (download concurrency).
    #[arg(long, default_value_t = 16)]
    buffer: usize,
}

struct BitReader<'a> {
    data: &'a [u8],
    byte_pos: usize,
    buf: u8,
    bit_pos: i32,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, byte_pos: 0, buf: 0, bit_pos: -1 }
    }
    #[inline]
    fn read_bits(&mut self, n: u32) -> u32 {
        let mut v = 0u32;
        for _ in 0..n {
            if self.bit_pos < 0 {
                self.buf = self.data[self.byte_pos];
                self.byte_pos += 1;
                self.bit_pos = 7;
            }
            v = (v << 1) | (((self.buf >> self.bit_pos) as u32) & 1);
            self.bit_pos -= 1;
        }
        v
    }
}

fn bits_for(mut max_val: u32) -> u32 {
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

/// Decode an sz blob, appending '0'/'*' lines (each newline-terminated) to `out`.
/// Returns the number of matroid lines emitted.
fn decode_sz(raw: &[u8], out: &mut Vec<u8>) -> Result<u64> {
    if raw.len() < 12 {
        return Err(anyhow!("sz blob too short for header"));
    }
    let line_len = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
    let count = u64::from_le_bytes(raw[4..12].try_into().unwrap());
    if line_len == 0 || count == 0 {
        return Ok(0);
    }
    let first_end = 12 + line_len;
    if raw.len() < first_end {
        return Err(anyhow!("sz blob truncated before first line"));
    }
    out.reserve(count as usize * (line_len + 1));
    out.extend_from_slice(&raw[12..first_end]);
    out.push(b'\n');
    if count == 1 {
        return Ok(1);
    }
    let b_bits = bits_for(line_len as u32);
    let sentinel = line_len as u32;
    let mut br = BitReader::new(&raw[first_end..]);
    let mut cur = raw[12..first_end].to_vec();
    let mut emitted = 1u64;
    for _ in 0..count - 1 {
        loop {
            let pos = br.read_bits(b_bits);
            if pos == sentinel {
                break;
            }
            let p = pos as usize;
            cur[p] = if cur[p] == b'*' { b'0' } else { b'*' };
        }
        out.extend_from_slice(&cur);
        out.push(b'\n');
        emitted += 1;
    }
    Ok(emitted)
}

async fn download(client: &reqwest::Client, chunk: &ChunkMeta) -> Result<Vec<u8>> {
    let url = format!(
        "{}/objects/{}/{:06}-{}",
        BASE_URL, PREFIX, chunk.chunk_id, chunk.hash
    );
    let resp = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("GET {url}"))?
        .error_for_status()
        .with_context(|| format!("status from {url}"))?;
    let bytes = resp.bytes().await.with_context(|| format!("body from {url}"))?;
    Ok(bytes.to_vec())
}

fn xz_decompress(input: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = xz2::read::XzDecoder::new(input);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out).context("xz decompress")?;
    Ok(out)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let buffer = args.buffer.max(1);

    let client = reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .build()?;

    let t_meta = std::time::Instant::now();
    let mut meta: Vec<ChunkMeta> = client
        .get(format!("{BASE_URL}/metadata.json"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    meta.sort_by_key(|c| c.chunk_id);
    eprintln!(
        "metadata.json: {} chunks loaded in {:.2}s",
        meta.len(),
        t_meta.elapsed().as_secs_f64()
    );

    let start = args.start;
    let end = args.end;
    let filtered: Vec<ChunkMeta> = meta
        .into_iter()
        .filter(|c| c.chunk_id >= start)
        .take_while(|c| end.map_or(true, |e| c.chunk_id < e))
        .collect();

    let client = Arc::new(client);

    // Channels between pipeline stages. Small capacity; main lookahead comes
    // from `.buffered(N)` on the download stream.
    let (xz_tx, mut xz_rx) = mpsc::channel::<Vec<u8>>(4);
    let (sz_tx, mut sz_rx) = mpsc::channel::<Vec<u8>>(4);
    let (out_tx, mut out_rx) = mpsc::channel::<(Vec<u8>, u64)>(4);

    // Stage A: download with ordered N-way concurrency.
    let download_task = tokio::spawn(async move {
        let stream = stream::iter(filtered.into_iter())
            .map(|chunk| {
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
        Ok::<(), anyhow::Error>(())
    });

    // Stage B: xz decompress.
    let xz_task = tokio::spawn(async move {
        while let Some(compressed) = xz_rx.recv().await {
            let decompressed =
                tokio::task::spawn_blocking(move || xz_decompress(&compressed)).await??;
            if sz_tx.send(decompressed).await.is_err() {
                break;
            }
        }
        Ok::<(), anyhow::Error>(())
    });

    // Stage C: sz decode.
    let sz_task = tokio::spawn(async move {
        while let Some(sz) = sz_rx.recv().await {
            let (buf, n) = tokio::task::spawn_blocking(move || -> Result<(Vec<u8>, u64)> {
                let mut buf = Vec::new();
                let n = decode_sz(&sz, &mut buf)?;
                Ok((buf, n))
            })
            .await??;
            if out_tx.send((buf, n)).await.is_err() {
                break;
            }
        }
        Ok::<(), anyhow::Error>(())
    });

    // Writer: drain decoded text and write to stdout.
    let t0 = std::time::Instant::now();
    let writer_task = tokio::task::spawn_blocking(move || -> Result<u64> {
        let stdout = std::io::stdout();
        let mut out = BufWriter::with_capacity(1 << 17, stdout.lock());
        let mut total: u64 = 0;
        while let Some((buf, n)) = out_rx.blocking_recv() {
            match out.write_all(&buf) {
                Ok(()) => total += n,
                Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => return Ok(total),
                Err(e) => return Err(e.into()),
            }
        }
        match out.flush() {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => {}
            Err(e) => return Err(e.into()),
        }
        Ok(total)
    });

    // Drain the writer first so that all in-flight items are accounted for.
    let writer_result = writer_task.await;
    // Then upstream stages will have completed (their receivers were dropped).
    let download_result = download_task.await;
    let xz_result = xz_task.await;
    let sz_result = sz_task.await;

    let count = writer_result??;
    download_result??;
    xz_result??;
    sz_result??;

    let elapsed = t0.elapsed().as_secs_f64();
    let rate = if elapsed > 0.0 {
        count as f64 / elapsed
    } else {
        f64::INFINITY
    };
    eprintln!(
        "{count} matroids in {elapsed:.3}s = {rate:.1} matroids/sec",
    );
    Ok(())
}
