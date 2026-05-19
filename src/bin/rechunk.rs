//! `rechunk`: repack the matroid dataset into uniformly sized `.sz.xz` files.
//!
//! Inside a source chunk the diff bitstream from input is forwarded
//! unchanged to the output bitstream — no decode-to-text round-trip. Only at
//! source-chunk boundaries (and at the start of each output chunk) is the
//! current matroid materialized.

use anyhow::{Context, Result};
use clap::Parser;
use futures::stream::{self, StreamExt};
use matroid_iterator::{
    bits_for, download, load_metadata, make_client, ChunkMeta, StreamingBitReader, SzXzWriter,
    LINE_LEN, PREFIX,
};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Parser, Debug)]
#[command(about = "Repack matroids into uniformly sized .sz.xz chunks")]
struct Args {
    /// Number of matroids per output chunk.
    #[arg(long)]
    chunk_size: u64,
    /// First output chunk index to produce.
    #[arg(long, default_value_t = 0)]
    start_chunk: u64,
    /// Stop before this output chunk index (default: all remaining).
    #[arg(long)]
    end_chunk: Option<u64>,
    /// Pipeline lookahead (concurrent downloads).
    #[arg(long, default_value_t = 16)]
    buffer: usize,
    /// Directory to write output chunks (created if missing).
    #[arg(long, default_value = ".")]
    output_dir: PathBuf,
    /// xz compression level (0..=9).
    #[arg(long, default_value_t = 6)]
    xz_level: u32,
    /// Enable xz "extreme" mode (LZMA_PRESET_EXTREME): slower compression at
    /// the same level for a slightly better ratio. Matches `xz -e` on the CLI.
    #[arg(long, default_value_t = false)]
    xz_extreme: bool,
}

const LZMA_PRESET_EXTREME: u32 = 1 << 31;

struct RechunkTranscoder {
    output_dir: PathBuf,
    chunk_size: u64,
    end_output_chunk: u64,
    xz_level: u32,
    total_matroids: u64,

    line_len: usize,
    b_bits: u32,
    sentinel: u32,

    current_writer: Option<SzXzWriter<BufWriter<File>>>,
    current_output_idx: u64,
    matroids_in_current_output: u64,
    current_output_target: u64,
    cur: Vec<u8>,
    skip_remaining: u64,
    written: u64,
}

impl RechunkTranscoder {
    fn new(
        output_dir: PathBuf,
        chunk_size: u64,
        start_output_chunk: u64,
        end_output_chunk: u64,
        xz_level: u32,
        total_matroids: u64,
        skip_in_first: u64,
    ) -> Self {
        let line_len = LINE_LEN;
        Self {
            output_dir,
            chunk_size,
            end_output_chunk,
            xz_level,
            total_matroids,
            line_len,
            b_bits: bits_for(line_len as u32),
            sentinel: line_len as u32,
            current_writer: None,
            current_output_idx: start_output_chunk,
            matroids_in_current_output: 0,
            current_output_target: 0,
            cur: vec![0u8; line_len],
            skip_remaining: skip_in_first,
            written: 0,
        }
    }

    fn is_done(&self) -> bool {
        self.current_output_idx >= self.end_output_chunk
    }

    fn process_source_chunk(&mut self, xz_bytes: &[u8]) -> Result<()> {
        if self.is_done() {
            return Ok(());
        }
        let decoder = xz2::read::XzDecoder::new(xz_bytes);
        let mut reader = BufReader::with_capacity(1 << 16, decoder);

        let mut hdr = [0u8; 12];
        reader.read_exact(&mut hdr).context("read sz header")?;
        let src_line_len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
        let src_count = u64::from_le_bytes(hdr[4..12].try_into().unwrap());
        if src_line_len != self.line_len {
            anyhow::bail!("unexpected sz line_len {src_line_len} (want {})", self.line_len);
        }
        if src_count == 0 {
            return Ok(());
        }

        let mut first_line = vec![0u8; self.line_len];
        reader.read_exact(&mut first_line).context("read first sz line")?;
        self.handle_first_line(&first_line)?;

        if self.is_done() || src_count == 1 {
            return Ok(());
        }
        let mut br = StreamingBitReader::new(reader);
        for _ in 0..src_count - 1 {
            self.handle_diff_matroid(&mut br)?;
            if self.is_done() {
                break;
            }
        }
        Ok(())
    }

    fn handle_first_line(&mut self, line: &[u8]) -> Result<()> {
        if self.skip_remaining > 0 {
            self.cur.copy_from_slice(line);
            self.skip_remaining -= 1;
            return Ok(());
        }
        if self.current_writer.is_none() {
            self.cur.copy_from_slice(line);
            self.open_new_output()?;
        } else {
            self.current_writer
                .as_mut()
                .unwrap()
                .write_line(line)
                .context("write diff at source-chunk boundary")?;
            self.cur.copy_from_slice(line);
        }
        self.advance_one_matroid()
    }

    fn handle_diff_matroid<R: Read>(&mut self, br: &mut StreamingBitReader<R>) -> Result<()> {
        if self.skip_remaining > 0 {
            self.apply_diffs_no_emit(br)?;
            self.skip_remaining -= 1;
            return Ok(());
        }
        if self.current_writer.is_none() {
            // Apply diffs to derive the new matroid; open new output chunk with
            // it as the first-line literal.
            self.apply_diffs_no_emit(br)?;
            self.open_new_output()?;
        } else {
            // Pass-through: read diff bits from input, apply to cur, forward to
            // the output writer (which keeps its own prev in sync via
            // write_diff_pos).
            let writer = self.current_writer.as_mut().unwrap();
            loop {
                let pos = br.read_bits(self.b_bits)?;
                if pos == self.sentinel {
                    writer.end_line()?;
                    break;
                }
                writer.write_diff_pos(pos)?;
                let p = pos as usize;
                self.cur[p] = if self.cur[p] == b'*' { b'0' } else { b'*' };
            }
        }
        self.advance_one_matroid()
    }

    fn apply_diffs_no_emit<R: Read>(&mut self, br: &mut StreamingBitReader<R>) -> Result<()> {
        loop {
            let pos = br.read_bits(self.b_bits)?;
            if pos == self.sentinel {
                break;
            }
            let p = pos as usize;
            self.cur[p] = if self.cur[p] == b'*' { b'0' } else { b'*' };
        }
        Ok(())
    }

    fn open_new_output(&mut self) -> Result<()> {
        let chunk_first = self.current_output_idx * self.chunk_size;
        let chunk_last_excl = (chunk_first + self.chunk_size).min(self.total_matroids);
        self.current_output_target = chunk_last_excl - chunk_first;
        let name = format!(
            "{}:{:013}-{:013}.sz.xz",
            PREFIX,
            chunk_first,
            chunk_last_excl - 1
        );
        let path = self.output_dir.join(&name);
        let file = File::create(&path).with_context(|| format!("create {}", path.display()))?;
        let buf = BufWriter::with_capacity(1 << 20, file);
        let mut writer = SzXzWriter::new(buf, self.line_len, self.current_output_target, self.xz_level)?;
        writer.write_first_line(&self.cur)?;
        self.current_writer = Some(writer);
        self.matroids_in_current_output = 0;
        eprintln!(
            "[{:>6}] writing {} ({} matroids)",
            self.current_output_idx, name, self.current_output_target
        );
        Ok(())
    }

    fn advance_one_matroid(&mut self) -> Result<()> {
        self.matroids_in_current_output += 1;
        self.written += 1;
        if self.matroids_in_current_output >= self.current_output_target {
            let w = self.current_writer.take().expect("writer present");
            let mut inner = w.finish().context("finalize output chunk")?;
            inner.flush().context("flush output file")?;
            self.current_output_idx += 1;
            self.matroids_in_current_output = 0;
        }
        Ok(())
    }

    fn finalize(&mut self) -> Result<()> {
        if let Some(w) = self.current_writer.take() {
            let mut inner = w.finish().context("finalize trailing output chunk")?;
            inner.flush().context("flush trailing output file")?;
        }
        Ok(())
    }
}

/// Pick the subset of source chunks needed to produce matroids in
/// `[first_matroid, last_matroid_excl)`, plus how many matroids of the first
/// selected source chunk must be skipped to reach `first_matroid`.
fn select_source_chunks(
    meta: &[ChunkMeta],
    first_matroid: u64,
    last_matroid_excl: u64,
) -> (Vec<ChunkMeta>, u64) {
    let mut selected = Vec::new();
    let mut skip_in_first = 0u64;
    let mut cum: u64 = 0;
    let mut first_kept = true;
    for c in meta {
        let start = cum;
        let end_excl = cum + c.matroid_count;
        if end_excl > first_matroid && start < last_matroid_excl {
            if first_kept {
                skip_in_first = first_matroid - start;
                first_kept = false;
            }
            selected.push(c.clone());
        }
        cum = end_excl;
        if cum >= last_matroid_excl {
            break;
        }
    }
    (selected, skip_in_first)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    if args.chunk_size == 0 {
        anyhow::bail!("--chunk-size must be > 0");
    }
    std::fs::create_dir_all(&args.output_dir)
        .with_context(|| format!("create {}", args.output_dir.display()))?;

    let client = make_client()?;

    let t_meta = std::time::Instant::now();
    let meta = load_metadata(&client).await?;
    let total_matroids: u64 = meta.iter().map(|c| c.matroid_count).sum();
    let total_output_chunks = total_matroids.div_ceil(args.chunk_size);
    eprintln!(
        "metadata.json: {} source chunks, {} matroids total, in {:.2}s",
        meta.len(),
        total_matroids,
        t_meta.elapsed().as_secs_f64()
    );

    let end_chunk = args.end_chunk.unwrap_or(total_output_chunks).min(total_output_chunks);
    if args.start_chunk >= end_chunk {
        eprintln!("nothing to do: start_chunk={} end_chunk={}", args.start_chunk, end_chunk);
        return Ok(());
    }

    let first_matroid = args.start_chunk * args.chunk_size;
    let last_matroid_excl = (end_chunk * args.chunk_size).min(total_matroids);
    let (filtered, skip_in_first) =
        select_source_chunks(&meta, first_matroid, last_matroid_excl);
    eprintln!(
        "rechunk: source chunks {} (skip {} leading matroids); writing output chunks {}..{} of size {}",
        filtered.len(),
        skip_in_first,
        args.start_chunk,
        end_chunk,
        args.chunk_size
    );

    let client = Arc::new(client);
    let download_stream = stream::iter(filtered.into_iter())
        .map(move |chunk| {
            let client = client.clone();
            async move { download(&client, &chunk).await }
        })
        .buffered(args.buffer.max(1));

    // Channel feeding the transcoder. Capacity is small so we don't pin
    // huge xz blobs in memory unnecessarily — the downloader's `.buffered()`
    // is the real prefetch knob.
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(2);

    let output_dir = args.output_dir.clone();
    let chunk_size = args.chunk_size;
    let start_chunk = args.start_chunk;
    let xz_level = if args.xz_extreme {
        args.xz_level | LZMA_PRESET_EXTREME
    } else {
        args.xz_level
    };
    let transcoder_task = tokio::task::spawn_blocking(move || -> Result<u64> {
        let mut t = RechunkTranscoder::new(
            output_dir,
            chunk_size,
            start_chunk,
            end_chunk,
            xz_level,
            total_matroids,
            skip_in_first,
        );
        while let Some(xz_bytes) = rx.blocking_recv() {
            if t.is_done() {
                break;
            }
            t.process_source_chunk(&xz_bytes)?;
        }
        t.finalize()?;
        Ok(t.written)
    });

    let t0 = std::time::Instant::now();
    let mut download_stream = std::pin::pin!(download_stream);
    while let Some(item) = download_stream.next().await {
        let xz_bytes = item?;
        if tx.send(xz_bytes).await.is_err() {
            break;
        }
    }
    drop(tx);

    let written = transcoder_task.await??;

    let elapsed = t0.elapsed().as_secs_f64();
    let rate = if elapsed > 0.0 {
        written as f64 / elapsed
    } else {
        f64::INFINITY
    };
    eprintln!("{written} matroids written in {elapsed:.3}s = {rate:.1} matroids/sec");
    Ok(())
}
