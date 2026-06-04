//! `rechunk`: repack the matroid dataset into uniformly sized `.sz.xz` files.
//!
//! Two input modes:
//!   * (default) stream source chunks from the matroid-enumeration-app bucket
//!     listed in `metadata.json`.
//!   * `--input <file.sz.xz>`: rechunk a single locally-stored `.sz.xz` file
//!     (covers parameter sets other than n10r05).
//!
//! Inside a source chunk the diff bitstream from input is forwarded unchanged
//! to the output bitstream — no decode-to-text round-trip. Only at
//! source-chunk boundaries (and at the start of each output chunk) is the
//! current matroid materialized.

use anyhow::{Context, Result};
use clap::Parser;
use futures::stream::{self, StreamExt};
use matroid_database_client::{
    bits_for, download, legacy_metadata_url, load_metadata, load_metadata_from_path, make_client,
    ChunkMeta, StreamingBitReader, SzXzWriter,
    PREFIX as DEFAULT_PREFIX, PUBLIC_BUCKET_URL,
};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Parser, Debug)]
#[command(about = "Repack matroids into uniformly sized .sz.xz chunks")]
struct Args {
    /// Number of matroids per output chunk.
    #[arg(long, default_value_t = 100_000_000)]
    chunk_size: u64,
    /// First output chunk index to produce.
    #[arg(long, default_value_t = 0)]
    start_chunk: u64,
    /// Stop before this output chunk index (default: all remaining).
    #[arg(long)]
    end_chunk: Option<u64>,
    /// Pipeline lookahead (concurrent downloads). Ignored in --input mode.
    #[arg(long, default_value_t = 4)]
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
    /// Number of xz encoder threads (matches `xz -T N`). `1` is single
    /// threaded (default behavior); higher values use liblzma's multi-thread
    /// encoder. Useful for big chunk sizes where xz dominates wall time.
    #[arg(long, default_value_t = 1)]
    xz_threads: u32,
    /// Read input from a single local `.sz.xz` file instead of downloading
    /// from the bucket. `line_len` is detected from the file's sz header.
    #[arg(long)]
    input: Option<PathBuf>,
    /// Read source-chunk metadata from a local legacy `metadata.json` instead
    /// of fetching it from the bucket. Lets a driver download it once and
    /// reuse it across many invocations. Ignored in `--input` mode.
    #[arg(long)]
    metadata_file: Option<PathBuf>,
    /// Base URL for downloading source objects, fetched as
    /// `<base>/n10r05/<id>-<hash>`. Defaults to the public R2 bucket (direct,
    /// bypasses the Worker). Point at the Worker proxy
    /// (https://matroid-enumeration.icarm.workers.dev/objects) to route through
    /// it instead. Ignored in `--input` mode.
    #[arg(long, default_value = PUBLIC_BUCKET_URL)]
    object_base_url: String,
    /// Output filename prefix. Defaults to `n10r05` (matches the bucket).
    /// Override for other parameter sets (e.g., `--prefix n13r03`).
    #[arg(long, default_value_t = DEFAULT_PREFIX.to_string())]
    prefix: String,
}

const LZMA_PRESET_EXTREME: u32 = 1 << 31;

struct RechunkTranscoder {
    output_dir: PathBuf,
    prefix: String,
    chunk_size: u64,
    end_output_chunk: u64,
    xz_level: u32,
    xz_threads: u32,
    total_matroids: u64,

    line_len: usize,
    b_bits: u32,
    sentinel: u32,
    digit_width: usize,

    current_writer: Option<SzXzWriter<BufWriter<File>>>,
    current_output_final_path: Option<PathBuf>,
    current_output_temp_path: Option<PathBuf>,
    tmp_counter: u64,
    current_output_idx: u64,
    matroids_in_current_output: u64,
    current_output_target: u64,
    cur: Vec<u8>,
    skip_remaining: u64,
    written: u64,
}

impl RechunkTranscoder {
    #[allow(clippy::too_many_arguments)]
    fn new(
        output_dir: PathBuf,
        prefix: String,
        chunk_size: u64,
        start_output_chunk: u64,
        end_output_chunk: u64,
        xz_level: u32,
        xz_threads: u32,
        total_matroids: u64,
        skip_in_first: u64,
        line_len: usize,
    ) -> Self {
        Self {
            output_dir,
            prefix,
            chunk_size,
            end_output_chunk,
            xz_level,
            xz_threads,
            total_matroids,
            line_len,
            b_bits: bits_for(line_len as u32),
            sentinel: line_len as u32,
            digit_width: digits_needed(total_matroids),
            current_writer: None,
            current_output_final_path: None,
            current_output_temp_path: None,
            tmp_counter: 0,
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

    /// Process one source chunk read from `reader`. The reader is expected to
    /// yield raw sz bytes (i.e., the caller has already xz-decompressed if
    /// needed). The transcoder adds its own BufReader around it.
    fn process_source_chunk<R: Read>(
        &mut self,
        reader: R,
        expected_count: Option<u64>,
    ) -> Result<()> {
        if self.is_done() {
            return Ok(());
        }
        let mut reader = BufReader::with_capacity(1 << 16, reader);

        let mut hdr = [0u8; 12];
        reader.read_exact(&mut hdr).context("read sz header")?;
        let src_line_len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
        let src_count = u64::from_le_bytes(hdr[4..12].try_into().unwrap());
        if src_line_len != self.line_len {
            anyhow::bail!("unexpected sz line_len {src_line_len} (want {})", self.line_len);
        }
        if let Some(expected) = expected_count {
            if src_count != expected {
                anyhow::bail!(
                    "source chunk matroid_count mismatch: manifest says {expected}, \
                     sz header says {src_count}"
                );
            }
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
            self.apply_diffs_no_emit(br)?;
            self.open_new_output()?;
        } else {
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
            "{}:{:0width$}-{:0width$}.sz.xz",
            self.prefix,
            chunk_first,
            chunk_last_excl - 1,
            width = self.digit_width,
        );
        let final_path = self.output_dir.join(&name);
        self.tmp_counter += 1;
        let temp_path = unique_temp_path(&final_path, self.tmp_counter);
        let file = File::create(&temp_path)
            .with_context(|| format!("create {}", temp_path.display()))?;
        let buf = BufWriter::with_capacity(1 << 20, file);
        let mut writer = SzXzWriter::new(
            buf,
            self.line_len,
            self.current_output_target,
            self.xz_level,
            self.xz_threads,
        )?;
        writer.write_first_line(&self.cur)?;
        self.current_writer = Some(writer);
        self.current_output_final_path = Some(final_path);
        self.current_output_temp_path = Some(temp_path);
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
            drop(inner);
            let final_path = self
                .current_output_final_path
                .take()
                .expect("final path present");
            let temp_path = self
                .current_output_temp_path
                .take()
                .expect("temp path present");
            std::fs::rename(&temp_path, &final_path).with_context(|| {
                format!(
                    "atomic rename {} -> {}",
                    temp_path.display(),
                    final_path.display()
                )
            })?;
            self.current_output_idx += 1;
            self.matroids_in_current_output = 0;
        }
        Ok(())
    }

    /// Final cleanup. A writer still being open here means we exited mid-chunk
    /// (chunk not at target count) — that file is malformed (its header
    /// claims a count it never reached), so we leave the `.tmp` file in place
    /// rather than renaming. The leftover `.tmp` is the user-visible signal
    /// that the run did not complete this chunk.
    fn finalize(&mut self) -> Result<()> {
        if let Some(w) = self.current_writer.take() {
            let _ = w.finish();
            self.current_output_final_path.take();
            if let Some(p) = self.current_output_temp_path.take() {
                eprintln!(
                    "warning: chunk incomplete; left partial file at {}",
                    p.display()
                );
            }
        }
        Ok(())
    }
}

/// Construct a per-process, per-chunk-open unique temp path, namespaced under
/// the final file's name so a `ls *.tmp` from the user clearly shows which
/// final outputs are still in progress.
fn unique_temp_path(final_path: &Path, counter: u64) -> PathBuf {
    let mut s = final_path.as_os_str().to_owned();
    s.push(format!(".{}.{}.tmp", std::process::id(), counter));
    PathBuf::from(s)
}

/// Minimum decimal digits needed to display every matroid index `0..total`.
fn digits_needed(total: u64) -> usize {
    if total <= 1 {
        return 1;
    }
    let max_idx = total - 1;
    let mut n = max_idx;
    let mut d = 0;
    while n > 0 {
        d += 1;
        n /= 10;
    }
    d
}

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

/// Read just the sz header (line_len, count) from an xz-compressed file.
fn peek_sz_header(input: &Path) -> Result<(usize, u64)> {
    let file = File::open(input).with_context(|| format!("open {}", input.display()))?;
    let buf = BufReader::with_capacity(1 << 16, file);
    let decoder = xz2::read::XzDecoder::new(buf);
    let mut reader = BufReader::with_capacity(64, decoder);
    let mut hdr = [0u8; 12];
    reader.read_exact(&mut hdr).context("read sz header from input")?;
    let line_len = u32::from_le_bytes(hdr[0..4].try_into().unwrap()) as usize;
    let count = u64::from_le_bytes(hdr[4..12].try_into().unwrap());
    Ok((line_len, count))
}

fn run_local_file(args: Args, input: &Path) -> Result<()> {
    let (line_len, total_matroids) = peek_sz_header(input)?;
    eprintln!(
        "input {}: {} matroids, line_len={}",
        input.display(),
        total_matroids,
        line_len
    );

    let total_output_chunks = total_matroids.div_ceil(args.chunk_size);
    let end_chunk = args.end_chunk.unwrap_or(total_output_chunks).min(total_output_chunks);
    if args.start_chunk >= end_chunk {
        eprintln!(
            "nothing to do: start_chunk={} end_chunk={}",
            args.start_chunk, end_chunk
        );
        return Ok(());
    }

    let first_matroid = args.start_chunk * args.chunk_size;
    if first_matroid > total_matroids {
        anyhow::bail!(
            "start_chunk*chunk_size ({first_matroid}) exceeds input matroid count ({total_matroids})"
        );
    }
    let skip_in_first = first_matroid;

    let xz_level = if args.xz_extreme {
        args.xz_level | LZMA_PRESET_EXTREME
    } else {
        args.xz_level
    };

    let mut t = RechunkTranscoder::new(
        args.output_dir.clone(),
        args.prefix.clone(),
        args.chunk_size,
        args.start_chunk,
        end_chunk,
        xz_level,
        args.xz_threads,
        total_matroids,
        skip_in_first,
        line_len,
    );

    eprintln!(
        "rechunk: writing output chunks {}..{} of size {} (prefix={})",
        args.start_chunk, end_chunk, args.chunk_size, args.prefix
    );

    let t0 = std::time::Instant::now();
    let file = File::open(input).with_context(|| format!("open {}", input.display()))?;
    let buf = BufReader::with_capacity(1 << 16, file);
    let decoder = xz2::read::XzDecoder::new(buf);
    // Single-file input has no per-chunk manifest count to check against; its
    // sz header count is the total and is read directly above.
    t.process_source_chunk(decoder, None)?;
    t.finalize()?;

    let elapsed = t0.elapsed().as_secs_f64();
    let rate = if elapsed > 0.0 {
        t.written as f64 / elapsed
    } else {
        f64::INFINITY
    };
    eprintln!(
        "{} matroids written in {:.3}s = {:.1} matroids/sec",
        t.written, elapsed, rate
    );
    Ok(())
}

async fn run_download(args: Args) -> Result<()> {
    let client = make_client()?;

    let t_meta = std::time::Instant::now();
    let meta = match &args.metadata_file {
        Some(path) => load_metadata_from_path(path, &args.object_base_url)?,
        None => load_metadata(&client, &legacy_metadata_url(), &args.object_base_url).await?,
    };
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
            // Carry the manifest count alongside the bytes so the transcoder
            // can check it against the chunk's sz header.
            async move {
                let count = chunk.matroid_count;
                download(&client, &chunk).await.map(|bytes| (bytes, count))
            }
        })
        .buffered(args.buffer.max(1));

    let (tx, mut rx) = mpsc::channel::<(Vec<u8>, u64)>(2);

    let output_dir = args.output_dir.clone();
    let prefix = args.prefix.clone();
    let chunk_size = args.chunk_size;
    let start_chunk = args.start_chunk;
    let xz_level = if args.xz_extreme {
        args.xz_level | LZMA_PRESET_EXTREME
    } else {
        args.xz_level
    };
    let xz_threads = args.xz_threads;
    let transcoder_task = tokio::task::spawn_blocking(move || -> Result<u64> {
        let mut t = RechunkTranscoder::new(
            output_dir,
            prefix,
            chunk_size,
            start_chunk,
            end_chunk,
            xz_level,
            xz_threads,
            total_matroids,
            skip_in_first,
            matroid_database_client::LINE_LEN,
        );
        while let Some((xz_bytes, expected_count)) = rx.blocking_recv() {
            if t.is_done() {
                break;
            }
            let decoder = xz2::read::XzDecoder::new(xz_bytes.as_slice());
            t.process_source_chunk(decoder, Some(expected_count))?;
        }
        t.finalize()?;
        Ok(t.written)
    });

    let t0 = std::time::Instant::now();
    let mut download_stream = std::pin::pin!(download_stream);
    while let Some(item) = download_stream.next().await {
        let payload = item?;
        if tx.send(payload).await.is_err() {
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

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    if args.chunk_size == 0 {
        anyhow::bail!("--chunk-size must be > 0");
    }
    std::fs::create_dir_all(&args.output_dir)
        .with_context(|| format!("create {}", args.output_dir.display()))?;

    match args.input.clone() {
        Some(path) => tokio::task::spawn_blocking(move || run_local_file(args, &path)).await?,
        None => run_download(args).await,
    }
}
