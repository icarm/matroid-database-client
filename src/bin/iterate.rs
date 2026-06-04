//! `iterate`: stream every matroid as one `0`/`*` line on stdout.
//!
//! Default: positional `n` and `r` resolve to a v2 manifest at
//! `https://matroids.icarm.cloud/enumeration/n{n:02}r{r:02}/manifest.json`.
//!
//! `--legacy-manifest <url>` overrides the default and fetches a legacy
//! `metadata.json` (e.g. the n10r05 workers.dev endpoint).

use anyhow::{Context, Result};
use clap::Parser;
use matroid_database_client::{
    build_pipeline, load_metadata, load_v2_manifest, make_client, ChunkMeta, Pipeline,
    DEFAULT_BATCH_SIZE, OBJECT_BASE_URL,
};
use std::io::{BufWriter, Write};
use std::sync::Arc;

#[derive(Parser, Debug)]
#[command(about = "Iterate every matroid in an enumeration as 0/* lines on stdout")]
struct Args {
    /// Number of elements (matroid groundset size).
    #[arg(required_unless_present = "legacy_manifest")]
    n: Option<u32>,
    /// Rank.
    #[arg(required_unless_present = "legacy_manifest")]
    r: Option<u32>,
    /// First matroid index (in the global enumeration) to emit.
    #[arg(long, default_value_t = 0)]
    start: u64,
    /// Stop before this matroid index (exclusive). Default: emit through end.
    #[arg(long)]
    end: Option<u64>,
    /// How many chunks to keep buffered ahead (download concurrency).
    #[arg(long, default_value_t = 4)]
    buffer: usize,
    /// URL of a legacy `metadata.json`. If set, overrides `n`/`r` and the
    /// default v2 manifest URL.
    #[arg(long)]
    legacy_manifest: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let client = make_client()?;

    let t_meta = std::time::Instant::now();
    let (source_label, meta) = match args.legacy_manifest.as_deref() {
        Some(url) => (url.to_string(), load_metadata(&client, url, OBJECT_BASE_URL).await?),
        None => {
            let n = args.n.context("internal: --n required (clap should have caught this)")?;
            let r = args.r.context("internal: --r required (clap should have caught this)")?;
            let url = format!(
                "https://matroids.icarm.cloud/enumeration/n{n:02}r{r:02}/manifest.json"
            );
            let meta = load_v2_manifest(&client, &url).await?;
            (url, meta)
        }
    };
    eprintln!(
        "{source_label}: {} chunks loaded in {:.2}s",
        meta.len(),
        t_meta.elapsed().as_secs_f64()
    );

    let total_matroids: u64 = meta.iter().map(|c| c.matroid_count).sum();
    let start = args.start;
    let end = args.end.unwrap_or(total_matroids).min(total_matroids);
    if start >= end {
        eprintln!("nothing to do: start={start} end={end} (total={total_matroids})");
        return Ok(());
    }

    // Pick source chunks covering [start, end); how many matroids of the
    // first selected chunk must be skipped to reach `start`.
    let mut filtered: Vec<ChunkMeta> = Vec::new();
    let mut skip_in_first: u64 = 0;
    let mut cum: u64 = 0;
    let mut first_kept = true;
    for c in meta.iter() {
        let end_excl = cum + c.matroid_count;
        if end_excl > start && cum < end {
            if first_kept {
                skip_in_first = start - cum;
                first_kept = false;
            }
            filtered.push(c.clone());
        }
        cum = end_excl;
        if cum >= end {
            break;
        }
    }
    let max_to_emit = end - start;
    eprintln!(
        "emitting matroids {}..{} ({} total, {} chunks, skip {} in first)",
        start,
        end,
        max_to_emit,
        filtered.len(),
        skip_in_first
    );

    let Pipeline { mut recv, download, decode } =
        build_pipeline(Arc::new(client), filtered, args.buffer, DEFAULT_BATCH_SIZE);

    let t0 = std::time::Instant::now();
    let writer_task = tokio::task::spawn_blocking(move || -> Result<u64> {
        let stdout = std::io::stdout();
        let mut out = BufWriter::with_capacity(1 << 17, stdout.lock());
        let mut to_skip = skip_in_first;
        let mut emitted: u64 = 0;
        'outer: while let Some(batch) = recv.blocking_recv() {
            // Whole-batch skip when we're still inside the skip window.
            if to_skip >= batch.count as u64 {
                to_skip -= batch.count as u64;
                continue;
            }
            let start_i = to_skip as usize;
            to_skip = 0;
            for i in start_i..batch.count as usize {
                if emitted >= max_to_emit {
                    break 'outer;
                }
                match out.write_all(batch.line(i)).and_then(|()| out.write_all(b"\n")) {
                    Ok(()) => emitted += 1,
                    Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => return Ok(emitted),
                    Err(e) => return Err(e.into()),
                }
            }
        }
        match out.flush() {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => {}
            Err(e) => return Err(e.into()),
        }
        Ok(emitted)
    });

    let count = writer_task.await??;
    download.await??;
    decode.await??;

    let elapsed = t0.elapsed().as_secs_f64();
    let rate = if elapsed > 0.0 { count as f64 / elapsed } else { f64::INFINITY };
    eprintln!("{count} matroids in {elapsed:.3}s = {rate:.1} matroids/sec");
    Ok(())
}
