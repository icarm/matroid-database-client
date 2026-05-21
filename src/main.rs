//! `matroid-iterator`: stream every matroid as one `0`/`*` line on stdout.
//!
//! Default: positional `n` and `r` resolve to a v2 manifest at
//! `https://matroids.icarm.cloud/enumeration/n{n:02}r{r:02}/manifest.json`.
//!
//! `--legacy-manifest <url>` overrides the default and fetches a legacy
//! `metadata.json` (e.g. the n10r05 workers.dev endpoint).

use anyhow::{Context, Result};
use clap::Parser;
use matroid_iterator::{
    build_pipeline, load_metadata, load_v2_manifest, make_client, ChunkMeta, Pipeline,
    DEFAULT_BATCH_SIZE,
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
    /// First chunk index in the manifest to emit (0-based).
    #[arg(long, default_value_t = 0)]
    start: usize,
    /// Stop before this chunk index (0-based, exclusive).
    #[arg(long)]
    end: Option<usize>,
    /// How many chunks to keep buffered ahead (download concurrency).
    #[arg(long, default_value_t = 16)]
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
        Some(url) => (url.to_string(), load_metadata(&client, url).await?),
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

    let end = args.end.unwrap_or(meta.len()).min(meta.len());
    let filtered: Vec<ChunkMeta> = meta
        .into_iter()
        .skip(args.start)
        .take(end.saturating_sub(args.start))
        .collect();

    let Pipeline { mut recv, download, decode } =
        build_pipeline(Arc::new(client), filtered, args.buffer, DEFAULT_BATCH_SIZE);

    let t0 = std::time::Instant::now();
    let writer_task = tokio::task::spawn_blocking(move || -> Result<u64> {
        let stdout = std::io::stdout();
        let mut out = BufWriter::with_capacity(1 << 17, stdout.lock());
        let mut total: u64 = 0;
        while let Some(batch) = recv.blocking_recv() {
            for i in 0..batch.count as usize {
                match out.write_all(batch.line(i)).and_then(|()| out.write_all(b"\n")) {
                    Ok(()) => total += 1,
                    Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => return Ok(total),
                    Err(e) => return Err(e.into()),
                }
            }
        }
        match out.flush() {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => {}
            Err(e) => return Err(e.into()),
        }
        Ok(total)
    });

    let count = writer_task.await??;
    download.await??;
    decode.await??;

    let elapsed = t0.elapsed().as_secs_f64();
    let rate = if elapsed > 0.0 { count as f64 / elapsed } else { f64::INFINITY };
    eprintln!("{count} matroids in {elapsed:.3}s = {rate:.1} matroids/sec");
    Ok(())
}
