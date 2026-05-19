//! `matroid-iterator`: stream every matroid as one `0`/`*` line on stdout.

use anyhow::Result;
use clap::Parser;
use matroid_iterator::{
    build_pipeline, load_metadata, make_client, ChunkMeta, Pipeline, DEFAULT_BATCH_SIZE,
};
use std::io::{BufWriter, Write};
use std::sync::Arc;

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

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let client = make_client()?;

    let t_meta = std::time::Instant::now();
    let meta = load_metadata(&client).await?;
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
