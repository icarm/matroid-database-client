//! `upload-rechunked`: upload completed `.sz.xz` files to an R2 bucket.
//!
//! Reads R2 credentials from environment:
//!   AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, R2_ACCOUNT_ID
//!
//! For each `.sz.xz` file in `--input-dir`:
//!   * compute its md5,
//!   * HEAD the target key; if the remote ETag matches (R2 stores it as
//!     hex md5 for single-part uploads), skip,
//!   * otherwise PUT the file.
//!
//! `.tmp` files (in-progress rechunks) are skipped.

use anyhow::{anyhow, Context, Result};
use clap::Parser;
use futures::stream::{self, StreamExt};
use s3::creds::Credentials;
use s3::error::S3Error;
use s3::region::Region;
use s3::Bucket;
use std::env;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Parser, Debug)]
#[command(about = "Upload rechunked .sz.xz files to an R2 bucket")]
struct Args {
    /// R2 bucket name.
    #[arg(long)]
    bucket: String,
    /// Key prefix to prepend in the bucket (e.g. `n13r03/`). Empty means
    /// upload files at the bucket root.
    #[arg(long, default_value = "")]
    prefix: String,
    /// Local directory containing the `.sz.xz` files.
    #[arg(long, default_value = ".")]
    input_dir: PathBuf,
    /// Parallel uploads.
    #[arg(long, default_value_t = 4)]
    concurrency: usize,
    /// Print what would be uploaded without making any PUT requests.
    #[arg(long, default_value_t = false)]
    dry_run: bool,
}

fn md5_file(path: &Path) -> Result<String> {
    let mut ctx = md5::Context::new();
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut buf = vec![0u8; 1 << 16];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        ctx.consume(&buf[..n]);
    }
    Ok(format!("{:x}", ctx.compute()))
}

fn list_sz_xz(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).with_context(|| format!("read_dir {}", dir.display()))? {
        let entry = entry?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.ends_with(".sz.xz") {
            out.push(path);
        }
    }
    out.sort();
    Ok(out)
}

#[derive(Debug, Clone, Copy)]
enum UploadStatus {
    Uploaded,
    Skipped,
}

async fn process_file(
    bucket: Arc<Box<Bucket>>,
    prefix: String,
    path: PathBuf,
    dry_run: bool,
) -> Result<UploadStatus> {
    let filename = path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow!("invalid filename: {}", path.display()))?;
    let key = format!("{prefix}{filename}");

    let local_md5 = md5_file(&path)?;

    // HEAD to check existence + ETag (= md5 for single-part uploads).
    let head = bucket.head_object(&key).await;
    match head {
        Ok((info, _status)) => {
            if let Some(etag) = info.e_tag.as_ref() {
                let remote = etag.trim_matches('"').to_lowercase();
                if remote == local_md5 {
                    eprintln!("skip   {filename}  (md5 matches: {})", &local_md5[..16]);
                    return Ok(UploadStatus::Skipped);
                }
                eprintln!(
                    "re-up  {filename}  (remote etag {} != local md5 {})",
                    &remote[..16.min(remote.len())],
                    &local_md5[..16]
                );
            } else {
                eprintln!("re-up  {filename}  (remote ETag missing)");
            }
        }
        Err(S3Error::HttpFailWithBody(404, _)) => {
            // Not present; fall through to upload.
        }
        Err(e) => {
            return Err(anyhow!("HEAD {key}: {e}"));
        }
    }

    if dry_run {
        eprintln!("upload {filename}  (dry-run)");
        return Ok(UploadStatus::Uploaded);
    }

    let data = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
    let size = data.len();
    let resp = bucket
        .put_object_with_content_type(&key, &data, "application/octet-stream")
        .await
        .with_context(|| format!("PUT {key}"))?;
    let status = resp.status_code();
    if !(200..300).contains(&status) {
        anyhow::bail!("PUT {key}: HTTP {status}: {}", String::from_utf8_lossy(resp.bytes()));
    }
    eprintln!("upload {filename}  ({size} bytes, md5={})", &local_md5[..16]);
    Ok(UploadStatus::Uploaded)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let access_key =
        env::var("AWS_ACCESS_KEY_ID").context("AWS_ACCESS_KEY_ID env var not set")?;
    let secret_key =
        env::var("AWS_SECRET_ACCESS_KEY").context("AWS_SECRET_ACCESS_KEY env var not set")?;
    let account_id = env::var("R2_ACCOUNT_ID").context("R2_ACCOUNT_ID env var not set")?;

    let region = Region::Custom {
        region: "auto".to_owned(),
        endpoint: format!("https://{account_id}.r2.cloudflarestorage.com"),
    };
    let credentials = Credentials::new(Some(&access_key), Some(&secret_key), None, None, None)
        .map_err(|e| anyhow!("invalid credentials: {e}"))?;
    // Path-style addressing works reliably with R2's custom endpoint.
    let bucket = Bucket::new(&args.bucket, region, credentials)
        .map_err(|e| anyhow!("bucket setup: {e}"))?
        .with_path_style();
    let bucket = Arc::new(bucket);

    let files = list_sz_xz(&args.input_dir)?;
    eprintln!(
        "found {} .sz.xz file(s) in {} (skipping any .tmp partials)",
        files.len(),
        args.input_dir.display()
    );

    let results: Vec<Result<UploadStatus>> = stream::iter(files.into_iter().map(|p| {
        let bucket = bucket.clone();
        let prefix = args.prefix.clone();
        let dry_run = args.dry_run;
        async move { process_file(bucket, prefix, p, dry_run).await }
    }))
    .buffer_unordered(args.concurrency.max(1))
    .collect()
    .await;

    let mut uploaded = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;
    for r in &results {
        match r {
            Ok(UploadStatus::Uploaded) => uploaded += 1,
            Ok(UploadStatus::Skipped) => skipped += 1,
            Err(e) => {
                failed += 1;
                eprintln!("error: {e:#}");
            }
        }
    }
    eprintln!("done: uploaded={uploaded} skipped={skipped} failed={failed}");
    if failed > 0 {
        anyhow::bail!("{failed} upload(s) failed");
    }
    Ok(())
}
