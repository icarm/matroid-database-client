#!/usr/bin/env python3
"""Run `rechunk` in parallel across CPUs by launching independent processes
over disjoint output-chunk ranges.

Why this exists
---------------
`rechunk` funnels everything through a single sequential decode + bit-transcode
thread, then xz-encodes the output. `--xz-threads N` only parallelizes the
*encode*; in practice the serial decode/transcode half is ~half the wall time,
so `--xz-threads` alone tops out around 2x no matter how many cores you give it.

Each `rechunk` invocation is fully independent, though: temp files are
namespaced by PID and final filenames are deterministic by chunk index, so
disjoint `--start-chunk`/`--end-chunk` ranges never collide. Running N processes
over N disjoint slices therefore parallelizes the *whole* pipeline
(decode + transcode + encode) and scales well past the 2x ceiling, until you hit
network or disk.

Source chunks (median ~7.8M matroids) are smaller than a default output chunk
(100M), so a source chunk straddles a worker's range boundary only at the N-1
slice boundaries -- re-decode waste is negligible. The one real per-process cost
is re-fetching metadata.json (~64MB), which is why this defaults to one slice
per worker (fewest processes). Use --slices to trade extra metadata fetches for
better load balancing (later chunks are heavier).

Usage
-----
    ./parallel_rechunk.py -j 14 -- --output-dir out
    ./parallel_rechunk.py -j 14 --start-chunk 0 --end-chunk 140 -- --output-dir out
    ./parallel_rechunk.py -j 14 --slices 28 -- --output-dir out --xz-level 6

Everything after `--` is forwarded verbatim to every `rechunk` process (e.g.
--output-dir, --xz-level, --xz-extreme, --prefix, --buffer). Do NOT pass
--start-chunk/--end-chunk/--chunk-size/--xz-threads there; this script owns them
(--xz-threads is forced to 1 so cores go to separate processes).
"""

import argparse
import json
import math
import os
import subprocess
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

DEFAULT_METADATA_URL = "https://matroid-enumeration.icarm.workers.dev/metadata.json"
DEFAULT_CHUNK_SIZE = 100_000_000
USER_AGENT = "matroid-database-client/0.1 (parallel_rechunk.py)"

_print_lock = threading.Lock()
_active = {}  # pid -> Popen
_active_lock = threading.Lock()
_shutting_down = threading.Event()


def log(msg):
    with _print_lock:
        print(msg, file=sys.stderr, flush=True)


def total_output_chunks(metadata_url, chunk_size):
    log(f"fetching {metadata_url} to compute the output-chunk count ...")
    req = urllib.request.Request(metadata_url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=120) as resp:
        meta = json.load(resp)
    total = sum(int(c["matroid_count"]) for c in meta)
    n = math.ceil(total / chunk_size)
    log(
        f"{total:,} matroids across {len(meta):,} source chunks "
        f"-> {n:,} output chunks of {chunk_size:,}"
    )
    return n


def make_slices(start, end, n):
    """Split [start, end) into <= n contiguous, non-empty (s, e) ranges."""
    span = end - start
    slices = []
    for i in range(n):
        s = start + i * span // n
        e = start + (i + 1) * span // n
        if s < e:
            slices.append((s, e))
    return slices


def build_cmd(rechunk, chunk_size, s, e, passthrough):
    return [
        rechunk,
        "--start-chunk", str(s),
        "--end-chunk", str(e),
        "--chunk-size", str(chunk_size),
        "--xz-threads", "1",
        *passthrough,
    ]


def run_slice(rechunk, chunk_size, s, e, passthrough):
    """Launch one rechunk process for [s, e), streaming its output prefixed."""
    if _shutting_down.is_set():
        return (s, e, None)
    cmd = build_cmd(rechunk, chunk_size, s, e, passthrough)
    label = f"[{s}-{e})"
    log(f"{label} launch: {' '.join(cmd)}")
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    with _active_lock:
        _active[proc.pid] = proc
    try:
        for line in proc.stdout:
            log(f"{label} {line.rstrip()}")
        rc = proc.wait()
    finally:
        with _active_lock:
            _active.pop(proc.pid, None)
    log(f"{label} exited with code {rc}")
    return (s, e, rc)


def terminate_all():
    _shutting_down.set()
    with _active_lock:
        procs = list(_active.values())
    for p in procs:
        p.terminate()
    for p in procs:
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()


def split_argv(argv):
    """Return (own_args, passthrough) split on the first standalone '--'."""
    if "--" in argv:
        i = argv.index("--")
        return argv[:i], argv[i + 1:]
    return argv, []


def main():
    own_args, passthrough = split_argv(sys.argv[1:])

    ap = argparse.ArgumentParser(
        description="Run rechunk in parallel over disjoint output-chunk ranges.",
        epilog="Pass per-rechunk flags (e.g. --output-dir, --xz-level, --prefix, "
               "--buffer) after a '--' separator.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 1,
                    help="parallel rechunk processes (default: CPU count)")
    ap.add_argument("--slices", type=int, default=None,
                    help="number of disjoint range-tasks (default: = jobs). "
                         ">jobs balances load (later chunks are heavier) at the "
                         "cost of re-fetching metadata.json per extra task.")
    ap.add_argument("--start-chunk", type=int, default=0,
                    help="first output chunk index (default: 0)")
    ap.add_argument("--end-chunk", type=int, default=None,
                    help="stop before this output chunk index "
                         "(default: all, computed from metadata.json)")
    ap.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE,
                    help=f"matroids per output chunk (default: {DEFAULT_CHUNK_SIZE:,})")
    ap.add_argument("--rechunk", default=os.path.join("target", "release", "rechunk"),
                    help="path to the rechunk binary "
                         "(default: target/release/rechunk)")
    ap.add_argument("--metadata-url", default=DEFAULT_METADATA_URL,
                    help="metadata.json URL for computing --end-chunk")
    ap.add_argument("--dry-run", action="store_true",
                    help="print the slices and commands, then exit")
    args = ap.parse_args(own_args)

    if args.jobs < 1:
        ap.error("--jobs must be >= 1")
    if args.chunk_size < 1:
        ap.error("--chunk-size must be >= 1")

    owned = {"--start-chunk", "--end-chunk", "--chunk-size", "--xz-threads"}
    for tok in passthrough:
        if tok.split("=", 1)[0] in owned:
            ap.error(f"{tok!r} is owned by this script; pass it as a "
                     f"parallel_rechunk.py flag, not after '--'")

    rechunk = args.rechunk
    if not (os.path.isfile(rechunk) and os.access(rechunk, os.X_OK)):
        ap.error(f"rechunk binary not found or not executable: {rechunk}\n"
                 f"build it first:  cargo build --release")

    if "--input" in passthrough:
        ap.error("--input mode is a single non-seekable stream and cannot be "
                 "split this way; run rechunk directly (use --xz-threads there).")

    end = args.end_chunk
    if end is None:
        end = total_output_chunks(args.metadata_url, args.chunk_size)
    start = args.start_chunk
    if start >= end:
        log(f"nothing to do: start_chunk={start} end_chunk={end}")
        return 0

    n_slices = args.slices if args.slices is not None else args.jobs
    if n_slices < 1:
        ap.error("--slices must be >= 1")
    slices = make_slices(start, end, n_slices)
    log(f"plan: output chunks [{start}, {end}) -> {len(slices)} slice(s) "
        f"across {args.jobs} parallel job(s)")
    for (s, e) in slices:
        log(f"  slice [{s}, {e})  ({e - s} chunk(s))")

    if args.dry_run:
        for (s, e) in slices:
            cmd = build_cmd(rechunk, args.chunk_size, s, e, passthrough)
            log("  " + " ".join(cmd))
        return 0

    t0 = time.monotonic()
    results = []
    try:
        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            futures = [
                pool.submit(run_slice, rechunk, args.chunk_size, s, e, passthrough)
                for (s, e) in slices
            ]
            for fut in futures:
                results.append(fut.result())
    except KeyboardInterrupt:
        log("interrupted -- terminating child processes ...")
        terminate_all()
        return 130

    elapsed = time.monotonic() - t0
    failed = [(s, e, rc) for (s, e, rc) in results if rc not in (0, None)]
    log(f"done in {elapsed:.1f}s: {len(results)} slice(s), {len(failed)} failed")
    if failed:
        for (s, e, rc) in failed:
            log(f"  FAILED slice [{s}, {e}) rc={rc}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
