#!/usr/bin/env python3
"""Resumable, parallel driver for the full n10r05 rechunk computation.

Work is split into *tasks* -- each a contiguous range of output chunks -- stored
as JSON files that flow through directories:

    tasks/
      config.json        immutable plan + rechunk options (written by `init`)
      metadata.json      the legacy manifest, downloaded ONCE and reused
      .lock              flock guard: only one `run` at a time
      unclaimed/         tasks not yet started
      in-progress/       tasks a worker is currently running
      done/             tasks whose every output chunk exists
      failed/            tasks that errored too many times

All state lives on disk, so the computation survives pauses, resumes, and hard
kills: every `run` reconstructs what's left from the directories. Claiming a
task is an atomic rename (unclaimed/ -> in-progress/), so workers -- and even
two accidental orchestrators -- never double-claim.

Resume is cheap: before running a task, the driver finds the first output chunk
in the range whose file is missing and starts rechunk there, so an interrupted
task only redoes its single in-flight chunk, never the whole range.

Typical use:

    ./rechunk_tasks.py init --output-dir n10r05 -- --xz-level 6
    ./rechunk_tasks.py run  -j 14            # Ctrl-C any time; rerun to resume
    ./rechunk_tasks.py status

`init` accepts rechunk passthrough flags after `--` (e.g. --xz-level,
--xz-extreme, --buffer); they're stored in config.json and applied to every
task. Do not pass --start-chunk/--end-chunk/--chunk-size/--xz-threads/
--metadata-file/--output-dir/--prefix there; the driver owns those.
"""

import argparse
import fcntl
import glob
import json
import math
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

DEFAULT_METADATA_URL = "https://matroid-enumeration.icarm.workers.dev/metadata.json"
USER_AGENT = "matroid-database-client/0.1 (rechunk_tasks.py)"
DEFAULT_CHUNK_SIZE = 100_000_000
DEFAULT_PREFIX = "n10r05"
DEFAULT_TASK_CHUNKS = 10
MAX_TASK_ATTEMPTS = 3

SUBDIRS = ("unclaimed", "in-progress", "done", "failed")

_print_lock = threading.Lock()
_active = {}  # pid -> Popen
_active_lock = threading.Lock()
_shutdown = threading.Event()


def log(msg):
    with _print_lock:
        print(msg, file=sys.stderr, flush=True)


# --------------------------------------------------------------------------- #
# plan helpers (mirror the Rust filename math)
# --------------------------------------------------------------------------- #

def digits_needed(total):
    return 1 if total <= 1 else len(str(total - 1))


def chunk_filename(cfg, idx):
    first = idx * cfg["chunk_size"]
    last = min(first + cfg["chunk_size"], cfg["total_matroids"]) - 1
    w = cfg["width"]
    return f"{cfg['prefix']}:{first:0{w}d}-{last:0{w}d}.sz.xz"


def first_missing_chunk(cfg, output_dir, s, e):
    """First idx in [s, e) whose output file is absent, or None if all exist."""
    for idx in range(s, e):
        if not os.path.exists(os.path.join(output_dir, chunk_filename(cfg, idx))):
            return idx
    return None


def clean_partial(output_dir, cfg, idx):
    final = chunk_filename(cfg, idx)
    for tmp in glob.glob(os.path.join(output_dir, glob.escape(final) + ".*.tmp")):
        try:
            os.remove(tmp)
            log(f"  removed stale partial {os.path.basename(tmp)}")
        except OSError:
            pass


# --------------------------------------------------------------------------- #
# directory / task-file helpers
# --------------------------------------------------------------------------- #

def base_dirs(base):
    return {name: os.path.join(base, name) for name in SUBDIRS}


def read_config(base):
    with open(os.path.join(base, "config.json")) as f:
        return json.load(f)


def task_name(s, e):
    return f"task-{s:06d}-{e:06d}.json"


def write_task(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, path)


# --------------------------------------------------------------------------- #
# init
# --------------------------------------------------------------------------- #

def cmd_init(args, passthrough):
    base = args.base
    if os.path.isdir(base) and os.listdir(base) and not args.force:
        log(f"{base}/ already exists and is non-empty; use --force to recreate.")
        return 1
    if args.force and os.path.isdir(base):
        shutil.rmtree(base)
    for d in base_dirs(base).values():
        os.makedirs(d, exist_ok=True)

    metadata_path = os.path.join(base, "metadata.json")
    log(f"downloading manifest {args.metadata_url} -> {metadata_path} ...")
    req = urllib.request.Request(args.metadata_url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=300) as resp:
        raw = resp.read()
    with open(metadata_path, "wb") as f:
        f.write(raw)
    meta = json.loads(raw)
    total_matroids = sum(int(c["matroid_count"]) for c in meta)
    total_chunks = math.ceil(total_matroids / args.chunk_size)
    width = digits_needed(total_matroids)

    start = args.start_chunk
    end = args.end_chunk if args.end_chunk is not None else total_chunks
    end = min(end, total_chunks)
    if start >= end:
        log(f"nothing to plan: start_chunk={start} end_chunk={end}")
        return 1

    cfg = {
        "prefix": args.prefix,
        "chunk_size": args.chunk_size,
        "total_matroids": total_matroids,
        "total_chunks": total_chunks,
        "width": width,
        "output_dir": os.path.abspath(args.output_dir),
        "metadata_file": os.path.abspath(metadata_path),
        "task_chunks": args.task_chunks,
        "rechunk": os.path.abspath(args.rechunk),
        "extra_args": passthrough,
    }
    with open(os.path.join(base, "config.json"), "w") as f:
        json.dump(cfg, f, indent=2)

    unclaimed = base_dirs(base)["unclaimed"]
    n = 0
    for s in range(start, end, args.task_chunks):
        e = min(s + args.task_chunks, end)
        write_task(os.path.join(unclaimed, task_name(s, e)), {
            "start_chunk": s, "end_chunk": e, "attempts": 0,
        })
        n += 1

    log(f"{total_matroids:,} matroids across {len(meta):,} source chunks")
    log(f"plan: output chunks [{start}, {end}) of size {args.chunk_size:,} "
        f"-> {n} task(s) of up to {args.task_chunks} chunk(s) each")
    log(f"output dir: {cfg['output_dir']}")
    log(f"initialized {base}/  --  run with:  {sys.argv[0]} run -j 14")
    return 0


# --------------------------------------------------------------------------- #
# run
# --------------------------------------------------------------------------- #

def claim_one(dirs):
    """Atomically move one task from unclaimed/ to in-progress/. Returns the
    task filename, or None if nothing was claimable."""
    try:
        names = sorted(os.listdir(dirs["unclaimed"]))
    except FileNotFoundError:
        return None
    for name in names:
        if not name.endswith(".json"):
            continue
        try:
            os.rename(os.path.join(dirs["unclaimed"], name),
                      os.path.join(dirs["in-progress"], name))
            return name
        except (FileNotFoundError, OSError):
            continue  # someone else got it
    return None


def in_progress_count(dirs):
    try:
        return sum(1 for n in os.listdir(dirs["in-progress"]) if n.endswith(".json"))
    except FileNotFoundError:
        return 0


def run_rechunk(cfg, eff_start, end, label):
    cmd = [
        cfg["rechunk"],
        "--metadata-file", cfg["metadata_file"],
        "--start-chunk", str(eff_start),
        "--end-chunk", str(end),
        "--chunk-size", str(cfg["chunk_size"]),
        "--xz-threads", "1",
        "--output-dir", cfg["output_dir"],
        "--prefix", cfg["prefix"],
        *cfg["extra_args"],
    ]
    log(f"{label} run: chunks [{eff_start}, {end})")
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, bufsize=1)
    with _active_lock:
        _active[proc.pid] = proc
    try:
        for line in proc.stdout:
            log(f"{label} {line.rstrip()}")
        rc = proc.wait()
    finally:
        with _active_lock:
            _active.pop(proc.pid, None)
    return rc


def process_task(cfg, dirs, name):
    path = os.path.join(dirs["in-progress"], name)
    with open(path) as f:
        data = json.load(f)
    s, e = data["start_chunk"], data["end_chunk"]
    label = f"[{s}-{e})"
    output_dir = cfg["output_dir"]

    eff = first_missing_chunk(cfg, output_dir, s, e)
    if eff is None:
        log(f"{label} already complete; -> done")
        os.rename(path, os.path.join(dirs["done"], name))
        return "done"

    clean_partial(output_dir, cfg, eff)
    rc = run_rechunk(cfg, eff, e, label) if not _shutdown.is_set() else None

    if _shutdown.is_set():
        # terminated by us: return to unclaimed without counting an attempt
        os.rename(path, os.path.join(dirs["unclaimed"], name))
        return "interrupted"

    if rc == 0 and first_missing_chunk(cfg, output_dir, s, e) is None:
        os.rename(path, os.path.join(dirs["done"], name))
        log(f"{label} done")
        return "done"

    data["attempts"] = data.get("attempts", 0) + 1
    write_task(path, data)
    if data["attempts"] >= MAX_TASK_ATTEMPTS:
        os.rename(path, os.path.join(dirs["failed"], name))
        log(f"{label} FAILED (rc={rc}) after {data['attempts']} attempt(s) -> failed/")
        return "failed"
    os.rename(path, os.path.join(dirs["unclaimed"], name))
    log(f"{label} error (rc={rc}); attempt {data['attempts']}/{MAX_TASK_ATTEMPTS}, requeued")
    return "requeued"


def worker(cfg, dirs):
    while not _shutdown.is_set():
        name = claim_one(dirs)
        if name is None:
            # nothing to claim: if nothing is mid-flight either, we're done
            if in_progress_count(dirs) == 0:
                return
            time.sleep(0.5)
            continue
        try:
            process_task(cfg, dirs, name)
        except Exception as ex:  # keep the pool alive; requeue the task
            log(f"worker error on {name}: {ex!r}; requeuing")
            try:
                os.rename(os.path.join(dirs["in-progress"], name),
                          os.path.join(dirs["unclaimed"], name))
            except OSError:
                pass


def terminate_children():
    with _active_lock:
        procs = list(_active.values())
    for p in procs:
        p.terminate()
    for p in procs:
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()


def cmd_run(args, _passthrough):
    base = args.base
    if not os.path.isfile(os.path.join(base, "config.json")):
        log(f"{base}/config.json not found; run `{sys.argv[0]} init` first.")
        return 1
    cfg = read_config(base)
    dirs = base_dirs(base)
    for d in dirs.values():
        os.makedirs(d, exist_ok=True)

    rechunk = cfg["rechunk"]
    if not (os.path.isfile(rechunk) and os.access(rechunk, os.X_OK)):
        log(f"rechunk binary missing: {rechunk}  (cargo build --release)")
        return 1

    # single-run guard
    lock_fd = open(os.path.join(base, ".lock"), "w")
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log(f"another `run` holds {base}/.lock; refusing to start a second one.")
        return 1

    # recover orphans from a previous hard kill (safe: we hold the lock)
    orphans = [n for n in os.listdir(dirs["in-progress"]) if n.endswith(".json")]
    for n in orphans:
        os.rename(os.path.join(dirs["in-progress"], n),
                  os.path.join(dirs["unclaimed"], n))
    if orphans:
        log(f"recovered {len(orphans)} orphaned in-progress task(s) -> unclaimed")

    def on_sigint(_sig, _frm):
        if not _shutdown.is_set():
            log("interrupt: finishing graceful shutdown (terminating children) ...")
            _shutdown.set()
            terminate_children()
    signal.signal(signal.SIGINT, on_sigint)

    todo = len([n for n in os.listdir(dirs["unclaimed"]) if n.endswith(".json")])
    log(f"run: {todo} task(s) to do across {args.jobs} worker(s); Ctrl-C to pause")
    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = [pool.submit(worker, cfg, dirs) for _ in range(args.jobs)]
        for fut in futures:
            fut.result()

    elapsed = time.monotonic() - t0
    nf = len([n for n in os.listdir(dirs["failed"]) if n.endswith(".json")])
    remaining = len([n for n in os.listdir(dirs["unclaimed"]) if n.endswith(".json")])
    if _shutdown.is_set():
        log(f"paused after {elapsed:.0f}s; {remaining} task(s) left, {nf} failed. "
            f"Rerun to resume.")
        return 130
    if remaining or nf:
        log(f"stopped after {elapsed:.0f}s; {remaining} unclaimed, {nf} failed.")
        return 1
    log(f"ALL DONE in {elapsed:.0f}s.")
    return 0


# --------------------------------------------------------------------------- #
# status
# --------------------------------------------------------------------------- #

def cmd_status(args, _passthrough):
    base = args.base
    dirs = base_dirs(base)
    counts = {}
    for k, d in dirs.items():
        try:
            counts[k] = sum(1 for n in os.listdir(d) if n.endswith(".json"))
        except FileNotFoundError:
            counts[k] = 0
    total = sum(counts.values())
    done = counts["done"]
    pct = (100.0 * done / total) if total else 0.0
    log(f"tasks: {total} total | done {done} ({pct:.1f}%) | "
        f"unclaimed {counts['unclaimed']} | in-progress {counts['in-progress']} | "
        f"failed {counts['failed']}")
    if counts["failed"]:
        for n in sorted(os.listdir(dirs["failed"])):
            if n.endswith(".json"):
                log(f"  FAILED {n}")
    return 0


# --------------------------------------------------------------------------- #
# cli
# --------------------------------------------------------------------------- #

def split_argv(argv):
    if "--" in argv:
        i = argv.index("--")
        return argv[:i], argv[i + 1:]
    return argv, []


def main():
    own, passthrough = split_argv(sys.argv[1:])
    ap = argparse.ArgumentParser(
        description="Resumable, parallel driver for the full rechunk computation.",
        epilog="Pass rechunk xz/output flags after a `--` separator at init time "
               "(see `init -h`), e.g.: init --output-dir n10r05 -- --xz-level 9",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("--base", default="tasks", help="task-state directory (default: tasks)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser(
        "init", help="download manifest and create task files",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Flags after a `--` separator are forwarded verbatim to every "
               "rechunk process and stored in config.json, e.g.:\n"
               "  init --output-dir n10r05 -- --xz-level 9 --xz-extreme\n\n"
               "Use this for rechunk's xz/output knobs (--xz-level, --xz-extreme, "
               "--buffer). Do NOT pass driver-owned flags there "
               "(--start-chunk/--end-chunk/--chunk-size/--xz-threads/"
               "--metadata-file/--output-dir/--prefix); the driver sets those "
               "itself and a duplicate would error at run time.")
    p_init.add_argument("--output-dir", default=DEFAULT_PREFIX,
                        help=f"where rechunk writes chunks (default: {DEFAULT_PREFIX})")
    p_init.add_argument("--prefix", default=DEFAULT_PREFIX)
    p_init.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    p_init.add_argument("--task-chunks", type=int, default=DEFAULT_TASK_CHUNKS,
                        help=f"output chunks per task (default: {DEFAULT_TASK_CHUNKS})")
    p_init.add_argument("--start-chunk", type=int, default=0)
    p_init.add_argument("--end-chunk", type=int, default=None)
    p_init.add_argument("--metadata-url", default=DEFAULT_METADATA_URL)
    p_init.add_argument("--rechunk", default=os.path.join("target", "release", "rechunk"))
    p_init.add_argument("--force", action="store_true", help="wipe and recreate --base")

    p_run = sub.add_parser("run", help="claim and process tasks in parallel")
    p_run.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 1)

    sub.add_parser("status", help="show task counts and any failures")

    args = ap.parse_args(own)
    if args.cmd == "init":
        if args.chunk_size < 1 or args.task_chunks < 1:
            ap.error("--chunk-size and --task-chunks must be >= 1")
        return cmd_init(args, passthrough)
    if args.cmd == "run":
        if args.jobs < 1:
            ap.error("--jobs must be >= 1")
        return cmd_run(args, passthrough)
    if args.cmd == "status":
        return cmd_status(args, passthrough)
    ap.error("unknown command")


if __name__ == "__main__":
    sys.exit(main())
