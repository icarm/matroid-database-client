#!/usr/bin/env python3
"""Iterate every matroid enumerated by matroid-enumeration-app.

Downloads metadata.json, then for each chunk fetches the xz-compressed sz
file, decompresses, and emits each matroid as one line of '0'/'*' chars.

The sz format (see ../matroid-generator/src/sz.h):
  - header: u32 line_len, u64 count   (little-endian)
  - first line verbatim: line_len bytes of '0'/'*'
  - subsequent lines as bitstreams: B-bit position indices (B = bits to
    represent line_len) flipping the previous line, terminated by a
    sentinel index equal to line_len.
"""

from __future__ import annotations

import argparse
import json
import lzma
import struct
import sys
import time
import urllib.request
from typing import Iterator

BASE_URL = "https://matroid-enumeration.icarm.workers.dev"
PREFIX = "n10r05"
USER_AGENT = "matroid-iterator/1.0 (+https://github.com/dwrensha)"


def bits_for(max_val: int) -> int:
    if max_val == 0:
        return 1
    b = 0
    while max_val > 0:
        b += 1
        max_val >>= 1
    return b


class BitReader:
    __slots__ = ("data", "byte_pos", "bit_pos", "buf")

    def __init__(self, data: bytes) -> None:
        self.data = data
        self.byte_pos = 0
        self.bit_pos = -1
        self.buf = 0

    def read_bits(self, n: int) -> int:
        v = 0
        for _ in range(n):
            if self.bit_pos < 0:
                self.buf = self.data[self.byte_pos]
                self.byte_pos += 1
                self.bit_pos = 7
            v = (v << 1) | ((self.buf >> self.bit_pos) & 1)
            self.bit_pos -= 1
        return v


def decode_sz(raw: bytes) -> Iterator[str]:
    """Yield successive matroid strings from a decompressed sz blob."""
    if len(raw) < 12:
        raise ValueError("sz blob too short for header")
    line_len, count = struct.unpack_from("<IQ", raw, 0)
    if line_len == 0 or count == 0:
        return
    header_end = 12
    first_end = header_end + line_len
    if len(raw) < first_end:
        raise ValueError("sz blob truncated before first line")
    first = raw[header_end:first_end].decode("ascii")
    yield first
    if count == 1:
        return

    B = bits_for(line_len)
    br = BitReader(raw[first_end:])
    cur = bytearray(first, "ascii")
    sentinel = line_len
    for _ in range(count - 1):
        while True:
            pos = br.read_bits(B)
            if pos == sentinel:
                break
            cur[pos] = 0x30 if cur[pos] == 0x2A else 0x2A  # toggle '0' <-> '*'
        yield cur.decode("ascii")


def fetch(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req) as resp:
        return resp.read()


def load_metadata() -> list[dict]:
    meta = json.loads(fetch(f"{BASE_URL}/metadata.json"))
    meta.sort(key=lambda c: c["chunk_id"])
    return meta


def iter_matroids(meta: list[dict], start: int, end: int | None) -> Iterator[str]:
    for chunk in meta:
        cid = chunk["chunk_id"]
        if cid < start:
            continue
        if end is not None and cid >= end:
            break
        padded = f"{cid:06d}"
        key = f"{PREFIX}/{padded}-{chunk['hash']}"
        url = f"{BASE_URL}/objects/{key}"
        compressed = fetch(url)
        raw = lzma.decompress(compressed)
        yield from decode_sz(raw)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--start", type=int, default=0, help="first chunk_id to emit")
    ap.add_argument("--end", type=int, default=None, help="stop before this chunk_id")
    args = ap.parse_args()

    t_meta = time.monotonic()
    meta = load_metadata()
    print(
        f"metadata.json: {len(meta)} chunks loaded in {time.monotonic() - t_meta:.2f}s",
        file=sys.stderr,
    )

    out = sys.stdout
    count = 0
    t0 = time.monotonic()
    try:
        for line in iter_matroids(meta, args.start, args.end):
            out.write(line)
            out.write("\n")
            count += 1
    except BrokenPipeError:
        pass
    elapsed = time.monotonic() - t0
    rate = count / elapsed if elapsed > 0 else float("inf")
    print(
        f"{count} matroids in {elapsed:.3f}s = {rate:,.1f} matroids/sec",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
