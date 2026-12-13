"""
Range support, end to end: real HTTP server, fake torrent.

    python tests/test_ranges.py      (needs `pip install aiohttp`)

The fake torrent holds two files that are NOT piece-aligned (the second
starts mid-piece), which is where range maths usually goes wrong.
"""

import asyncio
import os
import random
import re
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))

import aiohttp

from fakes import FakeHandle
from torrent.range_source import TorrentRangeSource
from playback.media_server import MediaServer, parse_ranges, RangeNotSatisfiable

HASH = "ab" * 20
PL = 64 * 1024

rnd = random.Random(7)
A = bytes(rnd.getrandbits(8) for _ in range(1_500_000))
B = bytes(rnd.getrandbits(8) for _ in range(2_500_001))
FILES = [
    {"index": 0, "path": "a.bin", "size": len(A), "offset": 0},
    {"index": 1, "path": "sub/b.bin", "size": len(B), "offset": len(A)},
]
DATA = [A, B]
TOTAL = len(A) + len(B)

SAVE = tempfile.mkdtemp(prefix="range_test_")
os.makedirs(os.path.join(SAVE, "sub"), exist_ok=True)
open(os.path.join(SAVE, "a.bin"), "wb").write(A)
open(os.path.join(SAVE, "sub/b.bin"), "wb").write(B)


class Files:
    """What the pipeline provides to the server."""

    def __init__(self, handle):
        self.handle, self.sources = handle, {}

    async def list_files(self, info_hash):
        return FILES if info_hash == HASH else None

    async def open_file(self, info_hash, index):
        if info_hash != HASH or not 0 <= index < len(FILES):
            return None
        if index not in self.sources:
            self.sources[index] = TorrentRangeSource(self.handle, FILES[index], SAVE)
        return self.sources[index]


async def env(delay=0.004):
    handle = FakeHandle(TOTAL, PL, delay, files=FILES)
    files = Files(handle)
    server = MediaServer(files=files)
    await server.start()
    return handle, files, server, f"http://127.0.0.1:{server.port}"


async def close(handle, server):
    if handle.task:
        handle.task.cancel()
    await server.stop()


def parse_multipart(body, boundary):
    sep = b"--" + boundary.encode()
    assert body.startswith(sep + b"\r\n"), body[:40]
    rest, parts = body[len(sep) + 2:], []

    while True:
        hdr_end = rest.index(b"\r\n\r\n")
        m = re.search(r"Content-Range: bytes (\d+)-(\d+)/(\d+)", rest[:hdr_end].decode())
        start, end = int(m[1]), int(m[2])
        rest = rest[hdr_end + 4:]
        parts.append((start, end, rest[:end - start + 1]))
        rest = rest[end - start + 1:]
        assert rest.startswith(b"\r\n")
        rest = rest[2:]
        if rest.startswith(sep + b"--"):
            return parts
        assert rest.startswith(sep + b"\r\n")
        rest = rest[len(sep) + 2:]


# ----------------------------------------------------------------------

def test_parser():
    size = 1000
    ok = {
        "bytes=0-0": [(0, 0)],
        "bytes=10-19": [(10, 19)],
        "bytes=990-": [(990, 999)],
        "bytes=-10": [(990, 999)],
        "bytes=-5000": [(0, 999)],                    # suffix longer than file
        "bytes=900-5000": [(900, 999)],               # end clipped
        "bytes=0-9, 20-29": [(0, 9), (20, 29)],
        "bytes=5000-6000,0-1": [(0, 1)],              # unsatisfiable part dropped
    }
    for h, want in ok.items():
        assert parse_ranges(h, size) == want, (h, parse_ranges(h, size))

    for h in [None, "", "items=0-1", "bytes=abc", "bytes=5-2", "bytes=-", "bytes=0-1,x"]:
        assert parse_ranges(h, size) is None, h       # ignored -> plain 200

    for h in ["bytes=1000-", "bytes=5000-6000", "bytes=-0"]:
        try:
            parse_ranges(h, size)
        except RangeNotSatisfiable:
            continue
        raise AssertionError(f"{h} should be unsatisfiable")

    print("PASS  Range header parser")


async def test_http():
    handle, files, server, base = await env()

    async with aiohttp.ClientSession() as http:

        async with http.get(f"{base}/file/{HASH}") as r:
            listing = await r.json()
        assert [f["path"] for f in listing["files"]] == ["a.bin", "sub/b.bin"]
        async with http.get(f"{base}/file/{'00' * 20}") as r:
            assert r.status == 404

        async with http.get(f"{base}/file/{HASH}/0") as r:
            body = await r.read()
            assert r.status == 200 and body == A
            assert r.headers["Accept-Ranges"] == "bytes"
            assert int(r.headers["Content-Length"]) == len(A) and "ETag" in r.headers
        print("PASS  full file")

        url = f"{base}/file/{HASH}/1"
        n = len(B)

        async def rng(spec, **kw):
            async with http.get(url, headers={"Range": spec, **kw}) as r:
                return r.status, dict(r.headers), await r.read()

        cases = {
            "bytes=0-0": (0, 0),
            "bytes=100-199": (100, 199),
            "bytes=-50": (n - 50, n - 1),
            f"bytes={n - 100}-": (n - 100, n - 1),
            f"bytes={n - 1}-99999999": (n - 1, n - 1),
            "bytes=65000-66000": (65000, 66000),          # crosses a piece edge
        }
        for spec, (s, e) in cases.items():
            status, hdr, body = await rng(spec)
            assert status == 206, (spec, status)
            assert hdr["Content-Range"] == f"bytes {s}-{e}/{n}", (spec, hdr["Content-Range"])
            assert body == B[s:e + 1], spec
        print("PASS  single ranges (start/end/suffix/open-ended/clipped/cross-piece)")

        status, hdr, _ = await rng(f"bytes={n}-")
        assert status == 416 and hdr["Content-Range"] == f"bytes */{n}"
        status, hdr, _ = await rng("bytes=99999999-")
        assert status == 416
        print("PASS  416 when nothing fits")

        status, _, body = await rng("bytes=nonsense")
        assert status == 200 and body == B
        print("PASS  malformed Range ignored (200, whole file)")

        status, hdr, body = await rng("bytes=0-9", **{"If-Range": '"stale"'})
        assert status == 200 and body == B
        async with http.get(url) as r:
            etag = r.headers["ETag"]
            await r.read()
        status, hdr, body = await rng("bytes=0-9", **{"If-Range": etag})
        assert status == 206 and body == B[:10]
        print("PASS  If-Range")

        status, hdr, body = await rng("bytes=0-9,100-109,-5")
        assert status == 206 and hdr["Content-Type"].startswith("multipart/byteranges")
        boundary = re.search(r"boundary=(\w+)", hdr["Content-Type"])[1]
        got = parse_multipart(body, boundary)
        assert got == [(0, 9, B[:10]), (100, 109, B[100:110]), (n - 5, n - 1, B[-5:])], got
        print("PASS  multiple ranges (multipart/byteranges)")

        async with http.head(url, headers={"Range": "bytes=10-19"}) as r:
            assert r.status == 206 and r.headers["Content-Range"] == f"bytes 10-19/{n}"
            assert (await r.read()) == b""
        print("PASS  HEAD")

        # a client that hangs up mid-stream must not wedge the server
        async with http.get(url) as r:
            await r.content.read(1000)
        await asyncio.sleep(1.5)
        src = files.sources[1]
        assert not src._readers, "reader leaked after client disconnect"
        status, _, body = await rng("bytes=5-9")
        assert status == 206 and body == B[5:10]
        print("PASS  client disconnect cleans up")

    await close(handle, server)


async def test_steering():
    """Asking for a range makes the torrent fetch THAT part first."""
    handle, files, server, base = await env(delay=0.05)

    want = (len(A) + 2_000_000) // PL              # piece holding b.bin offset 2,000,000
    mark = len(handle.log)

    async with aiohttp.ClientSession() as http:
        async with http.get(f"{base}/file/{HASH}/1",
                            headers={"Range": "bytes=2000000-2100000"}) as r:
            body = await r.read()

    assert body == B[2000000:2100001]
    first = handle.log[mark:mark + 4]
    assert want in first[:2] and want + 1 in first, (want, first)
    print(f"PASS  seek steering: asked for piece {want}, torrent fetched {first} first")

    await close(handle, server)


async def test_ready_map_and_prefetch():
    handle, files, server, base = await env(delay=None)     # manual pieces
    src = await files.open_file(HASH, 1)                    # b.bin, starts mid-piece 22

    handle.have = {22, 23, 40}
    # piece 22 covers b[0:7328], piece 23 covers b[7328:72864] -> merged;
    # piece 40 is separate
    ready = src.ready_ranges()
    p40 = (40 * PL - len(A), 41 * PL - len(A))
    assert ready == [(0, 24 * PL - len(A)), p40], ready
    assert src.bytes_ready() == (24 * PL - len(A)) + PL
    assert src.have_range(0, 5000) and not src.have_range(0, 100000)
    assert src.have_range(p40[0], PL) and not src.have_range(p40[0] - 1, 10)
    print("PASS  ready ranges merge across pieces and clip to the file")

    async with aiohttp.ClientSession() as http:
        async with http.get(f"{base}/file/{HASH}/1/ranges") as r:
            info = await r.json()
        assert info["ready"] == [[a, b] for a, b in ready] and info["size"] == len(B)
        print(f"PASS  /ranges endpoint ({info['percent']}% of b.bin)")

        # prefetch: deadlines appear for the right pieces, then expire
        off = 1_000_000
        p0 = (len(A) + off) // PL
        p1 = (len(A) + off + 3 * PL) // PL
        async with http.post(f"{base}/file/{HASH}/1/prefetch",
                             params={"offset": off, "length": 3 * PL, "ttl": 0.4}) as r:
            assert r.status == 200 and (await r.json())["ok"]
        hinted = set(range(p0, p1 + 1)) - handle.have      # already-downloaded pieces need no deadline
        assert hinted <= set(handle.deadlines), (hinted, handle.deadlines)
        print(f"PASS  prefetch set deadlines on pieces {p0}-{p1}")

        # an active reader outranks a hint
        task = asyncio.create_task(src.read_range(300_000, 10, timeout=1.0))
        await asyncio.sleep(0.05)
        reader_piece = (len(A) + 300_000) // PL        # a piece we do NOT have
        assert handle.deadlines[reader_piece] < min(handle.deadlines[p] for p in hinted)
        handle.have.add(reader_piece)
        await task
        print("PASS  active reads outrank prefetch")

        await asyncio.sleep(0.6)
        # what remains is the playhead's own lookahead (low ms), not the hint (5000+ ms)
        assert all(ms < TorrentRangeSource.HINT_BASE_MS for ms in handle.deadlines.values()), handle.deadlines
        print("PASS  prefetch expires (ttl)")

        async with http.post(f"{base}/file/{HASH}/1/prefetch", params={"offset": 0}) as r:
            assert r.status == 400

    # a piece that never arrives -> timeout, not a hang
    try:
        await src.read_range(70_000_00 % len(B), 10, timeout=0.3)
        raise AssertionError("should have timed out")
    except TimeoutError:
        print("PASS  read timeout")

    await close(handle, server)


async def test_stream_range():
    handle, files, server, base = await env()
    src = await files.open_file(HASH, 0)
    out = b"".join([c async for c in src.stream_range(1234, 900_000, chunk=100_000)])
    assert out == A[1234:1234 + 900_000]
    out = b"".join([c async for c in src.stream_range(len(A) - 10)])
    assert out == A[-10:]
    assert [c async for c in src.stream_range(len(A), 10)] == []
    print("PASS  stream_range (chunked, tail, past EOF)")
    await close(handle, server)


async def main():
    test_parser()
    await test_http()
    await test_steering()
    await test_ready_map_and_prefetch()
    await test_stream_range()
    shutil.rmtree(SAVE, ignore_errors=True)
    print("\nALL RANGE TESTS PASSED")


asyncio.run(main())