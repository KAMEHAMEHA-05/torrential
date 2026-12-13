"""
End-to-end test: real ffmpeg + real HTTP, fake torrent.

    python tests/test_vod.py            # all cases
    python tests/test_vod.py hevc ass   # only some

Needs ffmpeg/ffprobe on PATH and `pip install aiohttp`. Builds its own test
media in a temp dir. The fake torrent hands out pieces slowly, lowest
deadline first, so seeking/waiting is exercised for real.
"""

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import aiohttp

sys.path.insert(0, os.path.dirname(__file__))
from fakes import FakeHandle

from torrent.range_source import TorrentRangeSource
from playback.media_server import MediaServer
from playback.hls_vod import HLSVodSession

MEDIA = os.path.join(tempfile.gettempdir(), "vod_test_media")
os.makedirs(MEDIA, exist_ok=True)


# ----------------------------------------------------------------------
# media
# ----------------------------------------------------------------------

def ff(*args):
    subprocess.run(["ffmpeg", "-v", "error", "-y", *args], check=True)


def video_src(size="640x360", rate="24000/1001"):
    return ["-f", "lavfi", "-i", f"testsrc2=s={size}:r={rate}"]


def tone(freq):
    return ["-f", "lavfi", "-i", f"sine=f={freq}:r=48000"]


def make_media():
    srt = os.path.join(MEDIA, "s.srt")
    open(srt, "w").write("1\n00:00:01,000 --> 00:00:03,000\nhello\n\n")

    x264 = ["-c:v", "libx264", "-preset", "veryfast",
            "-x264-params", "keyint=150:min-keyint=30:bframes=3"]

    jobs = {
        # h264 + 2x aac + ASS subs  -> must stay a plain REMUX
        "ass.mkv": [*video_src(), *tone(440), *tone(880), "-i", srt, "-t", "40",
                    "-map", "0", "-map", "1", "-map", "2", "-map", "3", *x264,
                    "-c:a", "aac", "-c:s", "ass",
                    "-metadata:s:a:0", "language=eng", "-metadata:s:a:1", "language=jpn"],
        # h264 + ac3 in MP4 -> audio re-encoded, video copied
        "ac3.mp4": [*video_src(), *tone(440), "-t", "40", *x264, "-c:a", "ac3",
                    "-movflags", "+faststart"],
        # vp9 + opus -> full transcode
        "vp9.webm": [*video_src("320x180", "24"), *tone(440), "-t", "30",
                     "-c:v", "libvpx-vp9", "-deadline", "realtime", "-cpu-used", "8",
                     "-g", "90", "-c:a", "libopus"],
        # hevc + aac -> video re-encoded, audio copied
        "hevc.mkv": [*video_src("640x360", "24"), *tone(440), "-t", "30",
                     "-c:v", "libx265", "-x265-params", "keyint=100:min-keyint=30:log-level=error",
                     "-c:a", "aac"],
        # 1440p h264 (level > 4.2) -> re-encoded AND scaled down to 1080p
        "tall.mkv": [*video_src("2560x1440", "24"), *tone(440), "-t", "14",
                     "-c:v", "libx264", "-preset", "ultrafast", "-g", "72", "-c:a", "aac"],
    }

    for name, args in jobs.items():
        path = os.path.join(MEDIA, name)
        if not os.path.exists(path):
            print("making", name)
            ff(*args, path)


# ----------------------------------------------------------------------
# fake torrent
# ----------------------------------------------------------------------

# ----------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------

def probe(path, *extra):
    return json.loads(subprocess.check_output(
        ["ffprobe", "-v", "error", "-print_format", "json", *extra, path]))


def first_video_pts(path):
    out = subprocess.check_output([
        "ffprobe", "-v", "error", "-select_streams", "v:0",
        "-show_entries", "packet=pts_time", "-read_intervals", "%+#1",
        "-of", "csv=p=0", path]).decode().split()[0]
    return float(out.strip(","))


CASES = {
    #  name   file       strategy            video_copy  audio codecs in output
    "ass":   ("ass.mkv",  "remux",            True,       {"aac"}),
    "ac3":   ("ac3.mp4",  "transcode_audio",  True,       {"aac"}),
    "vp9":   ("vp9.webm", "full_transcode",   False,      {"aac"}),
    "hevc":  ("hevc.mkv", "transcode_video",  False,      {"aac"}),
    "tall":  ("tall.mkv", "transcode_video",  False,      {"aac"}),
}


async def run_case(key):
    fname, want_strategy, want_copy, want_audio = CASES[key]
    media = os.path.join(MEDIA, fname)
    size = os.path.getsize(media)

    print(f"\n================ {key}: {fname} ================")

    handle = FakeHandle(size)
    src = TorrentRangeSource(
        handle, {"size": size, "path": fname, "index": 0, "offset": 0},
        MEDIA, lookahead_pieces=16)

    data = open(media, "rb").read()
    for off, ln in [(0, 1000), (size - 5000, 9999), (123456, 300000)]:
        assert await src.read_range(off, ln) == data[off:off + ln], "range mismatch"

    server = MediaServer()
    session = HLSVodSession(f"t_{key}", src, server, lookahead=6, idle_fill_after=2.0)
    await session.start()
    plan = session.plan

    for r in plan.reasons:
        print("   ", r)
    assert plan.strategy == want_strategy, f"strategy {plan.strategy} != {want_strategy}"
    assert plan.video_copy == want_copy, f"video_copy {plan.video_copy} != {want_copy}"
    print(f"strategy {plan.strategy}, {len(plan.segments)} segments  OK")

    n = len(plan.segments)
    seek_to = n // 2

    async with aiohttp.ClientSession() as http:
        base = session.master_url.rsplit("/", 1)[0]

        async with http.get(session.master_url) as r:
            pl = await r.text()
        assert "#EXT-X-ENDLIST" in pl and pl.count("#EXTINF") == n

        async def fetch(i):
            t0 = time.monotonic()
            async with http.get(f"{base}/seg_{i:05d}.ts") as r:
                assert r.status == 200, (i, r.status)
                await r.read()
            return time.monotonic() - t0

        await fetch(0)
        print(f"seek straight to segment {seek_to}/{n}: {await fetch(seek_to):.2f}s")

        for i in range(n):
            await fetch(i)

        for _ in range(150):
            if session.complete:
                break
            await asyncio.sleep(0.2)

    assert session.complete, "session never finished"

    # every segment on one timeline
    devs = [first_video_pts(str(session._final(s.index))) - s.start for s in plan.segments]
    spread = max(devs) - min(devs)
    print(f"timestamp spread across segments: {spread * 1000:.0f} ms")
    assert spread < 0.03, spread

    # output really is the universal profile
    seg = str(session._final(min(1, n - 1)))
    info = probe(seg, "-show_streams")
    v = next(s for s in info["streams"] if s["codec_type"] == "video")
    audio = {s["codec_name"] for s in info["streams"] if s["codec_type"] == "audio"}
    print(f"output video: {v['codec_name']} {v.get('profile')} L{v.get('level')} "
          f"{v['pix_fmt']} {v['width']}x{v['height']}; audio {audio}")
    assert v["codec_name"] == "h264" and v["pix_fmt"] == "yuv420p"
    assert v["profile"] in ("Constrained Baseline", "Baseline", "Main", "High")
    assert v["level"] <= 42 and v["height"] <= 1080
    assert audio == want_audio, audio

    # a real HLS demuxer can walk the whole playlist; duration must match
    d = (await asyncio.to_thread(
        subprocess.check_output,
        ["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0",
         session.master_url])).decode().strip()
    print(f"HLS duration {float(d):.2f}s vs source {plan.duration:.2f}s")
    assert abs(float(d) - plan.duration) < 0.5

    await session.stop()
    await server.stop()
    handle.task.cancel()
    print("PASS")


async def main():
    make_media()
    keys = sys.argv[1:] or list(CASES)
    for k in keys:
        await run_case(k)
    print("\nALL PASSED:", keys)


asyncio.run(main())