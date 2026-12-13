"""
One small local HTTP server shared by every session in the process.

HLS
  GET /hls/<id>/master.m3u8        the complete VOD playlist (exists up front)
  GET /hls/<id>/seg_00042.ts       one segment; if it doesn't exist yet the
                                   request WAITS while the session makes it
  GET /src/<id>                    the file being HLS'd (ffmpeg reads this)

ANY file in ANY torrent  (needs `files=`, see below)
  GET  /file/<info_hash>                       list the torrent's files
  GET  /file/<info_hash>/<index>               the file, with HTTP Range
  GET  /file/<info_hash>/<index>/ranges        what is already downloaded
  POST /file/<info_hash>/<index>/prefetch?offset=N&length=N&ttl=60
                                               start fetching that part now

HTTP Range is implemented properly: bytes=a-b, bytes=a-, bytes=-n,
several ranges at once (multipart/byteranges), 416 when nothing is
satisfiable, If-Range, HEAD. Every byte served goes through
TorrentRangeSource, so asking for a range steers the torrent to it.

`files` is any object with two coroutines:
    await files.open_file(info_hash, index) -> TorrentRangeSource | None
    await files.list_files(info_hash)       -> [{"index","path","size"}] | None

Bound to 127.0.0.1 by default. There is no authentication: don't bind it to
a public address without putting something in front of it.
"""

import json
import mimetypes
import os
import re
import secrets
from urllib.parse import quote

from aiohttp import web

CHUNK = 1024 * 1024
MAX_RANGES = 16
SEGMENT_RE = re.compile(r"^seg_(\d+)\.ts$")

CORS = {"Access-Control-Allow-Origin": "*"}

EXTRA_TYPES = {
    ".mkv": "video/x-matroska",
    ".mp4": "video/mp4",
    ".m4v": "video/mp4",
    ".webm": "video/webm",
    ".ts": "video/mp2t",
    ".srt": "application/x-subrip",
    ".vtt": "text/vtt",
}


def content_type(name):
    ext = os.path.splitext(name)[1].lower()
    return (
        EXTRA_TYPES.get(ext)
        or mimetypes.guess_type(name)[0]
        or "application/octet-stream"
    )


class RangeNotSatisfiable(Exception):
    pass


def parse_ranges(header, size):
    """
    Range header -> list of (start, end) inclusive, clipped to the file.

    Returns None when the header should be ignored (absent or malformed:
    the server then answers 200 with the whole file, as the RFC says).
    Raises RangeNotSatisfiable when it is valid but nothing in it fits.
    """
    if not header:
        return None

    m = re.match(r"^\s*bytes\s*=\s*(.+)$", header, re.I)
    if not m:
        return None

    specs = [s.strip() for s in m.group(1).split(",")]
    if len(specs) > MAX_RANGES:
        return None

    out = []

    for spec in specs:
        mm = re.match(r"^(\d*)-(\d*)$", spec)
        if not mm or (mm.group(1) == "" and mm.group(2) == ""):
            return None

        a, b = mm.groups()

        if a == "":                                  # suffix: last N bytes
            n = int(b)
            if n == 0 or size == 0:
                continue
            out.append((max(0, size - n), size - 1))
            continue

        start = int(a)

        if b and int(b) < start:                     # backwards: malformed
            return None

        if start >= size:                            # starts past the end
            continue

        end = min(int(b), size - 1) if b else size - 1
        out.append((start, end))

    if not out:
        raise RangeNotSatisfiable()

    return out


class MediaServer:

    def __init__(self, host="127.0.0.1", port=0, files=None):
        self.host = host
        self.port = port
        self.files = files
        self.sources = {}
        self.sessions = {}
        self._runner = None

    # ------------------------------------------------------------------

    async def start(self):
        if self._runner:
            return

        app = web.Application()
        app.add_routes([
            web.get("/src/{sid}", self._source),
            web.get("/hls/{sid}/{name}", self._hls),
            web.get("/file/{info_hash}", self._file_list),
            web.get("/file/{info_hash}/{index}", self._file),
            web.get("/file/{info_hash}/{index}/ranges", self._file_ranges),
            web.post("/file/{info_hash}/{index}/prefetch", self._file_prefetch),
        ])

        self._runner = web.AppRunner(app)
        await self._runner.setup()

        site = web.TCPSite(self._runner, self.host, self.port)
        await site.start()

        self.port = site._server.sockets[0].getsockname()[1]

        print(f"[MEDIA SERVER] http://{self.host}:{self.port}")

    async def stop(self):
        if self._runner:
            await self._runner.cleanup()
            self._runner = None

    def add_source(self, sid, source):
        self.sources[sid] = source

    def add_session(self, sid, session):
        self.sessions[sid] = session

    def source_url(self, sid):
        return f"http://{self.host}:{self.port}/src/{sid}"

    def hls_url(self, sid):
        return f"http://{self.host}:{self.port}/hls/{sid}/master.m3u8"

    def file_url(self, info_hash, index):
        return f"http://{self.host}:{self.port}/file/{info_hash}/{index}"

    # ------------------------------------------------------------------
    # the range engine (used by /src and /file)
    # ------------------------------------------------------------------

    async def _serve(self, request, source, name, etag):
        size = source.size

        headers = {
            "Accept-Ranges": "bytes",
            "ETag": etag,
            "Content-Type": content_type(name),
            "Content-Disposition":
                f"inline; filename*=UTF-8''{quote(os.path.basename(name))}",
        }

        header = request.headers.get("Range")
        if_range = request.headers.get("If-Range")
        if if_range and if_range.strip() != etag:
            header = None                       # file changed: send it all

        try:
            ranges = parse_ranges(header, size)
        except RangeNotSatisfiable:
            raise web.HTTPRequestRangeNotSatisfiable(
                headers={"Content-Range": f"bytes */{size}"}
            )

        # ---- no Range: whole file ------------------------------------
        if ranges is None:
            headers["Content-Length"] = str(size)

            if request.method == "HEAD" or size == 0:
                return web.Response(status=200, headers=headers)

            resp = web.StreamResponse(status=200, headers=headers)
            await resp.prepare(request)
            await self._pump(resp, source, 0, size - 1)
            return resp

        # ---- one range -----------------------------------------------
        if len(ranges) == 1:
            start, end = ranges[0]
            headers["Content-Length"] = str(end - start + 1)
            headers["Content-Range"] = f"bytes {start}-{end}/{size}"

            if request.method == "HEAD":
                return web.Response(status=206, headers=headers)

            resp = web.StreamResponse(status=206, headers=headers)
            await resp.prepare(request)
            await self._pump(resp, source, start, end)
            return resp

        # ---- several ranges: multipart/byteranges --------------------
        boundary = secrets.token_hex(12)
        headers["Content-Type"] = f"multipart/byteranges; boundary={boundary}"
        part_type = content_type(name)

        if request.method == "HEAD":
            return web.Response(status=206, headers=headers)

        resp = web.StreamResponse(status=206, headers=headers)
        await resp.prepare(request)

        try:
            for start, end in ranges:
                await resp.write(
                    f"--{boundary}\r\n"
                    f"Content-Type: {part_type}\r\n"
                    f"Content-Range: bytes {start}-{end}/{size}\r\n\r\n".encode()
                )
                await self._pump(resp, source, start, end)
                await resp.write(b"\r\n")

            await resp.write(f"--{boundary}--\r\n".encode())
        except (ConnectionResetError, ConnectionError):
            pass

        return resp

    async def _pump(self, resp, source, start, end):
        """Stream bytes [start, end] (inclusive) to the client."""
        try:
            async for data in source.stream_range(start, end - start + 1, CHUNK):
                await resp.write(data)
        except (ConnectionResetError, ConnectionError):
            pass                                     # client went away

    # ------------------------------------------------------------------
    # /src  (ffmpeg's view of the file being HLS'd)
    # ------------------------------------------------------------------

    async def _source(self, request):
        sid = request.match_info["sid"]
        source = self.sources.get(sid)

        if source is None:
            raise web.HTTPNotFound()

        return await self._serve(request, source, source.name, f'"{sid}-{source.size}"')

    # ------------------------------------------------------------------
    # /file  (any file in any torrent)
    # ------------------------------------------------------------------

    async def _open(self, request):
        if self.files is None:
            raise web.HTTPNotFound(text="file access is not enabled")

        info_hash = request.match_info["info_hash"]

        try:
            index = int(request.match_info["index"])
        except ValueError:
            raise web.HTTPBadRequest(text="index must be an integer")

        source = await self.files.open_file(info_hash, index)
        if source is None:
            raise web.HTTPNotFound(text="no such torrent or file")

        return info_hash, index, source

    async def _file_list(self, request):
        if self.files is None:
            raise web.HTTPNotFound(text="file access is not enabled")

        info_hash = request.match_info["info_hash"]
        listing = await self.files.list_files(info_hash)

        if listing is None:
            raise web.HTTPNotFound(text="no such torrent")

        return web.json_response({
            "info_hash": info_hash,
            "files": [
                {
                    "index": f["index"],
                    "path": f["path"],
                    "size": f["size"],
                    "url": f"/file/{info_hash}/{f['index']}",
                }
                for f in listing
            ],
        })

    async def _file(self, request):
        info_hash, index, source = await self._open(request)
        return await self._serve(
            request, source, source.name, f'"{info_hash}-{index}-{source.size}"'
        )

    async def _file_ranges(self, request):
        info_hash, index, source = await self._open(request)
        ready = source.ready_ranges()

        return web.json_response({
            "info_hash": info_hash,
            "index": index,
            "path": source.name,
            "size": source.size,
            "piece_length": source.piece_length,
            "ready": [[a, b] for a, b in ready],        # end exclusive
            "bytes_ready": sum(b - a for a, b in ready),
            "percent": round(source.progress() * 100, 2),
        })

    async def _file_prefetch(self, request):
        info_hash, index, source = await self._open(request)

        try:
            offset = int(request.query.get("offset", "0"))
            length = int(request.query["length"])
            ttl = float(request.query.get("ttl", "60"))
        except (KeyError, ValueError):
            raise web.HTTPBadRequest(text="need integer offset/length, numeric ttl")

        if offset < 0 or length <= 0 or offset >= source.size:
            raise web.HTTPBadRequest(text="range outside the file")

        source.prefetch(offset, length, ttl=min(ttl, 3600))

        return web.json_response({
            "ok": True,
            "offset": offset,
            "length": min(length, source.size - offset),
            "ttl": min(ttl, 3600),
            "already_downloaded": source.have_range(offset, length),
        })

    # ------------------------------------------------------------------
    # /hls
    # ------------------------------------------------------------------

    async def _hls(self, request):
        sid = request.match_info["sid"]
        name = request.match_info["name"]

        session = self.sessions.get(sid)
        if session is None:
            raise web.HTTPNotFound()

        if name == "master.m3u8":
            path = session.playlist_path
            if not path.exists():
                raise web.HTTPNotFound()
            return web.FileResponse(
                path,
                headers={**CORS, "Content-Type": "application/vnd.apple.mpegurl",
                         "Cache-Control": "no-cache"},
            )

        m = SEGMENT_RE.match(name)
        if not m:
            raise web.HTTPNotFound()

        path = await session.get_segment(int(m.group(1)))
        if path is None:
            raise web.HTTPNotFound(text="segment unavailable")

        return web.FileResponse(
            path, headers={**CORS, "Content-Type": "video/mp2t"}
        )