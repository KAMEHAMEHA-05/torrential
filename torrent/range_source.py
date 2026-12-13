"""
TorrentRangeSource: exact byte-range access to ONE file inside a torrent.

    src = TorrentRangeSource(handle, file_dict, save_path)

    data = await src.read_range(offset, length)        # bytes, waits for them
    async for chunk in src.stream_range(offset, n):    # big ranges, no big buffer
    await src.wait_range(offset, length)               # just wait, read nothing
    token = src.prefetch(offset, length, ttl=60)       # "I'll want this soon"
    src.ready_ranges()                                 # what is already on disk
    src.have_range(offset, length) / src.progress(...)

What it does for you:
  * tells libtorrent which pieces are urgent (deadlines) for whoever is
    reading right now, so asking for a new place IS the seek;
  * never returns the zero-filled holes of a sparse file: it waits until
    every covering piece is really downloaded;
  * keeps everything already downloaded (nothing is re-fetched after a seek).

It knows nothing about HLS, ffmpeg or HTTP.
"""

import asyncio
import time
from pathlib import Path


def _torrent_info(handle):
    # get_torrent_info() on libtorrent 1.2, torrent_file() on newer builds
    getter = getattr(handle, "get_torrent_info", None) or handle.torrent_file
    return getter()


def list_files(handle):
    """Every file in the torrent: [{"index", "path", "size", "offset"}]."""
    files = _torrent_info(handle).files()

    return [
        {
            "index": i,
            "path": files.file_path(i),
            "size": files.file_size(i),
            "offset": files.file_offset(i),
        }
        for i in range(files.num_files())
    ]


class TorrentRangeSource:

    # header + tail are always wanted: MP4 often keeps its index (moov) at the
    # end, MKV keeps Cues there. Without them nothing can be probed or seeked.
    EDGE_BYTES = 8 * 1024 * 1024

    # deadline bases (ms): active readers always beat prefetch hints
    READER_BASE_MS = 10
    HINT_BASE_MS = 5000
    HINT_MAX_PIECES = 256

    def __init__(
        self,
        handle,
        torrent_file,
        save_path,
        lookahead_pieces=32,
        poll_interval=0.02,
        ensure_wanted=True,
    ):
        self.handle = handle
        self.index = torrent_file.get("index")

        info = _torrent_info(handle)

        self.piece_length = info.piece_length()
        self.total_pieces = info.num_pieces()

        self.size = torrent_file["size"]

        offset = torrent_file.get("offset")
        if offset is None:
            offset = info.files().file_offset(self.index)
        self.file_offset = offset

        self.name = torrent_file["path"]
        self.file_path = Path(save_path) / torrent_file["path"]

        self.first_piece = self.file_offset // self.piece_length
        self.last_piece = (
            (self.file_offset + max(self.size, 1) - 1) // self.piece_length
        )

        self.lookahead = lookahead_pieces
        self.poll_interval = poll_interval

        # token -> first piece that reader still needs
        self._readers = {}

        # token -> (first piece, last piece, expires_at)
        self._hints = {}

        # where the last read ended: with no active reader we keep
        # pre-fetching just after it (the 'playhead')
        self._playhead_piece = None

        # a file set to "do not download" would ignore our deadlines
        if ensure_wanted and self.index is not None:
            try:
                if handle.file_priority(self.index) == 0:
                    handle.file_priority(self.index, 4)
            except Exception:
                pass

        self._pin_edges()

    # ------------------------------------------------------------------
    # piece maths
    # ------------------------------------------------------------------

    def _pieces_for(self, offset, length):
        start = self.file_offset + offset
        end = self.file_offset + offset + length - 1
        return start // self.piece_length, end // self.piece_length

    def _piece_span(self, piece):
        """Byte range of this file covered by a piece (clipped to the file)."""
        start = max(0, piece * self.piece_length - self.file_offset)
        end = min(self.size, (piece + 1) * self.piece_length - self.file_offset)
        return start, end

    def _clamp(self, offset, length):
        offset = max(0, min(offset, self.size))
        length = self.size - offset if length is None else max(0, length)
        return offset, min(length, self.size - offset)

    # ------------------------------------------------------------------
    # what do we have?
    # ------------------------------------------------------------------

    def have_range(self, offset, length):
        """True if every piece covering [offset, offset+length) is downloaded."""
        offset, length = self._clamp(offset, length)
        if length <= 0:
            return True
        p0, p1 = self._pieces_for(offset, length)
        return all(self.handle.have_piece(p) for p in range(p0, p1 + 1))

    def piece_map(self):
        """One bool per piece of this file."""
        return [
            bool(self.handle.have_piece(p))
            for p in range(self.first_piece, self.last_piece + 1)
        ]

    def ready_ranges(self):
        """
        Byte ranges of this file that are fully downloaded, merged:
        [(start, end), ...] with end exclusive.
        """
        ranges = []

        if self.size <= 0:
            return ranges

        for p in range(self.first_piece, self.last_piece + 1):
            if not self.handle.have_piece(p):
                continue

            start, end = self._piece_span(p)

            if ranges and ranges[-1][1] == start:
                ranges[-1][1] = end
            else:
                ranges.append([start, end])

        return [(a, b) for a, b in ranges]

    def bytes_ready(self, offset=0, length=None):
        """How many bytes inside [offset, offset+length) are downloaded."""
        offset, length = self._clamp(offset, length)
        end = offset + length

        return sum(
            max(0, min(b, end) - max(a, offset))
            for a, b in self.ready_ranges()
        )

    def progress(self, offset=0, length=None):
        """0.0 - 1.0 for the given range (default: whole file)."""
        offset, length = self._clamp(offset, length)
        return self.bytes_ready(offset, length) / length if length else 1.0

    # ------------------------------------------------------------------
    # priorities
    # ------------------------------------------------------------------

    def _pin_edges(self):
        edge_pieces = max(1, -(-self.EDGE_BYTES // self.piece_length))

        head = range(self.first_piece, min(self.first_piece + edge_pieces, self.last_piece + 1))
        tail = range(max(self.last_piece - edge_pieces + 1, self.first_piece), self.last_piece + 1)

        for piece in list(head) + list(tail):
            self.handle.piece_priority(piece, 7)

    def _refocus(self):
        """
        Re-aim libtorrent at what is wanted right now.

        Deadlines give an unlimited ordering (the 8 priority levels don't)
        and clearing them is one call, so 'newest request wins' needs no
        queue: active readers first, then prefetch hints.
        """
        h = self.handle
        h.clear_piece_deadlines()

        positions = list(self._readers.values())

        if not positions and self._playhead_piece is not None:
            positions = [self._playhead_piece]

        for first in positions:
            last = min(first + self.lookahead, self.last_piece)

            for n, piece in enumerate(range(first, last + 1)):
                if not h.have_piece(piece):
                    h.set_piece_deadline(piece, self.READER_BASE_MS + n * 30)

        now = time.monotonic()
        for token in [t for t, (_, _, exp) in self._hints.items() if exp <= now]:
            del self._hints[token]

        for first, last, _ in self._hints.values():
            last = min(last, first + self.HINT_MAX_PIECES)

            for n, piece in enumerate(range(first, last + 1)):
                if not h.have_piece(piece):
                    h.set_piece_deadline(piece, self.HINT_BASE_MS + n * 30)

    def prefetch(self, offset, length, ttl=60.0):
        """
        Non-blocking: "I'll want [offset, offset+length) soon". The pieces
        get urgent deadlines (below any active reader) for `ttl` seconds.
        Returns a token for cancel_prefetch().
        """
        offset, length = self._clamp(offset, length)
        if length <= 0:
            return None

        p0, p1 = self._pieces_for(offset, length)
        token = object()
        self._hints[token] = (p0, p1, time.monotonic() + ttl)

        asyncio.get_running_loop().call_later(ttl + 0.05, self._refocus)
        self._refocus()

        return token

    def cancel_prefetch(self, token):
        if self._hints.pop(token, None) is not None:
            self._refocus()

    # ------------------------------------------------------------------
    # waiting / reading
    # ------------------------------------------------------------------

    async def _wait_pieces(self, p0, p1, timeout):
        """Hold deadlines on [p0, p1] until every piece is downloaded."""
        token = object()
        self._readers[token] = p0
        self._refocus()

        try:
            started = time.monotonic()
            pos = p0

            while True:
                while pos <= p1 and self.handle.have_piece(pos):
                    pos += 1

                if pos > p1:
                    return

                # follow the first missing piece so long ranges stay urgent
                if pos != self._readers[token]:
                    self._readers[token] = pos
                    self._refocus()

                if timeout is not None and time.monotonic() - started > timeout:
                    raise TimeoutError(
                        f"pieces {p0}-{p1} not available after {timeout}s"
                    )

                await asyncio.sleep(self.poll_interval)

        finally:
            self._readers.pop(token, None)
            self._playhead_piece = min(p1 + 1, self.last_piece)
            self._refocus()

    async def wait_range(self, offset, length, timeout=None):
        """Block until [offset, offset+length) is fully downloaded."""
        offset, length = self._clamp(offset, length)
        if length <= 0:
            return

        p0, p1 = self._pieces_for(offset, length)
        await self._wait_pieces(p0, p1, timeout)

    async def read_range(self, offset, length, timeout=None):
        """
        Up to `length` bytes starting at `offset` (fewer at EOF), once they
        are downloaded. Fine for small/medium ranges; use stream_range()
        for big ones.
        """
        offset, length = self._clamp(offset, length)
        if length <= 0:
            return b""

        await self.wait_range(offset, length, timeout)
        return await asyncio.to_thread(self._read_disk, offset, length)

    async def stream_range(self, offset=0, length=None, chunk=1024 * 1024, timeout=None):
        """
        Async generator over a range, chunk by chunk. The torrent follows
        the chunk being read, so memory stays flat however big the range.
        """
        offset, length = self._clamp(offset, length)
        pos, end = offset, offset + length

        while pos < end:
            data = await self.read_range(pos, min(chunk, end - pos), timeout)
            if not data:
                return
            yield data
            pos += len(data)

    def _read_disk(self, offset, length):
        with open(self.file_path, "rb") as f:
            f.seek(offset)
            return f.read(length)

    async def stop(self):
        self._readers.clear()
        self._hints.clear()
        self._playhead_piece = None
        try:
            self.handle.clear_piece_deadlines()
        except Exception:
            pass