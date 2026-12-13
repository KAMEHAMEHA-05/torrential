"""
A fake libtorrent handle: pieces "download" slowly, lowest deadline first.

    FakeHandle(total_size, piece_length=64KiB, delay=0.004, files=None)

delay=None  -> nothing downloads by itself; tests set `handle.have` directly.
files       -> [{"path","size","offset"}] (default: one file at offset 0)
"""

import asyncio


class FakeFiles:
    def __init__(self, files): self.f = files
    def num_files(self): return len(self.f)
    def file_path(self, i): return self.f[i]["path"]
    def file_size(self, i): return self.f[i]["size"]
    def file_offset(self, i): return self.f[i]["offset"]


class FakeInfo:
    def __init__(self, pl, n, files): self._pl, self._n, self._f = pl, n, files
    def piece_length(self): return self._pl
    def num_pieces(self): return self._n
    def files(self): return FakeFiles(self._f)


class FakeHandle:
    def __init__(self, total_size, piece_length=64 * 1024, delay=0.004, files=None):
        self.pl = piece_length
        self.n = -(-total_size // piece_length)
        self.files = files or [{"path": "x", "size": total_size, "offset": 0}]
        self.have, self.deadlines, self.log = set(), {}, []
        self.priorities = {}
        self.delay = delay
        self.task = asyncio.create_task(self._run()) if delay is not None else None

    async def _run(self):
        while len(self.have) < self.n:
            await asyncio.sleep(self.delay)
            p = (min(self.deadlines, key=self.deadlines.get) if self.deadlines
                 else min(set(range(self.n)) - self.have))
            self.deadlines.pop(p, None)
            self.have.add(p)
            self.log.append(p)

    def get_torrent_info(self): return FakeInfo(self.pl, self.n, self.files)
    def have_piece(self, p): return p in self.have
    def set_piece_deadline(self, p, ms): self.deadlines[p] = ms
    def clear_piece_deadlines(self): self.deadlines.clear()
    def piece_priority(self, p, prio): self.priorities[p] = prio
    def file_priority(self, i, prio=None): return 4 if prio is None else None