"""
Keyframe lists from a container's own index, WITHOUT reading the whole file.

Why: to remux (copy) video into HLS segments, every segment must start on a
keyframe, and we want the full playlist before the file has finished
downloading. MKV keeps keyframe times in its Cues; MP4 keeps them in the
sync-sample (stss) + time-to-sample (stts) tables inside moov.

Both functions take `read(offset, length) -> bytes` (an async function, e.g.
TorrentRangeSource.read_range) and return a sorted list of keyframe times in
seconds, or None if the index isn't there / can't be understood. None means
"don't plan a remux for this file".
"""

# ----------------------------------------------------------------------
# Matroska / WebM
# ----------------------------------------------------------------------

_SEGMENT = 0x18538067
_SEEKHEAD = 0x114D9B74
_SEEK = 0x4DBB
_SEEKID = 0x53AB
_SEEKPOS = 0x53AC
_INFO = 0x1549A966
_TIMESCALE = 0x2AD7B1
_TRACKS = 0x1654AE6B
_TRACKENTRY = 0xAE
_TRACKNUMBER = 0xD7
_TRACKTYPE = 0x83
_CUES = 0x1C53BB6B
_CUEPOINT = 0xBB
_CUETIME = 0xB3
_CUETRACKPOS = 0xB7
_CUETRACK = 0xF7
_CLUSTER = 0x1F43B675


def _ebml_id(buf, pos):
    first = buf[pos]
    length, mask = 1, 0x80
    while length <= 4 and not first & mask:
        mask >>= 1
        length += 1
    if length > 4:
        raise ValueError("bad EBML id")
    return int.from_bytes(buf[pos:pos + length], "big"), length


def _ebml_size(buf, pos):
    first = buf[pos]
    length, mask = 1, 0x80
    while length <= 8 and not first & mask:
        mask >>= 1
        length += 1
    if length > 8:
        raise ValueError("bad EBML size")
    value = first & (mask - 1)
    for b in buf[pos + 1:pos + length]:
        value = (value << 8) | b
    unknown = value == (1 << (7 * length)) - 1
    return (None if unknown else value), length


def _ebml_children(buf, start, end):
    pos = start
    while pos < end:
        try:
            eid, il = _ebml_id(buf, pos)
            size, sl = _ebml_size(buf, pos + il)
        except (IndexError, ValueError):
            return
        dstart = pos + il + sl
        dend = end if size is None else dstart + size
        yield eid, dstart, dend
        pos = dend


def _uint(buf, a, b):
    return int.from_bytes(buf[a:b], "big")


def _parse_cues(body, scale, video_track):
    times = set()

    for eid, ds, de in _ebml_children(body, 0, len(body)):
        if eid != _CUEPOINT:
            continue

        t, tracks = None, set()

        for e2, s2, d2 in _ebml_children(body, ds, de):
            if e2 == _CUETIME:
                t = _uint(body, s2, d2)
            elif e2 == _CUETRACKPOS:
                for e3, s3, d3 in _ebml_children(body, s2, d2):
                    if e3 == _CUETRACK:
                        tracks.add(_uint(body, s3, d3))

        if t is not None and (video_track is None or video_track in tracks):
            times.add(round(t * scale / 1e9, 3))

    return sorted(times)


async def mkv_keyframes(read, size):
    head = await read(0, min(size, 1 << 20))

    segment_start = None
    for eid, ds, de in _ebml_children(head, 0, len(head)):
        if eid == _SEGMENT:
            segment_start = ds
            break

    if segment_start is None:
        return None

    scale = 1_000_000
    video_track = None
    cues_pos = None
    cues_body = None

    for eid, ds, de in _ebml_children(head, segment_start, len(head)):

        if eid == _CLUSTER:
            break

        if de > len(head):          # element cut off by our 1 MB read
            break

        if eid == _SEEKHEAD:
            for e2, s2, d2 in _ebml_children(head, ds, de):
                if e2 != _SEEK:
                    continue
                sid, spos = None, None
                for e3, s3, d3 in _ebml_children(head, s2, d2):
                    if e3 == _SEEKID:
                        sid = _uint(head, s3, d3)
                    elif e3 == _SEEKPOS:
                        spos = _uint(head, s3, d3)
                if sid == _CUES and spos is not None:
                    cues_pos = spos

        elif eid == _INFO:
            for e2, s2, d2 in _ebml_children(head, ds, de):
                if e2 == _TIMESCALE:
                    scale = _uint(head, s2, d2)

        elif eid == _TRACKS:
            for e2, s2, d2 in _ebml_children(head, ds, de):
                if e2 != _TRACKENTRY or video_track is not None:
                    continue
                number, ttype = None, None
                for e3, s3, d3 in _ebml_children(head, s2, d2):
                    if e3 == _TRACKNUMBER:
                        number = _uint(head, s3, d3)
                    elif e3 == _TRACKTYPE:
                        ttype = _uint(head, s3, d3)
                if ttype == 1:
                    video_track = number

        elif eid == _CUES:
            cues_body = head[ds:de]

    if cues_body is None and cues_pos is not None:
        pos = segment_start + cues_pos
        hdr = await read(pos, 16)
        try:
            eid, il = _ebml_id(hdr, 0)
            csize, sl = _ebml_size(hdr, il)
        except (IndexError, ValueError):
            return None
        if eid != _CUES or csize is None:
            return None
        cues_body = await read(pos + il + sl, csize)

    if not cues_body:
        return None

    times = _parse_cues(cues_body, scale, video_track)
    return times or None


# ----------------------------------------------------------------------
# MP4 / MOV
# ----------------------------------------------------------------------

def _boxes(buf, start, end):
    pos = start
    while pos + 8 <= end:
        bsize = int.from_bytes(buf[pos:pos + 4], "big")
        typ = buf[pos + 4:pos + 8]
        hl = 8
        if bsize == 1:
            bsize = int.from_bytes(buf[pos + 8:pos + 16], "big")
            hl = 16
        elif bsize == 0:
            bsize = end - pos
        if bsize < hl:
            return
        yield typ, pos + hl, min(pos + bsize, end)
        pos += bsize


def _find(buf, start, end, typ):
    for t, s, e in _boxes(buf, start, end):
        if t == typ:
            return s, e
    return None


def _sample_values(entries, wanted, accumulate):
    """
    entries: [(sample_count, value)] run-length table.
    wanted:  sorted 1-based sample numbers.
    accumulate: stts (value = delta, want running sum) vs ctts (want value).
    """
    out, i, first, acc = [], 0, 1, 0

    for count, val in entries:
        last = first + count - 1

        while i < len(wanted) and wanted[i] <= last:
            n = wanted[i]
            out.append(acc + (n - first) * val if accumulate else val)
            i += 1

        acc += count * val
        first = last + 1

        if i >= len(wanted):
            break

    return out if len(out) == len(wanted) else None


async def mp4_keyframes(read, size):
    # find moov by hopping box headers (it may be at the very end)
    pos, moov = 0, None

    while pos + 8 <= size:
        hdr = await read(pos, 16)
        if len(hdr) < 8:
            return None

        bsize = int.from_bytes(hdr[:4], "big")
        typ = hdr[4:8]
        hl = 8

        if bsize == 1:
            bsize = int.from_bytes(hdr[8:16], "big")
            hl = 16
        elif bsize == 0:
            bsize = size - pos

        if bsize < hl:
            return None

        if typ == b"moov":
            moov = await read(pos + hl, bsize - hl)
            break

        pos += bsize

    if moov is None:
        return None

    for typ, ts, te in _boxes(moov, 0, len(moov)):
        if typ != b"trak":
            continue

        mdia = _find(moov, ts, te, b"mdia")
        if not mdia:
            continue

        hdlr = _find(moov, *mdia, b"hdlr")
        if not hdlr or moov[hdlr[0] + 8:hdlr[0] + 12] != b"vide":
            continue

        mdhd = _find(moov, *mdia, b"mdhd")
        if not mdhd:
            return None
        p = mdhd[0]
        timescale = int.from_bytes(
            moov[p + (20 if moov[p] == 1 else 12):][:4], "big"
        )
        if not timescale:
            return None

        minf = _find(moov, *mdia, b"minf")
        stbl = _find(moov, *minf, b"stbl") if minf else None
        if not stbl:
            return None

        stts = _find(moov, *stbl, b"stts")
        stss = _find(moov, *stbl, b"stss")
        ctts = _find(moov, *stbl, b"ctts")
        if not stts or not stss:
            return None          # no sync table = every frame is a keyframe

        # sync samples
        p, e = stss
        n = int.from_bytes(moov[p + 4:p + 8], "big")
        sync = [
            int.from_bytes(moov[p + 8 + 4 * i:p + 12 + 4 * i], "big")
            for i in range(n)
        ]
        if not sync:
            return None

        # decode times
        p, e = stts
        n = int.from_bytes(moov[p + 4:p + 8], "big")
        stts_entries = [
            (
                int.from_bytes(moov[p + 8 + 8 * i:p + 12 + 8 * i], "big"),
                int.from_bytes(moov[p + 12 + 8 * i:p + 16 + 8 * i], "big"),
            )
            for i in range(n)
        ]
        dts = _sample_values(stts_entries, sync, accumulate=True)
        if dts is None:
            return None

        # composition offsets (B-frames): pts = dts + ctts
        offsets = [0] * len(sync)
        if ctts:
            p, e = ctts
            signed = moov[p] == 1
            n = int.from_bytes(moov[p + 4:p + 8], "big")
            ctts_entries = [
                (
                    int.from_bytes(moov[p + 8 + 8 * i:p + 12 + 8 * i], "big"),
                    int.from_bytes(
                        moov[p + 12 + 8 * i:p + 16 + 8 * i], "big", signed=signed
                    ),
                )
                for i in range(n)
            ]
            got = _sample_values(ctts_entries, sync, accumulate=False)
            if got is not None:
                offsets = got

        # edit list: ffmpeg shifts the timeline by the first real media_time
        media_time = 0
        edts = _find(moov, ts, te, b"edts")
        elst = _find(moov, *edts, b"elst") if edts else None
        if elst:
            p, e = elst
            version = moov[p]
            n = int.from_bytes(moov[p + 4:p + 8], "big")
            q = p + 8
            for _ in range(n):
                if version == 1:
                    mt = int.from_bytes(moov[q + 8:q + 16], "big", signed=True)
                    q += 20
                else:
                    mt = int.from_bytes(moov[q + 4:q + 8], "big", signed=True)
                    q += 12
                if mt >= 0:
                    media_time = mt
                    break

        times = sorted({
            round((d + c - media_time) / timescale, 3)
            for d, c in zip(dts, offsets)
        })
        return [t for t in times if t >= 0] or None

    return None


# ----------------------------------------------------------------------

async def extract_keyframes(read, size):
    """Detect the container from magic bytes and extract keyframe times."""

    magic = await read(0, 12)

    try:
        if magic[:4] == b"\x1a\x45\xdf\xa3":
            return await mkv_keyframes(read, size)

        if magic[4:8] in (b"ftyp", b"moov", b"mdat", b"free", b"wide"):
            return await mp4_keyframes(read, size)

    except Exception as e:          # malformed index: just don't remux
        print(f"[KEYFRAMES] failed to parse index: {e!r}")

    return None