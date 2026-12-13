"""
HLSVodSession: a COMPLETE HLS playlist from the first second, with segments
produced on demand.

    torrent pieces --(HTTP Range)--> ffmpeg --> segments --> playlist/uploader
         ^                              ^
         |                              +-- a "job": ffmpeg started at segment N
         +-- deadlines follow ffmpeg's reads

The pieces are decoupled like this:

  * the torrent layer fetches what is read (and keeps what it already has),
  * ffmpeg jobs turn whatever the torrent gives into segments,
  * the player asks for segment N; if it doesn't exist the request waits,
  * the uploader only sees finished segments (they are moved into place
    atomically only once complete).

Scheduler rules (one task, so no races):
  * the newest requested segment wins: if the running job won't reach it
    soon, kill the job and start a new one AT that segment (= a seek);
  * a job pauses once it is `lookahead` segments ahead of the playhead, and
    resumes when the playhead catches up to half of that (hysteresis, so we
    don't restart ffmpeg every segment);
  * a job stops as soon as it reaches a segment that already exists;
  * when nobody has asked for anything for `idle_fill_after` seconds, keep
    producing the rest of the file (so uploads / remote viewers get it all).
"""

import asyncio
import math
import os
import shutil
import time
from collections import deque
from pathlib import Path

from playback.strategies import (
    ffprobe_json,
    plan_playback,
    OUTPUT_H264_PROFILE,
    OUTPUT_H264_LEVEL,
)

HLS_ROOT = "/tmp/hls"
WORK_ROOT = "/tmp/hls_work"

# a request is "reachable" by the running job if it is at most this many
# segments ahead of the one being written
NEAR = 3


class _Job:

    def __init__(self, number, start_idx, proc, workdir, fill):
        self.number = number
        self.start_idx = start_idx
        self.next_idx = start_idx          # first segment not yet promoted
        self.proc = proc
        self.workdir = workdir
        self.fill = fill
        self.killed = False
        self.stderr_tail = deque(maxlen=30)
        self.stderr_task = None


class HLSVodSession:

    def __init__(
        self,
        session_id,
        source,
        server,
        segment_target=6.0,
        lookahead=10,
        idle_fill_after=15.0,
        fill_when_idle=True,
    ):
        self.session_id = session_id
        self.source = source
        self.server = server

        self.segment_target = segment_target
        self.lookahead = lookahead
        self.idle_fill_after = idle_fill_after
        self.fill_when_idle = fill_when_idle

        self.output_dir = Path(HLS_ROOT) / session_id
        self.work_dir = Path(WORK_ROOT) / session_id
        self.playlist_path = self.output_dir / "master.m3u8"

        self.plan = None
        self.active = False
        self.complete = False
        self.error = None

        self.done = set()
        self._events = {}

        self.job = None
        self._job_counter = 0
        self._fail_count = 0

        self.playhead = 0
        self._urgent = None
        self._last_request = time.monotonic()

        self._scheduler = None
        self._t0 = time.monotonic()

    # ------------------------------------------------------------------
    # public
    # ------------------------------------------------------------------

    @property
    def master_url(self):
        return self.server.hls_url(self.session_id)

    @property
    def progress(self):
        total = len(self.plan.segments) if self.plan else 0
        return len(self.done), total

    async def start(self):
        shutil.rmtree(self.output_dir, ignore_errors=True)
        shutil.rmtree(self.work_dir, ignore_errors=True)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.work_dir.mkdir(parents=True, exist_ok=True)

        await self.server.start()
        self.server.add_source(self.session_id, self.source)
        self.server.add_session(self.session_id, self)

        self._t0 = time.monotonic()
        print("[HLS] probing...")
        info = await ffprobe_json(self.server.source_url(self.session_id))
        print(f"[HLS] probed in {time.monotonic() - self._t0:.1f}s")

        self.plan = await plan_playback(
            self.source.read_range,
            self.source.size,
            info,
            self.session_id,
            self.segment_target,
        )

        print(f"[HLS] planned in {time.monotonic() - self._t0:.1f}s total")
        print(
            f"[HLS] strategy={self.plan.strategy}: "
            f"{len(self.plan.segments)} segments, "
            f"{self.plan.duration:.1f}s, "
            f"video={'REMUX' if self.plan.video_copy else 'RE-ENCODE'}"
        )
        for reason in self.plan.reasons:
            print(f"[HLS]   {reason}")

        self._events = {s.index: asyncio.Event() for s in self.plan.segments}
        self._write_playlist()

        self.active = True
        self._scheduler = asyncio.create_task(self._run())

    def hint(self, n):
        """
        Non-blocking "a viewer wants segment n". Use this when playback is
        served somewhere else (e.g. a Cloudflare Worker in front of R2): the
        scheduler never sees those requests, so whatever relays them calls
        this and a seek behaves exactly like a local one.
        """
        if self.plan is None or not 0 <= n < len(self.plan.segments):
            return

        self.playhead = n
        self._last_request = time.monotonic()

        if n not in self.done:
            self._urgent = n

    async def get_segment(self, n, timeout=180):
        """
        Path of segment n once it exists. This is what a player's request
        for a segment ends up calling: it triggers a seek if needed, then
        waits.
        """
        if self.plan is None or not 0 <= n < len(self.plan.segments):
            return None

        if n in self.done:
            return self._final(n)

        if not self.active:
            return None

        self.hint(n)

        waited_from = time.monotonic()
        restarts = self._job_counter

        try:
            await asyncio.wait_for(self._events[n].wait(), timeout)
        except asyncio.TimeoutError:
            print(f"[HLS] segment {n}: gave up after {timeout}s")
            return None

        waited = time.monotonic() - waited_from
        if waited > 0.5:                      # only log the slow ones (seeks)
            print(
                f"[HLS] segment {n} waited {waited:.1f}s "
                f"({'new ffmpeg job' if self._job_counter != restarts else 'running job'})"
            )

        return self._final(n) if n in self.done else None

    async def stop(self):
        self.active = False

        if self._scheduler:
            self._scheduler.cancel()
            try:
                await self._scheduler
            except asyncio.CancelledError:
                pass

        if self.job:
            await self._kill(self.job)

        shutil.rmtree(self.work_dir, ignore_errors=True)

    # ------------------------------------------------------------------
    # playlist
    # ------------------------------------------------------------------

    def _final(self, n):
        return self.output_dir / f"seg_{n:05d}.ts"

    def _write_playlist(self):
        segs = self.plan.segments
        target = math.ceil(max(s.duration for s in segs))

        lines = [
            "#EXTM3U",
            "#EXT-X-VERSION:3",
            f"#EXT-X-TARGETDURATION:{target}",
            "#EXT-X-MEDIA-SEQUENCE:0",
            "#EXT-X-PLAYLIST-TYPE:VOD",
        ]
        for s in segs:
            lines += [f"#EXTINF:{s.duration:.6f},", f"seg_{s.index:05d}.ts"]
        lines.append("#EXT-X-ENDLIST")

        tmp = self.playlist_path.with_suffix(".tmp")
        tmp.write_text("\n".join(lines) + "\n")
        os.replace(tmp, self.playlist_path)

    # ------------------------------------------------------------------
    # scheduler
    # ------------------------------------------------------------------

    async def _run(self):
        try:
            while self.active:

                if self.job:
                    await self._tick_job()

                if self.job is None and self.active:
                    pick = self._pick_start()

                    if pick is not None:
                        await self._start_job(*pick)

                    elif len(self.done) == len(self.plan.segments):
                        print("[HLS] all segments produced")
                        self.complete = True
                        self.active = False
                        break

                await asyncio.sleep(0.1)

        except asyncio.CancelledError:
            raise

        except Exception as e:
            self._fail(f"scheduler crashed: {e!r}")

    def _pick_start(self):
        """-> (segment index, fill_mode) or None."""

        total = len(self.plan.segments)

        if self._urgent is not None and self._urgent not in self.done:
            return self._urgent, False

        resume_until = min(self.playhead + max(1, self.lookahead // 2), total)
        for i in range(self.playhead, resume_until):
            if i not in self.done:
                return i, False

        idle = time.monotonic() - self._last_request > self.idle_fill_after
        if self.fill_when_idle and idle:
            for i in range(total):
                if i not in self.done:
                    return i, True

        return None

    async def _tick_job(self):
        job = self.job

        await self._promote(job)

        if job.proc.returncode is not None:
            await self._reap(job)
            return

        total = len(self.plan.segments)
        urgent = self._urgent

        if urgent is not None and urgent not in self.done:
            ahead = urgent - job.next_idx
            if not 0 <= ahead <= NEAR:
                print(f"[HLS] seek: job@{job.next_idx} can't reach {urgent}, restarting there")
                await self._kill(job)
                return

        if job.next_idx < total and job.next_idx in self.done:
            await self._kill(job)                      # ran into existing work
            return

        if not job.fill and job.next_idx > self.playhead + self.lookahead:
            print(f"[HLS] job paused at {job.next_idx} (playhead {self.playhead})")
            await self._kill(job)

    # ------------------------------------------------------------------
    # ffmpeg jobs
    # ------------------------------------------------------------------

    def _build_cmd(self, idx, workdir):
        plan = self.plan
        T = plan.segments[idx].start
        times = [s.start - T for s in plan.segments[idx + 1:]]

        cmd = ["ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "warning", "-y"]

        ss = None
        if plan.video_copy:
            # land on the keyframe at T (see strategies.SEEK_MARGIN) and don't
            # trim transcoded audio to the margin. Used even at T=0 so that
            # segment 0 gets exactly the same timestamp shift as every other
            # segment (without -ss ffmpeg shifts it by the B-frame delay).
            ss = T + plan.seek_margin
            cmd += ["-noaccurate_seek", "-ss", f"{ss:.3f}"]
        elif T > 0:
            ss = T                      # re-encode: exact seek
            cmd += ["-ss", f"{ss:.3f}"]

        cmd += ["-i", self.server.source_url(self.session_id), "-map", "0:v:0"]

        if plan.audio:
            cmd += ["-map", "0:a"]

        cmd += ["-sn", "-dn"]

        if plan.video_copy:
            cmd += ["-c:v", "copy"]
        else:
            # normalise to the universal profile (see strategies.py):
            # 8-bit 4:2:0 H.264 High@4.1, never taller than max_height
            cmd += [
                "-vf", f"scale=-2:'min({plan.max_height},ih)'",
                "-c:v", "libx264", "-preset", "veryfast", "-crf", "21",
                "-profile:v", OUTPUT_H264_PROFILE, "-level", OUTPUT_H264_LEVEL,
                "-pix_fmt", plan.output_pixel_format, "-sc_threshold", "0",
                "-force_key_frames", f"expr:gte(t,n_forced*{plan.segment_target:g})",
            ]

        for a in plan.audio:
            if a.copy:
                cmd += [f"-c:a:{a.index}", "copy"]
            else:
                cmd += [f"-c:a:{a.index}", plan.output_audio_codec, f"-b:a:{a.index}", "192k"]

        # (ffmpeg's default mux delay is kept: it adds a constant 1.4 s to
        # every timestamp, which is harmless because HLS timelines are
        # relative, and it keeps the B-frame start of the file from going
        # negative.)

        # ffmpeg subtracts the -ss value from every timestamp; adding the
        # same value back keeps this segment's timestamps on the playlist's
        # timeline, so jobs started at different points line up
        # plan.ts_shift (B-frame reorder delay) is added for the reason in
        # strategies.PlaybackSession.ts_shift: the job holding the file's very start is shifted
        # by it automatically, every other job needs it added by hand
        if ss is not None:
            cmd += ["-output_ts_offset", f"{ss + plan.ts_shift:.3f}"]

        # NOTE: the `segment` muxer (not `hls`) on purpose. The hls muxer cuts
        # at "hls_time x segment_number" counted from wherever the job
        # started, so a job started mid-file would cut at different
        # keyframes than the playlist promised. -segment_times lets us
        # dictate every cut. Cost: each segment is a standalone TS file
        # (continuity counters restart), so ffmpeg's HLS demuxer logs a
        # harmless "Packet corrupt" at each boundary - no frames are lost.
        cmd += ["-f", "segment", "-segment_format", "mpegts"]

        # times are relative to where this job starts
        if times:
            cmd += [
                "-segment_times", ",".join(f"{t:.3f}" for t in times),
                "-segment_time_delta", "0.25",
            ]
        else:
            cmd += ["-segment_time", "999999"]

        cmd += ["-segment_start_number", str(idx), str(workdir / "seg_%05d.ts")]

        return cmd

    async def _start_job(self, idx, fill):
        self._job_counter += 1

        workdir = self.work_dir / f"job_{self._job_counter}"
        workdir.mkdir(parents=True, exist_ok=True)

        cmd = self._build_cmd(idx, workdir)
        print(f"[HLS] job {self._job_counter}: start at segment {idx}"
              f"{' (fill)' if fill else ''}")

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )

        job = _Job(self._job_counter, idx, proc, workdir, fill)
        job.stderr_task = asyncio.create_task(self._drain(job))
        self.job = job

    async def _drain(self, job):
        try:
            while True:
                line = await job.proc.stderr.readline()
                if not line:
                    return
                job.stderr_tail.append(line.decode(errors="ignore").strip())
        except asyncio.CancelledError:
            pass

    def _publish(self, src, dst):
        try:
            os.replace(src, dst)
        except OSError:                         # different filesystem
            part = Path(str(dst) + ".part")
            shutil.copy2(src, part)
            os.replace(part, dst)
            Path(src).unlink(missing_ok=True)

    async def _promote(self, job):
        """Move finished segments to the output dir (atomically)."""

        files = sorted(job.workdir.glob("seg_*.ts"))
        idxs = [int(f.stem.split("_")[1]) for f in files]

        clean_exit = job.proc.returncode == 0

        # the newest file may still be growing, or was cut off by a kill
        if not clean_exit:
            idxs = idxs[:-1]

        for idx in idxs:
            src = job.workdir / f"seg_{idx:05d}.ts"

            if idx in self.done:
                src.unlink(missing_ok=True)
            else:
                self._publish(src, self._final(idx))
                self.done.add(idx)
                self._events[idx].set()

                if len(self.done) == 1:
                    print(
                        f"[HLS] first segment ready "
                        f"{time.monotonic() - self._t0:.1f}s after start"
                    )

            job.next_idx = max(job.next_idx, idx + 1)

        if self._urgent in self.done:
            self._urgent = None

    async def _finish_job(self, job):
        if job.stderr_task:
            job.stderr_task.cancel()
            try:
                await job.stderr_task
            except asyncio.CancelledError:
                pass

        shutil.rmtree(job.workdir, ignore_errors=True)
        self.job = None

    async def _kill(self, job):
        job.killed = True

        try:
            job.proc.kill()
        except ProcessLookupError:
            pass

        await job.proc.wait()
        await self._promote(job)
        await self._finish_job(job)

    async def _reap(self, job):
        """The job's ffmpeg exited on its own."""

        await self._promote(job)

        rc = job.proc.returncode
        tail = "\n".join(job.stderr_tail)

        await self._finish_job(job)

        made_progress = job.start_idx in self.done

        if rc == 0 and made_progress:
            self._fail_count = 0
            return

        print(f"[HLS] job {job.number} ended rc={rc} progress={made_progress}\n{tail}")

        self._fail_count += 1
        if self._fail_count >= 3:
            self._fail(f"ffmpeg keeps failing (rc={rc}): {tail[-300:]}")

    def _fail(self, message):
        print(f"[HLS] ERROR: {message}")
        self.error = message
        self.active = False

        for event in self._events.values():     # release anyone waiting
            event.set()