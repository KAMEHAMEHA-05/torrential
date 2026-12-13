"""
playback/strategies.py - the ONE place that decides how a file becomes HLS.

Goal: every HLS output is normalised to a profile that plays anywhere
(browsers via hls.js/Safari, TVs, phones, mpv/VLC):

    container   MPEG-TS segments (HLS v3: the most widely supported)
    video       H.264, 8-bit 4:2:0, Baseline/Main/High, level <= 4.2
    audio       AAC
    subtitles   never forces a re-encode (text tracks are delivered as
                WebVTT sidecars, image tracks are dropped unless burned
                on request)

Anything already in that profile is REMUXED (copied: ~free). Only the parts
that are NOT in the profile are re-encoded:

    video ok, audio ok      REMUX
    video ok, audio not     TRANSCODE_AUDIO   (video still copied)
    video not, audio ok     TRANSCODE_VIDEO   (audio still copied)
    neither                 FULL_TRANSCODE

Audio is judged per track: aac tracks are copied, others become aac, in
the same file.

A remux also needs a keyframe index (so the full playlist can be built
before the file is downloaded). If there isn't one, the video is downgraded
to re-encode and the reason is recorded in `reasons`.

Flow:  ffprobe json -> media_info_from_probe() -> determine_strategy()
       -> plan_playback() -> PlaybackSession (decision + segment list)
"""

import asyncio
import json
import math
from dataclasses import dataclass, field
from typing import List, Optional

from playback.keyframes import extract_keyframes


DIRECT_PLAY = "direct_play"
REMUX = "remux"
TRANSCODE_AUDIO = "transcode_audio"
TRANSCODE_VIDEO = "transcode_video"
FULL_TRANSCODE = "full_transcode"


# ----------------------------------------------------------------------
# the universal HLS profile
# ----------------------------------------------------------------------

SUPPORTED_VIDEO_CODECS = ["h264"]
SUPPORTED_PIXEL_FORMATS = ["yuv420p"]
SUPPORTED_H264_PROFILES = [
    "Constrained Baseline",
    "Baseline",
    "Main",
    "High",
]
MAX_H264_LEVEL = 42              # ffprobe reports 4.2 as 42

SUPPORTED_AUDIO_CODECS = ["aac"]

TEXT_SUBTITLE_CODECS = [
    "subrip", "srt", "ass", "ssa", "webvtt", "mov_text", "text",
]
IMAGE_SUBTITLE_CODECS = [
    "hdmv_pgs_subtitle", "dvd_subtitle", "dvb_subtitle", "xsub",
]

# what re-encoded video becomes
OUTPUT_MAX_HEIGHT = 1080
OUTPUT_H264_PROFILE = "high"
OUTPUT_H264_LEVEL = "4.1"


# ----------------------------------------------------------------------
# segment planning constants
# ----------------------------------------------------------------------

SEGMENT_TARGET = 6.0

# ffmpeg's `-ss` lands on the keyframe at/before (target - ~0.13s B-frame
# heuristic - ~1 frame). Seeking to keyframe + this margin hits it reliably
# (measured on MKV and MP4, with and without B-frames).
SEEK_MARGIN = 0.3

# a keyframe with another one right behind it can't be targeted precisely
CLOSE_KEYFRAME_GAP = SEEK_MARGIN + 0.05

MAX_COPY_SEGMENT = 30.0


# ----------------------------------------------------------------------
# data
# ----------------------------------------------------------------------

@dataclass
class Segment:
    index: int
    start: float
    duration: float


@dataclass
class AudioTrack:
    index: int
    codec: str
    language: Optional[str]
    channels: int
    copy: bool


@dataclass
class SubtitleTrack:
    index: int
    codec: str
    language: Optional[str]
    text: bool                  # text tracks can become WebVTT; image ones can't


@dataclass
class PlaybackSession:
    # --- decision (same fields as before) ---
    strategy: str
    playlist_url: str
    session_id: str
    media_info: dict
    remux: bool = False
    transcode_video: bool = False
    transcode_audio: bool = False
    burn_subtitles: bool = False
    output_container: str = "mpegts"
    output_video_codec: str = "h264"
    output_audio_codec: str = "aac"
    output_pixel_format: str = "yuv420p"

    # --- plan (filled in by plan_playback) ---
    duration: float = 0.0
    segments: List[Segment] = field(default_factory=list)
    audio: List[AudioTrack] = field(default_factory=list)
    subtitles: List[SubtitleTrack] = field(default_factory=list)
    segment_target: float = SEGMENT_TARGET
    seek_margin: float = SEEK_MARGIN
    max_height: int = OUTPUT_MAX_HEIGHT
    # B-frame reorder delay (seconds). The job that contains the very start
    # of the file gets shifted by this much (negative first DTS); adding it
    # to every other job keeps all segments on one timeline.
    ts_shift: float = 0.0
    reasons: List[str] = field(default_factory=list)

    @property
    def video_copy(self):
        return not self.transcode_video

    @property
    def video_codec(self):
        return (self.media_info.get("video") or {}).get("codec", "?")


# ----------------------------------------------------------------------
# ffprobe -> media_info
# ----------------------------------------------------------------------

async def ffprobe_json(url, timeout=180):
    proc = await asyncio.create_subprocess_exec(
        "ffprobe", "-v", "error",
        "-print_format", "json",
        "-show_format", "-show_streams",
        url,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout)
    except asyncio.TimeoutError:
        proc.kill()
        raise

    if proc.returncode != 0:
        raise RuntimeError(f"ffprobe failed: {err.decode(errors='ignore')[-500:]}")

    return json.loads(out)


def _fps(stream):
    try:
        num, den = (stream.get("avg_frame_rate") or "0/1").split("/")
        return float(num) / float(den)
    except (ValueError, ZeroDivisionError):
        return 0.0


def media_info_from_probe(info):
    """
    ffprobe json -> the dict the predicates below work on. Container names
    are normalised (ffprobe says "mov,mp4,m4a,3gp,3g2,mj2" for an MP4).
    """
    fmt = info.get("format", {})
    streams = info.get("streams", [])

    names = (fmt.get("format_name") or "").split(",")
    for known in ("mp4", "mov", "matroska", "mpegts", "avi"):
        if known in names:
            container = known
            break
    else:
        container = names[0] if names and names[0] else "unknown"

    video_stream = next(
        (
            s for s in streams
            if s.get("codec_type") == "video"
            and not s.get("disposition", {}).get("attached_pic")
        ),
        None,
    )

    video = None
    if video_stream:
        video = {
            "codec": video_stream.get("codec_name"),
            "pix_fmt": video_stream.get("pix_fmt"),
            "profile": video_stream.get("profile"),
            "level": video_stream.get("level"),
            "width": video_stream.get("width"),
            "height": video_stream.get("height"),
            "fps": _fps(video_stream),
            "has_b_frames": int(video_stream.get("has_b_frames") or 0),
        }

    audio = [
        {
            "index": i,
            "codec": s.get("codec_name"),
            "channels": int(s.get("channels") or 0),
            "language": (s.get("tags") or {}).get("language"),
        }
        for i, s in enumerate(x for x in streams if x.get("codec_type") == "audio")
    ]

    subtitles = [
        {
            "index": i,
            "codec": s.get("codec_name"),
            "language": (s.get("tags") or {}).get("language"),
        }
        for i, s in enumerate(x for x in streams if x.get("codec_type") == "subtitle")
    ]

    duration = float(fmt.get("duration") or (video_stream or {}).get("duration") or 0)

    return {
        "container": container,
        "duration": duration,
        "video": video,
        "audio": audio,
        "subtitles": subtitles,
    }


# ----------------------------------------------------------------------
# predicates
# ----------------------------------------------------------------------

def get_primary_audio_track(media_info):
    tracks = media_info.get("audio", [])
    return tracks[0] if tracks else None


def get_primary_subtitle_track(media_info):
    tracks = media_info.get("subtitles", [])
    return tracks[0] if tracks else None


def is_video_supported(media_info):
    video = media_info.get("video") or {}
    level = video.get("level")

    return (
        video.get("codec") in SUPPORTED_VIDEO_CODECS
        and video.get("pix_fmt") in SUPPORTED_PIXEL_FORMATS
        and video.get("profile") in SUPPORTED_H264_PROFILES
        and (level is None or level <= MAX_H264_LEVEL)
    )


def is_audio_track_supported(track):
    return track.get("codec") in SUPPORTED_AUDIO_CODECS


def is_audio_supported(media_info):
    """True only if EVERY audio track can be copied as-is."""
    return all(is_audio_track_supported(t) for t in media_info.get("audio", []))


def are_subtitles_supported(media_info):
    """True if every subtitle track can be delivered as text (WebVTT)."""
    return all(
        t.get("codec") in TEXT_SUBTITLE_CODECS
        for t in media_info.get("subtitles", [])
    )


# ----------------------------------------------------------------------
# strategies
# ----------------------------------------------------------------------

def _hls_path(session_id):
    return f"/hls/{session_id}/master.m3u8"


async def try_direct_play(media_info, session_id):
    """
    Serving the original file. Off by default (we want HLS everywhere), kept
    for callers that want it: browsers can seek a faststart MP4 directly.
    """
    video_ok = is_video_supported(media_info)

    if (
        media_info.get("container") in ("mp4", "mov")
        and video_ok
        and is_audio_supported(media_info)
    ):
        return PlaybackSession(
            strategy=DIRECT_PLAY,
            playlist_url=f"/src/{session_id}",
            session_id=session_id,
            media_info=media_info,
        )
    return None


async def try_remux(media_info, session_id):
    if is_video_supported(media_info) and is_audio_supported(media_info):
        return PlaybackSession(
            strategy=REMUX,
            playlist_url=_hls_path(session_id),
            session_id=session_id,
            media_info=media_info,
            remux=True,
        )
    return None


async def try_audio_transcode(media_info, session_id):
    if is_video_supported(media_info) and not is_audio_supported(media_info):
        return PlaybackSession(
            strategy=TRANSCODE_AUDIO,
            playlist_url=_hls_path(session_id),
            session_id=session_id,
            media_info=media_info,
            remux=True,
            transcode_audio=True,
        )
    return None


async def try_video_transcode(media_info, session_id):
    if not is_video_supported(media_info) and is_audio_supported(media_info):
        return PlaybackSession(
            strategy=TRANSCODE_VIDEO,
            playlist_url=_hls_path(session_id),
            session_id=session_id,
            media_info=media_info,
            remux=True,
            transcode_video=True,
        )
    return None


async def try_full_transcode(media_info, session_id):
    return PlaybackSession(
        strategy=FULL_TRANSCODE,
        playlist_url=_hls_path(session_id),
        session_id=session_id,
        media_info=media_info,
        remux=True,
        transcode_video=True,
        transcode_audio=True,
    )


async def determine_strategy(media_info, session_id, allow_direct_play=False):
    return (
        (allow_direct_play and await try_direct_play(media_info, session_id))
        or await try_remux(media_info, session_id)
        or await try_audio_transcode(media_info, session_id)
        or await try_video_transcode(media_info, session_id)
        or await try_full_transcode(media_info, session_id)
    )


def _relabel(session):
    """Keep the strategy name in step with the flags after a downgrade."""
    if session.transcode_video and session.transcode_audio:
        session.strategy = FULL_TRANSCODE
    elif session.transcode_video:
        session.strategy = TRANSCODE_VIDEO
    elif session.transcode_audio:
        session.strategy = TRANSCODE_AUDIO
    else:
        session.strategy = REMUX


# ----------------------------------------------------------------------
# segment planning
# ----------------------------------------------------------------------

def _segments_from_keyframes(keyframes, duration, target):
    usable = [
        k for i, k in enumerate(keyframes)
        if k < duration - 0.5
        and (i + 1 == len(keyframes) or keyframes[i + 1] - k > CLOSE_KEYFRAME_GAP)
    ]

    bounds = [0.0]
    for k in usable:
        if k - bounds[-1] >= target - 0.01:
            bounds.append(k)

    segments = []
    for i, start in enumerate(bounds):
        end = bounds[i + 1] if i + 1 < len(bounds) else duration
        segments.append(Segment(i, start, end - start))

    return segments


def _segments_on_grid(duration, target):
    # round, don't ceil: a 30.02s file must not get a 0.02s sixth segment
    # (no video frame fits in it). The tail folds into the last segment.
    count = max(1, round(duration / target))
    return [
        Segment(
            i,
            i * target,
            (duration - i * target) if i == count - 1 else target,
        )
        for i in range(count)
    ]


def _reorder_delay(video):
    """has_b_frames x frame duration, e.g. 2 / 23.976 = 0.083 s."""
    fps = (video or {}).get("fps") or 0
    frames = (video or {}).get("has_b_frames") or 0
    return frames / fps if fps > 0 else 0.0


async def plan_playback(
    read,
    size,
    info,
    session_id,
    target=SEGMENT_TARGET,
    allow_direct_play=False,
) -> PlaybackSession:
    """
    ffprobe json + random access to the file -> a complete PlaybackSession:
    the strategy, what happens to each track, and every segment.
    """
    media_info = media_info_from_probe(info)

    if not media_info["video"]:
        raise ValueError("no video stream in this file")

    if media_info["duration"] <= 0:
        raise ValueError("could not determine duration")

    session = await determine_strategy(media_info, session_id, allow_direct_play)

    session.duration = media_info["duration"]
    session.segment_target = target
    reasons = session.reasons

    v = media_info["video"]
    reasons.append(
        f"video {v['codec']}/{v['pix_fmt']}/{v['profile']}"
        f"@L{v['level']} {v['width']}x{v['height']}: "
        f"{'in profile -> copy' if is_video_supported(media_info) else 'outside profile -> re-encode to h264'}"
    )

    session.audio = [
        AudioTrack(
            index=t["index"],
            codec=t["codec"] or "?",
            language=t["language"],
            channels=t["channels"],
            copy=is_audio_track_supported(t),
        )
        for t in media_info["audio"]
    ]
    for a in session.audio:
        reasons.append(
            f"audio#{a.index} {a.codec}{'/' + a.language if a.language else ''}: "
            f"{'copy' if a.copy else 're-encode to aac'}"
        )

    session.subtitles = [
        SubtitleTrack(
            index=t["index"],
            codec=t["codec"] or "?",
            language=t["language"],
            text=t["codec"] in TEXT_SUBTITLE_CODECS,
        )
        for t in media_info["subtitles"]
    ]
    for s in session.subtitles:
        reasons.append(
            f"subtitle#{s.index} {s.codec}: "
            f"{'text -> WebVTT (not yet extracted)' if s.text else 'image -> dropped'}"
        )

    # ---- segments ----------------------------------------------------

    segments = None

    if session.video_copy:
        keyframes = await extract_keyframes(read, size)

        if not keyframes:
            reasons.append("no readable keyframe index -> downgrade video to re-encode")
        else:
            candidate = _segments_from_keyframes(keyframes, session.duration, target)
            longest = max(s.duration for s in candidate)

            if longest > MAX_COPY_SEGMENT:
                reasons.append(
                    f"keyframes too sparse (longest segment {longest:.0f}s) "
                    "-> downgrade video to re-encode"
                )
            else:
                segments = candidate
                session.ts_shift = _reorder_delay(v)
                reasons.append(f"{len(keyframes)} keyframes indexed -> segments cut on them")

        if segments is None:
            session.transcode_video = True
            _relabel(session)

    if segments is None:
        segments = _segments_on_grid(session.duration, target)

    session.segments = segments
    return session