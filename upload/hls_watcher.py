# upload/hls_watcher.py
#
# Watches /tmp/hls/<media_id> and publishes one Bifrost job per finished file.
# HLSVodSession only ever moves COMPLETE files into that directory, so a file
# that shows up here is safe to upload.

import asyncio
from pathlib import Path

import httpx

from config.singleton import (
    config
)


BIFROST_URL = (
    config.config.bifrost.url
)

WATCH_ROOT = "/tmp/hls"

# .ts is what HLSVodSession writes. The others are kept for other producers.
UPLOAD_SUFFIXES = {".ts", ".m4s", ".m3u8", ".mp4", ".vtt"}


class HLSWatcher:

    def __init__(self, media_id, root=WATCH_ROOT):
        self.media_id = media_id
        self.topic = media_id
        self.root = Path(root) / media_id
        self.seen = set()

        self.topic_verified = False

        # jobs successfully handed to Bifrost (HLS files + direct uploads);
        # the session compares this with what the worker has finished
        self.published = 0

    async def ensure_topic(self):

        if self.topic_verified:
            return

        async with httpx.AsyncClient() as client:

            try:
                await client.post(
                    f"{BIFROST_URL}/topics/create",
                    json={
                        "name": self.topic,
                        "maxsize": 0
                    }
                )

            except Exception:
                pass

        self.topic_verified = True

    async def publish(self, payload):
        """True if Bifrost accepted the job."""
        await self.ensure_topic()
        backoff = 0.5
        for attempt in range(3):
            try:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    resp = await client.post(
                        f"{BIFROST_URL}/topics/{self.topic}/publish",
                        json={"payload": payload}
                    )

                if resp.status_code >= 400:
                    raise RuntimeError(f"HTTP {resp.status_code}")

                self.published += 1
                return True

            except Exception as e:
                print(f"[WATCHER] publish attempt={attempt+1} failed: {e}")
                await asyncio.sleep(backoff)
                backoff *= 2

        print("[WATCHER] publish giving up after retries for", payload)
        return False

    async def scan_once(self):
        """Publish every file not published yet. Returns how many."""

        if not self.root.exists():
            return 0

        count = 0

        for path in sorted(self.root.rglob("*")):

            if not path.is_file() or path.suffix not in UPLOAD_SUFFIXES:
                continue

            try:
                size = path.stat().st_size
            except FileNotFoundError:
                continue

            key = (str(path), size)

            # already seen (also guards against two scans racing)
            if key in self.seen:
                continue

            self.seen.add(key)

            payload = {
                "path": str(path),
                # relative to the media dir, so subfolders keep their place
                "filename": path.relative_to(self.root).as_posix(),
                "size": size
            }

            print("[WATCHER]", payload)

            if await self.publish(payload):
                count += 1
            else:
                # forget it, the next scan tries again instead of losing it
                self.seen.discard(key)

        return count

    async def scan(self):

        while True:

            await self.scan_once()

            await asyncio.sleep(1)


async def main():

    media_id = (
        input(
            "Media ID: "
        ).strip()
    )

    async with httpx.AsyncClient() as client:

        await client.post(

            f"{BIFROST_URL}"
            f"/topics/create",

            json={

                "name": media_id,

                "maxsize": 0
            }
        )

    watcher = HLSWatcher(
        media_id=media_id
    )

    await watcher.scan()


if __name__ == "__main__":

    asyncio.run(main())