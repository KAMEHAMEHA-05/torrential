# upload/hls_watcher.py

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


class HLSWatcher:

    def __init__(self, media_id, root=WATCH_ROOT):
        self.media_id = media_id
        self.topic = media_id
        self.root = Path(root) / media_id
        self.seen = set()

        self.topic_verified = False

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
        await self.ensure_topic()
        backoff = 0.5
        for attempt in range(3):
            try:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    await client.post(f"{BIFROST_URL}/topics/{self.topic}/publish",
                                      json={"payload": payload})
                return
            except Exception as e:
                print(f"[WATCHER] publish attempt={attempt+1} failed: {e}")
                await asyncio.sleep(backoff)
                backoff *= 2
        print("[WATCHER] publish giving up after retries for", payload)


    async def scan(self):

        while True:

            if not self.root.exists():

                await asyncio.sleep(1)

                continue

            for path in self.root.rglob("*"):

                if not path.is_file():
                    continue

                #
                # only upload HLS files
                #

                if path.suffix not in (

                    ".m4s",

                    ".m3u8",

                    ".mp4",

                    ".vtt"
                ):
                    continue

                key = (

                    str(path),

                    path.stat().st_size
                )

                #
                # already seen
                #

                if key in self.seen:
                    continue

                self.seen.add(key)

                payload = {

                    "path": str(path),

                    "filename": path.name,

                    "size": path.stat().st_size
                }

                print(

                    "[WATCHER]",

                    payload
                )

                await self.publish(
                    payload
                )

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