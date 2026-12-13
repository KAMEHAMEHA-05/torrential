# upload/uploader.py

import asyncio
import random

import httpx

from config.singleton import (
    config
)

from upload.backends.r2 import (
    R2Uploader
)


BIFROST_URL = (
    config.config.bifrost.url
)

# A job gets 3 quick retries per pass; after a failed pass it goes back on the
# queue (after a cool-down) and gets another pass, up to this many passes.
MAX_PASSES = 8

RETRY_BACKOFF = 1.0            # seconds, doubles per quick retry
REQUEUE_COOLDOWN_BASE = 1.0    # cool-down before pass n+1 = base * 2**n ...
REQUEUE_COOLDOWN_MAX = 30.0    # ... capped here


def create_uploader(

    backend,

    **kwargs
):

    if backend == "r2":

        return R2Uploader(
            **kwargs
        )

    raise ValueError(

        f"Unsupported backend: "
        f"{backend}"
    )


class UploadWorker:

    def __init__(self, topic, uploader, concurrency=3):
        self.topic = topic
        self.uploader = uploader
        self._sem = asyncio.Semaphore(concurrency)
        self._stop = False

        # counters (UploadSession.drain() compares these with what was published)
        self.uploaded = 0
        self.failed = 0              # gave up for good
        self.inflight = 0
        self._requeuing = 0

        self._tasks = set()

    # ------------------------------------------------------------------

    async def _do_upload(self, payload):
        # Simple retry with backoff
        max_retries = 3
        backoff = RETRY_BACKOFF
        for attempt in range(1, max_retries + 1):
            try:
                # uploader.upload_file is async (and runs boto3 in a thread)
                result = await self.uploader.upload_file(
                    local_path=payload["path"],
                    object_name=f"{self.topic}/{payload['filename']}"
                )
                print("[UPLOADED]", result)
                return True
            except Exception as e:
                print(f"[UPLOAD] attempt={attempt} failed for {payload['filename']}: {e}")
                if attempt == max_retries:
                    print(f"[UPLOAD] pass failed for {payload['filename']}")
                    return False
                await asyncio.sleep(backoff + random.random() * 0.5)
                backoff *= 2

    async def _requeue(self, payload):
        """Put a failed job back on the queue after a cool-down."""
        try:
            passes = payload.get("passes", 1)

            if passes >= MAX_PASSES:
                self.failed += 1
                print(
                    f"[UPLOAD] GIVING UP on {payload['filename']} after "
                    f"{passes} passes - it is MISSING from the bucket"
                )
                return

            await asyncio.sleep(
                min(REQUEUE_COOLDOWN_MAX, REQUEUE_COOLDOWN_BASE * 2 ** passes)
            )

            async with httpx.AsyncClient(timeout=10.0) as client:
                await client.post(
                    f"{BIFROST_URL}/topics/{self.topic}/publish",
                    json={"payload": {**payload, "passes": passes + 1}}
                )

            print(f"[UPLOAD] requeued {payload['filename']} (pass {passes + 1})")

        except Exception as e:
            self.failed += 1
            print(f"[UPLOAD] could not requeue {payload.get('filename')}: {e}")

        finally:
            self._requeuing -= 1

    async def _handle(self, payload):
        try:
            if await self._do_upload(payload):
                self.uploaded += 1
            else:
                # counted as "still pending" until the requeue resolves
                self._requeuing += 1
                asyncio.create_task(self._requeue(payload))
        finally:
            self.inflight -= 1
            self._sem.release()

    # ------------------------------------------------------------------

    async def _poll(self, client):
        """-> ("job", payload) | ("empty", None) | ("error", None)"""
        try:
            resp = await client.post(f"{BIFROST_URL}/topics/{self.topic}/consume")
        except Exception as e:
            print("[UPLOAD] error contacting Bifrost consume endpoint:", e)
            return "error", None

        try:
            data = resp.json()
        except Exception as e:
            print("[UPLOAD] non-JSON response from Bifrost consume:", e, "status:", resp.status_code)
            return "error", None

        if not data.get("success"):
            return "empty", None

        return "job", data["message"]["payload"]

    async def consume(self):
        async with httpx.AsyncClient(timeout=10.0) as client:
            while not self._stop:

                # take a free upload slot BEFORE taking a job, so at most
                # `concurrency` uploads run and nothing is consumed that we
                # can't start
                await self._sem.acquire()

                try:
                    kind, payload = await self._poll(client)
                except BaseException:
                    self._sem.release()
                    raise

                if kind != "job":
                    self._sem.release()
                    await asyncio.sleep(1 if kind == "error" else 0.5)
                    continue

                print("[UPLOAD JOB]", payload)

                self.inflight += 1
                task = asyncio.create_task(self._handle(payload))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)

    async def close(self):
        """Abandon whatever is still running."""
        self._stop = True

        for task in list(self._tasks):
            task.cancel()

        await asyncio.gather(*self._tasks, return_exceptions=True)


async def main():

    media_id = (
        input(
            "Media ID: "
        ).strip()
    )

    uploader = create_uploader(

        "r2",

        account_id=config.config.r2.account_id,

        access_key_id=config.config.r2.access_key_id,

        secret_access_key=config.config.r2.secret_access_key,

        bucket_name=config.config.r2.bucket_name
    )

    worker = UploadWorker(

        topic=media_id,

        uploader=uploader
    )

    await worker.consume()


if __name__ == "__main__":

    asyncio.run(main())