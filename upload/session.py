# upload/session.py

import asyncio
import time
from pathlib import Path

from upload.hls_watcher import (
    HLSWatcher
)

from upload.uploader import (
    UploadWorker,
    create_uploader
)

from config.singleton import (
    config
)


class UploadSession:

    def __init__(

        self,

        media_id
    ):

        self.media_id = media_id

        self.watcher = HLSWatcher(
            media_id=media_id
        )

        self.uploader = UploadWorker(

            topic=media_id,

            uploader=create_uploader(

                "r2",

                account_id=config.config.r2.account_id,

                access_key_id=config.config.r2.access_key_id,

                secret_access_key=config.config.r2.secret_access_key,

                bucket_name=config.config.r2.bucket_name
            )
        )

        self.tasks = []


    async def start(self):

        watcher_task = (
            asyncio.create_task(
                self.watcher.scan()
            )
        )

        uploader_task = (
            asyncio.create_task(
                self.uploader.consume()
            )
        )

        self.tasks.extend(

            [

                watcher_task,

                uploader_task
            ]
        )

        print(

            f"[UPLOAD SESSION] "

            f"started {self.media_id}"
        )


    async def upload_file(self, local_path, remote_name):
        """
        Upload any file (not just HLS output). It lands in the bucket at
        <media_id>/<remote_name>. True once the job is queued.
        """
        path = Path(local_path)

        return await self.watcher.publish({
            "path": str(path),
            "filename": str(remote_name).replace("\\", "/"),
            "size": path.stat().st_size,
        })


    def stats(self):
        return {
            "published": self.watcher.published,
            "uploaded": self.uploader.uploaded,
            "failed": self.uploader.failed,
            "inflight": self.uploader.inflight,
            "retrying": self.uploader._requeuing,
        }


    def _drained(self):
        u = self.uploader
        return (
            u.uploaded + u.failed >= self.watcher.published
            and u.inflight == 0
            and u._requeuing == 0
        )


    async def drain(self, timeout=1800):
        """
        Wait until every file that exists (and every direct upload) has been
        uploaded. Returns True if everything finished, False on timeout.
        """
        deadline = time.monotonic() + timeout
        last_report = 0.0

        while True:

            # pick up anything finished since the periodic scan last ran
            await self.watcher.scan_once()

            if self._drained():
                print(f"[UPLOAD SESSION] drained {self.media_id}: {self.stats()}")
                return True

            now = time.monotonic()

            if now > deadline:
                print(
                    f"[UPLOAD SESSION] drain timed out for {self.media_id}: "
                    f"{self.stats()}"
                )
                return False

            if now - last_report > 5:
                print(f"[UPLOAD SESSION] draining {self.media_id}: {self.stats()}")
                last_report = now

            await asyncio.sleep(0.5)


    async def stop(self, drain=False, timeout=1800):

        if drain:
            await self.drain(timeout)

        for task in self.tasks:

            task.cancel()

        await asyncio.gather(

            *self.tasks,

            return_exceptions=True
        )

        await self.uploader.close()

        print(

            f"[UPLOAD SESSION] "

            f"stopped {self.media_id}"
        )