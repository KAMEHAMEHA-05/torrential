# upload/manager.py

from upload.session import (
    UploadSession
)


class UploadManager:

    def __init__(self):

        self.sessions = {}


    async def start(

        self,

        media_id
    ):

        if media_id in self.sessions:

            return

        session = UploadSession(
            media_id
        )

        # register BEFORE awaiting: two callers starting the same media_id at
        # once (HLS job + plain-files job) must end up sharing one session
        self.sessions[
            media_id
        ] = session

        await session.start()


    async def upload_file(

        self,

        media_id,

        local_path,

        remote_name
    ):
        """Upload any file to <media_id>/<remote_name> (starts the session if needed)."""

        await self.start(
            media_id
        )

        return await self.sessions[
            media_id
        ].upload_file(
            local_path,
            remote_name
        )


    def stats(

        self,

        media_id
    ):

        session = self.sessions.get(
            media_id
        )

        return session.stats() if session else None


    async def stop(

        self,

        media_id,

        drain=False,

        timeout=1800
    ):
        """drain=True waits for every queued upload to finish first."""

        session = self.sessions.get(
            media_id
        )

        if not session:
            return

        await session.stop(
            drain=drain,
            timeout=timeout
        )

        del self.sessions[
            media_id
        ]