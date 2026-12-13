# upload/backends/r2.py

import asyncio
import mimetypes
from pathlib import Path

import boto3


# Players and CDNs care about these. Safari checks the playlist's type, and
# the Worker/CDN uses Cache-Control to decide what it may keep.
CONTENT_TYPES = {
    ".m3u8": "application/vnd.apple.mpegurl",
    ".ts": "video/mp2t",
    ".m4s": "video/iso.segment",
    ".mp4": "video/mp4",
    ".mkv": "video/x-matroska",
    ".webm": "video/webm",
    ".vtt": "text/vtt",
    ".srt": "application/x-subrip",
}


def extra_args(path):
    suffix = Path(path).suffix.lower()

    content_type = (
        CONTENT_TYPES.get(suffix)
        or mimetypes.guess_type(str(path))[0]
        or "application/octet-stream"
    )

    args = {"ContentType": content_type}

    if suffix == ".m3u8":
        args["CacheControl"] = "no-cache"
    elif suffix in (".ts", ".m4s"):
        args["CacheControl"] = "public, max-age=86400"

    return args


class R2Uploader:

    def __init__(

        self,

        account_id,

        access_key_id,

        secret_access_key,

        bucket_name
    ):

        endpoint = (

            f"https://{account_id}"
            f".r2.cloudflarestorage.com"
        )

        self.bucket_name = bucket_name

        self.client = boto3.client(

            service_name="s3",

            endpoint_url=endpoint,

            aws_access_key_id=(
                access_key_id
            ),

            aws_secret_access_key=(
                secret_access_key
            ),

            region_name="auto"
        )


    async def upload_file(self, local_path, object_name=None):
        path = Path(local_path)
        if object_name is None:
            object_name = path.name

        # Run the blocking boto3 call in a thread so it doesn't block the event loop
        def _upload():
            self.client.upload_file(
                Filename=str(path),
                Bucket=self.bucket_name,
                Key=object_name,
                ExtraArgs=extra_args(path)
            )

        await asyncio.to_thread(_upload)

        return {
            "success": True,
            "bucket": self.bucket_name,
            "object": object_name
        }