# api/models.py

import re
from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator

Role = Literal["viewer", "worker", "admin"]

KEY_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")


class LoginRequest(
    BaseModel
):

    key_id: str = Field(max_length=256)

    secret: str = Field(max_length=1024)


class CreateAPIKeyRequest(
    BaseModel
):

    key_id: str

    role: Role = "worker"

    @field_validator("key_id")
    @classmethod
    def _key_id(cls, v):
        if not KEY_ID_RE.match(v):
            raise ValueError("key_id: 1-64 chars of letters, digits, _ . -")
        return v


class UpdateR2Request(
    BaseModel
):

    account_id: str

    access_key_id: str

    secret_access_key: str

    bucket_name: str


class UpdateBifrostRequest(
    BaseModel
):

    url: str

    @field_validator("url")
    @classmethod
    def _url(cls, v):
        if not re.match(r"^https?://", v):
            raise ValueError("url must start with http:// or https://")
        return v


class StartPipelineRequest(
    BaseModel
):

    magnet: str = Field(min_length=20, max_length=8192)

    hls: bool = True

    upload: bool = True

    video_id: Optional[int] = Field(default=None, ge=0)

    # a folder INSIDE the configured download root; never an absolute path
    subdir: Optional[str] = Field(default=None, max_length=200)

    @field_validator("magnet")
    @classmethod
    def _magnet(cls, v):
        if not v.startswith("magnet:?") or "xt=urn:btih:" not in v.lower():
            raise ValueError("not a magnet link")
        return v


class HintRequest(
    BaseModel
):

    segment: int = Field(ge=0)