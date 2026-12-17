# api/app.py
#
#   uvicorn api.app:app --host 127.0.0.1 --port 8080
#   (or:  uvicorn api.app:create_app --factory)
#
# Roles:  viewer  read pipeline status
#         worker  + start / stop pipelines, send "want segment N" hints
#         admin   + config, R2/Bifrost settings, API keys

import asyncio
import os
import re
from contextlib import asynccontextmanager
from pathlib import Path

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Request

from api.models import (
    CreateAPIKeyRequest,
    HintRequest,
    LoginRequest,
    StartPipelineRequest,
    UpdateBifrostRequest,
    UpdateR2Request,
)
from api.security import (
    AuthSettings,
    Authenticator,
    AuthError,
    LoginLimiter,
    Principal,
    redact,
    require,
)

START_TIMEOUT = 120          # seconds to wait for a magnet's metadata


def _default_config():
    from config.manager import ConfigManager

    master_key = os.getenv("MASTER_KEY")
    if not master_key:
        raise RuntimeError("MASTER_KEY is not set")

    cfg = ConfigManager(path="config.json.enc", master_key=master_key)
    cfg.load()
    return cfg


def _safe_subdir(root: Path, subdir):
    """A folder inside `root`, or ValueError. Clients never pick absolute paths."""
    root = root.resolve()

    if not subdir:
        return str(root)

    p = Path(subdir)

    if p.is_absolute() or ".." in p.parts or str(p).startswith("~"):
        raise ValueError("bad subdir")

    target = (root / p).resolve()          # also follows symlinks

    if target != root and root not in target.parents:
        raise ValueError("bad subdir")

    return str(target)


def _creation_view(key):
    """What the caller sees ONCE when a key is created: the secret, no hashes."""
    data = key.model_dump() if hasattr(key, "model_dump") else dict(key)
    return {k: v for k, v in data.items() if not re.search(r"hash|salt|digest", k, re.I)}


def audit(principal: Principal, action: str):
    print(f"[AUDIT] {principal.source}:{principal.subject} ({principal.role}) {action}")


def create_app(
    config=None,
    pipeline=None,
    authenticator=None,
    settings=None,
    download_root=None,
) -> FastAPI:
    """
    Everything injectable so it can be tested. In production just call
    create_app(): config comes from MASTER_KEY, the engine (torrent session,
    manager, pipeline) is created and torn down with the app.
    """
    load_dotenv()

    config = config if config is not None else _default_config()
    root = Path(download_root or os.getenv("DOWNLOAD_ROOT") or "./downloads")

    def key_is_active(key_id):
        # revoke on disable/delete without waiting for the token to expire
        getter = getattr(config, "get_api_key", None)
        if getter is None:
            return True
        key = getter(key_id)
        return bool(key) and getattr(key, "enabled", True)

    if authenticator is None:
        settings = settings or AuthSettings.from_env()
        authenticator = Authenticator(settings, key_is_active=key_is_active)

    limiter = LoginLimiter()
    own_engine = pipeline is None

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        engine = None

        if own_engine:
            from torrent.session import TorrentSession
            from torrent.manager import TorrentManager
            from pipeline.main import Pipeline

            session = TorrentSession()
            await session.start()
            app.state.pipeline = Pipeline(session, TorrentManager(session))
            engine = session
        else:
            app.state.pipeline = pipeline

        _bootstrap_admin()

        yield

        await app.state.pipeline.stop_all()

        if engine is not None:
            await app.state.pipeline.shutdown()
            await engine.stop()

    def _bootstrap_admin():
        """First run: no keys exist, so nobody could ever log in. Make one."""
        if not authenticator.local_enabled:
            return

        try:
            if config.list_api_keys():
                return
        except Exception:
            return

        key = config.create_api_key(key_id="admin", role="admin")
        secret = _creation_view(key).get("secret")

        print("=" * 64)
        print(" No API keys existed, so one was created:")
        print("   key_id : admin")
        print(f"   secret : {secret}")
        print(" This is shown ONCE. Log in at POST /auth/login, then create")
        print(" your own keys and disable this one.")
        print("=" * 64)

    app = FastAPI(title="Torrential", lifespan=lifespan)
    app.state.auth = authenticator

    # ------------------------------------------------------------------
    # auth
    # ------------------------------------------------------------------

    @app.post("/auth/login")
    async def login(body: LoginRequest, request: Request):

        if not authenticator.local_enabled:
            raise HTTPException(
                403, "local login is disabled; authenticate with your identity provider"
            )

        ip = request.client.host if request.client else "unknown"

        wait = limiter.retry_after(ip, body.key_id)
        if wait:
            raise HTTPException(
                429, "too many failed attempts", headers={"Retry-After": str(wait)}
            )

        # hashing is slow on purpose; don't stall the event loop
        key = await asyncio.to_thread(config.verify_api_key, body.key_id, body.secret)

        if not key:
            limiter.failed(ip, body.key_id)
            raise HTTPException(401, "Invalid credentials")

        limiter.succeeded(ip, body.key_id)

        token, expires = authenticator.issue_local_token(key.id, key.role)

        return {"access_token": token, "token_type": "bearer", "expires_in": expires}

    @app.get("/auth/me")
    async def me(principal: Principal = Depends(require("viewer"))):
        return {
            "subject": principal.subject,
            "role": principal.role,
            "source": principal.source,
        }

    @app.get("/health")
    async def health():
        return {"status": "healthy"}

    # ------------------------------------------------------------------
    # pipelines
    # ------------------------------------------------------------------

    @app.post("/pipelines", status_code=202)
    async def start_pipeline(
        body: StartPipelineRequest,
        principal: Principal = Depends(require("worker")),
    ):
        try:
            save_path = _safe_subdir(root, body.subdir)
        except ValueError:
            raise HTTPException(400, "subdir must be a relative folder inside the download root")

        audit(principal, f"start pipeline hls={body.hls} upload={body.upload}")

        try:
            media_id = await asyncio.wait_for(
                app.state.pipeline.start(
                    body.magnet,
                    hls=body.hls,
                    upload=body.upload,
                    video_id=body.video_id,
                    save_path=save_path,
                ),
                START_TIMEOUT,
            )
        except asyncio.TimeoutError:
            raise HTTPException(504, "timed out waiting for the torrent's metadata")
        except ValueError as e:
            raise HTTPException(400, str(e))

        return {"media_id": media_id}

    @app.get("/pipelines")
    async def list_pipelines(_: Principal = Depends(require("viewer"))):
        return await app.state.pipeline.list_active()

    @app.get("/pipelines/{media_id}")
    async def pipeline_status(
        media_id: str,
        principal: Principal = Depends(require("viewer")),
    ):
        status = await app.state.pipeline.status(media_id)

        if status is None:
            raise HTTPException(404, "no such pipeline")

        # magnet links from private trackers can carry a personal passkey
        if principal.role == "viewer":
            status = {k: v for k, v in status.items() if k != "magnet"}

        return status

    @app.delete("/pipelines/{media_id}")
    async def stop_pipeline(
        media_id: str,
        principal: Principal = Depends(require("worker")),
    ):
        audit(principal, f"stop pipeline {media_id}")

        if not await app.state.pipeline.stop(media_id):
            raise HTTPException(404, "no such pipeline")

        return {"success": True}

    @app.post("/pipelines/{media_id}/hint")
    async def hint(
        media_id: str,
        body: HintRequest,
        _: Principal = Depends(require("worker")),
    ):
        """
        "A viewer wants segment N" - for a Worker/CDN in front of R2, which
        the segment scheduler can't see. Same effect as a local seek.
        """
        if not app.state.pipeline.hint(media_id, body.segment):
            raise HTTPException(404, "no such HLS pipeline")

        return {"success": True}

    # ------------------------------------------------------------------
    # admin
    # ------------------------------------------------------------------

    admin = Depends(require("admin"))

    @app.get("/admin/config")
    async def get_config(_: Principal = admin):
        return redact(config.get_config())

    @app.get("/admin/config/r2")
    async def get_r2(_: Principal = admin):
        return redact(config.config.r2)

    @app.put("/admin/config/r2")
    async def update_r2(body: UpdateR2Request, principal: Principal = admin):
        audit(principal, "update r2 config")

        config.update_r2(
            account_id=body.account_id,
            access_key_id=body.access_key_id,
            secret_access_key=body.secret_access_key,
            bucket_name=body.bucket_name,
        )

        return {"success": True, "r2": redact(config.config.r2)}

    @app.get("/admin/config/bifrost")
    async def get_bifrost(_: Principal = admin):
        return redact(config.config.bifrost)

    @app.put("/admin/config/bifrost")
    async def update_bifrost(body: UpdateBifrostRequest, principal: Principal = admin):
        audit(principal, "update bifrost config")

        config.update_bifrost(body.url)

        return {"success": True, "bifrost": redact(config.config.bifrost)}

    @app.get("/admin/apikeys")
    async def list_apikeys(_: Principal = admin):
        return redact(config.list_api_keys())

    @app.post("/admin/apikeys", status_code=201)
    async def create_apikey(body: CreateAPIKeyRequest, principal: Principal = admin):
        audit(principal, f"create api key {body.key_id} role={body.role}")

        try:
            key = config.create_api_key(key_id=body.key_id, role=body.role)
        except ValueError as e:                # e.g. id already exists
            raise HTTPException(409, str(e))

        # the only time the secret is ever shown
        return _creation_view(key)

    def _guard_self(principal: Principal, key_id: str):
        if principal.source == "local" and principal.subject == key_id:
            raise HTTPException(400, "you can't change the key you are logged in with")

    @app.patch("/admin/apikeys/{key_id}/enable")
    async def enable_key(key_id: str, principal: Principal = admin):
        audit(principal, f"enable api key {key_id}")

        if not config.enable_api_key(key_id):
            raise HTTPException(404, "no such key")

        return {"success": True}

    @app.patch("/admin/apikeys/{key_id}/disable")
    async def disable_key(key_id: str, principal: Principal = admin):
        _guard_self(principal, key_id)
        audit(principal, f"disable api key {key_id}")

        if not config.disable_api_key(key_id):
            raise HTTPException(404, "no such key")

        return {"success": True}

    @app.delete("/admin/apikeys/{key_id}")
    async def delete_key(key_id: str, principal: Principal = admin):
        _guard_self(principal, key_id)
        audit(principal, f"delete api key {key_id}")

        config.delete_api_key(key_id)

        return {"success": True}

    return app


def __getattr__(name):
    # lets `uvicorn api.app:app` keep working while importing this module
    # stays free of side effects (tests import create_app)
    if name == "app":
        global app
        app = create_app()
        return app
    raise AttributeError(name)