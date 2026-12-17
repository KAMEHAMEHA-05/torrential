"""
API + auth tests. No Zitadel, torrent engine or config file needed:
 * a fake ConfigManager and a fake Pipeline are injected,
 * "Zitadel" is a real RSA keypair, served over a real JWKS HTTP endpoint.

    python tests/test_api.py      (needs fastapi, pyjwt, cryptography, httpx)
"""

import base64
import hashlib
import hmac
import http.server
import json
import os
import secrets as pysecrets
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient
from pydantic import BaseModel

from api.app import create_app
from api.security import AuthSettings, Authenticator

ISSUER = "https://auth.test"
AUDIENCE = "proj123"
LOCAL_SECRET = "s" * 48


# ----------------------------------------------------------------------
# fakes
# ----------------------------------------------------------------------

class FKey(BaseModel):
    id: str
    role: str
    enabled: bool = True
    secret_hash: str = ""


class Created(FKey):
    secret: str = ""


class R2(BaseModel):
    account_id: str = "acct"
    access_key_id: str = "AKIA123"
    secret_access_key: str = "SUPER-SECRET-R2"
    bucket_name: str = "bucket"


class Bifrost(BaseModel):
    url: str = "http://bifrost:9000"


def h(secret):
    return hashlib.sha256(secret.encode()).hexdigest()


class FakeConfig:
    def __init__(self):
        self.keys = {}
        self.config = SimpleNamespace(r2=R2(), bifrost=Bifrost())

    def list_api_keys(self):
        return list(self.keys.values())

    def create_api_key(self, key_id, role):
        if key_id in self.keys:
            raise ValueError("key exists")
        secret = pysecrets.token_urlsafe(24)
        self.keys[key_id] = FKey(id=key_id, role=role, secret_hash=h(secret))
        return Created(id=key_id, role=role, secret=secret, secret_hash=h(secret))

    def get_api_key(self, key_id):
        return self.keys.get(key_id)

    def verify_api_key(self, key_id, secret):
        k = self.keys.get(key_id)
        if k and k.enabled and hmac.compare_digest(k.secret_hash, h(secret)):
            return k
        return None

    def enable_api_key(self, key_id):
        if key_id in self.keys:
            self.keys[key_id].enabled = True
            return True
        return False

    def disable_api_key(self, key_id):
        if key_id in self.keys:
            self.keys[key_id].enabled = False
            return True
        return False

    def delete_api_key(self, key_id):
        self.keys.pop(key_id, None)

    def get_config(self):
        return {
            "r2": self.config.r2.model_dump(),
            "bifrost": self.config.bifrost.model_dump(),
            "api_keys": [k.model_dump() for k in self.keys.values()],
        }

    def update_r2(self, **kw):
        self.config.r2 = R2(**kw)

    def update_bifrost(self, url):
        self.config.bifrost = Bifrost(url=url)


class FakePipeline:
    def __init__(self):
        self.started, self.hints, self.stopped = [], [], []
        self.pipes = {"abc": {"media_id": "abc", "status": "running",
                              "magnet": "magnet:?xt=urn:btih:ff&passkey=SECRET"}}

    async def start(self, magnet, **kw):
        if kw["video_id"] == 99:
            raise ValueError("video_id 99 is not a video file in this torrent")
        self.started.append((magnet, kw))
        return "newid"

    async def stop(self, media_id):
        self.stopped.append(media_id)
        return self.pipes.pop(media_id, None) is not None

    async def stop_all(self):
        pass

    async def status(self, media_id):
        return self.pipes.get(media_id)

    async def list_active(self):
        return {k: {"status": v["status"]} for k, v in self.pipes.items()}

    def hint(self, media_id, n):
        if media_id not in self.pipes:
            return False
        self.hints.append((media_id, n))
        return True


# ----------------------------------------------------------------------
# a fake Zitadel: RSA key + JWKS served over real HTTP
# ----------------------------------------------------------------------

KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
OTHER_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
PUB_PEM = KEY.public_key().public_bytes(
    serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)

JWK = jwt.algorithms.RSAAlgorithm.to_jwk(KEY.public_key(), as_dict=True)
JWK.update({"kid": "k1", "use": "sig", "alg": "RS256"})


class JWKSHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({"keys": [JWK]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


jwks_server = http.server.HTTPServer(("127.0.0.1", 0), JWKSHandler)
threading.Thread(target=jwks_server.serve_forever, daemon=True).start()
JWKS_URI = f"http://127.0.0.1:{jwks_server.server_port}/oauth/v2/keys"


def zitadel_token(roles=None, key=KEY, kid="k1", **over):
    now = int(time.time())
    claims = {
        "iss": ISSUER, "aud": [AUDIENCE, "other-app"], "sub": "machine-user-1",
        "iat": now, "exp": now + 600,
    }
    if roles is not None:
        claims["urn:zitadel:iam:org:project:roles"] = roles
    claims.update(over)
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": kid})


ROLE_MAP = {"torrential_worker": "worker", "torrential_admin": "admin",
            "torrential_viewer": "viewer"}


def settings(local=True, oidc=True):
    return AuthSettings(
        jwt_secret=LOCAL_SECRET if local else None,
        oidc_issuer=ISSUER if oidc else None,
        oidc_audience=AUDIENCE if oidc else None,
        oidc_jwks_uri=JWKS_URI,
        oidc_role_map=ROLE_MAP,
    )


def build(local=True, oidc=True, root=None):
    cfg, pipe = FakeConfig(), FakePipeline()
    app = create_app(config=cfg, pipeline=pipe, settings=settings(local, oidc),
                     download_root=root or tempfile.mkdtemp(prefix="dl_"))
    return app, cfg, pipe


def bearer(t):
    return {"Authorization": f"Bearer {t}"}


passed = 0


def check(name, cond, extra=""):
    global passed
    assert cond, f"FAIL  {name} {extra}"
    passed += 1
    print(f"PASS  {name}")


# ----------------------------------------------------------------------

def test_startup_validation():
    for env, why in [
        ({}, "no auth configured"),
        ({"JWT_SECRET": "short"}, "weak secret"),
        ({"OIDC_ISSUER": ISSUER}, "OIDC without audience"),
        ({"JWT_SECRET": LOCAL_SECRET, "AUTH_MODE": "banana"}, "bad AUTH_MODE"),
    ]:
        try:
            AuthSettings.from_env(env)
        except ValueError:
            continue
        raise AssertionError(f"startup should reject: {why}")
    ok = AuthSettings.from_env({"JWT_SECRET": LOCAL_SECRET})
    assert ok.local_enabled and not ok.oidc_enabled
    check("startup refuses missing/weak secret and OIDC without audience", True)


def test_local_flow():
    app, cfg, pipe = build(oidc=False)
    with TestClient(app) as c:
        # bootstrap created the admin key (nobody could log in otherwise)
        check("first run bootstraps an admin key", "admin" in cfg.keys)
        admin_secret = None
        # recreate a known admin to log in (the bootstrap secret was only printed)
        cfg.keys.pop("admin")
        admin_secret = cfg.create_api_key("admin", "admin").secret

        r = c.post("/auth/login", json={"key_id": "admin", "secret": "wrong"})
        check("bad secret -> 401", r.status_code == 401)
        r = c.post("/auth/login", json={"key_id": "nobody", "secret": "x"})
        check("unknown key -> 401 (same answer)", r.status_code == 401)

        r = c.post("/auth/login", json={"key_id": "admin", "secret": admin_secret})
        assert r.status_code == 200, r.text
        admin = bearer(r.json()["access_token"])
        check("login works, token expires_in=1200", r.json()["expires_in"] == 1200)

        r = c.get("/auth/me", headers=admin)
        check("/auth/me", r.json() == {"subject": "admin", "role": "admin", "source": "local"})

        # --- roles ---
        w = cfg.create_api_key("w1", "worker").secret
        v = cfg.create_api_key("v1", "viewer").secret
        wt = bearer(c.post("/auth/login", json={"key_id": "w1", "secret": w}).json()["access_token"])
        vt = bearer(c.post("/auth/login", json={"key_id": "v1", "secret": v}).json()["access_token"])

        check("no token -> 401", c.get("/pipelines").status_code == 401)
        check("garbage token -> 401", c.get("/pipelines", headers=bearer("nope")).status_code == 401)
        check("'bearer' scheme is case-insensitive",
              c.get("/pipelines", headers={"Authorization": f"bearer {vt['Authorization'][7:]}"}).status_code == 200)

        check("viewer can read pipelines", c.get("/pipelines", headers=vt).status_code == 200)
        r = c.post("/pipelines", headers=vt, json={"magnet": "magnet:?xt=urn:btih:" + "a" * 40})
        check("viewer cannot start a pipeline (403)", r.status_code == 403)
        check("worker CANNOT read admin config (403)", c.get("/admin/config", headers=wt).status_code == 403)
        check("worker CANNOT read r2 secrets (403)", c.get("/admin/config/r2", headers=wt).status_code == 403)
        check("worker CANNOT create api keys (403)",
              c.post("/admin/apikeys", headers=wt, json={"key_id": "evil", "role": "admin"}).status_code == 403)
        check("no key was created by that attempt", "evil" not in cfg.keys)
        check("admin can read config", c.get("/admin/config", headers=admin).status_code == 200)

        # --- secrets never leave ---
        body = c.get("/admin/config", headers=admin).json()
        check("config response hides the R2 secret", body["r2"]["secret_access_key"] == "***"
              and "SUPER-SECRET-R2" not in json.dumps(body))
        check("config response hides key hashes",
              all(k["secret_hash"] == "***" for k in body["api_keys"]))
        r = c.get("/admin/config/r2", headers=admin)
        check("r2 endpoint hides the secret, keeps non-secrets",
              r.json()["secret_access_key"] == "***" and r.json()["access_key_id"] == "AKIA123")
        r = c.put("/admin/config/r2", headers=admin, json={
            "account_id": "a", "access_key_id": "k", "secret_access_key": "NEW", "bucket_name": "b"})
        check("updating r2 works and response is redacted",
              r.status_code == 200 and "NEW" not in r.text and cfg.config.r2.secret_access_key == "NEW")

        r = c.post("/admin/apikeys", headers=admin, json={"key_id": "made", "role": "worker"})
        check("creating a key returns its secret ONCE", r.status_code == 201 and r.json().get("secret"))
        check("...but never the hash", "secret_hash" not in r.json())
        lst = c.get("/admin/apikeys", headers=admin).text
        check("listing keys shows no secrets", r.json()["secret"] not in lst and h(r.json()["secret"]) not in lst)
        check("duplicate key id -> 409",
              c.post("/admin/apikeys", headers=admin, json={"key_id": "made", "role": "worker"}).status_code == 409)
        check("invalid role rejected",
              c.post("/admin/apikeys", headers=admin, json={"key_id": "x", "role": "root"}).status_code == 422)
        check("invalid key id rejected",
              c.post("/admin/apikeys", headers=admin, json={"key_id": "../x", "role": "viewer"}).status_code == 422)

        # --- revocation is immediate ---
        check("worker token works", c.get("/pipelines", headers=wt).status_code == 200)
        assert c.patch("/admin/apikeys/w1/disable", headers=admin).status_code == 200
        check("disabling a key kills its EXISTING token at once",
              c.get("/pipelines", headers=wt).status_code == 401)
        check("a disabled key can't log in again",
              c.post("/auth/login", json={"key_id": "w1", "secret": w}).status_code == 401)
        c.patch("/admin/apikeys/w1/enable", headers=admin)
        check("re-enabling restores access", c.get("/pipelines", headers=wt).status_code == 200)

        check("admin can't disable the key it's using",
              c.patch("/admin/apikeys/admin/disable", headers=admin).status_code == 400)
        check("admin can't delete the key it's using",
              c.delete("/admin/apikeys/admin", headers=admin).status_code == 400)
        check("unknown key -> 404", c.patch("/admin/apikeys/ghost/disable", headers=admin).status_code == 404)

        # --- brute force ---
        for _ in range(5):
            c.post("/auth/login", json={"key_id": "v1", "secret": "guess"})
        r = c.post("/auth/login", json={"key_id": "v1", "secret": v})
        check("5 bad logins lock the key: even the RIGHT secret gets 429 + Retry-After",
              r.status_code == 429 and int(r.headers["Retry-After"]) > 0)
        check("...other keys are unaffected",
              c.post("/auth/login", json={"key_id": "admin", "secret": admin_secret}).status_code == 200)


def test_token_attacks():
    app, cfg, pipe = build()
    with TestClient(app) as c:
        secret = cfg.create_api_key("adm", "admin").secret

        def expect401(name, token):
            r = c.get("/admin/config", headers=bearer(token))
            check(name, r.status_code == 401, f"got {r.status_code}")

        now = int(time.time())
        base = {"iss": "torrential", "aud": "torrential", "sub": "adm", "role": "admin",
                "iat": now, "exp": now + 600}

        expect401("expired local token rejected",
                  jwt.encode({**base, "exp": now - 10}, LOCAL_SECRET, algorithm="HS256"))
        expect401("local token signed with the wrong secret rejected",
                  jwt.encode(base, "x" * 48, algorithm="HS256"))
        expect401("local token with wrong audience rejected",
                  jwt.encode({**base, "aud": "someone-else"}, LOCAL_SECRET, algorithm="HS256"))
        expect401("local token with wrong issuer rejected",
                  jwt.encode({**base, "iss": "evil"}, LOCAL_SECRET, algorithm="HS256"))
        expect401("local token with an unknown role rejected",
                  jwt.encode({**base, "role": "root"}, LOCAL_SECRET, algorithm="HS256"))
        expect401("local token missing 'role' rejected",
                  jwt.encode({k: v for k, v in base.items() if k != "role"}, LOCAL_SECRET, algorithm="HS256"))
        expect401("alg=none token rejected", jwt.encode(base, None, algorithm="none"))

        # alg confusion: HS256 token "signed" with the provider's PUBLIC key
        def b64(d):
            return base64.urlsafe_b64encode(json.dumps(d).encode()).rstrip(b"=").decode()
        signing_input = f"{b64({'alg': 'HS256', 'typ': 'JWT'})}.{b64(base)}"
        sig = hmac.new(PUB_PEM, signing_input.encode(), hashlib.sha256).digest()
        forged = signing_input + "." + base64.urlsafe_b64encode(sig).rstrip(b"=").decode()
        expect401("alg-confusion forgery (HS256 signed with the RSA public key) rejected", forged)

        # the right way works
        ok = c.post("/auth/login", json={"key_id": "adm", "secret": secret}).json()["access_token"]
        check("control: a genuine token is accepted", c.get("/admin/config", headers=bearer(ok)).status_code == 200)


def test_oidc_zitadel():
    app, cfg, pipe = build()
    with TestClient(app) as c:

        def get(token, path="/auth/me"):
            return c.get(path, headers=bearer(token))

        r = get(zitadel_token({"torrential_worker": {"123": "org.example.com"}}))
        check("Zitadel token (dict roles claim) -> worker",
              r.status_code == 200 and r.json() == {"subject": "machine-user-1", "role": "worker", "source": "oidc"})

        r = get(zitadel_token({"torrential_viewer": {"1": "o"}, "torrential_admin": {"1": "o"}}))
        check("highest of several roles wins", r.json()["role"] == "admin")

        r = get(zitadel_token({"worker": {"1": "o"}}))
        check("role names that already match need no mapping", r.json()["role"] == "worker")

        t = zitadel_token(roles=None, **{"urn:zitadel:iam:org:project:999:roles": {"torrential_worker": {"1": "o"}}})
        check("project-specific role claim spelling is found too", get(t).json()["role"] == "worker")

        check("valid token with NO torrential role -> 403",
              get(zitadel_token({"some_other_role": {"1": "o"}})).status_code == 403)
        check("valid token with no roles claim at all -> 403", get(zitadel_token(None)).status_code == 403)

        check("OIDC worker can start pipelines", c.post(
            "/pipelines", headers=bearer(zitadel_token({"torrential_worker": {"1": "o"}})),
            json={"magnet": "magnet:?xt=urn:btih:" + "b" * 40}).status_code == 202)
        check("OIDC worker can't touch admin routes", c.get(
            "/admin/config", headers=bearer(zitadel_token({"torrential_worker": {"1": "o"}}))).status_code == 403)
        check("OIDC admin can", c.get(
            "/admin/config", headers=bearer(zitadel_token({"torrential_admin": {"1": "o"}}))).status_code == 200)

        roles = {"torrential_admin": {"1": "o"}}
        now = int(time.time())
        check("wrong audience rejected", get(zitadel_token(roles, aud="another-project")).status_code == 401)
        check("audience matched inside a LIST works", get(zitadel_token(roles, aud=["x", AUDIENCE])).status_code == 200)
        check("wrong issuer rejected", get(zitadel_token(roles, iss="https://evil.test")).status_code == 401)
        check("expired token rejected", get(zitadel_token(roles, exp=now - 300)).status_code == 401)
        check("token signed by a different RSA key rejected",
              get(zitadel_token(roles, key=OTHER_KEY)).status_code == 401)
        check("unknown key id rejected", get(zitadel_token(roles, kid="nope")).status_code == 401)
        check("missing 'sub' rejected", get(jwt.encode(
            {"iss": ISSUER, "aud": AUDIENCE, "exp": now + 60,
             "urn:zitadel:iam:org:project:roles": {"torrential_admin": {}}},
            KEY, algorithm="RS256", headers={"kid": "k1"})).status_code == 401)

    # identity provider down -> 503, not a bogus 401
    dead = Authenticator(AuthSettings(
        oidc_issuer=ISSUER, oidc_audience=AUDIENCE,
        oidc_jwks_uri="http://127.0.0.1:1/keys", oidc_role_map=ROLE_MAP))
    cfg, pipe = FakeConfig(), FakePipeline()
    app = create_app(config=cfg, pipeline=pipe, authenticator=dead, download_root=tempfile.mkdtemp())
    with TestClient(app) as c:
        r = c.get("/auth/me", headers=bearer(zitadel_token({"torrential_admin": {}})))
        check("identity provider unreachable -> 503", r.status_code == 503)


def test_mode_isolation():
    app, cfg, pipe = build(local=True, oidc=False)
    with TestClient(app) as c:
        r = c.get("/auth/me", headers=bearer(zitadel_token({"torrential_admin": {}})))
        check("local-only mode: a Zitadel token is NOT accepted", r.status_code == 401)

    app, cfg, pipe = build(local=False, oidc=True)
    with TestClient(app) as c:
        r = c.post("/auth/login", json={"key_id": "admin", "secret": "x"})
        check("OIDC-only mode: local login is disabled (403)", r.status_code == 403)
        check("OIDC-only mode: no bootstrap key is created", not cfg.keys)
        now = int(time.time())
        local_tok = jwt.encode({"iss": "torrential", "aud": "torrential", "sub": "a", "role": "admin",
                                "iat": now, "exp": now + 600}, LOCAL_SECRET, algorithm="HS256")
        check("OIDC-only mode: even a correctly signed local token is refused",
              c.get("/auth/me", headers=bearer(local_tok)).status_code == 401)


def test_pipelines():
    root = tempfile.mkdtemp(prefix="dlroot_")
    outside = tempfile.mkdtemp(prefix="outside_")
    os.symlink(outside, os.path.join(root, "escape"))

    app, cfg, pipe = build(root=root)
    with TestClient(app) as c:
        wk = bearer(zitadel_token({"torrential_worker": {"1": "o"}}))
        vw = bearer(zitadel_token({"torrential_viewer": {"1": "o"}}))
        magnet = "magnet:?xt=urn:btih:" + "c" * 40

        r = c.post("/pipelines", headers=wk, json={"magnet": magnet, "hls": False, "upload": False,
                                                    "video_id": 2, "subdir": "movies/2026"})
        m, kw = pipe.started[-1]
        check("start pipeline -> 202 + media_id", r.status_code == 202 and r.json() == {"media_id": "newid"})
        check("options are passed through", (kw["hls"], kw["upload"], kw["video_id"]) == (False, False, 2))
        check("save_path is inside the download root",
              os.path.realpath(kw["save_path"]).startswith(os.path.realpath(root)))

        for bad in ["../../etc", "/etc", "~/x", "a/../../b", "escape/x"]:
            r = c.post("/pipelines", headers=wk, json={"magnet": magnet, "subdir": bad})
            check(f"subdir {bad!r} rejected", r.status_code == 400)
        n = len(pipe.started)
        check("nothing started for the rejected ones", n == 1)

        for bad in ["http://evil/x", "magnet:?dn=no-hash", "", "x" * 30]:
            r = c.post("/pipelines", headers=wk, json={"magnet": bad})
            check(f"bad magnet {bad[:20]!r} rejected", r.status_code == 422)

        check("engine ValueError -> 400 with its message",
              c.post("/pipelines", headers=wk, json={"magnet": magnet, "video_id": 99}).status_code == 400)

        check("viewer sees status without the magnet (passkeys!)",
              "magnet" not in c.get("/pipelines/abc", headers=vw).json())
        check("worker sees the magnet", "magnet" in c.get("/pipelines/abc", headers=wk).json())
        check("unknown pipeline -> 404", c.get("/pipelines/zzz", headers=vw).status_code == 404)

        check("hint relays 'want segment N'",
              c.post("/pipelines/abc/hint", headers=wk, json={"segment": 412}).status_code == 200
              and pipe.hints == [("abc", 412)])
        check("hint for unknown pipeline -> 404",
              c.post("/pipelines/zzz/hint", headers=wk, json={"segment": 1}).status_code == 404)
        check("negative segment rejected",
              c.post("/pipelines/abc/hint", headers=wk, json={"segment": -1}).status_code == 422)
        check("viewer can't hint", c.post("/pipelines/abc/hint", headers=vw, json={"segment": 1}).status_code == 403)

        check("viewer can't stop", c.delete("/pipelines/abc", headers=vw).status_code == 403)
        check("worker can stop", c.delete("/pipelines/abc", headers=wk).status_code == 200)
        check("stopping twice -> 404", c.delete("/pipelines/abc", headers=wk).status_code == 404)

        check("/health needs no auth", c.get("/health").json() == {"status": "healthy"})


if __name__ == "__main__":
    test_startup_validation()
    test_local_flow()
    test_token_attacks()
    test_oidc_zitadel()
    test_mode_isolation()
    test_pipelines()
    print(f"\nALL {passed} API CHECKS PASSED")