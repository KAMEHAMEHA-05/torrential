# api/security.py
#
# Two ways in, ONE way through:
#
#   local   POST /auth/login with an API key id + secret -> short-lived HS256
#           token signed with JWT_SECRET. Self-hosters without an identity
#           provider use this (the qBittorrent-style option).
#   oidc    A token issued by Zitadel (or any OIDC provider), verified against
#           the provider's published keys (JWKS): signature, issuer, audience,
#           expiry. Roles come from a claim in the token.
#
# Either way the result is a Principal(subject, role), and every route asks for
# a minimum role:   viewer < worker < admin
#
# Which verifier handles a token is decided by the token's *header algorithm*
# (HS256 -> local, RS/ES/PS -> oidc), and each verifier only accepts its own
# algorithms. That is what stops the classic attack of signing a token with
# HS256 using the provider's public key as the secret.

import asyncio
import json
import os
import re
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

import jwt
from fastapi import HTTPException, Request
from jwt import PyJWKClient

ROLE_RANK = {"viewer": 1, "worker": 2, "admin": 3}

LOCAL_ISSUER = "torrential"
LOCAL_AUDIENCE = "torrential"
LOCAL_ALGS = ["HS256"]
OIDC_ALGS = ["RS256", "RS384", "RS512", "PS256", "ES256", "ES384"]

MIN_SECRET_LEN = 32

# Zitadel puts project roles in one of these claims (see AuthSettings docs)
ZITADEL_ROLE_CLAIM = re.compile(r"^urn:zitadel:iam:org:project(:[^:]+)?:roles$")


class AuthError(Exception):
    def __init__(self, detail, status=401):
        super().__init__(detail)
        self.detail = detail
        self.status = status


@dataclass(frozen=True)
class Principal:
    subject: str
    role: str
    source: str                    # "local" | "oidc"
    claims: dict = field(default_factory=dict, compare=False)


# ----------------------------------------------------------------------
# settings
# ----------------------------------------------------------------------

@dataclass
class AuthSettings:
    """
    Environment variables:

      JWT_SECRET         enables local keys; >= 32 chars (e.g. `openssl rand -hex 32`)
      OIDC_ISSUER        enables Zitadel/OIDC, e.g. https://auth.example.com
      OIDC_AUDIENCE      required with OIDC_ISSUER: the value that must be in the
                         token's `aud` (for Zitadel: your project id)
      OIDC_JWKS_URI      default: <issuer>/oauth/v2/keys (Zitadel's key endpoint)
      OIDC_ROLE_CLAIM    default: urn:zitadel:iam:org:project:roles
      OIDC_ROLE_MAP      JSON, provider role -> torrential role, e.g.
                         {"torrential_admin":"admin","torrential_worker":"worker"}
                         (names that already are viewer/worker/admin need no entry)
      AUTH_MODE          local | oidc | both  (force one off; default: what is configured)
      TOKEN_MINUTES      local token lifetime, default 20
    """
    jwt_secret: Optional[str] = None
    oidc_issuer: Optional[str] = None
    oidc_audience: Optional[str] = None
    oidc_jwks_uri: Optional[str] = None
    oidc_role_claim: str = "urn:zitadel:iam:org:project:roles"
    oidc_role_map: dict = field(default_factory=dict)
    token_minutes: int = 20

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        mode = (env.get("AUTH_MODE") or "both").lower()

        if mode not in ("local", "oidc", "both"):
            raise ValueError("AUTH_MODE must be local, oidc or both")

        raw_map = env.get("OIDC_ROLE_MAP") or "{}"
        try:
            role_map = json.loads(raw_map)
            assert isinstance(role_map, dict)
        except Exception:
            raise ValueError("OIDC_ROLE_MAP must be a JSON object")

        s = cls(
            jwt_secret=env.get("JWT_SECRET") if mode in ("local", "both") else None,
            oidc_issuer=env.get("OIDC_ISSUER") if mode in ("oidc", "both") else None,
            oidc_audience=env.get("OIDC_AUDIENCE"),
            oidc_jwks_uri=env.get("OIDC_JWKS_URI"),
            oidc_role_claim=env.get("OIDC_ROLE_CLAIM") or "urn:zitadel:iam:org:project:roles",
            oidc_role_map=role_map,
            token_minutes=int(env.get("TOKEN_MINUTES") or 20),
        )
        s.validate()
        return s

    def validate(self):
        if not self.jwt_secret and not self.oidc_issuer:
            raise ValueError(
                "no authentication configured: set JWT_SECRET (local keys) "
                "and/or OIDC_ISSUER (Zitadel)"
            )

        if self.jwt_secret and len(self.jwt_secret) < MIN_SECRET_LEN:
            raise ValueError(
                f"JWT_SECRET must be at least {MIN_SECRET_LEN} characters "
                "(try: openssl rand -hex 32)"
            )

        if self.oidc_issuer and not self.oidc_audience:
            raise ValueError(
                "OIDC_AUDIENCE is required with OIDC_ISSUER: without it any "
                "token your identity provider issued for ANY app would be accepted"
            )

    @property
    def local_enabled(self):
        return bool(self.jwt_secret)

    @property
    def oidc_enabled(self):
        return bool(self.oidc_issuer)

    @property
    def jwks_uri(self):
        return self.oidc_jwks_uri or f"{self.oidc_issuer.rstrip('/')}/oauth/v2/keys"


# ----------------------------------------------------------------------
# the authenticator
# ----------------------------------------------------------------------

class Authenticator:

    def __init__(
        self,
        settings: AuthSettings,
        key_is_active: Optional[Callable[[str], bool]] = None,
        jwk_client=None,
    ):
        settings.validate()
        self.settings = settings
        self.key_is_active = key_is_active

        self._jwk = jwk_client
        if settings.oidc_enabled and self._jwk is None:
            # caches the provider's keys and re-fetches when it sees a new `kid`
            self._jwk = PyJWKClient(settings.jwks_uri, cache_keys=True, lifespan=3600)

    # ---- local tokens ------------------------------------------------

    @property
    def local_enabled(self):
        return self.settings.local_enabled

    def issue_local_token(self, key_id, role):
        if not self.local_enabled:
            raise AuthError("local login is disabled", 403)

        now = datetime.now(timezone.utc)
        minutes = self.settings.token_minutes

        token = jwt.encode(
            {
                "iss": LOCAL_ISSUER,
                "aud": LOCAL_AUDIENCE,
                "sub": key_id,
                "role": role,
                "iat": now,
                "exp": now + timedelta(minutes=minutes),
            },
            self.settings.jwt_secret,
            algorithm="HS256",
        )
        return token, minutes * 60

    def _verify_local(self, token):
        if not self.local_enabled:
            raise AuthError("local tokens are not accepted here")

        try:
            claims = jwt.decode(
                token,
                self.settings.jwt_secret,
                algorithms=LOCAL_ALGS,
                audience=LOCAL_AUDIENCE,
                issuer=LOCAL_ISSUER,
                options={"require": ["exp", "iat", "sub", "role"]},
            )
        except jwt.InvalidTokenError:
            raise AuthError("invalid token")

        role = claims["role"]
        if role not in ROLE_RANK:
            raise AuthError("invalid token")

        # a disabled/deleted key stops working immediately, not at expiry
        if self.key_is_active and not self.key_is_active(claims["sub"]):
            raise AuthError("key disabled")

        return Principal(claims["sub"], role, "local", claims)

    # ---- OIDC tokens (Zitadel) ---------------------------------------

    async def _verify_oidc(self, token, alg):
        if not self.settings.oidc_enabled:
            raise AuthError("OIDC tokens are not accepted here")

        if alg not in OIDC_ALGS:
            raise AuthError("unsupported token algorithm")

        try:
            # blocking network call on a cache miss -> keep it off the loop
            signing_key = await asyncio.to_thread(
                self._jwk.get_signing_key_from_jwt, token
            )

            claims = jwt.decode(
                token,
                signing_key.key,
                algorithms=[alg],
                audience=self.settings.oidc_audience,
                issuer=self.settings.oidc_issuer.rstrip("/"),
                leeway=30,
                options={"require": ["exp", "sub", "iss", "aud"]},
            )

        except jwt.exceptions.PyJWKClientConnectionError:
            raise AuthError("identity provider unreachable", 503)

        except (jwt.InvalidTokenError, jwt.PyJWKClientError):
            raise AuthError("invalid token")

        role = self._map_role(claims)
        if role is None:
            raise AuthError(
                "token is valid but carries no torrential role "
                f"(looked in claim '{self.settings.oidc_role_claim}')",
                403,
            )

        return Principal(claims["sub"], role, "oidc", claims)

    def _map_role(self, claims):
        """Highest torrential role among the provider roles in the token."""

        raw = claims.get(self.settings.oidc_role_claim)

        if raw is None:                       # Zitadel's other claim spelling
            for name, value in claims.items():
                if ZITADEL_ROLE_CLAIM.match(name):
                    raw = value
                    break

        if isinstance(raw, dict):             # Zitadel: {"role": {"orgId": "domain"}}
            names = list(raw.keys())
        elif isinstance(raw, list):
            names = [str(x) for x in raw]
        elif isinstance(raw, str):
            names = [x for x in re.split(r"[,\s]+", raw) if x]
        else:
            names = []

        best = None
        for name in names:
            mapped = self.settings.oidc_role_map.get(name, name)
            if mapped in ROLE_RANK and (best is None or ROLE_RANK[mapped] > ROLE_RANK[best]):
                best = mapped

        return best

    # ---- entry point ---------------------------------------------------

    async def authenticate(self, token) -> Principal:
        try:
            alg = jwt.get_unverified_header(token).get("alg")
        except jwt.InvalidTokenError:
            raise AuthError("invalid token")

        if alg in LOCAL_ALGS:
            return self._verify_local(token)

        return await self._verify_oidc(token, alg)


# ----------------------------------------------------------------------
# login throttling (local keys only)
# ----------------------------------------------------------------------

class LoginLimiter:
    """
    Locks a (client address, key id) pair after repeated failures, and a
    client address that fails across many key ids. In memory: fine for one
    process. Behind a reverse proxy run uvicorn with --proxy-headers so the
    address is the real client's.
    """

    def __init__(self, max_failures=5, window=300.0, lockout=60.0, ip_max=30):
        self.max_failures = max_failures
        self.window = window
        self.lockout = lockout
        self.ip_max = ip_max
        self._fails = defaultdict(deque)
        self._locked_until = {}

    def _prune(self, key, now):
        q = self._fails[key]
        while q and now - q[0] > self.window:
            q.popleft()
        if not q:
            self._fails.pop(key, None)
        return q

    def retry_after(self, ip, key_id):
        now = time.monotonic()
        wait = max(
            self._locked_until.get((ip, key_id), 0) - now,
            self._locked_until.get((ip, None), 0) - now,
        )
        return int(wait) + 1 if wait > 0 else 0

    def failed(self, ip, key_id):
        now = time.monotonic()

        for key, limit in (((ip, key_id), self.max_failures), ((ip, None), self.ip_max)):
            q = self._prune(key, now)
            self._fails[key].append(now)
            if len(self._fails[key]) >= limit:
                self._locked_until[key] = now + self.lockout
                self._fails.pop(key, None)

    def succeeded(self, ip, key_id):
        self._fails.pop((ip, key_id), None)
        self._locked_until.pop((ip, key_id), None)


# ----------------------------------------------------------------------
# FastAPI dependencies
# ----------------------------------------------------------------------

def _bearer(request: Request):
    header = request.headers.get("authorization", "")
    scheme, _, token = header.partition(" ")

    if scheme.lower() != "bearer" or not token.strip():
        raise HTTPException(
            401, "Missing bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )

    return token.strip()


def require(min_role):
    """Route dependency: a valid token whose role is at least `min_role`."""

    if min_role not in ROLE_RANK:
        raise ValueError(f"unknown role {min_role!r}")

    async def dependency(request: Request) -> Principal:
        auth: Authenticator = request.app.state.auth

        try:
            principal = await auth.authenticate(_bearer(request))
        except AuthError as e:
            raise HTTPException(
                e.status, e.detail,
                headers={"WWW-Authenticate": "Bearer"} if e.status == 401 else None,
            )

        if ROLE_RANK[principal.role] < ROLE_RANK[min_role]:
            raise HTTPException(403, f"requires role '{min_role}'")

        request.state.principal = principal
        return principal

    return dependency


# ----------------------------------------------------------------------
# hiding secrets in responses
# ----------------------------------------------------------------------

_SECRETISH = re.compile(r"(secret|password|passwd|token|hash|salt|private)", re.I)


def redact(value):
    """Recursively replace anything that looks like a secret with '***'."""
    if isinstance(value, dict):
        return {
            k: ("***" if _SECRETISH.search(str(k)) and v not in (None, "") else redact(v))
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [redact(v) for v in value]
    if hasattr(value, "model_dump"):
        return redact(value.model_dump())
    return value