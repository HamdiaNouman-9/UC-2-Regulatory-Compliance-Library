"""CHG-033: calls to the library API must come through the suite gateway.

The gateway checks the sign-in, the route's permission and the rate limit, then
forwards the call with the person's identity in headers. Nothing in this API
knew whether a call had been through those checks: anything that reached the
port was served. This module adds the one check that proves it: the gateway
adds ``Authorization: Bearer <gateway key>`` to every forwarded call, and the
API refuses a call that does not carry a known key.

The key is a shared secret between the gateway and this API. It lives in the
gateway's secrets file and in this API's ``.env`` (``GATEWAY_KEY``), never in
a browser or a front end. A second value, ``GATEWAY_KEY_PREVIOUS``, lets a key
be rotated with no downtime: set the new key here as GATEWAY_KEY and the old
one as GATEWAY_KEY_PREVIOUS, restart, change the gateway, then drop the old
one. With neither set the check is OFF and a warning is logged at start-up,
so the API can be released before the gateway carries the key.

``/health`` stays open: it returns no data, and host monitoring probes it
without a key. The suite starts this API with uvicorn's ``--root-path
/crawlerapi``, under which the request path arrives as ``/crawlerapi/health``,
so the open-path check compares the path with the root path removed (the
gateway owner's security test found ``/health`` refused under that option).
Everything else, including the review router and ``/metrics``,
is behind the check. A refused call is answered 401 with the usual
``{"detail": ...}`` body and logged (method, path, caller address; never the
key presented), and does not reach the per-route metrics.

The header and scheme are the ones UC-15 already requires, so the gateway
adds the same one line for this API that it adds for UC-15.
"""
import hmac
import logging
import os
from typing import Iterable, Mapping, Optional, Tuple

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

log = logging.getLogger(__name__)

KEY_VARS = ("GATEWAY_KEY", "GATEWAY_KEY_PREVIOUS")
OPEN_PATHS = frozenset({"/health"})
SCHEME = "bearer "
REFUSAL = "calls must come through the suite gateway (Authorization: Bearer <gateway key>)"


def keys_from_env(environ: Optional[Mapping[str, str]] = None) -> Tuple[str, ...]:
    """The configured keys in order (current, previous), blanks dropped. Empty means the check is off."""
    env = os.environ if environ is None else environ
    return tuple(v for v in ((env.get(name) or "").strip() for name in KEY_VARS) if v)


def presented_key(authorization: Optional[str]) -> str:
    """The key in an Authorization header, or '' when there is none or the scheme is not Bearer."""
    if not authorization:
        return ""
    if authorization[: len(SCHEME)].lower() != SCHEME:
        return ""
    return authorization[len(SCHEME):].strip()


def accepted(presented: str, keys: Iterable[str]) -> bool:
    """True when the presented key equals one of the configured keys (constant-time compare)."""
    if not presented:
        return False
    shown = presented.encode("utf-8")
    return any(hmac.compare_digest(shown, k.encode("utf-8")) for k in keys)


def app_path(request: Request) -> str:
    """The request path as the routes see it: the root path (uvicorn ``--root-path``) removed when present."""
    path = request.url.path
    root = request.scope.get("root_path") or ""
    if root and path.startswith(root):
        path = path[len(root):] or "/"
    return path


def install(app: FastAPI, keys: Optional[Iterable[str]] = None) -> Tuple[str, ...]:
    """Adds the check to ``app``. Keys come from the environment unless given; the active set is kept on
    ``app.state.gateway_keys`` so it can be read (or changed in a test) after installation."""
    active = keys_from_env() if keys is None else tuple(k for k in keys if k)
    app.state.gateway_keys = active
    if active:
        log.info("CHG-033 gateway key check ON (%d key%s)", len(active), "" if len(active) == 1 else "s")
    else:
        log.warning("GATEWAY_KEY is not set: the gateway key check is OFF and any caller that reaches "
                    "this port is served (CHG-033). Set it once the gateway carries the key.")

    @app.middleware("http")
    async def _gateway_key(request: Request, call_next):
        wanted = request.app.state.gateway_keys
        if wanted and app_path(request) not in OPEN_PATHS:
            if not accepted(presented_key(request.headers.get("authorization")), wanted):
                client = request.client.host if request.client else "?"
                log.warning("refused %s %s from %s: no valid gateway key", request.method, request.url.path, client)
                return JSONResponse({"detail": REFUSAL}, status_code=401, headers={"WWW-Authenticate": "Bearer"})
        return await call_next(request)

    return active
