"""
Login for everything a person or script does here: listing cases, reading scores, deciding.

One shared token, ANALYST_TOKEN, sent either way:
  * scripts: `Authorization: Bearer <token>`
  * a browser: it pops up its own login box; any user name, the token as the password

Without a token configured the API answers 503 rather than opening up: a deploy that
forgets the variable must not publish merchants' payments.

Browsers attach Basic credentials to EVERY request to this address, including one a hostile
page triggers. So a request that changes something must also come from our own page: if the
browser sends an Origin, it has to match the Host.

risk-scorer and investigator each keep a copy of this file, for the same reason they each
keep a Transakt client: sharing a library would tie their releases together.
"""

import base64
import binascii
import hmac
import os
from urllib.parse import urlparse

from starlette.responses import JSONResponse

SAFE_METHODS = ("GET", "HEAD", "OPTIONS")
HEADERS = [(b"x-frame-options", b"DENY"), (b"x-content-type-options", b"nosniff"),
           (b"referrer-policy", b"no-referrer"), (b"content-security-policy", b"frame-ancestors 'none'")]


def _presented(header):
    scheme, _, value = header.partition(" ")
    if scheme.lower() == "bearer":
        return value.strip()
    if scheme.lower() == "basic":
        try:
            return base64.b64decode(value, validate=True).decode().partition(":")[2]
        except (binascii.Error, UnicodeDecodeError):
            return ""
    return ""


class AnalystAuth:
    """Plain ASGI middleware. `open_paths` answer without a login."""

    def __init__(self, app, open_paths):
        self.app = app
        self.open_paths = set(open_paths)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_headers(message):
            if message["type"] == "http.response.start":
                message = {**message, "headers": [*message.get("headers", []), *HEADERS]}
            await send(message)

        if (scope["path"].rstrip("/") or "/") not in self.open_paths:
            refusal = self._refuse(scope)
            if refusal:
                await refusal(scope, receive, send_with_headers)
                return
        await self.app(scope, receive, send_with_headers)

    @staticmethod
    def _refuse(scope):
        token = os.environ.get("ANALYST_TOKEN")
        if not token:
            return JSONResponse({"detail": "ANALYST_TOKEN is not set; the API is closed"}, 503)
        headers = {k.decode("latin-1"): v.decode("latin-1") for k, v in scope["headers"]}
        if not hmac.compare_digest(_presented(headers.get("authorization", "")).encode(), token.encode()):
            return JSONResponse({"detail": "log in: any user name, ANALYST_TOKEN as the password"}, 401,
                                headers={"WWW-Authenticate": 'Basic realm="Sentinel"'})
        origin = headers.get("origin")
        if scope["method"] not in SAFE_METHODS and origin and urlparse(origin).netloc != headers.get("host"):
            return JSONResponse({"detail": "cross-site request refused"}, 403)
        return None
