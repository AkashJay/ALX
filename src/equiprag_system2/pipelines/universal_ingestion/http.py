"""Bounded HTTP transport with explicit auth and no implicit cross-host redirects."""

import base64
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from email.utils import parsedate_to_datetime

from equiprag_system2.pipelines.universal_ingestion.config import Auth, Limits, https_url


class IngestionError(Exception):
    """Only scrubbed categories cross the notebook boundary."""


@dataclass
class Reply:
    status: int
    headers: dict
    body: bytes

    def json(self):
        try:
            return json.loads(self.body)
        except (ValueError, UnicodeError):
            raise IngestionError("INVALID_JSON_RESPONSE") from None


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Transport:
    def __call__(self, method, url, headers, body, limits):
        try:
            request = urllib.request.Request(url, data=body, headers=headers, method=method)
            opener = urllib.request.build_opener(NoRedirect())
            try:
                response = opener.open(request, timeout=limits.timeout_seconds)
            except urllib.error.HTTPError as error:
                response = error
            with response:
                data = response.read(limits.max_response_bytes + 1)
                if len(data) > limits.max_response_bytes:
                    raise IngestionError("RESPONSE_TOO_LARGE")
                return Reply(
                    response.code, {k.lower(): v for k, v in response.headers.items()}, data
                )
        except IngestionError:
            raise
        except Exception:
            raise IngestionError("HTTP_NETWORK_ERROR") from None


def same_origin(first: str, second: str) -> None:
    a, b = urllib.parse.urlsplit(https_url(first)), urllib.parse.urlsplit(https_url(second))
    if (a.hostname, a.port or 443) != (b.hostname, b.port or 443):
        raise IngestionError("CROSS_ORIGIN_CONTINUATION")


class HTTP:
    def __init__(
        self, limits: Limits, auth: Auth, resolve_secret, transport=None, sleep=time.sleep
    ):
        self.limits, self.auth, self.resolve = limits, auth, resolve_secret
        self.transport, self.sleep = transport or Transport(), sleep
        self.token, self.expires, self.last_request = None, 0.0, 0.0

    def raw(self, method, url, headers=None, body=None) -> Reply:
        https_url(url)
        for attempt in range(self.limits.retries + 1):
            pause = 1 / self.limits.requests_per_second - (time.monotonic() - self.last_request)
            if pause > 0:
                self.sleep(pause)
            self.last_request = time.monotonic()
            try:
                reply = self.transport(method, url, headers or {}, body, self.limits)
            except IngestionError as error:
                if str(error) != "HTTP_NETWORK_ERROR" or attempt == self.limits.retries:
                    raise
                reply = Reply(503, {}, b"")
            if reply.status not in (429, 500, 502, 503, 504):
                return reply
            if attempt == self.limits.retries:
                raise IngestionError("HTTP_RETRY_EXHAUSTED")
            after = reply.headers.get("retry-after")
            try:
                delay = max(0.0, float(after)) if after else 2**attempt
            except ValueError:
                try:
                    delay = max(0.0, parsedate_to_datetime(after).timestamp() - time.time())
                except (ValueError, TypeError):
                    delay = 2**attempt
            if delay > self.limits.max_retry_delay_seconds:
                raise IngestionError("SOURCE_RETRY_LATER")
            self.sleep(delay)
        raise IngestionError("HTTP_RETRY_EXHAUSTED")

    def request(self, method, url, *, params=None, headers=None, body=None) -> Reply:
        params, headers = dict(params or {}), dict(headers or {})
        auth = self.auth
        try:
            secret = self.resolve(auth.secret) if auth.secret else None
        except Exception:
            raise IngestionError("SECRET_UNAVAILABLE") from None
        if auth.mode != "none" and (not isinstance(secret, str) or not secret):
            raise IngestionError("SECRET_UNAVAILABLE")
        if auth.mode == "bearer":
            headers["Authorization"] = "Bearer " + str(secret)
        elif auth.mode == "basic":
            headers["Authorization"] = (
                "Basic "
                + base64.b64encode((str(auth.username) + ":" + str(secret)).encode()).decode()
            )
        elif auth.mode == "api_key":
            (headers if auth.placement == "header" else params)[auth.key_name] = secret
        elif auth.mode == "oauth_client":
            if not self.token or time.time() >= self.expires:
                data = urllib.parse.urlencode(
                    {
                        "grant_type": "client_credentials",
                        "client_id": auth.client_id,
                        "client_secret": secret,
                        "scope": auth.scope,
                    }
                ).encode()
                response = self.raw(
                    "POST",
                    auth.token_url,
                    {"Content-Type": "application/x-www-form-urlencoded"},
                    data,
                )
                if response.status != 200:
                    raise IngestionError("AUTHENTICATION_FAILED")
                value = response.json()
                self.token = value.get("access_token")
                if not isinstance(self.token, str) or not self.token:
                    raise IngestionError("AUTHENTICATION_FAILED")
                self.expires = time.time() + max(1, float(value.get("expires_in", 300)) - 30)
            headers["Authorization"] = "Bearer " + self.token
        if params:
            url += ("&" if "?" in url else "?") + urllib.parse.urlencode(params, doseq=True)
        request_body = None
        if body is not None:
            request_body = json.dumps(body).encode()
            headers.setdefault("Content-Type", "application/json")
        reply = self.raw(method, url, headers, request_body)
        if reply.status == 401:
            self.token = None
        return reply


def require_ok(reply: Reply):
    if reply.status == 410:
        raise IngestionError("SOURCE_CURSOR_EXPIRED_REBASE_REQUIRED")
    if reply.status in (401, 403):
        raise IngestionError("SOURCE_ACCESS_DENIED")
    if not 200 <= reply.status < 300:
        raise IngestionError("SOURCE_HTTP_" + str(reply.status))
