"""
overseer_client.py - Talks to the Overseer REST service over HTTP (Depot side only).

The Overseer is slow, rate-limited, and sometimes down or restarting. This module
hides all of that behind one call, adjudicate(), which either returns a verdict or
raises OverseerError after a bounded amount of time. It logs, it never prints.
"""

import email.utils
import http.client
import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request

log = logging.getLogger("overseer")

# Configuration#
ADJUDICATE_PATH = "/adjudicate"
HEALTH_PATH = "/health"
REQUEST_TIMEOUT_SEC = 45.0      # one HTTP attempt - the Overseer "thinks for several seconds"
TOTAL_DEADLINE_SEC = 120.0      # all attempts together, including the waits between them
HEALTH_TIMEOUT_SEC = 5.0
INITIAL_BACKOFF_SEC = 1.0       # exponential backoff: 1, 2, 4, 8, 16, 16...
MAX_BACKOFF_SEC = 16.0
MIN_RETRY_WAIT_SEC = 0.5        # never retry in a tight loop, even after "Retry-After: 0"
MAX_RETRY_AFTER_SEC = 60.0
MAX_REDIRECTS = 3
REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})
RETRYABLE_4XX_CODES = frozenset({408, 425, 429})   # timeout, too early, too many requests
ERROR_PREVIEW_BYTES = 200


class OverseerError(Exception):
    """The Overseer could not give a verdict within our deadline."""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """
    By default urllib turns a redirected POST into a GET and drops the body.
    We disable automatic redirects, see the 3xx ourselves and re-POST to the new URL.
    """

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None     # None = "don't follow"; urllib then raises HTTPError with the 3xx


def _parse_retry_after(value):
    """Retry-After is a number of seconds or an HTTP date. Return seconds, or None."""
    if not value:
        return None
    value = value.strip()
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return max(0.0, when.timestamp() - time.time())


def _error_message(payload: bytes) -> str:
    """Extract the "error" field from an Overseer error body like {"error": "..."}."""
    try:
        data = json.loads(payload)
        if isinstance(data, dict) and "error" in data:
            return str(data["error"])
    except ValueError:
        pass
    return payload[:ERROR_PREVIEW_BYTES].decode("utf-8", errors="replace") or "(empty body)"


def _parse_verdict(payload: bytes):
    """Validate a 200 body like {"winner": 0, "rationale": "..."}. Return (winner, rationale)."""
    data = json.loads(payload)
    if not isinstance(data, dict):
        raise ValueError("body is not a JSON object")
    winner = data.get("winner")
    if isinstance(winner, bool) or winner not in (0, 1):
        raise ValueError(f"invalid winner {winner!r}")
    rationale = data.get("rationale")
    if not isinstance(rationale, str):
        raise ValueError("missing rationale")
    return int(winner), rationale


class OverseerClient:
    """A small, defensive HTTP client for the Overseer."""

    def __init__(self, base_url: str):
        self._base_url = base_url.rstrip("/")
        # ProxyHandler({}) = connect to the Overseer directly, ignore *_proxy env variables
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect)

    def _send(self, url: str, body, timeout: float):
        """One HTTP request. Return (status, headers, payload). HTTP errors are returned."""
        headers = {"Content-Type": "application/json"} if body is not None else {}
        request = urllib.request.Request(url, data=body, headers=headers,
                                         method="POST" if body is not None else "GET")
        try:
            with self._opener.open(request, timeout=timeout) as response:
                return response.status, response.headers, response.read()
        except urllib.error.HTTPError as err:   # a non-2xx status is still an answer to read
            with err:
                return err.code, err.headers, err.read()

    def is_online(self) -> bool:
        """GET /health - True if the Overseer answers {"status": "online"}."""
        try:
            status, _, payload = self._send(self._base_url + HEALTH_PATH, None, HEALTH_TIMEOUT_SEC)
            return status == 200 and json.loads(payload).get("status") == "online"
        except (OSError, http.client.HTTPException, ValueError, AttributeError):
            return False

    def adjudicate(self, citizen0: str, text0: str, citizen1: str, text1: str):
        """
        POST /adjudicate for one pair. Return (winner, rationale, seconds, attempts).

        Retries network errors, timeouts, 429 and 5xx with exponential backoff, and
        obeys Retry-After when the Overseer sends it. Follows redirects with POST.
        Raises OverseerError if the deadline passes or the request is rejected (4xx).
        """
        body = json.dumps({"petitions": [
            {"citizen": citizen0, "text": text0},
            {"citizen": citizen1, "text": text1},
        ]}).encode("utf-8")
        url = self._base_url + ADJUDICATE_PATH
        started = time.monotonic()
        deadline = started + TOTAL_DEADLINE_SEC
        backoff = INITIAL_BACKOFF_SEC
        attempt = redirects = 0
        problem = "no attempt made"

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise OverseerError(f"no verdict after {attempt} attempts, last: {problem}")
            attempt += 1
            wait = backoff
            try:
                status, headers, payload = self._send(url, body, min(REQUEST_TIMEOUT_SEC, remaining))
            except (OSError, http.client.HTTPException) as err:
                # connection refused (restarting), timeout (too slow), reset...
                problem = f"network error: {err}"
            else:
                if status == 200:
                    try:
                        winner, rationale = _parse_verdict(payload)
                        return winner, rationale, time.monotonic() - started, attempt
                    except ValueError as err:
                        problem = f"malformed verdict: {err}"
                elif status in REDIRECT_CODES and headers.get("Location") and redirects < MAX_REDIRECTS:
                    redirects += 1
                    url = urllib.parse.urljoin(url, headers["Location"])
                    log.info("Overseer redirected us to %s", url)
                    continue
                else:
                    problem = f"HTTP {status}: {_error_message(payload)}"
                    retry_after = _parse_retry_after(headers.get("Retry-After"))
                    if retry_after is not None:          # the Overseer told us when to come back
                        wait = min(retry_after, MAX_RETRY_AFTER_SEC)
                    elif status < 500 and status not in RETRYABLE_4XX_CODES:
                        raise OverseerError(f"request rejected, {problem}")   # retrying won't help

            wait = max(wait, MIN_RETRY_WAIT_SEC)
            if time.monotonic() + wait >= deadline:
                raise OverseerError(f"gave up after {attempt} attempts, last: {problem}")
            log.warning("Overseer attempt %d failed (%s) - retrying in %.1fs", attempt, problem, wait)
            time.sleep(wait)   # blocks only this pair's thread, never the whole Depot
            backoff = min(backoff * 2, MAX_BACKOFF_SEC)
