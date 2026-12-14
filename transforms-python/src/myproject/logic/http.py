"""HTTP helper shared by the three API clients.

Transient failures (rate limit, server error, dropped connection) are retried. Every other
failure raises ApiError, so a bad load fails the build and cannot finish green with missing data.
"""
import time
from typing import Any, Callable

# 429 is the rate limit. The 5xx statuses are server errors that usually pass.
RETRYABLE = (429, 500, 502, 503, 504)


class ApiError(RuntimeError):
    """Any failure the client does not recover from."""


def get_with_retry(get: Callable[..., Any], url: str, params: dict, timeout: int, retries: int,
                   backoff: float, ok_statuses=(200,), sleep: Callable[[float], None] = time.sleep):
    """GET with retries and exponential backoff. Raises ApiError on anything else.

    get and sleep are parameters so tests can fake the network and skip the waiting.
    ok_statuses are the statuses that count as success (openFDA also answers 404 for no matches).
    """
    last = None
    for attempt in range(retries + 1):
        try:
            resp = get(url, params=params, timeout=timeout)
        except OSError as exc:
            # requests raises ConnectionError and Timeout, both subclasses of OSError
            if attempt < retries:
                sleep(backoff * (2 ** attempt))
                continue
            raise ApiError(f"GET {url} failed after {retries + 1} attempts: {exc}") from exc
        if resp.status_code in ok_statuses:
            return resp
        last = resp
        if resp.status_code in RETRYABLE and attempt < retries:
            sleep(backoff * (2 ** attempt))   # 2, 4, 8 ... seconds with the default backoff
            continue
        break   # not retryable, or the retries are used up
    body = str(getattr(last, "text", ""))[:200]
    raise ApiError(f"GET {url} failed with HTTP {last.status_code}: {body}")
