"""Small retry helper for network calls."""

from __future__ import annotations

import http.client
import time
import urllib.error
from collections.abc import Callable
from typing import TypeVar

T = TypeVar("T")


class SourceChangedError(RuntimeError):
    """The source file is no longer the version pinned by the inventory."""


def with_retries(fn: Callable[[], T], attempts: int = 5, base_delay: float = 1.0) -> T:
    """Call `fn`, retrying transient network errors with exponential backoff."""
    for attempt in range(attempts):
        try:
            return fn()
        except urllib.error.HTTPError as exc:
            if exc.code == 412:
                raise SourceChangedError(str(exc.url)) from exc
            if exc.code < 500 and exc.code != 429:
                raise
            if attempt == attempts - 1:
                raise
        except (
            urllib.error.URLError,
            http.client.HTTPException,  # includes IncompleteRead: the connection dropped mid-body
            TimeoutError,
            ConnectionError,
        ):
            if attempt == attempts - 1:
                raise
        time.sleep(base_delay * 2**attempt)
    raise AssertionError("unreachable")
