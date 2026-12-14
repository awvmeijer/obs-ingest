import http.client
import urllib.error

import pytest

from obs_ingest.retry import SourceChangedError, with_retries


def test_retries_a_dropped_connection_then_succeeds() -> None:
    calls = {"n": 0}

    def flaky() -> str:
        calls["n"] += 1
        if calls["n"] < 3:
            raise http.client.IncompleteRead(b"partial", 100)
        return "ok"

    assert with_retries(flaky, base_delay=0) == "ok"
    assert calls["n"] == 3


def test_gives_up_after_the_last_attempt() -> None:
    def always() -> str:
        raise ConnectionError("down")

    with pytest.raises(ConnectionError):
        with_retries(always, attempts=2, base_delay=0)


def test_changed_source_is_not_retried() -> None:
    calls = {"n": 0}

    def changed() -> str:
        calls["n"] += 1
        raise urllib.error.HTTPError("http://x/y", 412, "Precondition Failed", None, None)  # type: ignore[arg-type]

    with pytest.raises(SourceChangedError):
        with_retries(changed, base_delay=0)
    assert calls["n"] == 1
