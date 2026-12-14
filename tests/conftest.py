from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures" / "source"


@pytest.fixture
def source_dir() -> Path:
    return FIXTURES


def read_fixture(station: str) -> bytes:
    return (FIXTURES / "2024" / f"{station}.csv").read_bytes()
