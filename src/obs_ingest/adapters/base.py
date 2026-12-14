"""The contract a source adapter has to meet.

An adapter turns one raw file from one provider into rows in the shared schema.
It never drops a row silently: every input row ends up in exactly one of
`table`, `summary_rows` or `dead`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol

import pyarrow as pa


@dataclass
class DeadLetter:
    """A row (or a whole file) that could not be parsed, with the reason."""

    source_file: str
    reason: str
    row_number: int | None = None  # 1-based data row in the file, when known
    text: str | None = None  # the raw row, truncated

    def as_dict(self) -> dict[str, object]:
        return {
            "source_file": self.source_file,
            "reason": self.reason,
            "row_number": self.row_number,
            "text": self.text,
        }


@dataclass
class ParseResult:
    table: pa.Table  # rows in `schema.parsed_schema()`
    rows_in: int  # data rows seen in the file, header excluded
    summary_rows: int = 0  # rows that are provider summaries, not observations
    dead: list[DeadLetter] = field(default_factory=list)

    def check(self) -> None:
        accounted = self.table.num_rows + self.summary_rows + len(self.dead)
        if accounted != self.rows_in:
            raise AssertionError(f"adapter lost rows: in={self.rows_in} accounted={accounted}")


class Adapter(Protocol):
    name: str

    def parse(self, data: bytes, source_file: str) -> ParseResult: ...
