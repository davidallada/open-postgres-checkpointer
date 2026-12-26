"""Reading the committed corpus files (this directory), shared by the corpus tests."""

from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any, cast

from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

#: This directory: upstream's corpus files, and ``ours/`` with our saver's.
CORPUS = Path(__file__).resolve().parent
#: Upstream's own serializer, which wrote every corpus body.
SERDE = JsonPlusSerializer()


def read_rows(path: Path) -> list[dict[str, Any]]:
    """Every line of corpus file ``path``, parsed; a line that is not JSON fails the test."""
    rows: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, 1):
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError as exc:  # pragma: no cover - assertion path
                raise AssertionError(f"{path.name}:{lineno}: not JSON: {exc}") from exc
            rows.append(obj)
    return rows


def decode_blob(row: dict[str, Any]) -> bytes:
    """A row's ``bytea`` body, as stored."""
    return base64.b64decode(row["blob_b64"])


def decoded(row: dict[str, Any]) -> Any:
    """A row's body, deserialized by the serializer that wrote it."""
    return SERDE.loads_typed((cast("str", row["type"]), decode_blob(row)))
