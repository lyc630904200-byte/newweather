"""Small append-only JSONL store for auditability and paper-fill idempotency."""

from __future__ import annotations

import json
from dataclasses import asdict, is_dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if is_dataclass(value):
        return asdict(value)
    if isinstance(value, Path):
        return str(value)
    raise TypeError(f"not JSON serializable: {type(value)!r}")


class JsonlStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, record: Mapping[str, Any] | Any) -> None:
        payload = record if isinstance(record, Mapping) else record
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, default=_json_default, ensure_ascii=False))
            fh.write("\n")

    def read_all(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        rows: list[dict[str, Any]] = []
        with self.path.open("r", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    rows.append(json.loads(line))
        return rows

    def has_idempotency_key(self, key: str) -> bool:
        for row in self.read_all():
            if row.get("idempotency_key") == key:
                return True
            payload = row.get("payload")
            if isinstance(payload, dict) and payload.get("idempotency_key") == key:
                return True
            fill = row.get("fill")
            if isinstance(fill, dict) and fill.get("idempotency_key") == key:
                return True
        return False
