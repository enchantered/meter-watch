"""Core bounded stream watcher, local SQLite store, and OTel JSONL exporter."""

from __future__ import annotations

import codecs
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import sqlite3
import uuid
from typing import Iterable


@dataclass(frozen=True)
class WatchResult:
    """Outcome of scanning a byte stream with a bounded comparison window."""

    matched: bool
    pattern: str
    matched_text: str
    bytes_seen: int
    window_bytes: int
    buffer_bytes: int
    trace_id: str


class BoundedStreamWatcher:
    """Incremental UTF-8/UTF-16 stream watcher with a fixed memory ceiling.

    Keeps only a bounded trailing comparison window so noisy serial ports,
    inverters, smart meters, or receipt printers cannot exhaust RAM when an
    expected status line never arrives.
    """

    def __init__(self, max_window_bytes: int = 4096, encoding: str = "utf-8") -> None:
        if max_window_bytes < 16:
            raise ValueError("max_window_bytes must be at least 16")
        self.max_window_bytes = max_window_bytes
        self.encoding = encoding
        self._decoder = codecs.getincrementaldecoder(encoding)(errors="replace")
        self._buffer = ""
        self.bytes_seen = 0

    @property
    def buffer_bytes(self) -> int:
        """Current size of the retained comparison window in UTF-8 bytes."""
        return len(self._buffer.encode("utf-8"))

    def feed(self, chunk: bytes, final: bool = False) -> str:
        """Decode one chunk while keeping the comparison window bounded."""
        self.bytes_seen += len(chunk)
        text = self._decoder.decode(chunk, final=final)
        if text:
            self._buffer += text
            self._trim_window()
        return self._buffer

    def _trim_window(self) -> None:
        encoded = self._buffer.encode("utf-8")
        if len(encoded) <= self.max_window_bytes:
            return
        trimmed = encoded[-self.max_window_bytes :]
        self._buffer = trimmed.decode("utf-8", errors="ignore")

    def expect(self, chunks: Iterable[bytes], pattern: str) -> WatchResult:
        """Scan byte chunks until pattern is found or stream ends."""
        trace_id = uuid.uuid4().hex
        for chunk in chunks:
            window = self.feed(chunk, final=False)
            idx = window.find(pattern)
            if idx != -1:
                return self._create_result(
                    matched=True,
                    pattern=pattern,
                    matched_text=self._extract_line(window, idx),
                    trace_id=trace_id,
                )
        window = self.feed(b"", final=True)
        idx = window.find(pattern)
        return self._create_result(
            matched=idx != -1,
            pattern=pattern,
            matched_text=self._extract_line(window, idx) if idx != -1 else "",
            trace_id=trace_id,
        )

    def _create_result(
        self, matched: bool, pattern: str, matched_text: str, trace_id: str
    ) -> WatchResult:
        return WatchResult(
            matched=matched,
            pattern=pattern,
            matched_text=matched_text,
            bytes_seen=self.bytes_seen,
            window_bytes=self.max_window_bytes,
            buffer_bytes=self.buffer_bytes,
            trace_id=trace_id,
        )

    @staticmethod
    def _extract_line(window: str, idx: int) -> str:
        start = window.rfind("\n", 0, idx) + 1
        end = window.find("\n", idx)
        if end == -1:
            end = len(window)
        return window[start:end].strip()


class ReadingStore:
    """Local-first SQLite store for device check outcomes and OTel export."""

    def __init__(self, db_path: str = "meter_watch.db") -> None:
        self._conn = sqlite3.connect(db_path)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS readings ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, device TEXT NOT NULL, "
            "status TEXT NOT NULL, detail TEXT NOT NULL, bytes_seen INTEGER NOT NULL, "
            "buffer_bytes INTEGER NOT NULL, trace_id TEXT NOT NULL)"
        )
        self._conn.commit()

    def record(self, device: str, result: WatchResult) -> None:
        """Persist a single WatchResult locally."""
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        status = "OK" if result.matched else "WARN"
        detail = result.matched_text if result.matched else f"missing:{result.pattern}"
        self._conn.execute(
            "INSERT INTO readings (ts, device, status, detail, bytes_seen, buffer_bytes, trace_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (ts, device, status, detail, result.bytes_seen, result.buffer_bytes, result.trace_id),
        )
        self._conn.commit()

    def recent(self, limit: int = 10) -> list[dict]:
        """Return the most recent readings as plain dicts."""
        cur = self._conn.execute(
            "SELECT ts, device, status, detail, bytes_seen, buffer_bytes, trace_id "
            "FROM readings ORDER BY id DESC LIMIT ?",
            (limit,),
        )
        return [dict(row) for row in cur.fetchall()]

    def export_otel_jsonl(self, limit: int = 20) -> str:
        """Export recent readings as OpenTelemetry-compatible JSONL log records."""
        lines = []
        for row in self.recent(limit=limit):
            record = {
                "timestamp": row["ts"],
                "severityText": "INFO" if row["status"] == "OK" else "WARN",
                "traceId": row["trace_id"],
                "body": row["detail"],
                "attributes": {
                    "device.name": row["device"],
                    "stream.bytes_seen": row["bytes_seen"],
                    "window.buffer_bytes": row["buffer_bytes"],
                },
            }
            lines.append(json.dumps(record, ensure_ascii=True))
        return "\n".join(lines)

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        self._conn.close()


def render_table(rows: list[dict]) -> str:
    """Format readings into a compact terminal-friendly ASCII table."""
    if not rows:
        return "(no readings recorded)"
    header = f"{'STATUS':<8} {'DEVICE':<18} {'WINDOW':<10} {'SEEN':<8} DETAIL"
    sep = "-" * 72
    lines = [header, sep]
    for r in rows:
        tag = "[OK]" if r["status"] == "OK" else "[WARN]"
        detail = r["detail"][:34]
        lines.append(
            f"{tag:<8} {r['device'][:18]:<18} {r['buffer_bytes']:<10} "
            f"{r['bytes_seen']:<8} {detail}"
        )
    return "\n".join(lines)
