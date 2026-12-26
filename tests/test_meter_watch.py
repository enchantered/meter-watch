"""Unit tests for meter-watch (zero network calls)."""

from __future__ import annotations

import contextlib
import io
import json
import unittest

from meter_watch import BoundedStreamWatcher, ReadingStore
from meter_watch.__main__ import main


class TestMeterWatch(unittest.TestCase):
    """Verify bounded memory, UTF-16 chunking, SQLite storage, and CLI demo."""

    def test_bounded_window_never_exceeds_limit_on_unmatched_stream(self) -> None:
        watcher = BoundedStreamWatcher(max_window_bytes=64, encoding="utf-8")
        chunks = [b"UNMATCHED_SENSOR_PACKET_1234567890\n" for _ in range(30)]
        result = watcher.expect(chunks, "NEVER_PRESENT")
        self.assertFalse(result.matched)
        self.assertGreater(result.bytes_seen, 500)
        self.assertLessEqual(result.buffer_bytes, 64)

    def test_expect_matches_across_chunk_boundary_utf16(self) -> None:
        payload = "HEADER\nMETER:OK_240V\nTAIL\n".encode("utf-16-le")
        # Split on odd 3-byte boundaries to exercise incremental decoder state
        chunks = [payload[i : i + 3] for i in range(0, len(payload), 3)]
        watcher = BoundedStreamWatcher(max_window_bytes=128, encoding="utf-16-le")
        result = watcher.expect(chunks, "METER:OK_240V")
        self.assertTrue(result.matched)
        self.assertEqual(result.matched_text, "METER:OK_240V")
        self.assertLessEqual(result.buffer_bytes, 128)

    def test_sqlite_store_record_recent_and_otel_export(self) -> None:
        watcher = BoundedStreamWatcher(max_window_bytes=64)
        res = watcher.expect([b"SCALE:READY 12.5kg\n"], "SCALE:READY")
        store = ReadingStore(":memory:")
        try:
            store.record("shop-scale", res)
            rows = store.recent(limit=5)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["device"], "shop-scale")
            self.assertEqual(rows[0]["status"], "OK")
            otel_line = store.export_otel_jsonl(limit=1)
            parsed = json.loads(otel_line)
            self.assertEqual(parsed["attributes"]["device.name"], "shop-scale")
            self.assertEqual(parsed["traceId"], res.trace_id)
        finally:
            store.close()

    def test_cli_demo_runs_cleanly(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = main(["demo"])
        output = buf.getvalue()
        self.assertEqual(code, 0)
        self.assertIn("solar-inverter", output)
        self.assertIn("receipt-printer", output)
        self.assertIn("OpenTelemetry JSONL sample:", output)


if __name__ == "__main__":
    unittest.main()
