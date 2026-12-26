"""Command-line interface for meter-watch."""

from __future__ import annotations

import argparse
from dataclasses import asdict
import json
from pathlib import Path
import sys

from .core import BoundedStreamWatcher, ReadingStore, render_table


def _iter_chunks(path: str, chunk_size: int = 256):
    handle = sys.stdin.buffer if path == "-" else Path(path).open("rb")
    try:
        while data := handle.read(chunk_size):
            yield data
    finally:
        if path != "-":
            handle.close()


def run_demo() -> int:
    """Run an offline demo simulating noisy shop meter and inverter streams."""
    store = ReadingStore(":memory:")
    try:
        # 1. UTF-16LE smart inverter stream split across odd byte boundaries
        raw_utf16 = (
            "BOOT:INIT\nVOLT:231.4V\nSTATUS:GRID_OK LOAD=420W\n".encode("utf-16-le")
        )
        chunks_1 = [raw_utf16[i : i + 5] for i in range(0, len(raw_utf16), 5)]
        w1 = BoundedStreamWatcher(max_window_bytes=128, encoding="utf-16-le")
        r1 = w1.expect(chunks_1, "STATUS:GRID_OK")
        store.record("solar-inverter", r1)

        # 2. Noisy thermal printer stream where expected READY line never arrives
        noise = b"NOISE_FRAME_0xFF_RETRY_SYNC...\n" * 40
        chunks_2 = [noise[i : i + 64] for i in range(0, len(noise), 64)]
        w2 = BoundedStreamWatcher(max_window_bytes=96, encoding="utf-8")
        r2 = w2.expect(chunks_2, "PRINTER:READY")
        store.record("receipt-printer", r2)

        print("meter-watch demo (bounded stream window + local SQLite + OTel JSONL)")
        print()
        print(render_table(store.recent()))
        print()
        print("OpenTelemetry JSONL sample:")
        print(store.export_otel_jsonl(limit=1))
    finally:
        store.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="meter_watch",
        description="Bounded local-first watcher for noisy device and meter logs.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run a zero-dependency interactive terminal demo.")

    check_p = sub.add_parser("check", help="Scan a file or stdin ('-') for a pattern.")
    check_p.add_argument("source", help="Input file path or '-' for stdin.")
    check_p.add_argument("--pattern", required=True, help="Expected status substring.")
    check_p.add_argument("--device", default="local-device", help="Device label.")
    check_p.add_argument("--encoding", default="utf-8", help="Stream encoding.")
    check_p.add_argument("--window-bytes", type=int, default=4096, help="Max buffer.")
    check_p.add_argument("--db", default="meter_watch.db", help="SQLite DB path.")
    check_p.add_argument("--json", action="store_true", help="Emit JSON output.")

    hist_p = sub.add_parser("history", help="Show recent readings from SQLite.")
    hist_p.add_argument("--db", default="meter_watch.db", help="SQLite DB path.")
    hist_p.add_argument("--limit", type=int, default=10, help="Max rows to show.")
    hist_p.add_argument("--otel", action="store_true", help="Export OTel JSONL.")
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    args = build_parser().parse_args(argv)
    if args.command == "demo":
        return run_demo()

    if args.command == "check":
        watcher = BoundedStreamWatcher(
            max_window_bytes=args.window_bytes, encoding=args.encoding
        )
        result = watcher.expect(_iter_chunks(args.source), args.pattern)
        store = ReadingStore(args.db)
        try:
            store.record(args.device, result)
        finally:
            store.close()
        if args.json:
            print(json.dumps(asdict(result), ensure_ascii=True))
        else:
            status = "[OK]" if result.matched else "[WARN]"
            print(f"{status} {args.device}: buffer={result.buffer_bytes}B/{result.window_bytes}B")
        return 0 if result.matched else 1

    store = ReadingStore(args.db)
    try:
        if args.otel:
            print(store.export_otel_jsonl(limit=args.limit))
        else:
            print(render_table(store.recent(limit=args.limit)))
    finally:
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
