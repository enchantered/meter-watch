# meter-watch

A zero-dependency, local-first Apache-2.0 Python 3.11+ utility for watching noisy serial, smart-meter, inverter, scale, and receipt-printer logs with a strictly bounded memory window.

## Why It Exists

Small shops, clinics, solar owners, and makers often plug inexpensive meters, thermal printers, or microcontrollers into low-RAM boards. When a device emits endless noise or splits UTF-8/UTF-16 frames across read boundaries, naive log watchers either miss the status line or grow memory without bound. `meter-watch` keeps only a fixed trailing window, preserves incremental decoder state across chunks, records outcomes in local SQLite, and exports OpenTelemetry-compatible JSONL.

## Quick Start (1-Command Demo)

```bash
python3 -m meter_watch demo
```

## Run Tests

```bash
python3 -m unittest discover -s tests -v
```

## Architecture

```mermaid
flowchart LR
    A["Device / Meter Stream (UTF-8 or UTF-16)"] --> B["BoundedStreamWatcher (Incremental Decoder + Fixed Window)"]
    B --> C["CLI / Agent JSON (--json)"]
    B --> D["ReadingStore (Local SQLite)"]
    D --> E["Human Terminal Table"]
    D --> F["OpenTelemetry JSONL Export"]
```

## Sample Terminal Output

```text
meter-watch demo (bounded stream window + local SQLite + OTel JSONL)

STATUS   DEVICE             WINDOW     SEEN     DETAIL
------------------------------------------------------------------------
[WARN]   receipt-printer    96         1240     missing:PRINTER:READY
[OK]     solar-inverter     37         75       STATUS:GRID_OK

OpenTelemetry JSONL sample:
{"timestamp": "2026-12-26T13:51:24Z", "severityText": "WARN", "traceId": "...", "body": "missing:PRINTER:READY", "attributes": {"device.name": "receipt-printer", "stream.bytes_seen": 1240, "window.buffer_bytes": 96}}
```

## CLI Usage

```bash
# Check a local log file or stdin with a 256-byte memory ceiling
python3 -m meter_watch check device.log --pattern "STATUS:OK" --window-bytes 256 --device shop-inverter

# View local SQLite history or export OpenTelemetry JSONL
python3 -m meter_watch history --limit 10
python3 -m meter_watch history --otel
```
