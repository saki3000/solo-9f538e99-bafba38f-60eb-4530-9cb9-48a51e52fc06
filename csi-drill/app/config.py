"""Runtime configuration.

All sizes inside the service are stored in bytes; the HTTP API talks GiB
(integer GiB only, matching the "target capacity" style of cloud disks).
Knobs are environment variables so Docker Compose can tune the drill.
"""
from __future__ import annotations

import os

GIB = 1024 ** 3


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw)


# Initial two-layer capacity (cloud disk and filesystem start identical).
INITIAL_GIB = _env_int("CSI_INITIAL_GIB", 10)

# Simulated latency of each expansion step, in seconds.
DISK_RESIZE_DELAY = _env_int("CSI_DISK_RESIZE_DELAY", 2)
FS_RESIZE_DELAY = _env_int("CSI_FS_RESIZE_DELAY", 2)

# How often the background worker re-evaluates pending work, in seconds.
WORKER_POLL_INTERVAL = _env_float("CSI_WORKER_POLL_INTERVAL", 0.2)

# Cap on a single trial-write (keeps the in-memory store bounded).
MAX_WRITE_BYTES = _env_int("CSI_MAX_WRITE_BYTES", 64 * 1024 * 1024)
