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


def _env_str(name: str, default: str) -> str:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw


# Initial two-layer capacity (cloud disk and filesystem start identical).
INITIAL_GIB = _env_int("CSI_INITIAL_GIB", 10)

# Simulated latency of each expansion step, in seconds.
DISK_RESIZE_DELAY = _env_int("CSI_DISK_RESIZE_DELAY", 2)
FS_RESIZE_DELAY = _env_int("CSI_FS_RESIZE_DELAY", 2)

# How often the background worker re-evaluates pending work, in seconds.
WORKER_POLL_INTERVAL = _env_float("CSI_WORKER_POLL_INTERVAL", 0.2)

# Cap on a single trial-write (keeps the in-memory store bounded).
MAX_WRITE_BYTES = _env_int("CSI_MAX_WRITE_BYTES", 64 * 1024 * 1024)

# Directory holding the durable state file. The state file survives both
# in-process restarts (new event loop) and whole container restarts when the
# directory is a mounted volume. Falls back to ./data next to the working dir
# when the default path is not writable (e.g. running unprivileged on a host).
STATE_DIR = _env_str("CSI_STATE_DIR", "/var/lib/csi-drill")
STATE_FILENAME = "pvc-state.json"

# Shutdown policy for a step whose simulated delay is still in flight when the
# service stops:
#   settle    - wait (up to CSI_SHUTDOWN_TIMEOUT_S) for the step to finish at
#               its original latency, persisting its real effect; if the wait
#               itself times out, fall back to "interrupt" semantics.
#   interrupt - cancel the in-flight step immediately. No effect is applied,
#               no injected failure is consumed, and the step is re-run from
#               scratch after the service reopens.
SHUTDOWN_MODE = _env_str("CSI_SHUTDOWN_MODE", "settle").strip().lower()
SHUTDOWN_TIMEOUT_S = _env_float("CSI_SHUTDOWN_TIMEOUT_S", 30.0)
