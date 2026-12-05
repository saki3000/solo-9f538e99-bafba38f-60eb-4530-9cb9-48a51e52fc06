#!/usr/bin/env python3
"""Restart/loop-switch self-test for the CSI expansion drill.

Runs entirely in ONE Python process: uvicorn is started in worker threads,
each thread owning a *fresh* event loop. The module-level PvcStore singleton
therefore gets stopped in one loop and restarted in another loop repeatedly,
which is exactly the "reopen the service in the same process, possibly on a
new event loop" situation.

Checks:
  A. settle shutdown mid disk-resize waits for the original latency, keeps the
     disk effect; reopening on a new loop resumes only the unfinished step.
  B. capacities, original receipts and expansion counts survive loop switches;
     new applications submitted after reopen are accepted and processed.
  C. interrupt shutdown mid filesystem-resize applies no effect, consumes no
     injected failure and increments no counter; the step re-runs on reopen.
  D. an injected failure armed before the interrupt still fires on the re-run,
     the step blocks in *_failed and only /pvc/retry unblocks it.
  E. trial writes keep judging against the old filesystem capacity until the
     filesystem resize actually settles after reopen.

Usage:  python scripts/test_restart.py
"""
from __future__ import annotations

import json
import os
import socket
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

GIB = 1024 ** 3
PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
INFO = "\033[36mINFO\033[0m"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Client:
    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")

    def call(self, method: str, path: str, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(
            self.base + path, data=data, method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read() or b"null")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    def wait_step(self, wanted, timeout=15.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            _, last = self.call("GET", "/pvc")
            if last["current_step"] in wanted:
                return last
            time.sleep(0.02)
        raise AssertionError(f"timed out waiting for {wanted}; last={last}")


def check(name: str, cond: bool, detail: str = "") -> None:
    if cond:
        print(f"  {PASS} {name}" + (f" — {detail}" if detail else ""))
    else:
        print(f"  {FAIL} {name}" + (f" — {detail}" if detail else ""))
        raise SystemExit(1)


class ServerThread(threading.Thread):
    """One uvicorn incarnation on its own brand-new event loop."""

    def __init__(self, port: int) -> None:
        super().__init__(daemon=True)
        self.port = port
        self.ready = threading.Event()
        self._server = None

    def run(self) -> None:
        import asyncio

        import uvicorn

        from app.main import app

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        cfg = uvicorn.Config(
            app, host="127.0.0.1", port=self.port,
            log_level="warning", lifespan="on",
        )
        self._server = uvicorn.Server(cfg)
        self._server.config.load()
        loop.run_until_complete(self._server.serve())
        # Explicitly close the loop this incarnation used; the next one must
        # build a completely fresh loop and rebind the store's primitives.
        loop.run_until_complete(loop.shutdown_asyncgens())
        loop.close()

    def shutdown(self) -> None:
        assert self._server is not None
        self._server.should_exit = True


def wait_http(c: Client, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            st, _ = c.call("GET", "/health")
            if st == 200:
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise AssertionError("server never became healthy")


def main() -> None:
    # Writable state dir must be configured before the app module is imported
    # (the store is constructed at import time).
    state_dir = tempfile.mkdtemp(prefix="csi-loop-test-")
    os.environ["CSI_STATE_DIR"] = state_dir
    os.environ["CSI_INITIAL_GIB"] = "10"
    os.environ["CSI_DISK_RESIZE_DELAY"] = "1"
    os.environ["CSI_FS_RESIZE_DELAY"] = "1"
    os.environ["CSI_WORKER_POLL_INTERVAL"] = "0.05"
    os.environ["CSI_SHUTDOWN_MODE"] = "settle"

    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from app import config
    from app.main import store

    port = free_port()
    c = Client(f"http://127.0.0.1:{port}")

    # ---------------- loop incarnation #1 ----------------
    print(f"{INFO} starting server incarnation #1 (event loop A)")
    srv1 = ServerThread(port)
    srv1.start()
    wait_http(c)
    check("state file lives in the configured temp dir",
          str(store._state_path).startswith(state_dir), str(store._state_path))

    st, body = c.call("POST", "/admin/reset")
    assert st == 200, body
    st, rc12 = c.call("POST", "/pvc/expand",
                      {"target_gib": 12, "idempotency_key": "key-12"})
    check("10 -> 12 GiB accepted", st == 201 and rc12["receipt_id"] == 1)
    st = c.wait_step("disk_resizing")
    print(f"    {INFO} disk resize in flight on loop A, stopping (settle)")

    t0 = time.monotonic()
    srv1.shutdown()  # lifespan -> store.stop(mode="settle")
    srv1.join(timeout=15)
    elapsed = time.monotonic() - t0
    check("settle shutdown waited for the in-flight step (~1s latency)",
          not srv1.is_alive() and elapsed >= 0.9, f"elapsed={elapsed:.2f}s")

    st_after = json.loads(store._state_path.read_text())
    check("settled disk effect (12 GiB) persisted before exit",
          st_after["disk_bytes"] == 12 * GIB and st_after["fs_bytes"] == 10 * GIB
          and st_after["step"] == "idle")
    check("receipt persisted with original id and key",
          st_after["receipts"][0]["receipt_id"] == 1
          and st_after["receipts"][0]["idempotency_key"] == "key-12"
          and st_after["receipts"][0]["status"] == "pending")
    check("disk success count persisted as 1, fs still 0",
          st_after["disk_expand_count"] == 1 and st_after["fs_expand_count"] == 0)

    # ---------------- loop incarnation #2 (new event loop, same process) ----
    print(f"\n{INFO} reopening on a NEW event loop (loop B), same process/store")
    srv2 = ServerThread(port)
    srv2.start()
    wait_http(c)
    check("store primitives rebound to the new loop",
          store._worker_task is not None and not store._worker_task.done())

    st, status = c.call("GET", "/pvc")
    check("two-layer capacities retained across the loop switch",
          status["disk_capacity_gib"] == 12 and status["fs_capacity_gib"] == 10)
    check("receipts retained with original ids",
          [r["receipt_id"] for r in status["receipts"]] == [1]
          and status["receipts"][0]["idempotency_key"] == "key-12")
    check("expansion counts retained",
          status["disk_expand_count"] == 1 and status["fs_expand_count"] == 0)

    # Only the unfinished fs step should run now.
    status = c.wait_step(("completed",))
    check("reopened worker finished the unfinished fs step only",
          status["fs_capacity_gib"] == 12 and status["disk_expand_count"] == 1
          and status["fs_expand_count"] == 1
          and status["current_step"] == "completed")
    _, rc = c.call("GET", "/pvc")
    rc12_now = next(r for r in rc["receipts"] if r["receipt_id"] == 1)
    check("original receipt #1 settled completed after reopen",
          rc12_now["status"] == "completed")

    # New applications must be accepted and processed after reopen.
    st, rc14 = c.call("POST", "/pvc/expand", {"target_gib": 14})
    check("new expansion 12 -> 14 accepted after reopen", st == 201
          and rc14["receipt_id"] == 2)
    c.wait_step("completed")
    st, status = c.call("GET", "/pvc")
    check("new application fully processed on loop B",
          status["disk_capacity_gib"] == 14 and status["fs_capacity_gib"] == 14
          and status["disk_expand_count"] == 2 and status["fs_expand_count"] == 2)

    # ---------------- loop incarnation #3: interrupt + failure budget -------
    print(f"\n{INFO} switching shutdown policy to interrupt and to loop C")
    config.SHUTDOWN_MODE = "interrupt"
    srv2.shutdown()
    srv2.join(timeout=15)
    check("idle settle shutdown returns immediately", not srv2.is_alive())

    # Arm one filesystem failure BEFORE the interrupted attempt.
    srv3 = ServerThread(port)
    srv3.start()
    wait_http(c)
    st, arm = c.call("PATCH", "/config/failures",
                     {"fail_next_fs_expansions": 1,
                      "fail_next_disk_expansions": 0})
    check("fs failure armed", st == 200 and arm["fail_next_fs_expansions"] == 1)

    st, rc16 = c.call("POST", "/pvc/expand", {"target_gib": 16})
    check("14 -> 16 GiB accepted", st == 201 and rc16["receipt_id"] == 3)
    st = c.wait_step("fs_resizing")  # disk step (1s) settles first
    check("disk grew to 16 while fs still 14 before interrupt",
          st["disk_capacity_gib"] == 16 and st["fs_capacity_gib"] == 14)
    fs_count_before = st["fs_expand_count"]

    t0 = time.monotonic()
    srv3.shutdown()  # lifespan -> store.stop(mode="interrupt")
    srv3.join(timeout=15)
    elapsed = time.monotonic() - t0
    check("interrupt shutdown did not wait for the fs latency",
          not srv3.is_alive() and elapsed < 0.9, f"elapsed={elapsed:.2f}s")

    interrupted = json.loads(store._state_path.read_text())
    check("interrupted fs step applied no effect and no count",
          interrupted["fs_bytes"] == 14 * GIB
          and interrupted["fs_expand_count"] == fs_count_before
          and interrupted["step"] == "idle")
    check("injected failure budget NOT consumed by the interrupted attempt",
          interrupted["fail_next_fs"] == 1)
    check("grown disk layer retained despite the interrupt",
          interrupted["disk_bytes"] == 16 * GIB)

    # ---------------- loop incarnation #4: re-run, fail, then /pvc/retry ----
    print(f"\n{INFO} reopening on loop D: interrupted step must re-run and fail")
    srv4 = ServerThread(port)
    srv4.start()
    wait_http(c)
    st = c.wait_step(("fs_resize_failed",))
    check("re-run consumed the preserved failure budget and blocked",
          st["blocked_step"] == "fs_resize_failed"
          and st["fs_capacity_gib"] == 14 and st["disk_capacity_gib"] == 16)
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 15 * GIB, "length": 4096})
    check("trial write still judged by the old fs capacity while blocked",
          w["accepted"] is False and w["fs_capacity_bytes"] == 14 * GIB)
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 13 * GIB, "length": 4096})
    check("writes inside the old fs still accepted", w["accepted"] is True)

    st, retry_rc = c.call("POST", "/pvc/retry")
    check("failed step still waits for explicit /pvc/retry",
          st == 200 and retry_rc["receipt_id"] == rc16["receipt_id"])
    st = c.wait_step(("completed",))
    check("retry ran only the unfinished fs step to completion",
          st["fs_capacity_gib"] == 16 and st["disk_capacity_gib"] == 16
          and st["fs_expand_count"] == fs_count_before + 1
          and st["disk_expand_count"] == 3)
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 15 * GIB, "length": 4096})
    check("new region writable once the fs resize settles after reopen",
          w["accepted"] is True and w["fs_capacity_bytes"] == 16 * GIB)

    # Idempotency still works across loop incarnations.
    st, replay = c.call("POST", "/pvc/expand",
                        {"target_gib": 12, "idempotency_key": "key-12"})
    check("cross-restart idempotent replay returns the original receipt",
          st == 200 and replay["receipt_id"] == 1
          and replay["idempotency_key"] == "key-12")
    st, replay = c.call("POST", "/pvc/expand",
                        {"target_gib": 16, "idempotency_key": "key-12"})
    check("reused key with a different target still conflicts", st == 409)
    st, _ = c.call("POST", "/pvc/expand", {"target_gib": 12})
    check("lowering the target without a key is still rejected (409)", st == 409)

    srv4.shutdown()
    srv4.join(timeout=15)
    final = json.loads(store._state_path.read_text())
    print(f"\n{PASS} ALL RESTART/LOOP-SWITCH CHECKS PASSED "
          f"(disk={final['disk_expand_count']}, fs={final['fs_expand_count']}, "
          f"receipts={len(final['receipts'])}, state_dir={state_dir})")


if __name__ == "__main__":
    main()
