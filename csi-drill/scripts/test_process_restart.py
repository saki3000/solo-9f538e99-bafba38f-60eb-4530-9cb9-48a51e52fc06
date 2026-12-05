#!/usr/bin/env python3
"""Whole-process restart self-test for the CSI expansion drill.

Spawns real uvicorn processes (new interpreter, new event loop each time) and
stops them mid-expansion to prove the JSON state file makes the drill survive
process-level restarts, not just in-process loop switches:

  1. Graceful shutdown (SIGINT -> uvicorn lifespan) with shutdown=settle while
     disk resizing: the step keeps its original latency, its effect lands
     before exit; the next process only runs the unfinished filesystem step.
  2. Graceful shutdown with shutdown=interrupt while fs resizing: no effect,
     no failure budget consumed; the next process re-runs the fs step.
  3. SIGKILL (no graceful shutdown at all) while fs resizing: the persisted
     in-flight marker is rolled back at startup and the step re-runs, again
     without consuming the armed failure.
  4. Receipts, effective capacities and expansion counts survive every
     restart; a failed step still waits for explicit /pvc/retry.

Note: this sandbox does not deliver SIGTERM to uvicorn's signal handlers
(the process dies with rc -15), so graceful cases use SIGINT, which uvicorn
maps to the same lifespan shutdown path; SIGKILL covers the ungraceful path.

Usage:  python scripts/test_process_restart.py
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from typing import Tuple

GIB = 1024 ** 3
PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
INFO = "\033[36mINFO\033[0m"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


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
            try:
                _, last = self.call("GET", "/pvc")
            except OSError:
                time.sleep(0.02)
                continue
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


class ServerProc:
    def __init__(self, port: int, state_dir: str, shutdown_mode: str) -> None:
        env = dict(os.environ)
        env.update(
            CSI_STATE_DIR=state_dir,
            CSI_INITIAL_GIB="10",
            CSI_DISK_RESIZE_DELAY="2",
            CSI_FS_RESIZE_DELAY="2",
            CSI_WORKER_POLL_INTERVAL="0.05",
            CSI_SHUTDOWN_MODE=shutdown_mode,
            CSI_SHUTDOWN_TIMEOUT_S="10",
        )
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
            cwd=ROOT, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        self.port = port

    def wait_http(self, timeout: float = 15.0) -> None:
        c = Client(f"http://127.0.0.1:{self.port}")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                st, _ = c.call("GET", "/health")
                if st == 200:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        out = self.proc.stdout.read() if self.proc.stdout else ""
        raise AssertionError(f"server never became healthy; output={out[-500:]}")

    def terminate(self, sig: int, expect_clean: bool = True) -> int:
        self.proc.send_signal(sig)
        try:
            rc = self.proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            raise
        if expect_clean and rc != 0:
            out = self.proc.stdout.read() if self.proc.stdout else ""
            raise AssertionError(
                f"server exited with rc={rc} after signal {sig};\n{out[-1500:]}")
        return rc


def main() -> None:
    state_dir = tempfile.mkdtemp(prefix="csi-proc-test-")
    state_file = os.path.join(state_dir, "pvc-state.json")

    def new_client() -> Tuple[Client, int]:
        # A fresh ephemeral port per incarnation avoids TIME_WAIT bind races.
        port = free_port()
        return Client(f"http://127.0.0.1:{port}"), port

    # ---------------- process #1: settle via SIGINT during disk resize -----
    print(f"{INFO} process #1: graceful shutdown + settle during disk_resizing")
    c, port = new_client()
    srv = ServerProc(port, state_dir, "settle")
    srv.wait_http()
    c.call("POST", "/admin/reset")
    st, rc12 = c.call("POST", "/pvc/expand",
                      {"target_gib": 12, "idempotency_key": "k12"})
    check("10 -> 12 GiB accepted in process #1", st == 201 and rc12["receipt_id"] == 1)
    c.wait_step(("disk_resizing",))
    t0 = time.monotonic()
    rc = srv.terminate(signal.SIGINT)
    elapsed = time.monotonic() - t0
    check("graceful shutdown exited cleanly", rc == 0, f"rc={rc}")
    check("settle waited for the 2s disk latency before exit",
          elapsed >= 1.8, f"elapsed={elapsed:.2f}s")
    data = json.loads(open(state_file).read())
    check("disk effect persisted at 12 GiB, fs still 10 GiB",
          data["disk_bytes"] == 12 * GIB and data["fs_bytes"] == 10 * GIB
          and data["step"] == "idle")
    check("receipt #1 and disk count=1 durable on disk",
          data["receipts"][0]["receipt_id"] == 1
          and data["receipts"][0]["idempotency_key"] == "k12"
          and data["disk_expand_count"] == 1 and data["fs_expand_count"] == 0)

    # ---------------- process #2: resumes only the fs step ------------------
    print(f"\n{INFO} process #2: fresh process resumes the unfinished fs step")
    c, port = new_client()
    srv = ServerProc(port, state_dir, "settle")
    srv.wait_http()
    st = c.wait_step(("completed",))
    check("only the fs step ran in the new process (disk count stays 1)",
          st["disk_capacity_gib"] == 12 and st["fs_capacity_gib"] == 12
          and st["disk_expand_count"] == 1 and st["fs_expand_count"] == 1)
    st, status = c.call("GET", "/pvc")
    check("original receipt #1 now completed after process restart",
          status["receipts"][0]["status"] == "completed"
          and status["receipts"][0]["idempotency_key"] == "k12")
    st, rc14 = c.call("POST", "/pvc/expand",
                      {"target_gib": 14, "idempotency_key": "k14"})
    check("new application accepted by the reopened process",
          st == 201 and rc14["receipt_id"] == 2)
    c.wait_step(("completed",))

    # ---------------- process #3: interrupt via SIGINT during fs resize -----
    print(f"\n{INFO} process #3: graceful shutdown + interrupt during "
          "fs_resizing (failure armed)")
    c, port = new_client()
    srv = ServerProc(port, state_dir, "interrupt")
    srv.wait_http()
    st, arm = c.call("PATCH", "/config/failures",
                     {"fail_next_fs_expansions": 1,
                      "fail_next_disk_expansions": 0})
    check("one fs failure armed", st == 200 and arm["fail_next_fs_expansions"] == 1)
    st, rc16 = c.call("POST", "/pvc/expand", {"target_gib": 16})
    check("14 -> 16 GiB accepted", st == 201 and rc16["receipt_id"] == 3)
    c.wait_step(("fs_resizing",))
    before = c.call("GET", "/pvc")[1]
    t0 = time.monotonic()
    rc = srv.terminate(signal.SIGINT)
    elapsed = time.monotonic() - t0
    check("interrupt shutdown returned 0 without waiting the 2s latency",
          rc == 0 and elapsed < 1.5, f"rc={rc} elapsed={elapsed:.2f}s")
    data = json.loads(open(state_file).read())
    check("interrupted fs resize: fs stays 14, disk keeps 16",
          data["fs_bytes"] == 14 * GIB and data["disk_bytes"] == 16 * GIB
          and data["step"] == "idle")
    check("interrupted attempt consumed no failure and no fs count",
          data["fail_next_fs"] == 1
          and data["fs_expand_count"] == before["fs_expand_count"])

    # ---------------- process #4: SIGKILL recovery + retry ------------------
    print(f"\n{INFO} process #4: re-run fails (preserved budget), then /pvc/retry")
    c, port = new_client()
    srv = ServerProc(port, state_dir, "settle")
    srv.wait_http()
    st = c.wait_step(("fs_resize_failed",))
    check("re-run used the preserved failure and blocked on fs",
          st["blocked_step"] == "fs_resize_failed"
          and st["fs_capacity_gib"] == 14 and st["disk_capacity_gib"] == 16)
    fs_before_fail = st["fs_expand_count"]

    print(f"\n{INFO} process #5: SIGKILL while blocked, then reopen, still blocked")
    srv.terminate(signal.SIGKILL, expect_clean=False)
    srv.proc.wait()
    data = json.loads(open(state_file).read())
    check("SIGKILL left the blocked *_failed marker on disk",
          data["step"] == "fs_resize_failed")
    c, port = new_client()
    srv = ServerProc(port, state_dir, "settle")
    srv.wait_http()
    st, status = c.call("GET", "/pvc")
    check("failed step persists across a hard kill and still waits for retry",
          status["current_step"] == "fs_resize_failed"
          and status["last_error"] is not None
          and status["receipts"][2]["status"] == "pending")
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 15 * GIB, "length": 4096})
    check("fs not extended: trial write still judged at old 14 GiB",
          w["accepted"] is False and w["fs_capacity_bytes"] == 14 * GIB)
    st, retry_rc = c.call("POST", "/pvc/retry")
    check("explicit /pvc/retry unblocks the step after hard restart",
          st == 200 and retry_rc["receipt_id"] == rc16["receipt_id"])
    st = c.wait_step(("completed",))
    check("retry completed only the fs step; counters/capacities consistent",
          st["fs_capacity_gib"] == 16 and st["disk_capacity_gib"] == 16
          and st["fs_expand_count"] == fs_before_fail + 1
          and st["disk_expand_count"] == 3)
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 15 * GIB, "length": 4096})
    check("new region writable after the retried fs resize", w["accepted"] is True)

    # ---------------- process #6: SIGKILL mid-step rolls back ---------------
    print(f"\n{INFO} process #6: SIGKILL mid fs_resizing rolls back at startup")
    st, arm = c.call("PATCH", "/config/failures",
                     {"fail_next_fs_expansions": 0,
                      "fail_next_disk_expansions": 0})
    st, rc18 = c.call("POST", "/pvc/expand", {"target_gib": 18})
    check("16 -> 18 GiB accepted", st == 201 and rc18["receipt_id"] == 4)
    c.wait_step(("fs_resizing",))
    srv.terminate(signal.SIGKILL, expect_clean=False)
    srv.proc.wait()
    data = json.loads(open(state_file).read())
    check("hard kill persisted the in-flight fs_resizing marker",
          data["step"] == "fs_resizing" and data["fs_bytes"] == 16 * GIB)
    c, port = new_client()
    srv = ServerProc(port, state_dir, "settle")
    srv.wait_http()
    st = c.wait_step(("completed",))
    check("startup rolled the orphaned step back and re-ran it to 18 GiB",
          st["fs_capacity_gib"] == 18 and st["disk_capacity_gib"] == 18
          and st["current_step"] == "completed")
    st, status = c.call("GET", "/pvc")
    check("all four original receipts survived every process restart",
          [r["receipt_id"] for r in status["receipts"]] == [1, 2, 3, 4]
          and all(r["status"] in ("completed", "superseded")
                  for r in status["receipts"]))
    srv.terminate(signal.SIGINT)

    print(f"\n{PASS} ALL PROCESS-RESTART CHECKS PASSED "
          f"(state_dir={state_dir})")


if __name__ == "__main__":
    main()
