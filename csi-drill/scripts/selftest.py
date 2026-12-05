#!/usr/bin/env python3
"""End-to-end self-test for the single-PVC CSI expansion drill.

Stdlib only (urllib), so it runs both on the host and inside the container.

Scenario (matches the operator drill brief):
  1. First expansion: catch the state where the cloud disk has grown but the
     filesystem has not; submit a *higher* target in that window; verify when
     the Pod can actually write into the new space.
  2. Arm a filesystem-resize failure: verify the grown disk stays, the Pod is
     still bounded by the old filesystem, then retry and confirm only the
     unfinished filesystem step runs.
  3. Monotonicity: old receipts cannot lower the target; same-target retries
     are idempotent and only fill missing steps.

Usage:  python scripts/selftest.py [base_url]

Note: step latencies are server-side env vars (CSI_*_RESIZE_DELAY); the
docker-compose defaults (3 s) make the intermediate windows easy to catch
manually, while short delays (1 s) are enough for this script.
"""
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request

GIB = 1024 ** 3
PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
INFO = "\033[36mINFO\033[0m"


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
            raw = e.read()
            try:
                return e.code, json.loads(raw or b"{}")
            except json.JSONDecodeError:
                raise AssertionError(
                    f"non-JSON {e.code} response from {method} {path}: "
                    f"{raw[:300]!r}") from None

    def wait_step(self, wanted, timeout=30.0):
        """Poll /pvc until current_step is in `wanted`; return last status."""
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            _, last = self.call("GET", "/pvc")
            if last["current_step"] in wanted:
                return last
            time.sleep(0.05)
        raise AssertionError(f"timed out waiting for step {wanted}; "
                             f"last={last['current_step']}")

    def wait_receipt(self, receipt_id, wanted_status, timeout=30.0):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            _, last = self.call("GET", "/pvc")
            rc = next((r for r in last["receipts"]
                       if r["receipt_id"] == receipt_id), None)
            if rc and rc["status"] == wanted_status:
                return last, rc
            time.sleep(0.05)
        raise AssertionError(
            f"receipt #{receipt_id} never became {wanted_status}; last={last}")


def check(name: str, cond: bool, detail: str = "") -> None:
    if cond:
        print(f"  {PASS} {name}" + (f" — {detail}" if detail else ""))
    else:
        print(f"  {FAIL} {name}" + (f" — {detail}" if detail else ""))
        raise SystemExit(1)


def main() -> None:
    base = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
    c = Client(base)

    print(f"{INFO} reset drill to a clean 10 GiB PVC")
    st, body = c.call("POST", "/admin/reset")
    assert st == 200, body
    check("initial disk and filesystem both 10 GiB",
          body["disk_capacity_gib"] == 10 and body["fs_capacity_gib"] == 10
          and body["target_gib"] == 10)
    check("no expansion counted yet",
          body["disk_expand_count"] == 0 and body["fs_expand_count"] == 0)

    # A write fully inside 10 GiB is accepted; straddling the edge is refused.
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 9 * GIB, "length": 4096})
    check("write fully inside fs capacity accepted",
          st == 200 and w["accepted"] is True)
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 10 * GIB - 10, "length": 20})
    check("write crossing fs boundary rejected whole",
          st == 200 and w["accepted"] is False and "filesystem" in w["reason"])

    # ------------------------------------------------ scenario 1: raise mid-flight
    print(f"\n{INFO} scenario 1: first expansion 10 -> 12 GiB, then raise to 14 "
          "while only the disk has grown")
    st, rc12 = c.call("POST", "/pvc/expand", {"target_gib": 12})
    check("expand accepted with receipt", st == 201 and rc12["status"] == "pending",
          f"receipt #{rc12['receipt_id']}")
    st = c.wait_step("disk_resizing")
    print(f"    {INFO} worker is in {st['current_step']} "
          f"(target={st['target_gib']} GiB)")

    # During disk resize, the Pod still sees the old 10 GiB filesystem.
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 10 * GIB, "length": 4096})
    check("cannot write new space before disk resize finishes",
          w["accepted"] is False)

    # Wait for the window: disk grown, filesystem not yet.
    st = c.wait_step("fs_resizing")
    check("cloud disk already 12 GiB while filesystem still 10 GiB",
          st["disk_capacity_gib"] == 12 and st["fs_capacity_gib"] == 10,
          f"step={st['current_step']}")
    check("disk expansion counted once", st["disk_expand_count"] == 1)

    # Even with a 12 GiB disk, the Pod cannot touch bytes beyond 10 GiB.
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 11 * GIB, "length": 4096})
    check("disk grown but fs not: write beyond 10 GiB still rejected",
          w["accepted"] is False, f"fs={w['fs_capacity_bytes'] // GIB} GiB")

    # Operator raises the target before the filesystem step finishes.
    st, rc14 = c.call("POST", "/pvc/expand",
                      {"target_gib": 14, "idempotency_key": "drill-14"})
    check("higher target accepted mid-flight",
          st == 201 and rc14["target_gib"] == 14)
    st, status = c.call("GET", "/pvc")
    rc12_now = next(r for r in status["receipts"]
                    if r["receipt_id"] == rc12["receipt_id"])
    check("old in-flight receipt marked superseded",
          rc12_now["status"] == "superseded")

    # The fs resize in flight may land on 12 first; worker then continues to 14.
    status, _ = c.wait_receipt(rc14["receipt_id"], "completed")
    check("both layers eventually reach 14 GiB",
          status["disk_capacity_gib"] == 14
          and status["fs_capacity_gib"] == 14
          and status["current_step"] == "completed")
    check("filesystem expanded in two safe steps (12 capped by disk, then 14)",
          status["fs_expand_count"] == 2,
          f"fs_expand_count={status['fs_expand_count']}")
    check("filesystem never exceeded the backing cloud disk",
          status["fs_capacity_bytes"] <= status["disk_capacity_bytes"]
          and status["disk_capacity_gib"] == 14)

    # NOW the Pod can write into the formerly unreachable region.
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 13 * GIB, "length": 4096})
    check("new space writable only after filesystem extension",
          w["accepted"] is True)

    # ------------------------------------------------ monotonicity rules
    print(f"\n{INFO} monotonicity: old receipts/lower targets cannot shrink anything")
    st, err = c.call("POST", "/pvc/expand", {"target_gib": 12})
    check("lower target rejected with 409", st == 409 and "upward" in err["detail"])
    st, err = c.call("POST", "/pvc/expand",
                     {"target_gib": 10, "idempotency_key": "drill-14"})
    check("replaying an old key with a lower target rejected", st == 409)
    st, replay = c.call("POST", "/pvc/expand",
                        {"target_gib": 14, "idempotency_key": "drill-14"})
    check("idempotent replay returns the original receipt, no new one",
          st == 200 and replay["receipt_id"] == rc14["receipt_id"])

    # ------------------------------------------------ scenario 2: fs failure + retry
    print(f"\n{INFO} scenario 2: 14 -> 16 GiB with an injected filesystem failure")
    st, arm = c.call("PATCH", "/config/failures",
                     {"fail_next_fs_expansions": 1,
                      "fail_next_disk_expansions": 0})
    check("failure injection armed", st == 200 and arm["fail_next_fs_expansions"] == 1)
    st, rc16 = c.call("POST", "/pvc/expand", {"target_gib": 16})
    check("16 GiB expansion accepted", st == 201)

    st = c.wait_step("fs_resize_failed")
    check("filesystem step blocked after failure",
          st["blocked_step"] == "fs_resize_failed"
          and st["last_error"] is not None)
    check("cloud-disk growth retained despite fs failure (16 GiB disk)",
          st["disk_capacity_gib"] == 16)
    check("filesystem stays at 14 GiB; Pod keeps the old write ceiling",
          st["fs_capacity_gib"] == 14)
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 15 * GIB, "length": 4096})
    check("write into ungrown filesystem region rejected", w["accepted"] is False)
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 13 * GIB, "length": 4096})
    check("write inside old filesystem still works", w["accepted"] is True)

    before = c.call("GET", "/pvc")[1]
    st, retry_rc = c.call("POST", "/pvc/retry")
    check("retry returns the same pending receipt",
          retry_rc["receipt_id"] == rc16["receipt_id"]
          and retry_rc["status"] == "pending")
    status, _ = c.wait_receipt(rc16["receipt_id"], "completed")
    check("after retry only the fs step ran: disk count unchanged, fs reached 16",
          status["disk_capacity_gib"] == 16
          and status["fs_capacity_gib"] == 16
          and status["disk_expand_count"] == before["disk_expand_count"]
          and status["fs_expand_count"] == before["fs_expand_count"] + 1)
    st, w = c.call("POST", "/pvc/trial-write",
                   {"offset": 15 * GIB, "length": 4096})
    check("new region writable after successful retry", w["accepted"] is True)

    # Retrying with nothing blocked is harmless (idempotent).
    st, retry_again = c.call("POST", "/pvc/retry")
    check("retry while idle returns active/completed receipt without error",
          st == 200 and retry_again["receipt_id"] == rc16["receipt_id"])

    # Same-target replay after completion creates nothing new.
    st, same = c.call("POST", "/pvc/expand", {"target_gib": 16})
    check("same-target request returns existing receipt (no duplicate work)",
          st == 200 and same["receipt_id"] == rc16["receipt_id"])

    final = c.call("GET", "/pvc")[1]
    print(f"\n{INFO} phase history (newest last):")
    for ev in final["phase_history"]:
        print(f"    {ev['at'][11:19]} {ev['step']:<20} {ev['detail']}")
    print(f"\n{PASS} ALL CHECKS PASSED "
          f"(disk expansions={final['disk_expand_count']}, "
          f"fs expansions={final['fs_expand_count']}, "
          f"receipts={len(final['receipts'])}, writes={len(final['writes'])})")


if __name__ == "__main__":
    main()
