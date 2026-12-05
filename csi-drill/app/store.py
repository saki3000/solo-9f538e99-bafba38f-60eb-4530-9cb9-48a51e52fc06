"""In-memory state of the single PVC and the expansion worker.

Two-layer capacity model
------------------------
* ``disk_bytes`` -- effective cloud-disk (block volume) capacity.
* ``fs_bytes``   -- effective filesystem capacity; this is all the Pod can
  actually write to. A successful disk resize grows only ``disk_bytes``; the
  new space becomes writable only after a successful filesystem resize.

Monotonicity rules
------------------
* Neither layer ever shrinks.
* A new target may only raise the current target; lowering it (including
  replaying an old receipt) is rejected with 409.
* A failed filesystem resize leaves the already-grown cloud disk in place and
  leaves ``fs_bytes`` untouched, so the Pod keeps writing at the old size.
* Retries only execute the steps whose effect is not already present: if the
  disk already covers the target, the disk step is skipped.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

from . import config
from .models import (
    FailureInjection,
    PhaseEvent,
    Receipt,
    StepName,
    WriteRecord,
)

_HISTORY_LIMIT = 50
_WRITES_LIMIT = 200


def _now() -> datetime:
    return datetime.now(timezone.utc)


class ConflictError(Exception):
    """A 409-class business rule violation."""


class UnprocessableError(Exception):
    """A 422-class request that the drill refuses to process."""


class PvcStore:
    """Holds the whole drill state; all mutations happen under one lock."""

    def __init__(self, initial_gib: int) -> None:
        self._lock = asyncio.Lock()
        self.wake = asyncio.Event()
        self.reset(initial_gib)

    # ------------------------------------------------------------------ reset
    def reset(self, initial_gib: int) -> None:
        initial = initial_gib * config.GIB
        self.initial_bytes = initial
        self.disk_bytes = initial
        self.fs_bytes = initial
        self.target_bytes = initial
        self.step: StepName = "idle"
        self.fail_next_disk = 0
        self.fail_next_fs = 0
        self.last_error: Optional[str] = None
        self.disk_expand_count = 0
        self.fs_expand_count = 0
        self._receipts: List[Receipt] = []
        self._idempotency: Dict[str, int] = {}
        self._next_id = 1
        self.active_receipt_id: Optional[int] = None
        self.history: List[PhaseEvent] = []
        self.writes: List[WriteRecord] = []
        # In-flight step intent (the value a sleeping worker is growing toward).
        self._pending_disk_target: Optional[int] = None
        self._pending_fs_target: Optional[int] = None
        self._record("idle", f"PVC initialised at {initial_gib} GiB on both layers")

    # ---------------------------------------------------------------- helpers
    def _record(self, step: StepName, detail: str) -> None:
        self.history.append(PhaseEvent(at=_now(), step=step, detail=detail))
        if len(self.history) > _HISTORY_LIMIT:
            del self.history[:-_HISTORY_LIMIT]

    def _settle_receipts_locked(self) -> None:
        """Mark receipts completed once the *filesystem* reached their target."""
        for idx, rc in enumerate(self._receipts):
            if rc.status == "pending" and rc.target_bytes <= self.fs_bytes:
                self._receipts[idx] = rc.model_copy(
                    update={"status": "completed", "updated_at": _now()}
                )
        if self.active_receipt_id is not None:
            active = next(
                (r for r in self._receipts if r.receipt_id == self.active_receipt_id),
                None,
            )
            if active is not None and active.status != "pending":
                self.active_receipt_id = None

    @property
    def lock(self) -> asyncio.Lock:
        return self._lock

    # ------------------------------------------------------------- expansions
    async def expand(
        self, target_gib: int, idempotency_key: Optional[str]
    ) -> Tuple[Receipt, bool]:
        """Submit (or replay) a target-capacity request.

        Returns ``(receipt, created)``.
        """
        target = target_gib * config.GIB
        async with self._lock:
            # Idempotency-key replay: never mutates current target.
            if idempotency_key is not None:
                existing_id = self._idempotency.get(idempotency_key)
                if existing_id is not None:
                    existing = next(
                        r for r in self._receipts if r.receipt_id == existing_id
                    )
                    if existing.target_gib != target_gib:
                        raise ConflictError(
                            f"idempotency_key {idempotency_key!r} already used "
                            f"with target {existing.target_gib} GiB"
                        )
                    return existing, False

            # Cannot lower the current target nor any effective capacity.
            floor = max(self.target_bytes, self.disk_bytes)
            if target < floor:
                raise ConflictError(
                    f"target {target_gib} GiB is below the current floor "
                    f"({floor // config.GIB} GiB target/disk); capacity only "
                    "moves upward"
                )

            # Nothing to do: find a receipt already carrying this target.
            if target == self.target_bytes:
                same = next(
                    (r for r in self._receipts if r.target_bytes == target),
                    None,
                )
                if same is not None:
                    return same, False
                raise ConflictError(
                    f"target {target_gib} GiB already effective on both layers; "
                    "no expansion needed"
                )

            # A genuinely higher target supersedes every pending receipt.
            now = _now()
            for idx, rc in enumerate(self._receipts):
                if rc.status == "pending":
                    self._receipts[idx] = rc.model_copy(
                        update={"status": "superseded", "updated_at": now}
                    )

            rc = Receipt(
                receipt_id=self._next_id,
                idempotency_key=idempotency_key,
                target_gib=target_gib,
                target_bytes=target,
                status="pending",
                created_at=now,
                updated_at=now,
            )
            self._next_id += 1
            self._receipts.append(rc)
            if idempotency_key is not None:
                self._idempotency[idempotency_key] = rc.receipt_id
            self.active_receipt_id = rc.receipt_id
            self.target_bytes = target
            self.last_error = None
            # A higher target arriving while a step is already in flight is
            # folded into that step. A disk resize can simply grow further;
            # a filesystem resize can never exceed the backing disk, so it is
            # capped at the current disk size and the remainder runs later.
            if self.step == "disk_resizing":
                self._pending_disk_target = target
                note = " (folded into in-flight disk resize)"
            elif self.step == "fs_resizing":
                capped = min(target, self.disk_bytes)
                self._pending_fs_target = capped
                if capped < target:
                    note = (f" (fs resize capped at {capped // config.GIB} GiB "
                            "= current disk size; disk must grow first)")
                else:
                    note = " (folded into in-flight filesystem resize)"
            else:
                note = ""
            self._record(
                self.step,
                f"receipt #{rc.receipt_id} raised target to {target_gib} GiB{note}",
            )
        self.wake.set()
        return rc, True

    async def retry(self) -> Receipt:
        """Resume after a failed step. Harmless no-op when nothing is blocked."""
        async with self._lock:
            if self.step not in ("disk_resize_failed", "fs_resize_failed"):
                # Idle/completed: nothing to resume. Return the latest receipt
                # so callers can still observe state; 409 only if never used.
                if not self._receipts:
                    raise ConflictError("no expansion has been requested yet")
                return self._receipts[-1]
            blocked = self.step
            self.step = "idle"
            self.last_error = None
            self._pending_disk_target = None
            self._pending_fs_target = None
            self._record("idle", f"retry requested; resuming from {blocked}")
            active = next(
                r for r in self._receipts
                if r.receipt_id == self.active_receipt_id
            )
        self.wake.set()
        return active

    # --------------------------------------------------------- failure inject
    async def inject_failures(self, body: FailureInjection) -> FailureInjection:
        async with self._lock:
            self.fail_next_disk = body.fail_next_disk_expansions
            self.fail_next_fs = body.fail_next_fs_expansions
            self._record(
                self.step,
                f"failure injection armed: next {self.fail_next_disk} disk / "
                f"{self.fail_next_fs} filesystem resize(s) will fail",
            )
        return body

    # ------------------------------------------------------------- trial write
    async def trial_write(self, offset: int, length: int, pattern: int):
        if length > config.MAX_WRITE_BYTES:
            raise UnprocessableError(
                f"length {length} exceeds drill cap {config.MAX_WRITE_BYTES} bytes"
            )
        end = offset + length
        async with self._lock:
            if end > self.fs_bytes:
                return {
                    "accepted": False,
                    "reason": (
                        f"write range [{offset}, {end}) exceeds filesystem "
                        f"capacity {self.fs_bytes} bytes; cloud disk may be "
                        "larger but the filesystem has not been extended"
                    ),
                    "written": None,
                    "fs_capacity_bytes": self.fs_bytes,
                }
            rec = WriteRecord(
                offset=offset,
                length=length,
                end=end,
                pattern=pattern,
                receipt_id_at_write=self.active_receipt_id,
            )
            self.writes.append(rec)
            if len(self.writes) > _WRITES_LIMIT:
                del self.writes[:-_WRITES_LIMIT]
            return {
                "accepted": True,
                "reason": None,
                "written": rec,
                "fs_capacity_bytes": self.fs_bytes,
            }

    # -------------------------------------------------------------- snapshots
    async def snapshot(self) -> dict:
        async with self._lock:
            blocked = self.step if self.step.endswith("_failed") else None
            return {
                "disk_capacity_gib": self.disk_bytes // config.GIB,
                "disk_capacity_bytes": self.disk_bytes,
                "fs_capacity_gib": self.fs_bytes // config.GIB,
                "fs_capacity_bytes": self.fs_bytes,
                "target_gib": self.target_bytes // config.GIB,
                "target_bytes": self.target_bytes,
                "current_step": self.step,
                "blocked_step": blocked,
                "last_error": self.last_error,
                "fs_expand_count": self.fs_expand_count,
                "disk_expand_count": self.disk_expand_count,
                "active_receipt_id": self.active_receipt_id,
                "receipts": [r.model_copy() for r in self._receipts],
                "phase_history": list(self.history),
                "writes": list(self.writes),
            }

    def config_snapshot(self) -> dict:
        return {
            "disk_resize_delay_s": config.DISK_RESIZE_DELAY,
            "fs_resize_delay_s": config.FS_RESIZE_DELAY,
            "worker_poll_interval_s": config.WORKER_POLL_INTERVAL,
            "fail_next_fs_expansions": self.fail_next_fs,
            "fail_next_disk_expansions": self.fail_next_disk,
        }

    # ================================================================= worker
    async def run_worker(self) -> None:
        """Single background worker driving the two-step state machine."""
        while True:
            # Wait for work, but poll so config changes are also picked up.
            try:
                await asyncio.wait_for(
                    self.wake.wait(), timeout=config.WORKER_POLL_INTERVAL
                )
            except asyncio.TimeoutError:
                pass
            self.wake.clear()
            await self._worker_tick()

    async def _worker_tick(self) -> None:
        async with self._lock:
            step = self.step
            target = self.target_bytes

            # ----- complete an in-flight disk resize that finished sleeping --
            if step == "disk_resizing":
                pending = self._pending_disk_target
                self._pending_disk_target = None
                if self.fail_next_disk > 0:
                    self.fail_next_disk -= 1
                    self.step = "disk_resize_failed"
                    self.last_error = (
                        "simulated cloud-disk resize failure: disk stayed at "
                        f"{self.disk_bytes // config.GIB} GiB"
                    )
                    self._record(self.step, self.last_error)
                    return
                self.disk_bytes = pending  # type: ignore[assignment]
                self.disk_expand_count += 1
                self.step = "idle"
                self._record(
                    "idle",
                    f"cloud disk extended to {self.disk_bytes // config.GIB} GiB "
                    f"(count={self.disk_expand_count}); filesystem still "
                    f"{self.fs_bytes // config.GIB} GiB",
                )
                return

            # ----- complete an in-flight filesystem resize -------------------
            if step == "fs_resizing":
                pending = self._pending_fs_target
                self._pending_fs_target = None
                if self.fail_next_fs > 0:
                    self.fail_next_fs -= 1
                    self.step = "fs_resize_failed"
                    self.last_error = (
                        "simulated filesystem resize failure: disk keeps "
                        f"{self.disk_bytes // config.GIB} GiB but filesystem "
                        f"stays at {self.fs_bytes // config.GIB} GiB; Pod "
                        "writes remain bounded by the old filesystem"
                    )
                    self._record(self.step, self.last_error)
                    return
                self.fs_bytes = pending  # type: ignore[assignment]
                self.fs_expand_count += 1
                self._settle_receipts_locked()
                if self.target_bytes <= self.fs_bytes:
                    self.step = "completed"
                    detail = (
                        f"filesystem extended to {self.fs_bytes // config.GIB} GiB "
                        f"(count={self.fs_expand_count}); target fully reached"
                    )
                else:
                    self.step = "idle"
                    detail = (
                        f"filesystem extended to {self.fs_bytes // config.GIB} GiB "
                        f"(count={self.fs_expand_count}); higher target pending"
                    )
                self._record(self.step, detail)
                return

            # ----- start the next still-unfinished step ----------------------
            if step in ("idle", "completed", "disk_resize_failed",
                        "fs_resize_failed"):
                if step.endswith("_failed"):
                    return  # blocked: wait for explicit retry
                if target > self.disk_bytes:
                    self.step = "disk_resizing"
                    self._pending_disk_target = target
                    delay = config.DISK_RESIZE_DELAY
                    self._record(
                        self.step,
                        f"resizing cloud disk {self.disk_bytes // config.GIB} -> "
                        f"{target // config.GIB} GiB (eta {delay}s)",
                    )
                elif target > self.fs_bytes:
                    # Defensive cap: the filesystem cannot extend past the
                    # backing cloud disk even if the target asks for more.
                    fs_target = min(target, self.disk_bytes)
                    self.step = "fs_resizing"
                    self._pending_fs_target = fs_target
                    delay = config.FS_RESIZE_DELAY
                    self._record(
                        self.step,
                        f"resizing filesystem {self.fs_bytes // config.GIB} -> "
                        f"{fs_target // config.GIB} GiB (eta {delay}s)",
                    )
                else:
                    if self.step != "completed":
                        self.step = "completed"
                    return
                sleep_for = delay
            else:
                return

        # Sleep *outside* the lock so operators can raise targets meanwhile.
        await asyncio.sleep(sleep_for)
        self.wake.set()
