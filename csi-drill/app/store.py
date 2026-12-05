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

Restart model
-------------
All state is persisted atomically to a JSON state file after every mutation,
so stopping and reopening the service (in the same process with a *new event
loop*, or as a brand-new process/container) keeps:

* the effective two-layer capacities,
* every receipt (with its original id and timestamps),
* the successful disk/filesystem expansion counts,
* the failure-injection budgets and any blocked ``*_failed`` step.

A step whose simulated delay is still in flight is handled per shutdown policy
(see ``config.SHUTDOWN_MODE``):

* ``settle``    -- wait for the step to finish at its original latency and
  persist its real effect; only then stop.
* ``interrupt`` -- cancel the step before it settles. No capacity changes, no
  expansion-count increment and **no injected failure is consumed**; after
  reopening the unfinished step is re-run from scratch.

A hard process kill while a step is in flight is recovered the same way as an
interrupt: the persisted ``*_resizing`` marker is rolled back to ``idle`` at
startup and the step re-runs.
"""
from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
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
_STATE_VERSION = 1


def _now() -> datetime:
    return datetime.now(timezone.utc)


class ConflictError(Exception):
    """A 409-class business rule violation."""


class UnprocessableError(Exception):
    """A 422-class request that the drill refuses to process."""


class PvcStore:
    """Holds the whole drill state; all mutations happen under one lock.

    The lock and wake event are bound lazily to the running event loop, so the
    same store instance survives being stopped in one loop and restarted in
    another (e.g. uvicorn reloaded inside one Python process).
    """

    def __init__(self, initial_gib: int, state_dir: Optional[str] = None) -> None:
        self._initial_gib = initial_gib
        self._state_path = self._resolve_state_path(state_dir)
        # Loop-bound primitives; created on first use inside a running loop.
        self._lock: Optional[asyncio.Lock] = None
        self.wake: Optional[asyncio.Event] = None
        self._worker_done: Optional[asyncio.Event] = None
        self._bound_loop: Optional[asyncio.AbstractEventLoop] = None
        self._worker_task: Optional[asyncio.Task] = None
        self._stopping = False
        if not self._load():
            self.reset(initial_gib)
            self._persist()

    # ====================================================== state persistence
    @staticmethod
    def _resolve_state_path(state_dir: Optional[str]) -> Path:
        candidates = (
            [state_dir] if state_dir
            else [config.STATE_DIR, str(Path.cwd() / "data")]
        )
        last_error: Optional[OSError] = None
        for candidate in candidates:
            directory = Path(candidate)
            try:
                directory.mkdir(parents=True, exist_ok=True)
                probe = directory / ".write-probe"
                probe.touch()
                probe.unlink()
                return directory / config.STATE_FILENAME
            except OSError as exc:  # pragma: no cover - environment dependent
                last_error = exc
        raise RuntimeError(
            f"no writable state directory (tried {candidates}): {last_error}"
        )

    def _persist(self) -> None:
        """Atomically write the full drill state (sync IO; JSON is tiny)."""
        payload = {
            "version": _STATE_VERSION,
            "initial_bytes": self.initial_bytes,
            "disk_bytes": self.disk_bytes,
            "fs_bytes": self.fs_bytes,
            "target_bytes": self.target_bytes,
            "step": self.step,
            "fail_next_disk": self.fail_next_disk,
            "fail_next_fs": self.fail_next_fs,
            "last_error": self.last_error,
            "disk_expand_count": self.disk_expand_count,
            "fs_expand_count": self.fs_expand_count,
            "next_id": self._next_id,
            "active_receipt_id": self.active_receipt_id,
            "pending_disk_target": self._pending_disk_target,
            "pending_fs_target": self._pending_fs_target,
            "receipts": [r.model_dump(mode="json") for r in self._receipts],
            "idempotency": dict(self._idempotency),
            "history": [e.model_dump(mode="json") for e in self.history],
            "writes": [w.model_dump(mode="json") for w in self.writes],
        }
        tmp_path = self._state_path.with_name(self._state_path.name + ".tmp")
        try:
            with open(tmp_path, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False, indent=2)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self._state_path)
        except OSError:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    def _load(self) -> bool:
        """Load persisted state. Returns False when no valid state file exists."""
        if not self._state_path.exists():
            return False
        try:
            data = json.loads(self._state_path.read_text(encoding="utf-8"))
            if data.get("version") != _STATE_VERSION:
                raise ValueError(f"unsupported state version {data.get('version')!r}")
            self.initial_bytes = data["initial_bytes"]
            self.disk_bytes = data["disk_bytes"]
            self.fs_bytes = data["fs_bytes"]
            self.target_bytes = data["target_bytes"]
            self.step: StepName = data["step"]
            self.fail_next_disk = data["fail_next_disk"]
            self.fail_next_fs = data["fail_next_fs"]
            self.last_error = data["last_error"]
            self.disk_expand_count = data["disk_expand_count"]
            self.fs_expand_count = data["fs_expand_count"]
            self._next_id = data["next_id"]
            self.active_receipt_id = data["active_receipt_id"]
            self._pending_disk_target = data["pending_disk_target"]
            self._pending_fs_target = data["pending_fs_target"]
            self._receipts = [
                Receipt.model_validate(item) for item in data["receipts"]
            ]
            self._idempotency = dict(data["idempotency"])
            self.history = [
                PhaseEvent.model_validate(item) for item in data["history"]
            ]
            self.writes = [
                WriteRecord.model_validate(item) for item in data["writes"]
            ]
            return True
        except (OSError, ValueError, KeyError, TypeError) as exc:
            # A corrupt state file must not kill the drill: park it and start
            # fresh so the operator still has a working service.
            backup = self._state_path.with_name(self._state_path.name + ".corrupt")
            try:
                os.replace(self._state_path, backup)
            except OSError:
                pass
            print(f"[csi-drill] state file unreadable ({exc}); starting fresh",
                  flush=True)
            return False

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

    def flush_state(self) -> None:
        """Public hook for a final durable snapshot during process shutdown."""
        self._persist()

    # --------------------------------------------------------- loop lifecycle
    def _bind_loop(self) -> None:
        """(Re)create loop-bound primitives when the running loop changes."""
        loop = asyncio.get_running_loop()
        if self._bound_loop is not loop:
            self._lock = asyncio.Lock()
            self.wake = asyncio.Event()
            self._worker_done = asyncio.Event()
            self._bound_loop = loop
            self._worker_task = None
            self._stopping = False

    @property
    def lock(self) -> asyncio.Lock:
        self._bind_loop()
        assert self._lock is not None
        return self._lock

    async def start(self) -> None:
        """Start (or restart) the background worker in the current loop."""
        self._bind_loop()
        if self._worker_task is not None and not self._worker_task.done():
            return
        self._stopping = False
        self._worker_done.clear()
        async with self._lock:
            # A step persisted as in-flight means its effect never landed
            # (hard kill, or an interrupt on the previous incarnation).
            self._rollback_inflight_locked("service start")
        assert self.wake is not None
        self._worker_task = asyncio.create_task(self.run_worker())
        self.wake.set()

    async def stop(self, mode: Optional[str] = None) -> None:
        """Stop the worker.

        ``settle`` (default, configurable via ``CSI_SHUTDOWN_MODE``) lets an
        in-flight step finish at its original latency and persists the effect.
        ``interrupt`` cancels the in-flight step: no effect, no failure-budget
        consumption; it re-runs after the next start.
        """
        policy = (mode or config.SHUTDOWN_MODE or "settle").strip().lower()
        if policy not in ("settle", "interrupt"):
            policy = "settle"
        task = self._worker_task
        if task is None or task.done():
            self._stopping = True
            self._worker_task = None
            return

        self._stopping = True
        assert self.wake is not None and self._worker_done is not None
        self.wake.set()  # let a waiting worker observe the stopping flag

        interrupted = policy == "interrupt"
        if policy == "settle":
            # Never cancel the worker: an in-flight step finishes its original
            # latency and persists its real effect. An explicit timeout keeps
            # the process from hanging forever; on timeout we interrupt.
            try:
                await asyncio.wait_for(
                    self._worker_done.wait(), timeout=config.SHUTDOWN_TIMEOUT_S
                )
            except asyncio.TimeoutError:
                interrupted = True

        if interrupted:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            async with self._lock:
                self._rollback_inflight_locked(
                    "service stop (interrupt after settle timeout)"
                    if policy == "settle"
                    else "service stop (interrupt)"
                )
        self._worker_task = None

    def _rollback_inflight_locked(self, reason: str) -> None:
        """Undo an in-flight step that never settled. Failure budgets stay."""
        if self.step not in ("disk_resizing", "fs_resizing"):
            return
        layer = (
            "cloud-disk" if self.step == "disk_resizing" else "filesystem"
        )
        self._pending_disk_target = None
        self._pending_fs_target = None
        self.step = "idle"
        self.last_error = None
        self._record(
            "idle",
            f"{reason}: in-flight {layer} resize had no effect and will be "
            "re-run; injected failure budget and effective capacities retained",
        )
        self._persist()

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

    # ------------------------------------------------------------- expansions
    async def expand(
        self, target_gib: int, idempotency_key: Optional[str]
    ) -> Tuple[Receipt, bool]:
        """Submit (or replay) a target-capacity request.

        Returns ``(receipt, created)``.
        """
        self._bind_loop()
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
            self._persist()
        self.wake.set()
        return rc, True

    async def retry(self) -> Receipt:
        """Resume after a failed step. Harmless no-op when nothing is blocked."""
        self._bind_loop()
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
                (r for r in self._receipts
                 if r.receipt_id == self.active_receipt_id),
                None,
            )
            if active is None:  # defensive: keep returning a real receipt
                active = self._receipts[-1]
            self._persist()
        self.wake.set()
        return active

    # --------------------------------------------------------- failure inject
    async def inject_failures(self, body: FailureInjection) -> FailureInjection:
        self._bind_loop()
        async with self._lock:
            self.fail_next_disk = body.fail_next_disk_expansions
            self.fail_next_fs = body.fail_next_fs_expansions
            self._record(
                self.step,
                f"failure injection armed: next {self.fail_next_disk} disk / "
                f"{self.fail_next_fs} filesystem resize(s) will fail",
            )
            self._persist()
        return body

    # ------------------------------------------------------------- trial write
    async def trial_write(self, offset: int, length: int, pattern: int):
        self._bind_loop()
        if length > config.MAX_WRITE_BYTES:
            raise UnprocessableError(
                f"length {length} exceeds drill cap {config.MAX_WRITE_BYTES} bytes"
            )
        end = offset + length
        async with self._lock:
            # The filesystem capacity is the only write ceiling, and it does
            # not move while a filesystem resize is still in flight: trial
            # writes keep judging against the old size until the step settles.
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
            self._persist()
            return {
                "accepted": True,
                "reason": None,
                "written": rec,
                "fs_capacity_bytes": self.fs_bytes,
            }

    # -------------------------------------------------------------- snapshots
    async def snapshot(self) -> dict:
        self._bind_loop()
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
            "shutdown_mode": config.SHUTDOWN_MODE,
            "state_file": str(self._state_path),
        }

    # ================================================================= worker
    async def run_worker(self) -> None:
        """Single background worker driving the two-step state machine."""
        assert self._worker_done is not None
        try:
            while True:
                # Wait for work, but poll so config changes are also picked up.
                try:
                    await asyncio.wait_for(
                        self.wake.wait(), timeout=config.WORKER_POLL_INTERVAL
                    )
                except asyncio.TimeoutError:
                    pass
                self.wake.clear()
                # A tick that completes an in-flight step must run even while
                # stopping (settle mode): only starting *new* work is gated,
                # inside _worker_tick. Run one final tick after the loop
                # condition fails so the sleeping step's effect always lands.
                if self._stopping:
                    await self._worker_tick()
                    break
                await self._worker_tick()
        except asyncio.CancelledError:
            # Interrupt mode: stop() rolls the in-flight step back under the
            # lock after this task ends. Swallow so the cancellation is clean.
            pass
        finally:
            self._worker_done.set()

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
                    self._persist()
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
                self._persist()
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
                    self._persist()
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
                self._persist()
                return

            # ----- start the next still-unfinished step ----------------------
            if step in ("idle", "completed", "disk_resize_failed",
                        "fs_resize_failed"):
                if step.endswith("_failed"):
                    return  # blocked: wait for explicit retry
                # While shutting down, never start fresh work; an already
                # sleeping step above is still allowed to settle.
                if self._stopping:
                    return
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
                        self._persist()
                    return
                self._persist()
                sleep_for = delay
            else:
                return

        # Sleep *outside* the lock so operators can raise targets meanwhile.
        # Cancelling this sleep (interrupt shutdown) applies no effect; the
        # persisted *_resizing marker is rolled back when stop() finishes.
        await asyncio.sleep(sleep_for)
        self.wake.set()
