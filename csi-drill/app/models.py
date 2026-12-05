"""Pydantic request/response schemas.

Capacity fields exposed over HTTP are integer GiB. Bytes are included in
status responses for exact accounting.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import List, Literal, Optional

from pydantic import BaseModel, Field

# Receipt lifecycle:
#   pending    - accepted, at least one expansion step still unfinished
#   completed  - both cloud disk and filesystem reached this target
#   superseded - a newer, larger target was accepted before this one finished
ReceiptStatus = Literal["pending", "completed", "superseded"]

# Expansion step names surfaced to the operator.
StepName = Literal[
    "idle",
    "disk_resizing",
    "disk_resize_failed",
    "fs_resizing",
    "fs_resize_failed",
    "completed",
]


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class ExpandRequest(BaseModel):
    target_gib: int = Field(..., ge=1, description="Desired PVC capacity in GiB")
    idempotency_key: Optional[str] = Field(
        default=None,
        max_length=128,
        description="Replaying the same key returns the original receipt "
        "without creating a new one.",
    )


class Receipt(BaseModel):
    receipt_id: int
    idempotency_key: Optional[str]
    target_gib: int
    target_bytes: int
    status: ReceiptStatus
    created_at: datetime
    updated_at: datetime
    failure: Optional[str] = None


class WriteRequest(BaseModel):
    offset: int = Field(..., ge=0, description="Write offset inside the volume, bytes")
    length: int = Field(..., ge=1, description="Bytes to write; the whole range "
                                                "must fit in the filesystem capacity")
    pattern: int = Field(default=0x5A, ge=0, le=255)


class WriteRecord(BaseModel):
    offset: int
    length: int
    end: int
    pattern: int
    receipt_id_at_write: Optional[int] = None


class WriteResponse(BaseModel):
    accepted: bool
    reason: Optional[str]
    written: Optional[WriteRecord]
    fs_capacity_bytes: int


class PhaseEvent(BaseModel):
    at: datetime
    step: StepName
    detail: str


class StatusResponse(BaseModel):
    disk_capacity_gib: int
    disk_capacity_bytes: int
    fs_capacity_gib: int
    fs_capacity_bytes: int
    target_gib: int
    target_bytes: int
    current_step: StepName
    blocked_step: Optional[StepName]
    last_error: Optional[str]
    fs_expand_count: int
    disk_expand_count: int
    active_receipt_id: Optional[int]
    receipts: List[Receipt]
    phase_history: List[PhaseEvent]
    writes: List[WriteRecord]


class ConfigResponse(BaseModel):
    disk_resize_delay_s: int
    fs_resize_delay_s: int
    worker_poll_interval_s: float
    fail_next_fs_expansions: int
    fail_next_disk_expansions: int
    shutdown_mode: str
    state_file: str


class FailureInjection(BaseModel):
    fail_next_fs_expansions: int = Field(default=0, ge=0, le=99)
    fail_next_disk_expansions: int = Field(default=0, ge=0, le=99)
