"""FastAPI entrypoint for the single-PVC CSI expansion drill."""
from __future__ import annotations

import contextlib
from asyncio import create_task

from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse

from . import config
from .models import (
    ConfigResponse,
    ExpandRequest,
    FailureInjection,
    Receipt,
    StatusResponse,
    WriteRequest,
    WriteResponse,
)
from .store import ConflictError, PvcStore, UnprocessableError

store = PvcStore(config.INITIAL_GIB)


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    task = create_task(store.run_worker())
    try:
        yield
    finally:
        task.cancel()


app = FastAPI(
    title="Single-PVC CSI Expansion Drill",
    version="1.0.0",
    description=(
        "Simulate online expansion of one PVC with two layers: cloud disk "
        "(block volume) and filesystem. Operators raise the target capacity; "
        "delays and failures of each layer are injectable. Capacity only "
        "moves upward; retries only run the unfinished steps."
    ),
    lifespan=lifespan,
)


@app.exception_handler(ConflictError)
async def conflict_handler(_request, exc: ConflictError):
    return JSONResponse(status_code=409, content={"detail": str(exc)})


@app.exception_handler(UnprocessableError)
async def unprocessable_handler(_request, exc: UnprocessableError):
    return JSONResponse(status_code=422, content={"detail": str(exc)})


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}


@app.post("/pvc/expand", response_model=Receipt,
          summary="Raise target capacity (old receipts cannot lower it)")
async def expand(body: ExpandRequest, response: Response):
    rc, created = await store.expand(body.target_gib, body.idempotency_key)
    # 201 for a genuinely new receipt, 200 for replays / same-target no-ops.
    response.status_code = 201 if created else 200
    return rc


@app.post("/pvc/retry", response_model=Receipt,
          summary="Resume from a failed step; only unfinished work runs")
async def retry_expansion():
    return await store.retry()


@app.get("/pvc", response_model=StatusResponse,
         summary="Target, two-layer capacities, blocked step, fs expand count")
async def get_status():
    return await store.snapshot()


@app.post("/pvc/trial-write", response_model=WriteResponse,
          summary="Write a sample range; accepted only if it fully fits in "
                  "the *filesystem* capacity")
async def trial_write(body: WriteRequest):
    return await store.trial_write(body.offset, body.length, body.pattern)


@app.get("/config", response_model=ConfigResponse, summary="Drill timing/failure config")
async def get_config():
    return store.config_snapshot()


@app.patch("/config/failures", response_model=FailureInjection,
           summary="Arm simulated failures for the next N resizes per layer")
async def arm_failures(body: FailureInjection):
    return await store.inject_failures(body)


@app.post("/admin/reset", status_code=200,
          summary="Reset the drill to a fresh PVC at the configured initial size")
async def reset_drill():
    async with store.lock:
        store.reset(config.INITIAL_GIB)
    store.wake.set()
    return {"detail": "reset", **(await store.snapshot())}
