import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, StreamingResponse
from pathlib import Path

from .config import get_settings
from .gateways import ComponentSelection, select_components
from .s3_logs import LogLine, cleanup_stale_downloads, fetch_logs
from .timeline import build_executions, build_timeline, line_to_dict
from .user_api import UserApiError, UserNotFound, fetch_created_on

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
log = logging.getLogger("userjourney.api")

app = FastAPI(title="User Journey Logs")


@app.on_event("startup")
def _startup_cleanup():
    cleanup_stale_downloads(get_settings())

# (uuid, window_hours) -> (expires_at, created_on, lines, selection)
_cache: dict[tuple[str, int], tuple[float, datetime, list[LogLine], ComponentSelection]] = {}
_locks: dict[tuple[str, int], asyncio.Lock] = {}
_progress: dict[str, dict] = {}   # uuid -> latest status of the scan in flight


def _set_progress(uuid: str, message: str, done: int | None = None, total: int | None = None, finished=False):
    _progress[uuid] = {"message": message, "done": done, "total": total, "finished": finished}



async def _load(uuid: str, window_hours: int | None):
    s = get_settings()
    hours = window_hours or s.default_window_hours
    key = (uuid, hours)
    async with _locks.setdefault(key, asyncio.Lock()):
        hit = _cache.get(key)
        if hit and hit[0] > time.time():
            log.info("uuid=%s window=%sh: serving %d lines from in-memory cache", uuid, hours, len(hit[2]))
            return hit[1], hours, hit[2], hit[3]
        _set_progress(uuid, "Fetching user details…")
        try:
            created_on = await fetch_created_on(s, uuid)
        except UserNotFound:
            raise HTTPException(404, f"User {uuid} not found")
        except UserApiError as e:
            raise HTTPException(502, str(e))
        end = min(created_on + timedelta(hours=hours), datetime.now(timezone.utc))
        log.info("uuid=%s createdOn(UTC)=%s window=%sh -> searching logs from %s to %s",
                 uuid, created_on.isoformat(), hours, created_on.isoformat(), end.isoformat())
        if end <= created_on:
            log.warning("uuid=%s: window is empty (createdOn is in the future?)", uuid)
        _set_progress(uuid, "Checking the user's gateways to decide which services to scan…")
        selection = await select_components(s, uuid)
        log.info("uuid=%s scanning %d components: %s", uuid, len(selection.components), selection.components)
        lines = await asyncio.to_thread(fetch_logs, s, uuid, created_on, end, selection.components,
                                    lambda m, d=None, t=None: _set_progress(uuid, m, d, t))
        _set_progress(uuid, "Building timeline…", finished=True)
        log.info("uuid=%s: found %d log lines in %d services", uuid, len(lines),
                 len({l.component for l in lines}))
        _cache[key] = (time.time() + s.result_ttl_seconds, created_on, lines, selection)
        return created_on, hours, lines, selection


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(Path(__file__).parent / "static" / "index.html")


@app.get("/api/users/{uuid}/progress/stream")
async def progress_stream(uuid: str, request: Request):
    """Server-Sent Events: pushes a `progress` event whenever the scan status changes.
    The client closes the stream when it has its result."""
    async def gen():
        last = None
        idle = 0
        while not await request.is_disconnected():
            cur = _progress.get(uuid, {"message": "Starting…", "done": None, "total": None, "finished": False})
            if cur != last:
                last, idle = dict(cur), 0
                yield f"event: progress\ndata: {json.dumps(cur)}\n\n"
            else:
                idle += 1
                if idle % 50 == 0:   # keep-alive comment every ~15s so proxies don't drop the stream
                    yield ": ping\n\n"
            await asyncio.sleep(0.3)
    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/api/users/{uuid}/progress")
def progress(uuid: str):
    """What the backend is doing right now for this uuid (polled by the UI loader)."""
    return _progress.get(uuid, {"message": "Starting…", "done": None, "total": None, "finished": False})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/users/{uuid}/timeline")
async def timeline(uuid: str, window_hours: int | None = Query(None, ge=1, le=720)):
    created_on, hours, lines, selection = await _load(uuid, window_hours)
    return {
        "uuid": uuid,
        "created_on": created_on.isoformat(),
        "created_on_epoch_ms": int(created_on.timestamp() * 1000),
        "window_hours": hours,
        "components_scanned": selection.components,
        "gateways_contract_start": selection.gateways,
        "pydisagg_scanned": selection.pydisagg,
        "nsm_disagg_scanned": selection.nsm_disagg,
        "total_logs": len(lines),
        **build_timeline(lines),
    }


@app.get("/api/users/{uuid}/services/{service}/logs")
async def service_logs(
    uuid: str,
    service: str,
    window_hours: int | None = Query(None, ge=1, le=720),
    pod: str | None = None,
    trace_id: str | None = None,
    start: datetime | None = Query(None, description="only logs at/after this time (ISO, UTC)"),
    end: datetime | None = Query(None, description="only logs at/before this time (ISO, UTC)"),
    offset: int = Query(0, ge=0),
    limit: int = Query(1000, ge=1, le=10000),
):
    _, _, lines, _ = await _load(uuid, window_hours)
    sel = [l for l in lines if l.component == service and (pod is None or l.pod == pod)
           and (trace_id is None or l.trigger_id == trace_id)
           and (start is None or l.timestamp >= start) and (end is None or l.timestamp <= end)]
    if not sel:
        raise HTTPException(404, f"No logs for service {service}")
    return {
        "uuid": uuid,
        "service": service,
        "total": len(sel),
        "offset": offset,
        "logs": [line_to_dict(l) for l in sel[offset : offset + limit]],
    }


@app.get("/api/users/{uuid}/executions")
async def executions(
    uuid: str,
    window_hours: int | None = Query(None, ge=1, le=720),
    service: str | None = None,
):
    """List of service executions: [{service, startTimestamp, endTimestamp, timeTaken(ms), logFiles}]."""
    _, _, lines, _ = await _load(uuid, window_hours)
    if service:
        lines = [l for l in lines if l.component == service]
    return build_executions(lines, get_settings().execution_gap_seconds)
