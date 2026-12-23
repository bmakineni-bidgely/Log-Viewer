import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone

from dataclasses import dataclass, field

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, Response, StreamingResponse
from pathlib import Path

from .config import get_settings
from .http import close_http
from .gateways import ComponentSelection, select_components
from .s3_logs import LogLine, cleanup_stale_downloads, fetch_logs
from .timeline import build_executions, build_timeline, line_to_dict
from .user_api import UserApiError, UserNotFound, fetch_created_on

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
log = logging.getLogger("userjourney.api")

app = FastAPI(title="User Journey Logs")


class _GZip(GZipMiddleware):
    """gzip the JSON API (log JSON shrinks ~10x) but never the SSE progress stream."""
    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["path"].endswith("/progress/stream"):
            return await self.app(scope, receive, send)
        await super().__call__(scope, receive, send)


app.add_middleware(_GZip, minimum_size=1024)


@app.on_event("startup")
def _startup_cleanup():
    cleanup_stale_downloads(get_settings())


@app.on_event("shutdown")
async def _shutdown():
    await close_http()


@dataclass
class Entry:
    expires: float
    created_on: datetime
    hours: int
    lines: list[LogLine]
    selection: ComponentSelection
    by_comp: dict[str, list[LogLine]] = field(default_factory=dict)   # index for the logs endpoint
    timeline: dict | None = None                                       # built once per entry
    executions: dict[str | None, list[dict]] = field(default_factory=dict)


# (uuid, window_hours) -> Entry
_cache: dict[tuple[str, int], Entry] = {}
_locks: dict[tuple[str, int], asyncio.Lock] = {}
_progress: dict[str, dict] = {}   # uuid -> latest status of the scan in flight


def _set_progress(uuid: str, message: str, done: int | None = None, total: int | None = None, finished=False):
    _progress[uuid] = {"message": message, "done": done, "total": total, "finished": finished}



def _evict_expired() -> None:
    now = time.time()
    for k in [k for k, e in _cache.items() if e.expires <= now]:
        del _cache[k]
        if not _locks.get(k, asyncio.Lock()).locked():
            _locks.pop(k, None)


async def _load(uuid: str, window_hours: int | None) -> Entry:
    s = get_settings()
    hours = window_hours or s.default_window_hours
    key = (uuid, hours)
    _evict_expired()
    async with _locks.setdefault(key, asyncio.Lock()):
        hit = _cache.get(key)
        if hit and hit.expires > time.time():
            log.info("uuid=%s window=%sh: serving %d lines from in-memory cache", uuid, hours, len(hit.lines))
            return hit
        _set_progress(uuid, "Fetching user details and gateways…")
        # the two upstream calls are independent -> run them concurrently
        created_res, selection_res = await asyncio.gather(
            fetch_created_on(s, uuid), select_components(s, uuid), return_exceptions=True)
        if isinstance(created_res, UserNotFound):
            raise HTTPException(404, f"User {uuid} not found")
        if isinstance(created_res, UserApiError):
            raise HTTPException(502, str(created_res))
        if isinstance(created_res, BaseException):
            raise created_res
        if isinstance(selection_res, BaseException):
            raise selection_res
        created_on, selection = created_res, selection_res
        end = min(created_on + timedelta(hours=hours), datetime.now(timezone.utc))
        log.info("uuid=%s createdOn(UTC)=%s window=%sh -> searching logs from %s to %s",
                 uuid, created_on.isoformat(), hours, created_on.isoformat(), end.isoformat())
        if end <= created_on:
            log.warning("uuid=%s: window is empty (createdOn is in the future?)", uuid)
        log.info("uuid=%s scanning %d components: %s", uuid, len(selection.components), selection.components)
        lines = await asyncio.to_thread(fetch_logs, s, uuid, created_on, end, selection.components,
                                    lambda m, d=None, t=None: _set_progress(uuid, m, d, t))
        _set_progress(uuid, "Building timeline…", finished=True)
        log.info("uuid=%s: found %d log lines in %d services", uuid, len(lines),
                 len({l.component for l in lines}))
        by_comp: dict[str, list[LogLine]] = {}
        for l in lines:
            by_comp.setdefault(l.component, []).append(l)
        entry = Entry(time.time() + s.result_ttl_seconds, created_on, hours, lines, selection, by_comp)
        _cache[key] = entry
        return entry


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
    e = await _load(uuid, window_hours)
    if e.timeline is None:
        e.timeline = build_timeline(e.lines)
    return {
        "uuid": uuid,
        "created_on": e.created_on.isoformat(),
        "created_on_epoch_ms": int(e.created_on.timestamp() * 1000),
        "window_hours": e.hours,
        "components_scanned": e.selection.components,
        "gateways_contract_start": e.selection.gateways,
        "pydisagg_scanned": e.selection.pydisagg,
        "nsm_disagg_scanned": e.selection.nsm_disagg,
        "total_logs": len(e.lines),
        **e.timeline,
    }


def _select(e: Entry, service, pod, trace_id, start, end) -> list[LogLine]:
    return [l for l in e.by_comp.get(service, ()) if (pod is None or l.pod == pod)
            and (trace_id is None or l.trigger_id == trace_id)
            and (start is None or l.timestamp >= start) and (end is None or l.timestamp <= end)]


@app.get("/api/users/{uuid}/services/{service}/logs/download")
async def download_logs(
    uuid: str,
    service: str,
    window_hours: int | None = Query(None, ge=1, le=720),
    pod: str | None = None,
    trace_id: str | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Same selection as the logs endpoint, as a text file of the rows exactly as stored in S3."""
    e = await _load(uuid, window_hours)
    sel = _select(e, service, pod, trace_id, start, end)
    if not sel:
        raise HTTPException(404, f"No logs for service {service}")
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in f"{service}_{uuid}")
    body = "".join(l.raw.rstrip("\n") + "\n" for l in sel)
    return Response(body, media_type="text/plain; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{safe}.log"'})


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
    e = await _load(uuid, window_hours)
    sel = _select(e, service, pod, trace_id, start, end)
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
    e = await _load(uuid, window_hours)
    if service not in e.executions:
        lines = e.by_comp.get(service, []) if service else e.lines
        e.executions[service] = build_executions(lines, get_settings().execution_gap_seconds)
    return e.executions[service]
