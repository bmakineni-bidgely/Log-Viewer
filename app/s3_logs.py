"""Find, download (disk-cached) and search parquet log files in S3."""
import json
import logging
import os
import re
import shutil
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import pyarrow.compute as pc
import pyarrow.parquet as pq
from botocore.config import Config

from .config import Settings
from .log_parser import UUID_RE, parse_line


log = logging.getLogger("userjourney.s3")


@dataclass
class LogLine:
    timestamp: datetime
    component: str
    pod: str
    file: str
    text: str
    level: str
    logger: str
    thread: str
    message: str
    trigger_id: str | None
    trigger_name: str | None
    s3_uri: str
    processed_bucket: str | None
    processed_file: str | None
    matched_by: str  # "uuid" (line mentions the user) | "trace" (same triggerId, other lines)


def _split_s3(path: str) -> tuple[str, str]:
    assert path.startswith("s3://"), "S3_LOGS_PATH must start with s3://"
    bucket, _, prefix = path[5:].partition("/")
    return bucket, prefix.rstrip("/") + "/"


def _client(settings: Settings):
    session = boto3.Session(profile_name=settings.aws_profile, region_name=settings.aws_region)
    return session.client("s3", config=Config(max_pool_connections=settings.max_workers * 2))


def hour_partitions(start: datetime, end: datetime) -> list[str]:
    cur = start.replace(minute=0, second=0, microsecond=0)
    out = []
    while cur <= end:
        out.append(cur.strftime("dt=%Y-%m-%d-%H"))
        cur += timedelta(hours=1)
    return out


TEMP_PREFIX = "userjourney-"


def cleanup_stale_downloads(settings: Settings) -> None:
    """Remove leftovers: the old on-disk cache (.cache) and temp dirs of crashed/killed runs."""
    legacy = Path(".cache")
    if not settings.cache_dir.strip() and legacy.exists():
        shutil.rmtree(legacy, ignore_errors=True)
        log.info("removed old cache directory %s", legacy.resolve())
    root = Path(tempfile.gettempdir())
    for d in root.glob(f"{TEMP_PREFIX}*"):
        if d.is_dir():
            shutil.rmtree(d, ignore_errors=True)
            log.info("removed stale temp download dir %s", d)


_dl_locks: dict[str, threading.Lock] = {}
_dl_guard = threading.Lock()


def _download(client, bucket: str, key: str, root: Path) -> Path:
    """Download one S3 object under `root` exactly once, even when several requests need the
    same file at the same time (others wait, then reuse it). Atomic: no half-written files."""
    path = root / bucket / key
    if path.exists():
        return path
    with _dl_guard:
        lock = _dl_locks.setdefault(str(path), threading.Lock())
    with lock:
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.part")
            try:
                client.download_file(bucket, key, str(tmp))
                tmp.replace(path)
            finally:
                tmp.unlink(missing_ok=True)
    return path


_TS_RE = re.compile(r"(\d{4})-(\d\d)-(\d\d) (\d\d):(\d\d):(\d\d)[:,.](\d{1,6})")


def _make_line(raw: str, comp: str, fname: str, s3_uri: str, user_uuid: str, matched_by: str) -> LogLine | None:
    """Two row formats exist:
    1) Kubernetes pods: JSON {"date": ISO-UTC, "log": "...", "pod_name": "..."}
    2) VM daemons: the raw log4j line; timestamp (UTC) is parsed from the line itself.
    """
    ts = pod = None
    text = raw
    try:
        d = json.loads(raw)
        if isinstance(d, dict) and "date" in d:
            ts = datetime.fromisoformat(d["date"].replace("Z", "+00:00")).astimezone(timezone.utc)
            text, pod = d.get("log", "").rstrip("\n"), d.get("pod_name", "")
    except (ValueError, TypeError, AttributeError):
        pass
    if ts is None:
        text = raw.strip("\n")
        m = _TS_RE.search(text[:400])
        if not m:
            return None
        y, mo, dd, hh, mi, ss, frac = m.groups()
        ts = datetime(int(y), int(mo), int(dd), int(hh), int(mi), int(ss),
                      int(frac.ljust(6, "0")), tzinfo=timezone.utc)
        pod = text.split(" ", 1)[0]  # %h = host/ip of the VM
    p = parse_line(text, user_uuid, comp)
    return LogLine(ts, comp, pod or "", fname, text, p.level, p.logger, p.thread, p.message,
                   p.trigger_id, p.trigger_name, s3_uri, p.bucket, p.utility_file or p.chunk_file, matched_by)


def _search(path: Path, pattern: str) -> list[str]:
    col = pq.read_table(path).column(0)  # single "log" column holding a JSON document
    return col.filter(pc.match_substring_regex(col, pattern, ignore_case=True)).to_pylist()


def fetch_logs(settings: Settings, uuid: str, start: datetime, end: datetime,
               components: list[str] | None = None, progress=None) -> list[LogLine]:
    progress = progress or (lambda *a, **k: None)
    bucket, base = _split_s3(settings.s3_logs_path)
    client = _client(settings)
    end_limit = end + timedelta(hours=1)

    def list_keys(args):
        comp, part = args
        prefix = f"{base}component={comp}/{part}/"
        return [(o["Key"], comp) for page in
                client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
                for o in page.get("Contents", [])]

    comps = components if components is not None else settings.component_list
    lookback = settings.lookback
    # per-component start: gb ingester services also look N hours BEFORE createdOn
    comp_start = {c: start - timedelta(hours=lookback.get(c, 0)) for c in comps}
    parts_for = {c: hour_partitions(comp_start[c], end) for c in comps}
    parts = hour_partitions(min(comp_start.values(), default=start), end)
    log.info("lookback before createdOn: %s", {c: h for c, h in lookback.items() if c in comps})
    log.info("scanning bucket=%s base=%s components=%d partitions=%d (%s .. %s)",
             bucket, base, len(comps), len(parts), parts[0] if parts else None, parts[-1] if parts else None)
    if not comps:
        log.warning("COMPONENTS is empty in .env - nothing to scan")
    if comps and parts:
        log.info("example prefix: s3://%s/%scomponent=%s/%s/", bucket, base, comps[0], parts[0])

    progress(f"Listing log files in S3 ({len(comps)} services × up to {len(parts)} hourly folders)…")
    # CACHE_DIR set -> keep files there; empty -> per-request temp dir, deleted afterwards
    if settings.cache_dir.strip():  # persistent cache shared by all requests
        workdir = Path(settings.cache_dir) / "s3"
        log.info("downloading logs into persistent cache %s (kept)", workdir)
        return _scan(settings, client, bucket, base, uuid, end, end_limit, comps, comp_start, parts_for,
                     list_keys, workdir, progress)
    workdir = Path(tempfile.mkdtemp(prefix=TEMP_PREFIX, dir=None))
    log.info("downloading logs into temporary dir %s (deleted after this request)", workdir)
    try:
        return _scan(settings, client, bucket, base, uuid, end, end_limit, comps, comp_start, parts_for,
                     list_keys, workdir, progress)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
        log.info("deleted temporary dir %s", workdir)


def _scan(settings, client, bucket, base, uuid, end, end_limit, comps, comp_start, parts_for,
          list_keys, workdir, progress) -> list[LogLine]:
    parts = sorted({p for c in comps for p in parts_for[c]})
    with ThreadPoolExecutor(settings.max_workers) as pool:
        combos = [(c, p) for c in comps for p in parts_for[c]]
        files = [k for ks in pool.map(list_keys, combos) for k in ks]
        per_comp: dict[str, int] = {}
        for _, c in files:
            per_comp[c] = per_comp.get(c, 0) + 1
        log.info("listed %d parquet files; components with files: %d/%d", len(files), len(per_comp), len(comps))
        log.info("files per component: %s", per_comp)
        log.info("components with NO files in window: %s", [c for c in comps if c not in per_comp])
        n_files, done, lock = len(files), [0], threading.Lock()
        progress(f"Downloading {n_files} log files from S3…", 0, n_files)

        def download(f):
            path = _download(client, bucket, f[0], workdir)
            with lock:
                done[0] += 1
                if done[0] % 5 == 0 or done[0] == n_files:
                    progress(f"Downloading log files from S3 ({done[0]} / {n_files})…", done[0], n_files)
            return path

        paths = list(pool.map(download, files))
        progress(f"Searching {n_files} files for this user's logs…")

        # Pass 1: lines mentioning the user; collect their triggerIds (the trace ids)
        pass1 = list(pool.map(lambda a: _search(a, re.escape(uuid)), paths))
        log.info("pass 1 (uuid match): %d raw hits in %d files; per component: %s",
                 sum(len(r) for r in pass1), sum(1 for r in pass1 if r),
                 _count_by_comp(files, pass1))
        lines: list[LogLine] = []
        seen: set[tuple[str, str, str]] = set()
        trace_ids: set[str] = set()
        unparsed = out_of_window = 0
        for (key, comp), raws in zip(files, pass1):
            for raw in raws:
                l = _make_line(raw, comp, key.rsplit("/", 1)[-1], f"s3://{bucket}/{key}", uuid, "uuid")
                if l is None:
                    unparsed += 1
                    if unparsed <= 3:
                        log.warning("could not parse a row from %s: %r", comp, raw[:200])
                    continue
                if not (comp_start[comp] <= l.timestamp <= end_limit):
                    out_of_window += 1
                    continue
                lines.append(l)
                seen.add((comp, l.file, raw))
                if l.trigger_id:
                    trace_ids.add(l.trigger_id)

        log.info("pass 1: %d unparseable rows, %d rows outside time window", unparsed, out_of_window)
        log.info("pass 1 kept %d lines inside time window; trace ids (triggerId): %s",
                 len(lines), sorted(trace_ids))

        progress(f"Found {len(lines)} lines, following {len(trace_ids)} trace id(s) across services…")

        # Pass 2: every other line, in any component, carrying one of those triggerIds
        if trace_ids:
            pattern = "|".join(sorted(trace_ids))
            pass2 = list(pool.map(lambda a: _search(a, pattern), paths))
            log.info("pass 2 (triggerId match): %d raw hits; per component: %s",
                     sum(len(r) for r in pass2), _count_by_comp(files, pass2))
            for (key, comp), raws in zip(files, pass2):
                for raw in raws:
                    fname = key.rsplit("/", 1)[-1]
                    if (comp, fname, raw) in seen:
                        continue
                    l = _make_line(raw, comp, fname, f"s3://{bucket}/{key}", uuid, "trace")
                    if l and comp_start[comp] <= l.timestamp <= end_limit:
                        lines.append(l)

    lines.sort(key=lambda l: l.timestamp)
    log.info("total lines after time filter: %d", len(lines))
    return lines


def _count_by_comp(files, results) -> dict[str, int]:
    out: dict[str, int] = {}
    for (_, comp), raws in zip(files, results):
        if raws:
            out[comp] = out.get(comp, 0) + len(raws)
    return out
