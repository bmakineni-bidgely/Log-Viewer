from collections import defaultdict

from .s3_logs import LogLine


def build_timeline(lines: list[LogLine]) -> dict:
    """Per service (component): start/end over all its lines in the user's traces,
    with per-pod spans and the trace (triggerId) ids it participated in."""
    by_comp: dict[str, list[LogLine]] = defaultdict(list)
    for l in lines:
        by_comp[l.component].append(l)

    services = []
    for comp, ls in by_comp.items():
        pods: dict[str, list[LogLine]] = defaultdict(list)
        for l in ls:
            pods[l.pod or "unknown"].append(l)
        start, end = ls[0].timestamp, ls[-1].timestamp
        services.append({
            "service": comp,
            "start": start.isoformat(),
            "end": end.isoformat(),
            "duration_ms": int((end - start).total_seconds() * 1000),
            "log_count": len(ls),
            "error_count": sum(1 for l in ls if l.level == "ERROR"),
            "processed_files": sorted({l.processed_file for l in ls if l.processed_file}),
            "trace_ids": sorted({l.trigger_id for l in ls if l.trigger_id}),
            "trigger_names": sorted({l.trigger_name for l in ls if l.trigger_name}),
            "pods": [
                {"pod": p, "start": v[0].timestamp.isoformat(), "end": v[-1].timestamp.isoformat(),
                 "log_count": len(v)} for p, v in pods.items()
            ],
        })
    services.sort(key=lambda s: s["start"])

    traces: dict[str, list[LogLine]] = defaultdict(list)
    for l in lines:
        if l.trigger_id:
            traces[l.trigger_id].append(l)
    trace_list = [{
        "trace_id": t,
        "trigger_name": next((l.trigger_name for l in ls if l.trigger_name), None),
        "start": ls[0].timestamp.isoformat(),
        "end": ls[-1].timestamp.isoformat(),
        "services": list(dict.fromkeys(l.component for l in ls)),  # order of first appearance
        "log_count": len(ls),
    } for t, ls in traces.items()]
    trace_list.sort(key=lambda t: t["start"])
    return {"services": services, "traces": trace_list}


def line_to_dict(l: LogLine) -> dict:
    d = dict(l.__dict__)  # flat dataclass: much cheaper than dataclasses.asdict (deep copy)
    d["timestamp"] = l.timestamp.isoformat()
    d.pop("raw", None)  # only needed for downloads; keeps API payloads small
    return d


def build_executions(lines: list[LogLine], gap_seconds: int) -> list[dict]:
    """One entry per execution (instance) of a service.

    An execution = lines of one service sharing a trace id (triggerId) on one pod; lines
    without a trace id are grouped by pod + thread. A group is split into separate
    executions wherever there is a silence longer than `gap_seconds`.
    """
    groups: dict[tuple, list[LogLine]] = defaultdict(list)
    for l in lines:
        key = (l.component, l.pod, l.trigger_id) if l.trigger_id else (l.component, l.pod, None, l.thread)
        groups[key].append(l)

    executions = []
    for key, ls in groups.items():
        ls.sort(key=lambda l: l.timestamp)
        chunk = [ls[0]]
        chunks = []
        for l in ls[1:]:
            if (l.timestamp - chunk[-1].timestamp).total_seconds() > gap_seconds:
                chunks.append(chunk)
                chunk = []
            chunk.append(l)
        chunks.append(chunk)
        for c in chunks:
            start, end = c[0].timestamp, c[-1].timestamp
            executions.append({
                "service": c[0].component,
                "pod": c[0].pod,
                "traceId": c[0].trigger_id,
                "startTimestamp": start.isoformat(),
                "endTimestamp": end.isoformat(),
                "timeTaken": int((end - start).total_seconds() * 1000),  # milliseconds
                "logCount": len(c),
                "hasErrors": any(l.level == "ERROR" for l in c),
                "processedFiles": sorted({f"{l.processed_bucket}/{l.processed_file}" if l.processed_bucket
                                          else l.processed_file for l in c if l.processed_file}),
                "logFiles": sorted({l.s3_uri for l in c}),
            })
    executions.sort(key=lambda e: e["startTimestamp"])
    return executions
