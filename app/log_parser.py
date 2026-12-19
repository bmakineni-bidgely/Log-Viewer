"""Parse Bidgely (pingpong, log4j2) log lines.

Patterns seen in pingpong:
  A) %h | <MDC: pilotId|userId|triggerId|triggerName|...> | 2026-12-19 06:12:01:564 | cls:method:line | thread | LEVEL | msg
  B) %h [| <MDC>] - [2026-12-19 06:02:08,258] - cls:method:line - thread - LEVEL : msg
triggerId (UUID, propagated through SQS events) is the distributed trace id.
"""
import re
from dataclasses import dataclass

UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")

_PIPE = re.compile(
    r"^(?P<host>\S+) \| (?P<mdc>.*?) \|\s+\d{4}-\d\d-\d\d \d\d:\d\d:\d\d:\d{3} \| "
    r"(?P<logger>[^|]+?) \| (?P<thread>[^|]+?) \| (?P<level>[A-Z]+) \| (?P<msg>.*)$", re.S)
_DASH = re.compile(
    r"^(?P<host>\S+)(?: \| (?P<mdc>.*?))? - \[[^\]]+\] - (?P<logger>\S+) - "
    r"(?P<thread>.+?) - (?P<level>[A-Z]+) : (?P<msg>.*)$", re.S)


@dataclass
class Parsed:
    level: str = ""
    logger: str = ""
    thread: str = ""
    message: str = ""
    trigger_id: str | None = None
    trigger_name: str | None = None
    bucket: str | None = None  # gb ingester: bucket + file that is being processed
    chunk_file: str | None = None
    utility_file: str | None = None


def parse_line(text: str, user_uuid: str, component: str = "") -> Parsed:
    m = _PIPE.match(text) or _DASH.match(text)
    if not m:
        return Parsed(message=text)
    mdc = m.groupdict().get("mdc") or ""
    fields = [f.strip() for f in mdc.split("|")]
    trigger_id = trigger_name = None
    for i, f in enumerate(fields):
        if UUID_RE.fullmatch(f) and f.lower() != user_uuid.lower():
            trigger_id = f.lower()
            nxt = fields[i + 1] if i + 1 < len(fields) else ""
            trigger_name = nxt if nxt and not UUID_RE.fullmatch(nxt) and not nxt.isdigit() else None
            break
    out = Parsed(m["level"], m["logger"], m["thread"], m["msg"], trigger_id, trigger_name)
    # gbUserDataIngester MDC: bucket | chunkFile | utilityFile | pilotId | subUtility | userId | triggerId | triggerName
    if component.startswith("gbUserDataIngester") and len(fields) >= 3:
        out.bucket, out.chunk_file, out.utility_file = (f or None for f in fields[:3])
    return out
