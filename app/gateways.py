"""Decide which disagg components to scan, based on the user's gateways.

GET {BASE_URL}/meta/users/{uuid}/homes/1/gws  ->  {"/users/<uuid>/homes/1/gws/<gid>": {"contractStart": "0", ...}, ...}

Rules (hid is always 1):
  * gateway 2 has contractStart != "0"              -> scan PYDISAGG_COMPONENTS
  * any gateway other than 2 has contractStart != "0" -> scan NSM_DISAGG_COMPONENTS
  * otherwise those components are not scanned.
"""
import logging
from dataclasses import dataclass, field

import httpx

from .config import Settings

log = logging.getLogger("userjourney.gateways")
HID = 1


@dataclass
class ComponentSelection:
    components: list[str]
    gateways: dict[str, str] = field(default_factory=dict)  # gateway id -> contractStart
    pydisagg: bool = False
    nsm_disagg: bool = False
    error: str | None = None


def _active(value) -> bool:
    return value not in (None, "", "0", 0)


async def select_components(settings: Settings, uuid: str) -> ComponentSelection:
    conditional = set(settings.pydisagg_list) | set(settings.nsm_disagg_list)
    base = [c for c in settings.component_list if c not in conditional]

    url = f"{settings.base_url.rstrip('/')}/meta/users/{uuid}/homes/{HID}/gws"
    token = settings.access_token
    value = f"{settings.auth_scheme} {token}".strip() if settings.auth_scheme else token
    log.info("GET %s", url)
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get(url, headers={settings.auth_header: value})
        resp.raise_for_status()
        data = resp.json()
    except (httpx.HTTPError, ValueError) as e:
        log.warning("could not fetch gateways (%s) - disagg components will NOT be scanned", e)
        return ComponentSelection(base, error=str(e))

    gateways = {}
    for path, gw in data.items():
        gid = path.rstrip("/").rsplit("/", 1)[-1]
        gateways[gid] = (gw or {}).get("contractStart")

    py = _active(gateways.get("2"))
    nsm = any(_active(cs) for gid, cs in gateways.items() if gid != "2")
    comps = base + (settings.pydisagg_list if py else []) + (settings.nsm_disagg_list if nsm else [])
    log.info("gateways contractStart=%s -> pydisagg=%s nsm-disagg=%s", gateways, py, nsm)
    return ComponentSelection(comps, gateways, py, nsm)
