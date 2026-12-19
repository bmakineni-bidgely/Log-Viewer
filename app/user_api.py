"""Fetch a user's createdOn from the Bidgely API and convert it to UTC."""
import logging
from datetime import datetime, timezone
from typing import Any

import httpx
from dateutil import parser as dtparser

from .config import Settings


log = logging.getLogger("userjourney.user_api")


class UserNotFound(Exception):
    pass


class UserApiError(Exception):
    pass


def _find_key(obj: Any, key: str) -> Any:
    if isinstance(obj, dict):
        if key in obj:
            return obj[key]
        for v in obj.values():
            found = _find_key(v, key)
            if found is not None:
                return found
    elif isinstance(obj, list):
        for v in obj:
            found = _find_key(v, key)
            if found is not None:
                return found
    return None


def to_utc(value: Any) -> datetime:
    """Accept epoch seconds/millis (int/float/numeric str) or ISO-8601 string."""
    if isinstance(value, str) and value.strip().lstrip("-").replace(".", "", 1).isdigit():
        value = float(value)
    if isinstance(value, (int, float)):
        seconds = value / 1000 if abs(value) > 1e11 else value  # ms vs s
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    dt = dtparser.parse(str(value))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


async def fetch_created_on(settings: Settings, uuid: str) -> datetime:
    url = f"{settings.base_url.rstrip('/')}/v2.0/users/{uuid}"
    token = settings.access_token
    value = f"{settings.auth_scheme} {token}".strip() if settings.auth_scheme else token
    log.info("GET %s", url)
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.get(url, headers={settings.auth_header: value})
    except httpx.HTTPError as e:
        raise UserApiError(f"Could not reach user API: {e}") from e

    log.info("user API responded %s", resp.status_code)
    if resp.status_code == 404:
        raise UserNotFound(uuid)
    if resp.status_code >= 400:
        raise UserApiError(f"User API returned {resp.status_code}")

    created_on = _find_key(resp.json(), "createdOn")
    if created_on is None:
        raise UserApiError("createdOn not found in user API response")
    log.info("raw createdOn from user API = %r", created_on)
    # createdOn may be a plain epoch/ISO value or an object holding "epochTimestamp"
    if isinstance(created_on, dict):
        created_on = next((created_on[k] for k in ("epochTimestamp", "epoch", "timestamp") if k in created_on), None)
        if created_on is None:
            raise UserApiError("createdOn has no epochTimestamp")
    return to_utc(created_on)
