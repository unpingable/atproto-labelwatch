"""Bounded public profile metadata for the labeler directory."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
import time

CACHE_NAME = 'LABELER-PROFILES.json'
CACHE_BYTES = 8 * 1024 * 1024
BATCH_SIZE = 25
REFRESH_SECONDS = 86400


def read_profiles(root):
    try:
        with (Path(root) / CACHE_NAME).open('rb') as stream:
            data = stream.read(CACHE_BYTES + 1)
        if len(data) <= CACHE_BYTES:
            value = json.loads(data)
            if isinstance(value, dict):
                return {did: row for did, row in value.items() if isinstance(row, dict)}
    except (OSError, ValueError):
        pass
    return {}


def refresh_profiles(store, transport, *, now=None):
    """Refresh one batch per completed collection round; retain earlier successes on failure."""
    now = int(time.time()) if now is None else now
    if store.collector_admission(datetime.fromtimestamp(now, timezone.utc).isoformat()):
        return
    profiles = read_profiles(store.root)
    dids = {row['did'] for row in store.collector_sources(2048)}
    profiles = {did: profile for did, profile in profiles.items() if did in dids}

    def checked(did):
        return profiles.get(did, {}).get('checked_at', 0)

    due = sorted((did for did in dids if now - checked(did) >= REFRESH_SECONDS), key=lambda did: (checked(did), did))
    batch = due[:BATCH_SIZE]
    if not batch:
        return
    result = json.loads(transport.request('profiles', {'dids': batch}, max_bytes=256 * 1024, timeout_seconds=2))
    rows = result.get('profiles')
    if not isinstance(rows, list) or len(rows) > len(batch):
        raise ValueError('invalid profile response')
    by_did = {row['did']: row for row in rows if isinstance(row, dict) and isinstance(row.get('did'), str) and row['did'] in batch}
    for did in batch:
        row = by_did.get(did)
        if row is None:
            profiles.setdefault(did, {})['checked_at'] = now
            continue
        profile = {'checked_at': now, 'fetched_at': now}
        for key, limit in (('handle', 253), ('displayName', 128), ('description', 1024)):
            value = row.get(key)
            if isinstance(value, str) and value.strip():
                profile[key] = value.strip()[:limit]
        profiles[did] = profile
    data = json.dumps(profiles, ensure_ascii=False).encode()
    if len(data) > CACHE_BYTES:
        raise ValueError('profile cache exceeds its byte limit')
    target = Path(store.root) / CACHE_NAME
    with NamedTemporaryFile(dir=target.parent, prefix='.profiles-', delete=False) as stream:
        temp = Path(stream.name)
        try:
            os.fchmod(stream.fileno(), 0o640)
            stream.write(data)
            stream.flush()
            os.replace(temp, target)
        finally:
            temp.unlink(missing_ok=True)
