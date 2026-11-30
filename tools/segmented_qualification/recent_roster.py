"""Export known labeler identities to the existing epoch seed format."""

import argparse
import json
from pathlib import Path

from recent_init import ROSTER_SCHEMA, load_roster
from recent_storage import RecentStore

LEGACY_ROSTER = Path(__file__).resolve().parents[2] / 'deploy' / 'roster-epoch2-seed.json'
MAX_SOURCES = 2048


def roster_snapshot(store, prior_dids):
    """Carry identities forward without copying events, endpoints, or cursors."""
    dids = set(prior_dids)
    dids.update(row['did'] for row in store.collector_sources(MAX_SOURCES + 1))
    if len(dids) > MAX_SOURCES:
        raise ValueError('combined roster exceeds the next epoch source limit')
    return {'schema': ROSTER_SCHEMA, 'count': len(dids), 'dids': sorted(dids)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--store', required=True)
    parser.add_argument('--roster', default=LEGACY_ROSTER, help='prior roster seed (defaults to the legacy seed)')
    args = parser.parse_args(argv)
    prior_dids, _ = load_roster(args.roster)
    print(json.dumps(roster_snapshot(RecentStore(args.store), prior_dids), indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
