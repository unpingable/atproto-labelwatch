# Recent observatory units (clean-start successor)

The unit and environment files are templates. `install-recent.sh` installs them
for a named release; it enables or starts no unit and changes no marker file.

## Files

| File | Role |
|---|---|
| `labelwatch-recent-collect.service` / `.timer` | one finite collection round every 2 min (`Persistent=false`, `RandomizedDelaySec=15`) |
| `labelwatch-recent-maintain.service` / `.timer` | daily rotation/archive/expiry at 00:05 UTC (`Persistent=true`) |
| `labelwatch-recent-product.service` | read-only rolling-observatory site on 127.0.0.1:8431 |
| `labelwatch-recent-overview.service` / `.timer` | aggregate overview publisher for the facts API, every 30 min (publishes a held artifact while held) |
| `labelwatch-recent.env.example` | shared environment, installed as `/etc/labelwatch-recent.env` |
| `roster-epoch2-seed.json` | 580 legacy labeler DIDs from the 2026-10-01 archive (`labelers.labeler_did`) |

`labelwatch-recent-collect.service.example` is the earlier single-unit draft;
`labelwatch-recent-collect.service` supersedes it.

## Install layout

```
/opt/labelwatch/releases/<sha>/source   git archive of <sha> (contains deploy/, tools/, src/)
/opt/labelwatch/releases/<sha>/venv     built by release/build-venv.sh (below); labelwatch is
                                        not installed, units use PYTHONPATH=source/src:source
/etc/labelwatch-recent.env              from labelwatch-recent.env.example
<admitted root>/                        LABELWATCH_RECENT_ADMITTED_ROOT, owned by labelwatch
<admitted root>/<store>/                LABELWATCH_RECENT_STORE, created only by recent_init.py
<admitted root>/units.lock              collect/maintain serialisation (created on first use)
```

Build the venv offline from exactly the lock, then prove the unit gate:

```
WHEELHOUSE=<wheelhouse> PYTHON=/usr/bin/python3 \
  /opt/labelwatch/releases/<sha>/source/release/build-venv.sh /opt/labelwatch/releases/<sha>
```

which runs `<python> -m venv <release>/venv` and
`<release>/venv/bin/python -m pip install --no-index --require-hashes --no-deps
--find-links <wheelhouse> -r <release>/source/release/requirements-<abi>-linux-x86_64.lock`
(`cp310` on the Ubuntu 22.04 production host, `cp312` on the qualification
host; any other interpreter is refused),
then `pip check`, an exact name/version comparison of the venv against the
lock, a source import under the unit `PYTHONPATH`, and the collect unit's
`ExecStartPre` dependency gate. It refuses an existing venv. The reviewed wheelhouses are
`wheelhouse-clean-start-20261008` (cp312) and
`wheelhouse-clean-start-cp310-20261009` (cp310); see release/DEPENDENCY_CUSTODY.md.

`deploy/install-recent.sh --release-sha <sha> --admitted-root <dir> --pubdir <dir>
--reserves '<json>'` (as root) performs the substitutions below for exactly the
seven `labelwatch-recent-*` units, writes `/etc/labelwatch-recent.env`, creates
the admitted root (0750) and the publication directory (0755), reloads systemd
and verifies the units. It creates no marker and enables nothing.
Units name the release directory explicitly (`REPLACE_WITH_RELEASE_SHA`); there
is no `current` symlink, so a release change is a reviewed re-run of the
installer with the new sha plus the restart of the product service.
Placement of env and units is sequential, not atomic. Stop the timers and
services before an update; if installation is interrupted, complete it before
starting any service. `ReadWritePaths=` must equal `LABELWATCH_RECENT_ADMITTED_ROOT`
literally (systemd does not expand environment variables there).

## Environment and storage admission

- `LABELWATCH_RECENT_ADMITTED_ROOT`: absolute, existing, resolved directory, no
  symlinked component, not `/`, and neither inside nor containing a
  qualification campaign root. Stores must be strict children of it.
  System prefixes are refused: `/etc`, `/usr`, `/bin`, `/sbin`, `/lib*`,
  `/boot`, `/proc`, `/sys`, `/dev`, `/run`, `/root`, `/srv`, `/var/www`,
  `/var/lib/labelwatch/generations`, `/var/lib/labelwatch/cold` and
  `/home/*/.config` (and anything below them).
- Contents rule, checked on every open: the admitted root may contain only
  epoch stores (directories holding `ACTIVE.json` or `state.sqlite`), empty
  directories (a pending or interrupted init) and the regular file
  `units.lock`. Any other entry, including symlinks and receipts, refuses
  every store under it. Keep init receipts in the evidence directory.
- `LABELWATCH_RECENT_RESERVES` (or `LABELWATCH_RECENT_RESERVES_FILE`): JSON
  `[{"mount":"/","bytes":N}, ...]`. Each mount must exist; the store's
  filesystem must be one of them. Unset, empty or malformed refuses every
  open, write and maintenance step. `/data` is never assumed.
- `LABELWATCH_RECENT_MIN_FREE_INODES` (default 1000000) applies to every
  listed filesystem.
- At init the policy is recorded in the store meta as `q:recent_reserves`
  (canonical JSON). Every later open refuses a running policy that is weaker
  (a recorded mount missing or lower, or a lower inode floor) unless
  `LABELWATCH_RECENT_RESERVES_OVERRIDE_ACK` equals
  `sha256(recorded_canonical + "\n" + running_canonical)`, where both are
  canonical JSON (`sort_keys`, separators `,` and `:`) of the policy object
  `{"schema","min_free_inodes","reserves"}`. The ack binds one reviewed
  weakening: any further change to the running policy voids it. It never
  rewrites the record.

## Initialisation (operator, once)

```
systemd-run --wait --pipe --uid=labelwatch --gid=labelwatch \
  -p EnvironmentFile=/etc/labelwatch-recent.env \
  -p Environment=PYTHONPATH=/opt/labelwatch/releases/<sha>/source/src:/opt/labelwatch/releases/<sha>/source \
  /opt/labelwatch/releases/<sha>/venv/bin/python \
  /opt/labelwatch/releases/<sha>/source/tools/segmented_qualification/recent_init.py \
  --root <admitted root>/epoch-2 --now <UTC Z> \
  --roster /opt/labelwatch/releases/<sha>/source/deploy/roster-epoch2-seed.json \
  --receipt <evidence dir>/epoch-2-init-receipt.json
```

Initialisation is permitted while held: leave the hold and activation markers
unchanged. It creates the store without starting collection or publication.
Running under `EnvironmentFile=` keeps the reserves JSON intact (shell
sourcing would strip its quotes). `PYTHONPATH` makes the archived source
importable without installing the package. Paths are passed literally.
It refuses a non-empty root, and refuses `--now` more than 300 s from the
wall clock in either direction: a backdated start would erase warm-up and
claim a fully observed window. `--allow-clock-skew-seconds N` admits up to N s
explicitly; the receipt's `acceptance_clock` records the requested clock, the
wall clock, the skew, the bound and whether it was explicit. Before any effect
it also requires the reserve policy to hold now (not merely parse). The
receipt's `source.dirty` counts untracked files. It records the acquisition generation and reserves,
and seeds the roster as DIDs only: no endpoint, no cursor. A seeded DID has
unknown coverage until the collector bootstraps it. No history is imported.

## Hold and activation markers

The collect, maintain and product services carry both conditions:

```
ConditionPathExists=!/etc/labelwatch-operator-safe-hold
ConditionPathExists=/etc/labelwatch-recent-qualified-activation
```

These three services start only when the hold marker is absent **and** the
activation marker is present. The timers are ungated. The overview service is
also ungated: it publishes `hold:true` without reading the store whenever the
hold marker exists or the activation marker is absent. A failed condition skips the start (logged, not a unit
failure); timers keep firing and keep skipping. Conditions are evaluated only
at start: creating the hold marker stops new collection and maintenance
rounds but does not stop a running product server or an in-flight round; the
operator stops those explicitly. Removing the hold marker and creating the
activation marker are separate owner acts. Install, upgrade and rollback never
touch either file.

## Collection DNS prerequisite

The collect unit permits the systemd-resolved stub at `127.0.0.53/32` through
its address filter. The installed host resolver must use that stub; verify
`/etc/resolv.conf` and name resolution under the exact installed unit before
activation. A different resolver requires separately reviewed unit configuration.
The exception grants no general loopback or private-address access; labeler
endpoint validation continues to refuse those destinations.

## Collection round timing

- `LABELWATCH_RECENT_ROUND_SECONDS` (collector default 10, max 30) is the
  per-round collection deadline. Use 30 for the first day of an epoch so the
  580 seeded sources bootstrap in about 15-20 minutes, then return to 10.
  (584 was the scheduler-fixture figure; the committed seed holds 580.)
- The collect unit's `TimeoutStartSec=45` (with `TimeoutStopSec=5`) must
  exceed ROUND plus about 10 s of grace for setup and commit, so ROUND may
  not exceed 35 under this unit; the collector caps it at 30.
- `LABELWATCH_RECENT_STALE_SECONDS` (default 60) must exceed
  `TimeoutStartSec`: an attempt older than it is swept at the next round start
  and disclosed as a store-wide `unknown` gap, so a smaller value would sweep
  a round that systemd has not yet killed.

Unstarted sources with no cursor retry resolution failures on the normal
backoff until the failure counter reaches its ceiling. Consecutive DNS failures
or missing labeler endpoints then use hourly probes. Established sources and
request timeouts use the existing backoff, with a 15-minute maximum. Rolling back the executable can leave a
previously scheduled hourly probe due up to one hour after its last failure.

## Daily boundary

The store refuses ingestion whose UTC day differs from the active owner
(`recent_storage.py` "rotate daily observation owner before ingestion"), so
between 00:00 and the 00:05 maintenance run (plus timer accuracy) every
collection round is refused by the store, not by any source. No event is
accepted and no cursor advances; the next round after rotation resumes from
the persisted cursors at a later acceptance clock, so labels issued in that
interval are accepted late, never dropped or backdated. The collector records
the interval as a store-wide gap labelled `maintenance` (a local refusal, not
`source_unavailable`), and per-source failures do not consume the store-wide
gap table. Readers therefore see roughly five minutes after each UTC midnight
disclosed as a maintenance gap. Maintenance takes
`units.lock` (waiting up to 120 s for an in-flight round); a collection round
that finds the lock held exits 75, treated as success, and is not queued.
`advance_day` is idempotent per UTC day: rotation to an already active owner
is a no-op and an interrupted expiry journal is resumed; `Persistent=true`
therefore only adds a catch-up run after downtime.

## Public routing of the product (127.0.0.1:8431)

Route publicly only `/`, `/labelers`, `/about`, `/api`, `/previous-epoch`, `/account`, `/exports`,
`/download`, `/lookup` and `/instruments/*`. `/health` carries operator detail
(refused, unavailable, order-unverified and undated-only source DIDs with
reasons/evidence, and per-source status) and must stay loopback/operator-only:
do not route it through Caddy. Every other path answers an explicit refusal.
The previous epoch's report tree is withdrawn and must not be served.


### Labeler directory

`/labelers` lists the saved seed and current collector enrollment. New
discoveries appear after enrollment, and event expiry leaves identities in
the roster. Collection status and successful polls describe this collector.
They do not establish current label state. The directory links DIDs to public
Bluesky profiles. The existing collection timer refreshes up to 25 public
profiles per successful discovery-enabled round using the Bluesky AppView.
The directory searches the returned name, handle and self-description and
links the DID even when the AppView has no profile. The bounded
`LABELER-PROFILES.json` cache contains only public profile metadata; requests
for directory pages perform no network lookups.

Before replacing an epoch, export the existing identities in the seed format
and save the resulting file alongside the epoch records. Use a new output
path and pass the same seed to the next `recent_init.py --roster` and
`LABELWATCH_RECENT_ROSTER` in the product environment.

```sh
PYTHONPATH=src:. python tools/segmented_qualification/recent_roster.py \
  --store "$OLD_STORE" --roster "$OLD_ROSTER" > "$NEW_ROSTER"
```

The exporter reads the bounded roster. It fails if the combined seed is too
large for the next collector. Keep the last successful seed for recovery
when the previous store is unavailable.


## Optional longitudinal survey

Set these variables in `/etc/labelwatch-recent.env`:

```ini
LABELWATCH_LONGITUDINAL_SURVEY=1
LABELWATCH_SURVEY_DB=/ABSOLUTE/PERSISTENT/SURVEY-DIRECTORY/longitudinal.sqlite
LABELWATCH_SURVEY_ID=<survey UUID>
```

Provision that directory outside the admitted rolling root. Make it owned by
`labelwatch` with mode 0700, on a filesystem covered by the existing reserve
policy. Before enabling collection, invoke the command under Survey handoff with the
current rolling root and append `--initialize <absolute survey DB>`. Use the
returned `survey_id` as `LABELWATCH_SURVEY_ID`. Keep the path and UUID when
the rolling store changes. Store the UUID with the survey backup and
deployment configuration. The writer refuses a missing or different survey
database even on the first run of a new acquisition epoch. Add a collector
unit drop-in with `ReadWritePaths=/ABSOLUTE/PERSISTENT/SURVEY-DIRECTORY` under
`[Service]`. Keep the existing rolling-root write path. The product only
needs read access. Reload systemd and restart the product service after
changing its environment. When public serving is approved, add the exact
`/survey` route to the public proxy allowlist.

`/survey` serves monthly ecosystem counts. `/survey?did=<DID>` serves monthly
and daily evidence for one labeler. The `month_before=YYYY-MM-01` parameter
sets the exclusive end of a 36-month page. For a DID, `before=YYYY-MM-DD`
independently pages the most recent 180 encounter days in 31-day windows.
Both views serve HTML and JSON. Missing evidence returns HTTP 503.
The directory links to the survey once it has committed evidence.

Monthly counts and first/last successful observations have no automatic
expiry. Dated interruptions and host changes remain in the survey database.
Daily details expire after 180 UTC days. The projector updates the monthly
and daily totals in the same transaction, so expiry never has to reconstruct
the monthly totals. 64 MiB is a planning budget. Collection status exposes
database bytes, whether they exceed that budget, and unacknowledged receipts.
Survey delivery admits the existing reserve with separate SQLite journal
headroom. Monitor growth and adjust storage before the filesystem reserve
limits delivery. Back up the survey with a consistent SQLite snapshot and
retain it under the same ownership as the survey. When restoring a rolling
store and survey, reconcile receipt frontiers before resuming. A survey-only
restore from before an acknowledged delivery may require a matching rolling
snapshot. Acknowledged receipts are pruned, so the rolling store is not a
reconstruction source for a lost survey.

A receipt records successful validated acquisitions on the local HTTP
encounter date, failed acquisitions at failure completion, and known
collector gaps on their actual intervals. Successful bootstrap probes
count as reachability evidence. Counts of accepted observations and delayed
rows are separate. Delayed counts include validated rows older than the
rolling authored-time allowance, including rows authored before the current
epoch. They preserve the authored range independently of the encounter day
or month. An adjacent page replay can still confirm reachability, with zero
new delayed rows. Counts describe returned rows, not unique labels.
The survey retains no label targets, values, cursors or provider hostnames.
Private host fingerprints compare observed hosts across epochs. Public
readers see change counts and dates. DID is the subject and acquisition
epochs remain provenance.

Coverage seconds sum spans of at most five minutes bracketed by two
established successful acquisitions within the same epoch, with no
intervening failure or endpoint reset. Known collector gaps are subtracted
from these spans regardless of when they are recorded. Newly returned
historical-only pages do not bracket current coverage. Receipts whose clock
goes backwards retain their counts and mark an interruption of unknown
clock order. A successful
poll by itself contributes no coverage duration. Collection time before
establishment, unbracketed time and coverage on a delayed row's authored
date remain unknown. The ecosystem total is labeler-seconds summed across
sources. Dated source intervals distinguish recorded failure from a day or more
between successful acquisitions. A return follows a recorded acquisition
failure. A reappearance
means a new success at least 30 days after the preceding success. The
absence of a successful acquisition in a month may reflect a collection
gap, and absence alone gives no retirement verdict.

Page receipts commit with the accepted rows and cursor. Failed attempts
and collector gaps commit their receipts with their corresponding state
changes. The projector applies ordered receipts and commits its frontier
before acknowledging them. A restarted writer retries pending receipts.
The normal collector drains up to two batches per round. A temporary
delivery refusal shows up in collection status while acquisition can
continue using the bounded outbox. The collector pauses before exhausting
that outbox. SQLite work and lock waits have deadlines. The service timeout
is the outer boundary for kernel I/O.

### Survey handoff and rollback

Stop the collector and maintenance writers on the predecessor. While they
remain stopped, drain the exact old rolling store to the shared survey
database before starting a successor or retiring the old store:

```
systemd-run --wait --pipe --uid=labelwatch --gid=labelwatch \
  -p EnvironmentFile=/etc/labelwatch-recent.env \
  -p Environment=PYTHONPATH=/opt/labelwatch/releases/<sha>/source/src:/opt/labelwatch/releases/<sha>/source \
  /opt/labelwatch/releases/<sha>/venv/bin/python \
  /opt/labelwatch/releases/<sha>/source/tools/segmented_qualification/recent_survey.py \
  --store <exact predecessor rolling root>
```

The command exits successfully with `pending_receipts: 0` after delivery.
Keep its `acquisition_epoch` and `acknowledged_through` in the epoch handoff
record alongside a consistent snapshot made after the drain. A database
snapshot taken before the drain shares the same survey UUID. After rollover,
the UUID alone cannot detect such a stale restore. Verify the restored
predecessor frontier against the handoff record before resuming a successor.
An ordinary migration carries the producer state forward intact or starts a
new acquisition epoch after that drain. Use the same survey database in both
cases. When reverting to a release predating this survey schema, run the
same command with `--prepare-rollback` while the writers are stopped. This
removes the verified empty outbox table while preserving its sequence.
Disable the survey flag for the older release and keep the durable survey
database. For a later re-enable, use the original survey database. If there
is a file from the earlier per-epoch survey prototype, retain it separately.
The projector refuses to write the new schema into that prototype database.
