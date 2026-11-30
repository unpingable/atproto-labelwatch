# labelwatch

## Current public service and API

The deployed service is a rolling 30-day observatory. Its current public
contract is documented in the [account/export reference](docs/PUBLIC-API.md),
[website API guide](https://labelwatch.neutral.zone/api), and
[aggregate Facts API reference](https://api.neutral.zone/atproto/).
These describe production; older analysis and CLI capabilities below do not
imply that all legacy routes or reports are publicly served.


An observatory for ATProto's labeling infrastructure. Monitors labeler behavior
over time and flags integrity-risk patterns (rate spikes, drift, synchronized
activity, boundary instability). It does not judge content or truth; it produces
inspectable receipts about governance infrastructure behavior.

**Public instrument: <https://labelwatch.neutral.zone/>** — look up labels on
an account or its posts without signing in. The live site links back to this
repository, its methodology, privacy boundary, and operator contact.

## Current public service

The deployed rolling observatory records public label observations in a fixed
30-day window. Account labels appear before post labels, with source attribution
and explicit coverage. These are observations, not current label state.

**Developers:** [API and data guide](https://labelwatch.neutral.zone/api) ·
[Account/export reference](docs/PUBLIC-API.md) ·
[Aggregate Facts API](https://api.neutral.zone/atproto/) ·
[OpenAPI](https://api.neutral.zone/atproto/openapi.json).
The aggregate API does not publish account data or operational diagnostics.

The older analysis/CLI capabilities described below are repository functionality,
not a claim that every legacy report or route is served by the current website.

Operational supervisors can discover the neutral concern manifest at
`.ops/concerns.toml`; `labelwatch ops-status` renders the corresponding
machine-readable or human view. See
[`docs/OPERATIONS_VISIBILITY.md`](docs/OPERATIONS_VISIBILITY.md).

Recent operational history: [acquisition custody, fair scheduling, and homepage
query budget (2026-09-08)](docs/findings/2026-09-08-acquisition-custody-and-homepage-budget.md).
Follow-up: [cadence read work and honest derive outcomes](docs/findings/2026-09-08-cadence-read-work-and-derive-outcomes.md).

## What it does

**Discovers labelers** via batch enumeration (`listReposByCollection`), a
Jetstream sidecar that watches `app.bsky.labeler.service` records in real time,
and a backstop scrape of curated labeler lists. All three channels feed into a
single registry with evidence-based classification.

**Ingests label events** from `com.atproto.label.queryLabels` across all
discovered labelers. Events are normalized, hashed (SHA-256), and stored in
SQLite. Multi-ingest handles labelers that run their own endpoints.

**Detects anomalies** with four rules (rate spike, flip-flop, target
concentration, churn index), all with warm-up gating to suppress false positives
during labeler startup. Alerts include receipt hashes for auditability.

**Derives labeler state** with four independent signals: regime state
(warming_up / stable / bursty / degraded / ...), auditability risk (0-100),
inference risk (0-100), and temporal coherence (0-100). Four dials, not one
trust score.

**Analyzes boundary instability** between labelers: label family normalization,
JSD divergence, contradiction edges, shared-target overlap. Domain
classification (moderation / metadata / novelty / political) filters real
conflict from badge-ecosystem orthogonality.

**Generates reports** as static HTML + JSON sites: census, triage views
(Active/Alerts/New/Opaque/All), per-labeler pages with evidence expanders,
volume badges, discovery health cards, and boundary analysis.

**Serves label climate** via HTTP: per-DID reporting showing which labelers
apply what labels, daily time series, top values, and example posts. Rate
limited, disk cached, concurrency gated.

## Quick start

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e .

# Configure
cp config/config.toml.example config.toml
# Edit config.toml with your settings

# One-shot commands
labelwatch ingest --config config.toml
labelwatch scan --config config.toml
labelwatch report --format html --out report/ --now max

# Continuous operation
labelwatch run --config config.toml --db labelwatch.db
```

## Architecture

Three systemd services, one SQLite database (WAL mode):

```
                                 ┌──────────────────────┐
                                 │  Jetstream            │
                                 │  (labeler.service     │
                                 │   records)            │
                                 └──────────┬───────────┘
                                            │
┌──────────────────┐            ┌───────────▼───────────┐
│  ATProto Service │            │  Discovery Stream     │
│  (queryLabels)   │            │  (discovery_stream.py) │
└────────┬─────────┘            │  + backstop scrape    │
         │                      └───────────┬───────────┘
         │ HTTP polling                     │
         ▼                                  ▼
┌──────────────────┐    ┌───────────────────────────────┐
│  Ingest          │───▶│  SQLite DB (schema v19, WAL)  │
│  (ingest.py)     │    │                               │
│  multi-ingest    │    │  label_events   labelers      │
└──────────────────┘    │  alerts         evidence      │
                        │  discovery_events              │
┌──────────────────┐    │  boundary_edges/targets        │
│  Rules + Scan    │───▶│  derived_author_day            │
│  (rules.py,      │    │  derived_author_labeler_day   │
│   scan.py)       │    └───────────────┬───────────────┘
│  receipted alerts│                    │
└──────────────────┘                    │
                                        ▼
┌──────────────────┐    ┌───────────────────────────────┐
│  Derive          │    │  Report        │  Climate API │
│  (derive.py)     │    │  (report.py)   │  (server.py) │
│  regime state    │    │  HTML + JSON   │  /v1/climate │
│  risk scores     │    │  static site   │  rate limited│
│  coherence       │    └────────────────┴──────────────┘
└──────────────────┘
```

### Current operation: rolling observatory (clean-start epoch)

**Status (2026-10-08): held.** The public site returns the hold page (HTTP 503)
while the new observation epoch is prepared. Keep this line until the epoch is
activated; the rest of this section describes the service as it runs then.

Labelwatch is a rolling observatory. It keeps the most recent 30 days of
public label observations; older observations expire and are not served.
The current epoch begins at its recorded acquisition time (the local
acceptance clock, `q:recent_acquisition.started_at`); anything earlier was not
observed by this epoch and is shown as "not observed", never as quiet. During
the first 30 days the site and the estate overview state how many of the 30
days have been observed. Collection interruptions inside the window are
disclosed with a reason (`source_unavailable`, `ingest_paused`,
`cursor_reset`, `maintenance`, `warmup`, `unknown`, and
`observed_then_lost` after a declared store loss); no recorded gaps does not
prove complete coverage. Source-authored label dates are never observation
times.

Labelwatch records observed application and removal events. It does not know
whether a label is currently active: current label state is unknown. Account
views and bounded paginated exports (`/account`, `/exports`, `/download`) cover
only the window; requests outside it are refused explicitly. An aggregate
estate overview (`labelwatch.recent-overview.v1`, no subject identities) is
published by `tools/segmented_qualification/recent_publish.py` for the facts
API, which serves it only while fresh.

The current site includes a searchable [labeler directory](https://labelwatch.neutral.zone/labelers)
from its saved roster and ongoing discovery.

The previous epoch ended on 2026-10-06. Its pages, census, labeler and alert
reports are withdrawn and are not served; accepted incident and qualification
evidence is preserved separately. The pages take the previous epoch from the
store's recorded predecessor and say it is unknown when none is recorded.

What the observatory keeps, what it may lose, and what it never claims are set
out in the [data contract](DATA-CONTRACT.md).

## CLI

```bash
# Ingestion & scanning
labelwatch ingest --config config.toml       # Fetch label events
labelwatch scan --config config.toml         # Run detection rules
labelwatch run --config config.toml          # Continuous loop (all of the above)

# Discovery
labelwatch discover --config config.toml     # Batch labeler discovery
labelwatch discover --backstop              # Scrape labeler-lists.bsky.social
labelwatch discover-stream                   # Jetstream sidecar (runs continuously)

# Reporting
labelwatch report --format html --out report/    # Static HTML site
labelwatch report --alerts --since 24h           # Recent alerts
labelwatch report --labeler did:plc:...          # Single labeler

# Climate & account labels
labelwatch climate --did did:plc:...         # Generate climate report (CLI)
labelwatch whatsonme did:plc:...             # Account labels via queryLabels
labelwatch whatsonme @alice.bsky.social      # Also accepts @handles
labelwatch serve --port 8423                 # Start HTTP server

# Inspection
labelwatch labelers                          # List discovered labelers
labelwatch labelers --class declared         # Filter by visibility class
labelwatch census                            # Classification census
labelwatch coverage-delta                    # Upstream vs registry comparison
labelwatch reclassify --dry-run              # Preview reclassification

# Maintenance
labelwatch db-optimize                       # Run ANALYZE + query planner
```

## API

| Endpoint | Purpose |
|----------|---------|
| `GET /health` | Health check |
| `GET /v1/climate/{did_or_handle}` | Label climate report (local ingest data) |
| `GET /v1/whatsonme/{did_or_handle}` | Account-level labels via network queryLabels |

Both `/v1/climate/` and `/v1/whatsonme/` accept DIDs or `@handle`s. Query params:
`format=json|html`, `window=N` (climate only), `sources=did1,did2` (whatsonme only).

Rate limited, disk cached (climate), concurrency gated. Kill switch via
`CLIMATE_API_DISABLED=1`.

## Configuration

Create a `config.toml` (see `config/config.toml.example`):

```toml
db_path = "labelwatch.db"
service_url = "https://bsky.social"
labeler_dids = ["did:plc:example1", "did:plc:example2"]

window_minutes = 15
baseline_hours = 24
spike_k = 10.0
min_current_count = 50
flip_flop_window_hours = 24
max_events_per_scan = 200000

discovery_enabled = true
discovery_interval_hours = 24
boundary_enabled = true
```

## Detection rules

| Rule | What it detects |
|------|----------------|
| `label_rate_spike` | Label rate exceeds baseline by spike_k (default 10x) |
| `flip_flop` | Apply → negate → re-apply on same (uri, val) within window |
| `target_concentration` | HHI on target distribution indicates fixation on few targets |
| `churn_index` | Jaccard distance of target sets across adjacent windows |

All rules include warm-up gating and collect evidence hashes for auditability.

## Labeler classification

Three-axis classification from structured evidence:

- **Visibility**: declared / protocol_public / observed_only / unresolved
- **Reachability**: accessible / auth_required / down / unknown
- **Auditability**: high / medium / low

Sticky evidence fields (observed_as_src, has_labeler_service, etc.) are never
downgraded by transient probe failures.

## Schema

SQLite with WAL mode. Current version: v21. Key tables:

| Table | Purpose |
|-------|---------|
| `label_events` | Append-only ingested labels (SHA-256 deduped) |
| `labelers` | Registry with classification, regime state, risk scores, volume stats |
| `alerts` | Detection results with receipt hashes |
| `labeler_evidence` | Append-only classification evidence |
| `discovery_events` | Jetstream/batch/backstop discovery audit trail |
| `boundary_edges` | Cross-labeler contradiction/divergence edges |
| `derived_author_day` | Rollup: label counts per author per day |
| `derived_author_labeler_day` | Rollup: label counts per author/labeler/day |

## Related projects

- [driftwatch](https://github.com/unpingable/atproto-driftwatch) — reference
  ATProto labeler with drift detection, longitudinal tracking, and a decision
  ledger. Labelwatch watches labeler behavior; driftwatch watches information
  drift. Same observatory family.

## What this system is and is not

**Is:** An observatory for ATProto's labeling infrastructure. Monitors labeler
behavior, boundary instability, and hosting-locus distribution. Produces
inspectable receipts about governance infrastructure.

**Is not:** A moderation tool, a content filter, a trust authority, or a user
profiler. It does not decide who is right. It measures how the governance layer
behaves.

**Populations and coverage:**
- Label events come from `queryLabels` across all discovered labelers.
- Hosting-locus enrichment comes from the driftwatch facts bridge. Coverage
  depends on resolver progress and may be partial — the card always states this.
- "Coverage" always specifies a denominator. Actor coverage (unique DIDs) and
  event coverage (label events) answer different questions.

**Host family is not operator identity.** The hosting locus card shows where
labeled targets are hosted, not who operates the infrastructure or why.

## Design constraints

- Aggregate-first, NOT profile-first
- Observation only — does not moderate content, judge truth, or emit labels
- No ML classifiers, no LLM-in-the-loop
- Receipt hashing for auditability (SHA-256, not cryptographic signing)
- Four independent risk dials, not one collapsed trust score
- Descriptive language only — "concentration anomaly" not "bot farm"

## License

Unless otherwise noted, this repository is licensed under MIT OR Apache-2.0,
at your option. Contributions are accepted under the same terms.

## Offline demonstration and contract pin

Run `PYTHONPATH=src python3 scripts/demo_offline.py` to ingest the bounded
synthetic stream, execute the real rule engine, assert the expected flip-flop
finding, render a report, and generate the operations status. Temporary storage
is used unless `--output` is supplied.

The generic operations envelope under `.ops/` is pinned by
`.ops/contract.lock.json` to local `atproto-ops` release candidate
`v1.0.0-rc.1`. The binding uses the dependency-light
`labelwatch.ops_status` entry point.
