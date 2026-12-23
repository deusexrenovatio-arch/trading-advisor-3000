# Guarded MOEX capture • operator procedure

Isolated candidate for the 23 December 2026 incident. No deployment, schedule
change, recovery, new subscription or publication is authorized by this document.

## Protect the next session

1. Before **24 December 02:00 Moscow**, verify authenticated HTTPS access
   from the actual acquisition environment to both the ISS calendar and
   FORTS securities endpoints. Check host and container separately. Use the
   existing verified trust chain and the pinned MOEX CA. Never disable TLS
   checks, follow redirects, or substitute another host. Investigate DNS,
   time, egress and the certificate chain if the handshake fails.
2. Keep the existing 02:00 Moscow Dagster job. For 23 December, the legal
   capture interval is 24 December **[00:00, 06:45)** Moscow. Observe both
   the run and the files under `market/acquisitions/2026-12-23/`. The old
   release already attempts the latest date first, but a three-minute
   calendar outage stops capture. On the candidate, watch `capture-events.jsonl`
   or stderr `night.capture`. First retry, last 30 minutes on retry,
   exhaustion and refusal include remaining seconds. There is no new notifier.
3. At 02:05 check for a valid dated snapshot or a proven closure/fold.
   On repeated transport failures investigate immediately. At 06:15 escalate
   any unresolved capture. Do not start a second writer. If the job has
   stopped, check the selected head, pending, guard and active writer first.
   With separate retry approval use only `duckdb_market_night` in Dagster.
   A retained exact snapshot can outlive a failed run. Never delete it.
4. An unresolved 22 December blocks new publication. Confirm retention of
   23 December even if Dagster reports failure. Keep collecting subsequent
   dates. No successful tick, head-only repair or weekend proves freshness.

## Recover in order

The failed attempt was `bd86f247afad4f4782190a24ab05903d`. The two required
ISS dates are 2026-12-22. Search independent archives for **all** original
HTTPS pages and receipts from 23 December [00:00, 06:45) Moscow. Quarantine
outside production. Establish provenance independently and verify exact URLs,
headers, receipt, original request/response clocks, sizes, digests, paging,
both dataversion dates, version and sequence with the sealed provider's
`replay_dated_snapshot(..., exact_session=True)` and the real cutoff.
A recording alone does not bypass the need for a dated receipt.

RFUD history, interval candles, indicative FX, RMS limits and static parameters
are requested by date. Verify actual coverage and source dates when reachable.
A late [previous_session response](https://docshub.moex.com/docs/protocols/ISS/futures/iss_engines_futures_markets_forts_securities)
is diagnostic only. It cannot establish original capture time. If no acceptable
archive exists, keep the gap blocked. A different historical evidence contract
requires a separate decision and proof. Never construct or backdate a receipt.

After isolated verification and explicit recovery approval, admit the genuine
archive through a reviewed recovery operation. This patch supplies no importer.
Use the normal job to process one oldest eligible session per call. Check
22 December first, then 23 December. Verify the selected binding, Data and
Research parent, session, 34 tables, eight checks, guard and native receipts,
then the r14 application's matching historical money receipt and routed reads.
Repeat only after that verification. A missing child returns its existing
head for the mandatory valuation step. A damaged child blocks advancement.
A `backlog` event identifies the next selected date and horizon. No full refresh.

## Verify the candidate offline

Use a fresh worktree, Python 3.12 with DuckDB 2.0.0, pytest and the product
dependencies. From its root, choose an unused output outside the source.

```powershell
$env:TA3000_CAPTURE_SOURCE = 'D:/TA3000-data/duckdb-production-20261212'
New-Item -ItemType Directory -Force .tmp | Out-Null
python -B deployment/duckdb-production/prepare_capture.py $env:TA3000_CAPTURE_SOURCE .tmp/sealed
python -B -m pytest -q deployment/duckdb-production/verify_capture.py --basetemp=.tmp/replay
```

The [builder](prepare_capture.py) checks the source manifest, every release
and money-app file, Compose and the controller configuration. It creates a
new release tree, manifest and matching controller config only. The money app
keeps its original build provenance and receipt pin. The [tests](verify_capture.py)
use isolated storage, simulated transport and time, and 299 recorded pages
from the accepted 21 December packet. For that replay the saved r13 scope
substitutes for the retired database and the prior money check is isolated.
The current r14 verifier is exercised separately. On Windows the Linux lock
is stubbed. Tests stop at guard entry. They do not prove live ISS access,
Linux locking, a new market commit or valuation publication.

## Separate change window

Only after reviewed integration and explicit deployment approval, verify idle
Dagster and controller, no WAL or transaction and no unresolved pending,
prepared or admitted work. The old pending receipt must reference the published
head. An active attempt pins the old night.py digest. Resolve it with its own code.
Record the selection and archive the previous release, manifest and controller
configuration. Drain both services and stop the integrity controller. Install
the verified release tree, release-manifest.json and
night-guard-20261219/deployment.json together at their original paths.
Preserve existing paths, permissions, image, Compose, r14 app, money store,
work, market and receipts. No nested mounts or in-place file substitutions.

Restart the existing controller and both services through approved operations.
Check the new release hash against controller readiness, both service mounts,
the schedule, existing head and verified valuation. Revert all three saved code
components together while idle if verification fails before admission.
After admission reconcile with that release first. A code rollback must never
roll back data. Do not restore an older reader over unclassified captures.
