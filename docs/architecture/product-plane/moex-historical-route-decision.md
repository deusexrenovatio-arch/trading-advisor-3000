# MOEX Historical Route Decision

## Purpose
Fix one explicit operator-facing route for MOEX historical data so the repository does not keep multiple competing entrypoints that look equally valid.

This document is the control point for:
- which jobs are authoritative,
- which jobs are manual-only support tools,
- which modules are reusable only as implementation patterns,
- which routes are retired from normal operations.

If this document conflicts with older MOEX architecture narratives, this route-decision document is the source of truth for operator-facing ownership.

## Active Planning Truth

- Active governed planning truth now lives in:
  - the `moex-historical-route-consolidation` execution contract
  - the `moex-historical-route-consolidation` parent module
- Repo-side schemas and CAS lease surfaces now freeze the route contract boundary.
- `raw_ingest_run_report.v2` is the canonical handoff boundary for changed-window scoped canonical recompute, parity manifests, and machine-safe `PASS-NOOP`.
- Runtime surfaces now bind the canonical route to a Dagster job plus nightly schedule and retry policy, while repair and backfill reuse that same job instead of separate operator routes.
- The older `moex-spark-deltalake` governed module remains historical planning evidence only.
- Reconciliation as an independent contour is not part of the active route-consolidation module.

## Decision Summary
The historical route is fixed as one directional flow:

`Dagster orchestration -> Python MOEX extraction/staging -> Spark raw Delta ingest -> authoritative raw delta -> Spark canonical refresh -> authoritative canonical delta`

This means:
1. There is one orchestration owner.
2. There is one raw writer.
3. There is one canonical writer.
4. Manual full-route reruns are no longer a normal operator route.
5. Proof contours remain in the repo, but they are not allowed to compete with the MOEX route.
6. Scheduled ownership belongs to the Dagster route; the manual raw-ingest and canonical-refresh tools remain bounded bootstrap or forensic repair aids, not the normal operator path.

## Authoritative Responsibilities

| Responsibility | Canonical owner | Why |
| --- | --- | --- |
| Refresh window, order of execution, retries, single-writer discipline | Dagster | This is orchestration, not compute or connector logic. |
| MOEX extraction, source-aware retries, chunking, overlap planning, raw staging | Python foundation job | This is connector behavior and needs precise request diagnostics before Spark owns storage mutation. |
| Raw Delta storage mutation, tail append, scoped overlap reconcile, raw validation report | Spark `moex_raw_ingest` job | Raw history is a durable Delta table; Spark/Delta Lake own the write, merge, and storage proof path. |
| Heavy canonical recompute, resampling, provenance rebuild | Spark `moex_canonical_refresh` job | This is batch compute and should stay out of the connector layer. |
| Canonical storage mutation | Spark canonical refresh only | Keeps canonical ownership obvious and fail-closed. |

## Storage Decision
- Runtime-instance roots and stable table paths are owned by the
  [MOEX runtime registry](deployment/runtime-instances/moex-runtime-instances.v1.yaml).
  Select the instance before resolving its `paths`; product and disposable
  verification instances have separate roots and mutation policies.
- The product host-root default is `instances.moex_product_staging.docker.host_root_default`.
  Its `host_root_env` names the launch override. The
  [product Compose bind](deployment/docker/dagster-staging/docker-compose.dagster-product-main-bind.yml)
  applies that binding to the registered container paths.
- Accepted reads bind to the selected root's exact snapshot/table references,
  not to whichever rerun folder was created last. Source defaults and prose
  paths alone do not establish the active mount or accepted data.
- Raw Delta physical layout is partitioned only by derived `ts_close_year`.
- The raw layout migration is a one-time Spark rewrite with explicit stage/report/promote steps; it must not remain as an alternate active raw route after promotion.
- Storage layout truth source:
  - `docs/runbooks/app/moex-baseline-storage-runbook.md`

### Historical root provenance

The earlier route used `D:/TA3000-data/trading-advisor-3000-nightly`, with
`raw/moex/baseline-4y-current`, `canonical/moex/baseline-4y-current` and reserved
`derived/moex` subpaths. Those dated paths explain historical reports; they do
not override the current registry/environment binding. Runtime selection and
promotion follow the
[production runbook](docs/runbooks/app/ta3000-production-nightly.md), with
accepted manifest and physical readback evidence for the selected instance.

## Existing Entry Point Decision

| Entry point | Decision | Role after cleanup |
| --- | --- | --- |
| `scripts/run_moex_raw_ingest.py` | Keep as manual-only support tool | Manual bootstrap and repair entrypoint; not part of the scheduled route. |
| `scripts/run_moex_raw_layout_migration.py` | Keep as manual-only support tool | One-time Spark raw layout migration: stage, validate, and explicitly promote the stable raw Delta root. |
| `scripts/run_moex_canonical_refresh.py` | Keep as manual-only support tool | Manual canonical refresh entrypoint; not part of the scheduled route. |
| `scripts/run_moex_route_refresh.py` | Retire from normal operations | Manual full-route runner; blocked by default and allowed only by explicit acknowledgement for forensic reruns. |
| `scripts/run_phase2a_dagster_proof.py` | Keep as proof-only until cleanup | Tested Dagster proof contour, not the canonical production-like route. |
| `scripts/run_phase2a_spark_proof.py` | Keep as proof-only until cleanup | Tested Spark proof contour, not the canonical production-like route. |

## Reuse Decision For Existing Spark And Dagster Code
Existing `phase2a` Spark and Dagster modules are not deleted because they still provide useful, tested implementation patterns.

They may be reused only at the level of:
- Spark session/runtime setup patterns,
- Delta output validation patterns,
- Dagster asset/job composition patterns,
- proof scaffolding and tests.

They must not be reused as the canonical MOEX route without first being refactored onto the authoritative MOEX raw/canonical storage contract.

Reason:
- they were built around `phase2a` proof scope,
- they materialize proof tables such as `raw_market_backfill`,
- they represent an older proof contour and would otherwise create a second, conflicting historical route.

## Operator Rule
Operators should see only one clear answer to "which route is responsible for historical data":

1. Scheduled refresh ownership belongs to Dagster.
2. MOEX request/extraction ownership belongs to the Python foundation job.
3. Raw Delta mutation belongs to the Spark raw ingest job.
4. Canonical ownership belongs to the Spark canonical refresh job.
5. Repair and backfill must reuse the same Dagster-owned cutover job and the same single-writer ledger discipline.
6. Manual helper scripts are allowed only for bounded bootstrap, repair, or forensic use.
7. Manual full-route reruns are not a normal operating path.

## Public ISS TLS trust

MOEX moved public ISS to the Russian Trusted CA chain. The historical client's
default system trust failed before the nightly date-specific coverage request
could read the security catalog. The ISS client extends system trust with the
official root for `https://iss.moex.com` on port 443. It ships the root with a
reviewed SHA-256 fingerprint, checks the hostname, and follows redirects only
within the same origin. Alternate endpoints use their existing system trust.
Site-scoped trust avoids changing every network client's trust through the image
or host. Turning off verification would remove source authentication.

The Data Plane ISS client owns the anchor and rotation. A future CA change must
update the bundled root and fingerprint together against the official source.
Rollback is a code revert. Returning to system trust alone requires verifying
the public ISS chain from the scheduled Linux runtime first.

The decision keeps the current Dagster route, trading-date selection and
request-level retry. It changes no publication contract or persisted state.
The normal client read 843 unique RFUD rows for 2026-10-19 from the same Docker
image and network used by the nightly. After a fault on the second page it
retried that page and completed with the requested trading date on every row.
This verifies acquisition. Nightly publication requires separate Data, CF and
Research evidence from a current scheduled run.

Sources: [MOEX integration notice](https://www.moex.com/en/keeping-access-to-moex-services)
and [official root distribution](https://www.gosuslugi.ru/crt).

## Cleanup Rule
To avoid accidental launches of the wrong contour:
- active docs must point only to the authoritative route,
- the manual full-route script must stay blocked by default,
- proof contours must remain explicitly labeled as proof-only,
- no runbook may present manual-only or proof-only entrypoints as the normal overnight path.


## Daily calendar closure evidence

The existing session-schedule producer owns raw schedule, open intervals and
explicit closed dates as one logical family. Use the existing closed-date schema
and source-provenance normalizer; do not infer closure from missing data. Validate
provenance, complete coverage and open/closed disjointness before any write.

Generate, infer and replace only the exact source/instrument/date cells derived
from each changed window. All three Delta replacements use that complete scope,
including mixed or empty outputs. Open-to-closed removes old intervals;
closed-to-open removes old closure evidence. Preserve outside-scope dates and
instruments; a global instrument/date Cartesian product is not bounded proof.

The selected closed-date path, including an explicit override, is the same in
the writer, producer report, Data snapshot, windowed references and Spark input.
It defaults to the existing sibling canonical_closed_session_dates.delta.
Unknown coverage, conflicting evidence or missing selected Delta input blocks
admission. Existing Spark closed-only-source-span checks remain authoritative.

Each table retains its own Delta transaction; this is not cross-table atomicity.
On partial failure, return no PASS, keep pending scope and retain the accepted
publication. Retrying the same source/scope must converge without retaining
opposite calendar evidence. No manual production rebuild is part of this fix;
scheduled runtime publication remains separate acceptance evidence.
