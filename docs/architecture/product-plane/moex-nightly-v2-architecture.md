# MOEX Nightly v2 Architecture

## Goal
Describe the target nightly architecture for incremental historical refresh without full multi-year rebuilds.

## Target Shape
- Python owns source-aware raw delta refresh from the current governed baseline watermark.
- Spark recomputes canonical outputs only for the affected scope.
- Dagster owns orchestration, scheduling, and route visibility.
- Live broker execution remains a separate boundary and is not used as the authoritative source for historical nightly refresh.

## Migration Direction
1. Stop treating nightly refresh as a full-history rebuild candidate flow.
2. Promote bounded raw delta refresh as the default historical ingest mode.
3. Keep canonical recompute scoped to changed windows and governed acceptance evidence.
4. Preserve a clear separation between historical data refresh and live execution transport.

## Constraints
- Do not rewrite accepted historical evidence.
- Do not claim runtime or broker closures that are still partial.
- Keep the pinned baseline authoritative until the replacement route is accepted.

## 2026-12-23 • Closed-session capture on the guarded DuckDB deployment

Decision reviewed for isolated verification within the existing contract.
Implementation verified through native input admission in isolation. Activation,
recovery and acceptance of a new source are separate operator decisions.
This section covers acquisition before the deployed native writer. It does
not migrate the historical Spark route above.

On 23 December the 02:00 Moscow run exhausted a three-minute calendar
request before it requested the only expiring input. Later history cannot
prove which contract pages were served during the closed session. Extending
that blocking request still risks losing the window. An older calendar
cannot authorize a session. A second scheduler would duplicate ownership.

Keep the Dagster job, night lock, [ISS client](../../../src/trading_advisor_3000/product_plane/data_plane/moex/iss_client.py)
protocol and the pinned release's actual client and provider. Use separate
HTTPS archives for the calendar and fixing. Give the calendar a short
head start when time permits so confirmed closures and folded weekends
normally need no fixing. An outstanding lookup must not consume the fixing
window. Retain the exact complete snapshot independently. Require the live
calendar before dispatch, including on retry. Only a confirmed closure or
a weekend explicitly assigned to a later session may omit a fixing.
Recheck continuity from the selected parent. Never promote an unclassified
capture or overwrite conflicting receipts. Preserve the provider's source,
timestamp, paging, admission and QC checks. Emit warnings while operators
can still act. Bounded retries cannot recover a whole-window outage.

Process at most one eligible day per invocation in chronological order.
Verify the selected parent's historical money binding before advancing.
Return the same head for repair of a missing child. An error on a later
date must never interrupt the [mandatory valuation](../../../deployment/duckdb-production/night_money.py)
of a new head. This costs a calendar request on retry, a bounded parallel
HTTPS request and a read of the previous child. A backlog can require extra
authorized invocations. Report the remaining dates. Revisit if the
valuation owner in `docs/architecture/product-plane/futures-backtest-money-authority.md` gains a transactional
per-session acknowledgement or MOEX supplies equivalent dated evidence.

Build a new sealed [release candidate](../../../deployment/duckdb-production/prepare_capture.py)
from the exact accelerated release, keeping the r14 app, native ABI, guard
and image. Run [isolated replay](../../../deployment/duckdb-production/verify_capture.py)
with the pinned provider before activation. Do not switch across unresolved
attempts. Upgrade and revert the release, inventory and guard pin together
only while idle. Preserve all captures, bindings and accepted generations.
Resolve any admitted work with its own code first. See the operator procedure in `deployment/duckdb-production/CAPTURE.md`.
