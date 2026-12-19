# Futures money v7 migration and rollback

**Plan only. Publication blocked.** A separate approval is needed for any
full rebuild, cutover, deployment or production operation. No in-place edits.
Use the [money decision](https://github.com/deusexrenovatio-arch/trading-advisor-3000/blob/8b9d1c861755bb407b860b1fc82f9acdbaae868a/docs/architecture/product-plane/futures-backtest-money-authority.md)
and retain old data, model outputs and caches for audit.

## Ownership and prerequisites

The 16 December 2026 evidence used main c56247f4, checkout 297f6a77 and a
separate DuckDB application mount. The adapter in main alone cannot change
the deployed SQL. The CF Python kernel and reader matched release branch
03caef5d. The installed bench, SQL, worker and native package need a separate
source handoff. Re-check actual mounts, receipts, entry points, module hashes,
selection, idle writers and immutable data identifiers on the delivery date.
Reject changed pins. Never infer the loaded application from checkout HEAD.

1. Reconcile all three changes on the release source branch. Bring forward
   its DuckDB reader and ensure it selects the v7 fields. Build the offline
   overlay from a verified **copy** of the matching release into a new staging
   directory. Inspect all source and output hashes in `money-overlay.json`.
   This tool creates a partial source overlay and always reports BLOCKED.
2. Recover the native extension source and toolchain. Build and independently
   verify the Linux resident_proof implementation against proof.v7.sql,
   public schema 17e6fe19 and metadata codec 8df8592e. Exercise physical
   tables, compact projections, worker.zip, both CF kernels, publisher and
   actual release reader. No exceptions for old digests.
3. Obtain a dated, independently pinned session and expiry calendar available
   before decisions for the entire target range. Reconcile T−2, holidays,
   weekend sessions, rank changes, boundary bars and missing liquidity on
   each timeframe. An observed last bar is insufficient. Verify source times
   for specification, FX, clearing, settlement, risk inputs and official
   margin. Resolve TC-only coverage, especially June 2026. Verify policy coverage before 29 July 2026 separately. A synthetic
   calendar and retrospective IMTIME sample cannot admit backtests.
   Validate the eligible share and unavailable reasons before proceeding.

## Admission when source history has been replaced

For each FX, risk and contract observation retain original capture time,
publication time and document hash. The current refresh may replace all
observations for a source date. Before activation preserve version history
in a separate, append-only capture archive or verify equivalently immutable
source pins. Detect changed or missing documents on re-fetch. Never attach a
late revision to an earlier decision based only on the timestamp inside it.
Recover earlier primary documents only with proven acquisition provenance.
Where that is impossible, mark the period unavailable for execution and
publish coverage by session. Late indicative fixes can still describe
Research bars. They cannot supply execution margin or validate an open
position. Rehearse this with both retained revisions and a replaced raw day.
Keep the earlier snapshot and outputs intact in either case.

Use instrument-specific session coverage. Check official and calibrated
margin expiration independently of whether a successor is present. Audit
admission of any official weekend reuse against the existing validated
interval. Do not extend an interval from an assumed trading day.

## Sizing and rehearsal

Revision 10 was 8,874,897,408 bytes (8.27 GiB). The initial **additional**
disk budget is 33.1 GiB for one staged copy, one validation or rollback
copy and two database equivalents of WAL and temporary space. Keep the
existing generation. Add the measured Delta result volume and artifacts
separately. This is a planning allowance, not a measured high water mark.
There were about 135 GiB free on D at inspection. Recheck before staging.

Allow one working day (8–12 hours) initially for generation, verification
and rollback rehearsal after prerequisites are met. This scheduling estimate
assumes 52 instrument/timeframe series at 5–10 minutes per series serially
plus 3 hours for economics, packaging and readback. It excludes native
engineering and strategy searches. Replace it with measured timings from
a bounded isolated rehearsal including a high-volume series and a currency
roll before scheduling. Scale each stage by its own row or series count,
record peak space and budget search separately by trials per second. Stop if
coverage, capacity or the cutover window is insufficient.

## Dependency and publication order

1. Preserve the old binding, database, app image, proof, model versions and
   catalog as one recoverable unit. Pin raw source hashes without mutating
   them. Use a new isolated generation and distinct result namespace.
2. Validate canonical parameter, FX, risk and session inputs. Rebuild
   canonical_contract_economics (126,426 reference rows) under v7. Check
   unique applicable intervals, official as-of evidence, no future donors,
   positive MINSTEP and ruble tick, and a one-tick oracle by regime.
3. Rebuild continuous_front_bars (1,531,155 reference rows), roll events,
   adjustment ladder and CF indicator inputs. Include preceding state and
   propagate changed membership or offsets through dependent partitions.
   Rebuild research_bar_views (5,769,258 reference rows), datasets, tree,
   indicator, derived source and derived indicator frames, shared facts,
   metadata, publication digests and physical proofs. Check all public
   tables and the native and PIT contours. Counts are baselines, not targets.
4. In a separate Delta result namespace regenerate affected backtest runs,
   ledger v2, statistics, studies, rankings, candidates, reports and derived
   portfolio views. Keep strategy inputs fixed for comparison. Reject old
   results in current admission. Reconcile open and closed lots, costs per
   fill, cash, drawdown, margin, rejected entries and rankings. Check
   cold and warm cache results and perturb future sources. Report the
   Research estimate separately from official variation margin.
5. After independent financial, architecture and operations acceptance,
   publish a single compatible release, catalog and selection via the
   approved storage transaction, with writers quiescent and the prior
   revision checked. Read back the live image, worker, hashes, data versions
   and a user Research → Backtest → ledger → report path from a fresh reader
   before resuming normal operation. Verify a known nonzero trade and an
   explicitly unavailable session. Record the matching receipts.

## Rollback

On any mismatch, future dependency, unplanned coverage loss or failed readback,
withhold publication or stop writes using the approved incident procedure.
Restore the previous complete binding and compatible application and result
namespace through a reviewed reverse transaction. Use a fresh revision.
Verify both readers, source hashes and selection, mark old outputs historical,
and keep the failed candidate for diagnosis. Daily undo tables cannot
reverse a cross-schema migration. No historical cleanup is part of this plan.
