# Futures money v8 migration and rollback

**Plan only. Publication blocked.** A separate approval is needed for any
full rebuild, cutover, deployment or production operation. No in-place edits.
Retain old data, model outputs and caches for audit. The file name keeps
existing links stable. The compatibility boundary is now
`moex_contract_economics_v8` with `futures_trade_ledger.v4`. Rebuild all
dependent results, including prior v3 studies where some trials could
fail to fund new entries after closed losses.

Use a complete, jointly pinned set of margin evidence for every selected
session. Recomputed keys missing from a partial file lose funding even if they
were funded previously. Block any unexplained coverage drop before publication.

## Ownership and prerequisites

The 16 December 2026 evidence used main c56247f4, checkout 297f6a77 and a
separate DuckDB application mount. The adapter in main alone cannot change
the deployed SQL. The CF Python kernel and reader matched release branch
03caef5d. The installed bench, SQL, worker and native package need a separate
source handoff. Re-check actual mounts, receipts, entry points, module hashes,
selection, idle writers and immutable data identifiers on the delivery date.
Reject changed pins. Never infer the loaded application from checkout HEAD.

1. Reconcile the canonical producers, CF, Research and money changes on the
   release source branch. Bind the v8 app and shared margin policy in the
   worker. Check imports in both Python and the actual container. Bring forward
   the DuckDB reader, retaining the physical v7 fields. Build the offline
   overlay from a verified **copy** of the matching release into a new staging
   directory. Inspect all source and output hashes in `money-overlay.json`.
   This tool creates a partial source overlay and always reports BLOCKED.
2. Recover the native extension source and toolchain. Build and independently
   verify the Linux resident_proof implementation against `native/proof.v7.sql`,
   public schema 17e6fe19 and metadata codec 8df8592e. These names and
   hashes identify the unchanged target layout. A matching layout alone
   cannot establish the economics version. Exercise physical
   tables, compact projections, worker.zip, both CF kernels, publisher and
   actual release reader. No exceptions for old digests.
3. Obtain a dated, independently pinned session and expiry calendar available
   before decisions for the entire target range. Reconcile T−2, holidays,
   weekend sessions, rank changes, boundary bars and missing liquidity on
   each timeframe. An observed last bar is insufficient. Verify source times
   for specification, FX, clearing, settlement, risk inputs and official
   margin. Resolve TC-only coverage, especially June 2026. Verify policy
   coverage before 29 July 2026 and after 10 October 2026 separately.
   The deployed SQL extends its tick regime to the latest observation.
   This extension cannot establish quote currency or tick value for margin.
   Require a validated dated regime and check any raw currency against it.
   Require an actual last trading date. MATDATE and last delivery date
   cannot establish it. A synthetic calendar and retrospective IMTIME
   sample cannot admit backtests.
   Validate the eligible share and unavailable reasons before proceeding.
4. Bind an immutable, read-only UTF-8 JSONL file in the worker. Set
   `margin_states_path` to its absolute mount path and `margin_states_sha256`
   to its lowercase file digest in `ops.moex_baseline_update.config`. Verify
   the same bytes and receipt in each route. Include one record per
   (contract_id, economics_session_date, effective_session_date) with all
   dated states for that contract and session inside the refresh window.
   Record the source documents and clocks for each state. Validate content
   independently of the digest. Missing packets leave margin unavailable
   for the corresponding days. Reissue the entire affected window on a
   revision, including changes to intraday intervals alone. Confirm that
   the scheduler, input manifest and retry keys change with the packet.
   Remove old calibration settings before activation.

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

Use instrument-specific session coverage. Exclude weekly aggregates from
daily close times. Check each observation against its own effective window,
publication time and capture time. The daily opening summary cannot fund
later decisions. At execution time use only a unique active interval from
`source_flags_json.margin_timeline` with verified packet and source hashes.
Prefer official margin with IMTIME. If absent, require a complete dated
scenario, including maturity, normalized spot, current and baseline risk,
center, directional rates, add-ons and radius. No donor contract, K factor
or unverified INITIALMARGIN is admissible. Check both half-open endpoints,
shortened sessions, holidays and expiry without a successor. Publish
official, scenario and unavailable coverage separately per instrument.

## Sizing and rehearsal

The 17 December 2026 pin `e49c2647…` (data `b4b3a517…`, database
`31d26df0…`) was 8,899,014,656 bytes (8.29 GiB). The initial **additional**
disk budget is 33.2 GiB for one staged copy, one validation or rollback
copy and two database equivalents of WAL and temporary space. Keep the
existing generation. Add the measured state archive, timeline growth,
Delta result volume and artifacts separately. This planning allowance
requires confirmation by measuring peak use. Recheck before staging.

Allow one working day (8–12 hours) initially for generation, verification
and rollback rehearsal after prerequisites are met. This scheduling estimate
assumes 52 instrument/timeframe series at 5–10 minutes per series serially
plus 3 hours for economics, packaging and readback. It excludes native
engineering, source recovery, packet compilation and strategy searches.
Replace it with measured timings from
a bounded isolated rehearsal including a high-volume series and a currency
roll before scheduling. Scale each stage by its own row or series count,
record peak space and budget search separately by trials per second. Stop if
coverage, capacity or the cutover window is insufficient.

## Dependency and publication order

1. Preserve the old binding, database, app image, proof, model versions and
   catalog as one recoverable unit. Pin raw source hashes without mutating
   them. Use a new isolated generation and distinct result namespace.
2. Validate canonical parameter, FX, risk and session inputs. Rebuild
   canonical_contract_economics (126,586 reference rows) under v8. Check
   unique applicable intervals, null calibration fields, packet hash under
   `source_document_hashes_json.margin_states`, chronological admission,
   positive MINSTEP and ruble tick, and a one-tick oracle by regime.
   Disallow mixed v6/v7/v8 incremental history.
3. Rebuild continuous_front_bars (1,533,052 reference rows), roll events,
   adjustment ladder and CF indicator inputs. Include preceding state and
   propagate changed membership or offsets through dependent partitions.
   Rebuild research_bar_views (5,777,035 reference rows), datasets, tree,
   indicator, derived source and derived indicator frames, shared facts,
   metadata, publication digests and physical proofs. Check all public
   tables and the native and PIT contours. Counts are planning baselines.
4. In a separate Delta result namespace regenerate affected backtest runs,
   ledger v4, statistics, studies, rankings, candidates, reports and derived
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
