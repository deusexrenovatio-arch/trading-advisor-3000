# Research refresh admission

Reconstructed: 2026-10-25. Owner: Research admission and Data/Research publishers.

Change surface: product-plane. Decision status: accepted through
[PR #234](https://github.com/deusexrenovatio-arch/trading-advisor-3000/pull/234) and
[PR #235](https://github.com/deusexrenovatio-arch/trading-advisor-3000/pull/235).
Implementation status: merged. This explanation records the existing decision;
it does not grant deployment, rebuild or production-data acceptance.

## Context and reason

An uncertain refresh scope previously requested a full rebuild. A raw NOOP after
failed Research could also conceal unfinished downstream work. Windows alone
could not prove which native changes a producer actually owned.
These behaviours coupled missing evidence to expensive, wider mutations and
could bless a later narrow update despite an unproven earlier transition.

## Chosen boundary

Existing Dagster jobs carry one `research_refresh_admission.v1` envelope through
Data → CF → L0 → L1 → L2 → sidecars/QC → Research publication.
The envelope binds exact Data/Research parents, native input identities/versions,
stable dataset domain, original/effective windows, reason and content digest.
It is immutable for an admitted attempt; consumers revalidate its bindings.

| Outcome | Permission |
| --- | --- |
| `NOOP` | Proven unchanged inputs; no compute or publication |
| `SCOPED` | Compute only admitted instrument/timeframe pairs and output scopes |
| `BLOCKED` | Missing, legacy, incompatible or drifting evidence; preserve accepted Research and pending work |

Daily execution cannot turn `None`, empty windows, a cache miss or an unknown
ancestry segment into permission for global computation. Full rebuild is a
separate explicitly selected operation with its own declared roots and domain.
It is not an automatic repair for failed daily admission.

```mermaid
flowchart LR
    D["Accepted Data + Research anchor"] --> P["Native scope proof"]
    P --> A{"One admission envelope"}
    A -->|SCOPED| W["Writers → QC → publication"]
    A -->|NOOP| N["No computation"]
    A -->|BLOCKED| B["Retain accepted + pending"]
```

## Producer proof and ancestry

Native downstream scope v2 must explain the complete reference chain from the
accepted Research Data anchor to the producer output. RAW and canonical owners
bind actual pre/post versions, table identities/paths and their owned commits.
Unexpected commits, legacy v1 transitions and ambiguous identities block daily
scope. A later narrow child cannot hide an unknown segment in immutable ancestry.

OI old/new keys are saved before mutation and retained through the existing
pending-work handoff. Old/new/deleted effects remain part of scope; upstream
NOOP and failed downstream attempts do not erase unfinished Research work.
The previous scope-v1 automatic full fallback from
[PR #220](https://github.com/deusexrenovatio-arch/trading-advisor-3000/pull/220)
is superseded for daily admission; its ancestry/pending-work purpose remains.

## Delivery after CF success

The Research sensor retains a successful CF event until it can construct the
pinned Research request. It resumes the existing Dagster event cursor, preserves
the run key and starts at the event-log tail on first activation. A superseded
accepted parent ends that attempt. An unreadable required pin leaves the event
pending. The sensor and Research worker verify the upstream run, successful CF
step, admission, QC owner and producer checkpoint before reusing its four Delta
outputs. A daily handoff with changed outputs blocks before another CF write.
The baseline sensor continues checking outputs against accepted Research.
The PIT dataset manifest carries the admitted CF policy so sidecar QC selects
the roll ladder from that same producer.

## Consequences and alternatives

Sensor-only checks were insufficient because direct/native writers could bypass
them. Writers and terminal publication therefore validate the same admission.
Publication additionally checks current parents, exact config, native successful
step owners and mandatory QC before the existing expected-current CAS.
Failed/partial physical writes cannot authorize an accepted Research snapshot;
retry transfers only verified successful work under the same admitted bindings.

Implicit full repair and guessed change windows were rejected as permissions
without proof. No new scheduler, registry, table writer or numerical formula
owner is introduced. Dagster, Spark/Delta and existing materializers retain roles.

`SCOPED` is a correctness boundary, not a tail-compute or performance promise.
An admitted affected series may still require its full numerical history.
Fewer written rows do not prove less formula work, bounded memory or a faster
whole nightly run. Unknown ancestry may use the separate
[Data scope recovery](docs/architecture/product-plane/data-scope-recovery.md)
decision; unsuccessful recovery leaves admission blocked.

## Sources, status and unknowns

- Contract: [admission schema](src/trading_advisor_3000/product_plane/contracts/schemas/research_refresh_admission.v1.json).
- Owners: [resolver](src/trading_advisor_3000/product_plane/research/refresh_scope.py), [admission](src/trading_advisor_3000/product_plane/research/admission.py), [Data publisher](src/trading_advisor_3000/product_plane/data_plane/data_snapshots.py), [Research publisher](src/trading_advisor_3000/product_plane/research/data_snapshots.py).
- Proof locations: [contract tests](tests/product-plane/contracts/test_research_refresh_admission_contract.py), [admission regressions](tests/product-plane/unit/test_research_admission.py), [native daily producer/consumer](tests/product-plane/integration/test_native_daily_admission.py).
- Operations: [indicator refresh](docs/runbooks/app/indicator-refresh.md), [snapshot publication](docs/runbooks/app/data-research-snapshot-publication.md).

Code/test presence and historical PR evidence establish the implemented contract.
Current worker binding, actual scheduled acceptance, source freshness and pinned
business-row readback require separate scoped operational evidence. This document
does not establish them or a production speedup. Rollback is an explicit release
decision retaining immutable manifests; it does not reinterpret unknown daily
history as permission to rebuild.

## Weekend intraday preparation v1 (2026-12-21)

Change surface: product-plane. Contract change for isolated development. Decision
proposed for independent admission. Delivery status: staged only, production
activation and scheduling excluded. The deployed one-file DuckDB release
(manifest SHA-256 b26beca6f87758a53499bcd84a7d2805c6bfa5362265f02e66590946a7fd339a)
owns the selected 34-table market. Its commands/acquisition.py capture skips
folded dates and commands/night.py advances only with a dated fixing. These
owners are installed outside Git. Keep that transaction, undo slot, guard,
money-store and closed-day admission intact. Advancing its head early would
consume the final day. A RAW-only cache leaves Monday readers empty. Running
the full CF/indicator stack would require unavailable roll and daily inputs.

Choose an additive, disposable, parent-bound native Research L0 publication
for a preparation query in Calculator/Review. The deployment adapter in
`deployment/duckdb-production` can run after normal nightly success on the same
serialized route. No additional scheduler or market writer. Data uses ISS
pages and the installed session admission and canonical SQL. Research uses
the installed L0 owner and exposes a narrow typed projection through a reader.
No direct UI file access, backtest, order, sizing or live admission. This is
a bounded local DuckDB computation. It grants no change to registry, Delta,
market selection, existing envelopes or Journal.

- Scope per instrument is the selected Friday contract with dated RFUD terms.
  Do not guess a weekend front or consult Monday's inventory. Validate the
  selected binding, generation, Data parent and session. Separate replay with
  explicit historical pins can never be selected by the current reader.
- Monday preparation requires the intervening Saturday and Sunday each be
  covered by the pinned FORTS rules and complete unambiguous ISS futures
  off_days. Only W with integer is_traded=1 and exact trade_session_date equal
  to that Monday can contribute. Respect explicit closures and exchange
  exceptions. Reject conflicts, gaps, unconfirmed dates, unsupported schedules
  and other targets. Do not extrapolate a yearly calendar. Only after interval
  close, before Monday trading, collect complete paged 1m and 60m inputs.
  Preserve the opening auction. Check dates, unique keys, typed OHLCV, time
  bounds and volume reconciliation. Missing coverage cannot authorize refresh.
- Keep UTC bucket ts, actual start/end and Moscow interval session_date
  distinct from trade_session_date. Publish native_tradable 15m/1h/4h OHLCV,
  provenance and risk flags only. Unique key within a version is contour,
  contract, timeframe and ts. A closed interval does not finalize the combined
  trading day. D1, OI, CF, L1/L2 and money unavailable. No forward fill or
  backfilled factors. Economics would require the same accepted Data binding,
  valid effective interval at bar time and inputs known by the cutoff. V1
  declines all of it. Final D1 and factors belong exclusively to the ordinary
  dated publication after official close, subject to its own availability.
- Stage complete inputs, exact page hashes, rules, producer versions, as-of,
  RAW, canonical and Research under an isolated root. Seal an immutable
  version and expose only a complete atomic publication per parent and scope.
  Validate hashes and parent on read. Reject drift and partial work. Identical
  retries have one effect. Failures leave earlier evidence intact. Recheck
  selection before exposure. As soon as the ordinary parent advances the
  supplement disappears wholesale, including corrected or removed keys.
  Never union two versions of the same weekend. Rollback disables this
  optional query and producer, retaining evidence. Revisit for other schedules,
  early factors or changes of selected storage/release.

Proof owner: `tests/product-plane/integration/test_weekend_preparation.py`.
Use the recorded 12–14 December ISS packet and Friday scope, then compare the
published projection to actual accepted L0 including Monday and D1. Exercise
holiday, missing input, drift, future-data and retry rejection. Replay of a
later capture proves values and selection semantics only. Actual source
availability by Monday, a running schedule and a UI journey need separate proof.

## Weekend intraday preparation v2 (2026-12-21)

Product-plane contract change superseding v1 for new preparations. Staged
development only, subject to independent review. The v1 price-only baseline
cannot support Monday analysis. Keep the same bounded publication, calendar,
identity and official closing boundary. Version the directory and receipt
together. Ignore v1 when reading v2, retain it for old binaries and rollback.
No production activation, new market writer, or change to the DAG.

**Economics.** Use the accepted Friday input ID and its immutable ISS RFUD
fixing page for the chosen contract. Require a matching trade and session
date, exchange version, valid lifetime, verified page, actual acquisition
during the post-close window before the weekend, and positive finite inputs.
Expose the last observed official step, lot, step value, initial margin and
settlement with source, observation clock and explicit reference-only status.
This is a dated reference for planning. It cannot certify the effective
weekend margin, sizing or trading. A later historical-go reconstruction,
Monday FX, subsequent fixing, calibration or imputed rate cannot supply
a weekend fact. Respect both knowledge time and effective time. Unknowns
cannot become zero. An unverified required input blocks the new publication.

**Indicators.** Research owns the full core_v1 L1 and L2 inventories. Keep
the native contract bars. Build a separate analysis continuation of the
accepted Friday pit_active_front for the same contract, timeframe and roll
epoch. This is a fixed-contract scenario until the official selection.
No new roll decision, D1, OI observation or Monday bar. Require continuity,
unique keys, consistent profiles, dated ladder and matching Friday state.
Use the deployed Python Research kernels and bar usage policy with bounded
pre-Friday-close intraday warmup, never later indicator rows. Use the
unmodified flags. Recompute every eligible output, label retained values
with their prior basis, reset session/week state at its scope boundary,
distinguish event suppression from observations and preserve NULL. Expose
per-layer, per-output status and provenance. Do not equate holding OI state
with observing OI. Forcing volume/range updates, inventing roll information
or changing the existing indicator methodology would break comparability.

Pin producer files, dependencies, formula profiles, source binding, Friday
input, series prefix, exact clocks, rules and outputs. Bound the calculation
to three intraday frames and a finite price prefix per requested instrument.
Prove the seed against Friday accepted outputs, compare against the ordinary
publication on common keys and verify prefix invariance. Block unsupported
versions, inconsistent anchors and unproved state. Historical replay can
use a later pinned physical catalog filtered strictly to the Friday prefix,
identified separately from the Friday source. It proves causal computation
on these values, not the original availability time or absence of revisions.

One immutable publication and one typed preparation reader keep price,
reference and features aligned. On finalization drop the entire supplement
and use only accepted market rows for the selected contract. Read official
indicators on matching front keys and identify any missing coverage. Only
the ordinary close can supply the new dated reference. Keep final and prior
availability distinct. Execution economics stay with the approved money
reader. Revisit for a true weekend risk source, new rule/engine version,
expired calendar or early official roll. Tests and proof owner remain
`tests/product-plane/integration/test_weekend_preparation.py` with 12–14
December scoped replay, failures and the public consumer transition.

## Weekend intraday preparation v3 (2026-12-21)

Product-plane contract change for Calculator and Review. Keep v2's calendar,
Friday fixing, fixed Friday contract, 65 price-risk calculations, clock and
ordinary accepted 197-field signal-policy view. Introduce a separate typed
weekend analysis projection under v3. It cannot grant signal, sizing or
execution permission. Never change a bar's flags, reopen the official day,
alter an official frame, or pass this projection to a signal consumer.
V3 has a separate receipt and directory. V1 and v2 remain untouched.

Research owns the two analytics layers. Project 98 L1 and 87 L2 fields
with the same intraday key. Reuse 35 and 30 price outputs respectively.
Exclude every OI-dependent rule, including the volume/OI ratio. Evaluate
the other 120 fields for each closed weekend front interval from prior
admitted history and closed weekend bars through that key. Use pinned
Research formulas and Friday roll adjustments. Preserve roll warmup and
anchor cumulative indicators to accepted Friday levels. Session scope is
Moscow interval date and week scope follows the existing ISO clock. Emit
confirmed swings only at confirmation and opening range from bar four.
An analytical cross is an observation only. Retain nulls for insufficient
history, undefined ratios and missing clusters. Calculate VP from matching
contract minutes, Friday tick, bar volume and the owner's coverage window.
Retain all three diagnostics and expose no shape or levels on failed quality.
Pin the analytical profile, source versions, kernels, masks and outputs.

Before close seal both views in the same disposable atomic publication.
After close, rebuild the weekend projection on read from the selected
accepted catalog only. Use its matching weekend keys, accepted 65 price
fields, authoritative 1m canonical input and strictly pre-weekend history.
Recover Friday tick from the accepted Friday acquisition. Never consult
Monday values, D1, late OI or a stale supplement for weekend calculation.
Corrections are authoritative, removals stay removed, and a missing or
inconsistent dependency cannot silently become an admitted value. Keep
the official close, money and D1 independently identifiable. No new writer.
Bound work to one requested instrument, three frames, two days and v2
history limits. This trades bounded read cost for correct revision handling.
Copying the old overlay would resurrect removed keys. Replacing official
indicators would change strategy behavior. Revisit for interactive caching,
a new owner profile or wider scope. Rollback selects the older adapter.

Independent acceptance uses the pinned 12–14 December real replay for 13
contracts, strict prefix checks, immutable reference values for the added
fields, unchanged signal policy, full keyed before/after comparison including
NULL masks, and a temporary public-reader transition with corrections.
API-only staging. No scheduler, live deployment, full recompute or UI claim.

## Weekend preparation in the native night (2026-12-28)

Product-plane contract change. Keep the current operating bundle and worker,
money application, controller, schedule and corrections. Seal a narrow
release overlay on the verified d68191a68f96 manifest. Retain the exact
base manifest in the read-only release to attest imported owners without
a circular self-hash. Verify the complete installed inventory and guard
pin at cutover. Use the existing Linux image and native dependency tuple,
with separate historical proof for that tuple. Roll back the three
deployment components together while drained. Never reverse market state
to roll back this supplement.

Connect the existing calendar dispatch's non-advancing branch after
selection and money verification, still under both week and night locks.
On Monday with a selected Friday, prepare the accepted roll universe one
instrument at a time under /work/weekend. Include closed weekends only
on positive ISS evidence for this year and this Monday, inside the
pinned open-ended FORTS weekend rule. Reject unsupported exceptions and
cross-year folds. Closed holidays produce no publication. Use the same
entry on an ordinary retry, accepting late recovery on that Monday only
before 18:00 Moscow. Recheck before rename. Preserve actual acquisition
and observation times, never claim pre-auction availability from a late
receipt. The target remains the 02:00 schedule before 06:50. No Monday
candles, fixing, D1 or OI enter the supplement.

Keep the existing head protocol and independent mandatory valuation.
Record per-instrument versions, ineligible fronts, closed days and failures
in a separate run receipt. Reject inconsistent inputs per instrument,
retain successful independent results, surface degraded coverage and
allow retries. A supplement failure must not block native recovery or
change official QC. Never start a second scheduler or writer. Separate
native runtime commands expose the same verified context for Calculator
and Review and keyed reconciliation of an explicit early receipt against
selected official close. The normal read never needs a stale supplement.
Report missing or revised values without filling them from the old copy.
Revisit on calendar or kernel change, recurring partial coverage or
unacceptable runtime. Validate the real ISS route, selection, valuation,
locks, consumer and replay independently of live morning timing.
