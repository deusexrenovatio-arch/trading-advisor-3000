# Futures Backtest Money Authority

Date: 2026-10-25. Change surface: product-plane.
Owner: Research backtest engine and its versioned futures money adapter.

## Status and scope

This records the existing choice delivered by [PR #175](https://github.com/deusexrenovatio-arch/trading-advisor-3000/pull/175).
Implementation is present in main `78917b9efe5743332a94098c2906a8b9b7d995e2`.
This explanation establishes neither current worker/source binding nor fresh
numerical equivalence, production acceptance, paper trading or live readiness.

## Context and reason

A simulated price change does not by itself specify contract-denominated cash
PnL, margin or transaction costs. The Research execution input carries the
contract economics needed to interpret that change. PR #175 explicitly rejects
implicit fixed sizing, unsupported sizing modes, missing economics silently
filled with zero, and duplicate point-in-time keys reaching frame joins.

The implementation preserves vectorbt as the signal/order/trade event simulator
and adds a futures-specific sizing and money adapter around those events.

## Authority split

| Surface | Authority |
| --- | --- |
| Signal/order/trade event simulation | vectorbt `SignalFactory` and `Portfolio.from_signals` |
| Execution economics | `research_bar_views.execution_*` sourced from `canonical_contract_economics.delta` |
| Contract quantity and entry rejection | `prepare_money_surface`, stop distance and required money inputs |
| Gross/net cash PnL, commission and tick slippage | `futures_trade_ledger.v1` over vectorbt trade records |
| Return, profit factor, win rate, expectancy and drawdown aggregates | Futures ledger metrics selected by the backtest engine |
| Sharpe, Sortino and Calmar | Metrics retained from the vectorbt portfolio |

The result tables contain these different metric authorities. Their presence in
one table does not establish one shared equity basis for every metric.

```mermaid
flowchart LR
    E["Execution economics"] --> S["Contract sizing and guards"]
    S --> V["vectorbt events"]
    V --> L["Futures money ledger"]
    V --> M["vectorbt ratio metrics"]
    L --> R["Research results"]
    M --> R
```

## Current contracts and consequences

- Risk cash is `initial_cash * risk_per_trade_pct`; this is the implemented
  Research sizing basis, not a claim about changing live account equity.
- Quantity uses stop risk and the configured contract/margin caps. Required
  execution economics must be positive and finite; invalid money inputs reject
  the entry with a reason. Unsupported `sizing_mode` rejects configuration.
- Vectorbt receives the prepared contract amount with portfolio fees/slippage
  set to zero. Configured per-contract commission and tick slippage are applied
  by the money ledger when interpreting the resulting trade records.
- Ledger rows retain money-model/source versions, tick economics, quantity,
  costs, risk and margin evidence. `realized_trade_equity` is the code's named
  equity mode; its exact aggregation behavior remains owned by `money.py`.
- Signal price space and native execution price space retain distinct labels.
  Continuous-front analysis does not authorize substituting an adjusted signal
  quote for the contract execution economics.

## Compatibility and boundaries

The model identifier is `futures_trade_ledger.v1`; the source economics model
version is separate provenance. Changes to sizing, costs, equity semantics or
metric authority must be assessed as money-model/contract changes, preserving
their source and focused proof. Rollback follows the reviewed code and its
compatible persisted outputs; this document authorizes no data rewrite.

The general native-runtime rule still applies: custom code does not replace
vectorbt event simulation. This is its explicit futures-money adapter boundary.

## Open questions

The interpretation and ranking use of ledger aggregates together with retained
vectorbt ratios need an explicit common-basis validation. Their split alone is
not evidence of a numerical defect. Live equity, shared portfolio margin and
account-wide risk policy require their own accepted scope and evidence.

## Sources and verification locations

- [Money adapter](src/trading_advisor_3000/product_plane/research/backtests/money.py): economics, sizing, ledger and aggregate metrics.
- [Backtest engine](src/trading_advisor_3000/product_plane/research/backtests/engine.py): `prepare_money_surface`, `run_surface_portfolio`, ledger collection and retained portfolio ratios.
- [Input loader](src/trading_advisor_3000/product_plane/research/io/loaders.py): native projection and pre-join unique-key validation.
- [Money tests](tests/product-plane/unit/test_research_backtest_money.py): missing economics, risk/margin sizing and long/short pricing.
- [Engine semantics tests](tests/product-plane/unit/test_research_backtest_engine_semantics.py): `test_money_ledger_sizes_before_vectorbt_and_collects_ledger_pnl`.
- [Research platform](docs/architecture/product-plane/research-plane-platform.md) and [native ownership](docs/architecture/product-plane/native-runtime-ownership.md).

These are implementation and test locations, not a fresh test-run receipt.

## Decision of 16 December 2026 for the v2 ledger

Scope and intent — product-plane, contract-change, high risk. The v1 description
above remains historical. Decision proposed for review, implementation and
isolated proof pending. No production acceptance or authorization to deploy.

A quote increment has independent units. Deriving it from cash, quote-currency
tick value, FX or lot volume fails even on a single native contract. The
canonical dated contract regime owns MINSTEP. Canonical economics v7 selects
official STEPPRICE or the validated dated quote tick and clearing FX. CF and
Research convey the point-in-time contract at bar end, including
`execution_min_step`, `execution_fx_rate_to_rub` and
`execution_last_settle_price` alongside existing lot, quote tick, ruble tick
and margin. Required money inputs must be unique, finite and economically
valid. Missing evidence rejects the affected calculation with a reason.

Use positive official margin available by the effective decision time first.
Require the correct contract, clearing, source time and valid interval.
A donor must have a proven official observation and known formula inputs,
matching asset, regime and clearing. Prefer exact maturity rank then the
closest eligible rank, lower rank on ties, reject ambiguity. Limit reuse
to demonstrated validity ending at supersession or expiry. Without evidence
for cross-session persistence restrict to the same effective session.
A configured date can only restrict eligibility. A global latest coefficient
leaks information. Missing evidence leaves margin unavailable. No uncalibrated
fallback, arbitrary age limit, future reconstruction or refresh of old rows
under an unchanged identity.

Vectorbt owns order events. The adapter owns cash accounting and risk caps.
Use native quotes and separate fills per contract. A preannounced calendar
exit can flatten at an executable old-contract close. No automatic re-entry,
no forced exit inferred from a future price, no cross-contract subtraction.
Reject unresolved held transitions. Exclude boundary entries. Keep indicator
state semantics unchanged pending a demonstrated failure. Charge configured
costs once per actual fill. Mark open positions separately. Use the cash
ledger for money metrics and separate any unsupported quote ratios from money
ranking. Changing tick values require proven settlement boundaries for a
segmented Research estimate or an explicit refusal. Bar marks and LASTSETTLEPRICE
alone cannot prove official variation margin across intraday clearings.

Use a separate `futures_trade_ledger.v2` identity for result admission,
search and reuse. Preserve old outputs as historical only. The Spark and
Delta route in main and the deployed DuckDB route have different packaging.
For the latter see [cutover owner at 03caef5d](https://github.com/deusexrenovatio-arch/trading-advisor-3000/blob/03caef5dd2d82d14fd2dfe8759fa0f94218ce759/docs/architecture/product-plane/duckdb-production-cutover.md).
Build pinned standalone source changes for the external producer, worker,
CF, Research and proof projections. Keep the existing schema, codec and
publication checks enforced. No second writer or in-place conversion.

Migration requires separate approval. Stage a fresh schema and binding,
rebuild affected economics then CF and Research, verify pinned source to
ledger and native readback before publishing a coherent selection. Re-run
affected searches and derived reports separately. Roll back the complete
binding, code and compatible outputs together. Retain the old generations.
Revisit on new exchange rules, timestamp evidence or clearing-level inputs.
Source and proof locations above apply to the adapter and engine. The
implementation PRs must supply native producer evidence and any remaining gaps.

### Clearing and valuation limits

An official reference STEPPRICE and its own FX timestamp remain source
evidence. A TC observation cannot be divided by the MC rate and presented
as a quote tick. For the next-session MC regime use an applicable MC
observation or reconstruct from the validated regime and MC rate, preserving
the reference separately. Respect expiry-specific settlement rules.
The v2 ledger measures unrounded Research price sensitivity. One contract
moving one tick earns one STEPPRICE before costs. Official variation margin
can require inner rate rounding and per-contract kopeck rounding under
the applicable dated rules. Do not equate this estimate with exchange cash
settlement or apply a single rounding rule across regimes.
See the [MOEX clearing schedule](https://docshub.moex.com/docs/protocols/derivatives/plaza2/plaza2_gate_specification/spectra_overview/trading_clearing_schedule)
and [MOEX examples](https://www.moex.com/files/4a7xfjnry1fzcxaeq5yazr7bcx#page=171).

## V8 scenario margin and the v3 ledger

Solution Intent: staged. Change surface: product-plane. Architecture impact:
contract-change. This decision supersedes the v7 donor policy and v2 result
admission above. The existing pinned price regime, simulator, native legs,
expense accounting and ledger precision contract still apply. The owner of
the policy is product-plane common margin policy. Data owns the source packet,
Research owns the time join, and release packaging owns the DuckDB binding.

Each immutable, SHA-256 pinned input carries a complete state for one
contract, source session, effective session and clearing. A document hash
binds its source evidence. Producers must supply the actual applicability
interval, publication and capture times of every input, including a proven
rank, normalization, last trading date and directional add-ons. Rebuilding
a past series from a later download is a diagnostic only. Never infer
availability from a calendar label. Require the exact dated contract and
clearing inputs. No historical calibration, adjacent maturity or ticker
fallback is eligible. Empty evidence leaves margin unavailable.

A state activates at the latest of its start, publication and observation.
Within each stream the latest applicable revision supersedes its predecessor
without revival after expiry. A withdrawal suspends prior evidence. An
unexpired applicable official observation takes priority over an estimated
scenario. Official evidence additionally requires its own calculation clock
and instrument binding. Values are valid in half-open intervals clipped
to the canonical session. The source stream is responsible for emitting
changes and withdrawals and attesting the period of validity. Do not treat
a daily file as proof of all intraday revisions.

For positive-bound linear futures compare the two adverse moves relative
to native settlement F. With normalized spot N, risk center C, current
market risk m, directional interest shocks i and rank add-ons a, use
T = calendar days from effective session to last trade / 365.
The upward move is (C + m N) exp(i_up T) - F + N a_up. The downward
move is F - (C - m N) exp(-i_down T) + N a_down. Multiply the larger
by STEPPRICE / MINSTEP and (1 + Radius / 100). This estimates a single
contract at the first risk level. The [NCC principles](https://www.nationalclearingcentre.ru/catalog/0302/281)
and [risk methodology](https://www.nationalclearingcentre.ru/catalog/0302/296)
govern the dated assumptions. Do not infer input values from INITIALMARGIN.

Preserve the daily canonical key. Carry an opening summary, the disjoint
margin timeline in source_flags_json, and the packet digest with the source
hashes. Spark and the staged DuckDB overlay call the same pure computation
on contract economics, then select exactly one active amount at the actual
execution close via native expressions. No Python scan of bars. A change
of margin alone never splits a native price interval. Unavailable inputs
reject monetary evaluation. The v8 model and ledger v3 distinguish new
datasets, cache keys, rankings and result admission. Rebuild and independently
read back the complete versioned chain before publishing. Retain the prior
generation, application and worker as one rollback unit. This decision
authorizes no migration, deployment or production write.


The compiler intersects the evidence intervals and takes the maximum
publication time and maximum capture time across every component. Its digest
binds the scoped evidence and original clocks. Official IMTIME must precede
or equal publication, which must precede or equal capture. A late older
effective date cannot displace a newer known revision. Conflicting states
at the same effective and publication instant are inadmissible. Historical
evidence gaps are explicit. A state end is exclusive even if the contract
economics record remains current.

## Offline RMS journal input and historical approximation

Solution Intent: staged. Change surface: product-plane. Architecture impact:
contract-change. This adds an optional offline source and a distinct diagnostic
report. The v8 packet, execution, ledger and result admission contracts above
are unchanged. MOEX data owns archive decoding and preparation. The existing
margin compiler and canonical economics still own admission.

Read a caller-pinned manifest of local public Derilab journals. Verify every
selected archive and page and keep exact source lineage. Never run code from
a source or unpack ZIP members to the filesystem. Preserve separate clocks for
the exchange update, capture by the journal, journal publication and local
observation. Source day and update time alone prove neither publication nor
effectiveness. Select a single day, underlying and journal revision per RMS
block. At a cutoff, ignore unseen revisions before choosing the latest
update of each node. Ties with conflicting values cannot be priced. Do not
mix issuances to extend an incomplete curve.

For strict execution require independently reviewed applicability intervals
and local observation receipts bound to the exact visible archive pages.
Take the intersection of valid intervals and the latest observation across
all inputs. The reviewer must supply the actual contract, clearing, spot,
add-ons and risk regime. The dated policy for a pure ruble contract is
required if a missing radius is inapplicable. Delegate compilation to the
v8 owner. No extrapolation, past or future calibration, historical download
with invented clocks, or change to the nightly configuration is authorized.

Separately, allow a report of historical estimates for bounded sessions.
Use the exchange update cutoff on the reconstructed day, keeping actual
capture and release times visible. Carry the entire previous curve or an
observed radius only for explicitly marked sensitivity analysis. Record
age and source day. Require the exact asset's own MR1 for that source day.
A same-day Si MR1 can separately stress an unknown USD radius. It cannot
replace asset MR1. Two pinned, prior published IR profiles can test rate
sensitivity across all assets. A published launch profile for that same
asset can test continuation. Use neither as a confidence interval or
an authoritative curve. Preserve holdouts and exclude future dates before
selection. Distinguish the partial market-risk
component from a complete two-direction estimate. No fabricated zero for
an unknown component. Normal regime, normalization and any assumption about
unobserved changes are explicit. Never use official margin as a predictor.
This report is incompatible with both compiler input and executable packets.

Use bounded standard-library decoding for irregular archive records,
indexed by session and asset. Apply the existing monetary arithmetic to
contract observations, without scanning intraday bars. Preserve immutable
inputs and separate outputs. Validate archive hashes, delayed disclosures,
masked observations and actual packet readback. Removing this offline input
leaves v8 fail-closed. No database migration or storage switch is required.
Revisit on evidence of contemporaneous release histories or a change to
the v8 state contract. See rms_archive, rms_history, rms_bridge and
rms_estimates under data_plane/moex and the corresponding test_moex_rms
unit suites.

## Intraday price-limit notices

Solution Intent: staged. Change surface: product-plane. Architecture impact:
within-contract. MOEX evidence preparation owns an optional offline join
of reviewed outright first-level risk changes to exchange snapshots.
This extends the diagnostic path. The v8 packet compiler remains the
only writer of executable scenarios. Execution policy is unchanged.

Pin each input. A reviewed record identifies an NCC announcement, Moscow
session, asset, exact series names, side, new rate, bounds and separate
publication, effectiveness and observation clocks. A dated announcement
alone cannot date an intraday position. Join by session, asset, exchange
series, side and exact bound on the verified tick grid. Preserve SECID
and exchange source digest. Reject duplicates, ambiguity and cross-day
matches. The exchange IMTIME and archive retrieval time are distinct from
each event clock. A later receipt cannot establish earlier visibility.

Use independent price-band observations without selecting on actual
margin. Allow retrospective matching even when the publication time is
unknown. Keep a separate as-of evidence check. Neither match confers
trading authority. Calendar spread announcements require a different
risk model and are excluded. Test sequential, same-side ordinary
expansions against the observed risk increment. Require complete
intermediate steps for the diagnostic center calculation. Never infer
the state of an unobserved expansion in the execution timeline.

Index the small notice panel by day, asset and series. Process a bounded
exchange projection without reading bars or altering schedules. Produce
a separate immutable report and retain unmatched facts. Withhold the
report to roll back. Revisit this decision before automatically writing
live state or when a time-stamped source changes the evidence contract.
Verify against real series, masked clocks and the unchanged v8 loader.

## Historical Research on a frozen production generation

This decision adds an opt-in historical simulation boundary. The canonical
v8 producer, point-in-time admission and live projection retain their
existing authority. The deployment reader owns an independent read-only
copy of a verified one-file DuckDB generation and an explicitly approved
daily historical margin artifact. Its release pins the catalog, dataset,
artifact receipt, execution code and input lineage. No new writer, service,
upstream materialization, automatic refresh or storage selection is involved.

Historical Research can use a contract's own ISS margin for its entire
session even if it was received later. Otherwise use the archived daily
scenario without a fitted ratio. Before archive coverage starts, allow
the reviewed initial curve and radius of the same asset, identified
separately. Keep past specification, settlement, tick and FX inputs
independent from these margin exceptions. No interpolation of quotes,
future returns or inferred fills is authorized. Disclose the look-ahead
in every report. A change to margin can change sizing and PnL.

Require the same session, native contract, valid economic interval, tick
and settlement. Reuse existing Research signals and the calendar roll
decision timestamp for the old contract. An unexecutable or ambiguous
transition fails closed. This mode does not certify publication clocks
or the point-in-time quality of the existing continuous series.

The historical request binds a dedicated dataset and ledger identity
to its release and slice. Use a scoped execution context. Scope admission
precedes cache lookup. In ordinary execution reject historical economics
and results. Never promote historical rankings to runtime candidates.
Preserve isolated outputs and expose the source class for each session.
Uninstall by withdrawing the historical command. The primary scheduler,
canonical tables, ordinary backtests and previous reports remain intact.

## Funding new entries after closed losses

Research uses a fixed initial risk budget. The stop, contract and configured
margin caps produce a proposed whole quantity. At the actual entry, cap it
again by the smaller of initial capital and realized RUB balance divided
by that contract's entry margin, rounded down to whole contracts. Balance
includes the net of every earlier close in that column, including the closing
leg of a reversal. Preserve v3 cost timing. This model does not pre-reserve
fees, count floating profits as collateral or infer broker liquidation.

The ledger rejects an unfunded proposal before looking at later bars. Only
this new-entry rejection may change the proposal. Repeat VectorBT with the
lower quantity and derive orders, trades, exposure and metrics from the
accepted simulation alone. At zero capacity reject that entry, preserve
the closing leg and record the reason. Keep input signals immutable. Each
correction consumes a distinct entry in execution order. Extra simulations
are limited to affected proposals and may increase cost for long loss runs.

A later rise in margin or a partial exit deficit remains a hard failure.
Never shrink the original entry using future collateral needs. Fully funded
trades keep their economics. A v3 study could select a winner after failing
other trials on entry margin. Use `futures_trade_ledger.v4` for all new
runs, studies, rankings and admission. Rebuild dependent results. Historical
runs also pin the new engine and ledger code in the dataset ID. Retain the
prior release for rollback.
Verify with whole-contract boundaries, reversals, adverse future margin,
the WHEAT loss sequence and independent order and trade reconciliation.

## Default production research over an accepted financial generation

Change surface product-plane. This supersedes the opt-in rule for the installed
historical Research application. Strict execution and live projection retain
their admission boundary. Published exchange observations can postdate the
open. Backfilled rates may use a later record of the same asset. The selected
research layer must disclose those assumptions and cannot issue orders.

The accelerated single-file writer and its host guard own the original 34
tables and primary input identity. The guarded database remains an internal
parent. Rewriting it in place, changing native signatures, cloning nightly
snapshots or admitting an unverified re-encoding would break its recovery
contract. The final step of the same Dagster job owns the compact companion
DuckDB for historical economics. The job must fail if either owner fails.
No second scheduler or full copy of the market file. Keep the existing
mounts and native process environment. Keep the new code read-only and
sealed separately. The public Inspector and Research reader resolve the
same verified pair without an opt-in flag. Hold back reads if the pair is
missing, stale or damaged. A missing child is repairable on retry even if
the native job has no new session.

Build the first generation from the full verified parent. Materialize
every dated economics row, bind every actual contract and bar close to
its effective economics and record old-series exits. Reuse these bindings
for the CF and derived-source projections where the same keys and clocks
are proven. Keep native instrument prices and unaffected indicators.
Use exact contract keys for native and old active contract keys for CF.
No future quote or latest calibration multiplier. Missing inputs remain
unavailable with explicit quality. Retain the protected source and use the
new economics as the only public monetary owner. This is a separate
historical policy from causal v8. It does not certify exchange clearing
cash flows or intraday margin as known at the open.

For updates, compare source histories, effective intervals and bar keys,
refresh the affected tail, and retain only proven prior economics. No
automatic initial rebuild on loss of state. Serialize the writer with
the night lock. Under the selection fence, verify the expected parent and
install the new folder atomically. Each receipt binds its parent catalog,
release, model, input archive and checks. Preserve previous receipts and
files for rollback. Budget disk by actual child size and remaining capacity.
Review retention before exhaustion. Never discard historical results here.
Rollback restores the former reader and job on the same compatible native
head after draining. No market history reversal.

Retain the native dataset identifier for bar and indicator joins. Bind the
application cache and ledger v4 to the selected pair, and isolate result
paths and rankings from ordinary studies. Historical projection remains
forbidden. Verify the corrected entries, exact sizes, missing funding,
rolls, reader, cache, late revisions, immutable publication and failure
recovery. Revisit this decision when the native producer gains the same
historical policy or when the source schema, clocks or contracts change.

Historical valuation covers the entire native database. For this release
the historical batch reports its supported start of 16 December 2022
(Moscow). Retain older prices, indicator history and valuations. The
earlier illiquid contracts have unverified holding periods. Load any
intervening settlements from the same signed-off contract and publication,
even if no bar traded. Never create an execution for those settlements.
A missing rate or required margin in a held interval still fails.

Admit a holiday correction only with one matching calendar opening or a
single fully contained session with no competing intersection, maturity
violation or date collision. Retain the source day and clearing separately
from the actual assigned session and FX source. The frozen RMS curve may
be carried beyond its archive with an explicit quality label. Require
dated MR1 and Radius. Reconsider after each source refresh.

Before release, compare the pinned full valuation and incremental runs
with verify_repricing.py. Run verify_guard.py and verify_ledger_overlay.py
on an independent application copy prepared with the ledger overlay and
the deployment modules on its import path. Build a fresh immutable app
with assemble_money.py from the verified native release, the frozen RMS
archive and the ISS targets. Mask the checkout package shim using the
signed shim folder so the native subprocess retains the original imports.
Bootstrap only in an empty isolated store alongside the matching market
copy. The ordinary job uses incremental mode only. Reject a newer head
without its matching native and host approval receipts. A failed
publication leaves the old generation intact and blocks new money reads.
A retry against the approved head can complete a missing child. Each
child records its actual bytes and remaining space. At 171 MiB per
revision allow about 42 GiB per 250 new heads plus transient storage.
Check available space before installation and monitor growth separately.

### Guarded incremental recovery after the first compact night

Decision accepted for historical Research. Deployment and acceptance require
separate operator receipts. The first changed night after #312 exposed two
different identities. The native reader checks the prepared catalog backed by
the previous market file. The writer then seals a standalone catalog. Comparing
the prepared binding to the previous selection blocks valid nights. Accepting
either digest or trusting the event alone would lose the lineage check.

[Guard verification](../../../deployment/duckdb-production/guard_proof.py)
must reproduce the exact archived prepared binding from the approved source,
previous physical catalog and public routes. Verify the previous selection,
both native route sets and the sealed result independently. The retired patch
file is unnecessary. Reject missing or ambiguous approvals. Revisit this rule
if the native catalog layout, event sequence or binding encoding changes.

For the first upgrade, [the incremental writer](../../../deployment/duckdb-production/night_money.py)
may reuse the exact bootstrap revision 13 receipt as input only. Pin its
original release and immutable receipt, verify all files and retain the same
model and source archive. Never accept that exception for public reads or
later receipts. Retire the exception once recovery from the bootstrap is no
longer supported. A future model or archive change needs separate admission.
Keep the previous app and store for rollback. Drain writers before switching
configuration and retain the market head. Require [negative tests](../../../deployment/duckdb-production/verify_guard.py),
an isolated retry against the approved head and a public read before closing
recovery. No market replay or automatic full rebuild.
