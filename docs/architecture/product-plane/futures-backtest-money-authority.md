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
