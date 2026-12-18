# MOEX margin evidence for v8

Use the [contract decision](../../architecture/product-plane/futures-backtest-money-authority.md#v8-scenario-margin-and-the-v3-ledger)
and the [synthetic BRQ6 example](../../../tests/product-plane/unit/test_moex_margin_states.py).
This is an isolated source preparation step. It does not retrieve the archive,
schedule refreshes or confer historical availability on downloaded documents.

## Prepare a bounded input

Retain the original immutable documents, their source identifiers, hashes,
capture receipts, mapping to normalized fields and the applicable rules.
Review them before compilation. Reject missing sessions and ambiguous revisions.
Use one UTF-8 JSON object per line. Each object supplies `assetcode`,
`contract_id`, `economics_session_date`, `effective_session_date`,
`clearing_type` (`mc`), `kind` and `sources`. Each source role holds

- `payload`, a JSON string containing the reviewed observation
- `sha256`, the lowercase hex digest of that string in UTF-8
- `effective_from`, `effective_to`, `published_at` and `observed_at`
  with explicit UTC offsets. Use the actual capture time of each revision.

An `official` row carries an `iss` observation with SECID, ASSETCODE,
IMTIME and INITIALMARGIN. A timezone-free ISS IMTIME denotes Moscow time.
A `withdraw` row carries a `notice` for the asset and contract.
A `scenario` row requires all six roles below. Rates are fractions except
for the radius, which is expressed in percent.

| Role | Required evidence |
| --- | --- |
| spec | Contract, asset, last trading date, maturity rank, settlement, MINSTEP and ruble STEPPRICE |
| risk | Asset, MR1, radius and FUTSHIFT when applying a first expansion |
| spot | Contract and asset, normalized spot in the same quote units as settlement, with dated FX and normalization retained upstream |
| curve | Asset and unique IR nodes in calendar days bracketing the remaining term |
| addon | Asset, matching rank and both directional add-ons including explicit zeros |
| event | Contract, asset, applicable risk regime and any evidenced directional IR overrides |

Use `base` only with evidence of a normal regime. `first_up` and `first_down`
require a confirmed first expansion from that regime. Use `current` with
observed center and market risk for subsequent or exceptional changes.
Unknown regime, incomplete revisions or an unverified add-on leave a gap.
Do not fill it from a later file. Split validity at a change or supply the
withdrawal. Verify that every contract, session and effective interval agrees
with the independently pinned calendar.

## Compile and verify

From an isolated checkout with src on PYTHONPATH, replace the placeholders
with the reviewed file, its independently recorded digest and a fresh path.

```text
python -m trading_advisor_3000.product_plane.data_plane.moex.margin_states INPUT.jsonl SHA256 OUTPUT.jsonl
```

Record the returned SHA-256 together with the original input pin. Keep the
exact input bytes so each state hash resolves to a source line. A file digest
only checks integrity. It cannot certify completeness or validate the truth
of receipt times. Pass the compiled file and digest together to the v8
producer. If omitted there is no margin authority. Reject missing, mismatched
or unreviewed sources before promotion.

Read back the intervals and their source hashes, then check bars immediately
before, at and after each activation and expiry. Compare contract counts and
ledger entries at the same prices and costs. Report unavailable history and
rejected entries separately. A retrospective accuracy check using simulated
receipt times must stay outside backtests and model selection.
