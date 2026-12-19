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

## Pinned free RMS input

Use a separate, local directory and an explicit, limited set of sessions.
[Derilab](https://derilab.pro/dannye/) preserves copies of exchange pages.
Keep the source index and hash list beside the original ZIP bytes. Verify
the download against that list before recording the manifest digest.
The manifest is a UTF-8 JSON array with one object per distinct release.
Each object contains `release` (l-YYYY-MM-DD or d-YYYY-MM-DD), `file`
(journal_RELEASE.zip), `bytes` (integer), `sha256` and, where independently
established, `published_utc` with UTC offset zero. Omit unknown publication
times. A local file time, trading date or upload filename cannot supply one.

Use `rms_archive.iter_rms_archive` with the pinned manifest, an asset set
and inclusive source dates. Exhaust the iterator to verify every selected
page and archive. Retain the exchange update, capture by the archive,
release, local observation and applicability separately. For each block,
asset and source day, `RiskBook` selects a single visible release and
the latest visible version per key term. There is no cross-revision join.
Client limits in rclimits do not substitute for MR1 in limits.

### Compile a strict scenario

Use the reviewed scenario JSONL format above with just spec, spot, addon
and event in sources. Add a top-level `rms` object keyed by limits,
staticparams and staticparamskeyterm. Each value carries the actual
`observed_at`, `effective_from`, `effective_to` with offsets,
`journal_sha256` and a list `page_sha256` of all distinct selected pages.
For a null radius, provide both `quote_currency` = RUB and
`radius_policy` = not_applicable_pure_rub on staticparams only after
reviewing the dated specification. Known FX-linked assets are excluded.
See the [controlled templates](../../../tests/product-plane/unit/test_moex_rms_bridge.py).

```text
python -m trading_advisor_3000.product_plane.data_plane.moex.rms_bridge MANIFEST MANIFEST_SHA256 TEMPLATES TEMPLATES_SHA256 OUTPUT
```

Archive publication and all capture clocks must precede or equal local
observation. Review superseding notices, calendar sessions, curve grid,
intraday changes and the actual risk regime separately. A digest only
binds bytes. The bridge cannot establish the truth of a supplied receipt.
Retain OUTPUT, OUTPUT.evidence.jsonl and OUTPUT.receipt.json together. Check
the printed hash using the margin packet loader, then exercise the pinned
canonical route. The existing v8 consumer still requires its own compatible
contract and risk evidence. There is no unconditional promotion of an
archived value. Ignore partial outputs from any failed command.

### Measure missing inputs offline

```text
python -m trading_advisor_3000.product_plane.data_plane.moex.rms_estimates MANIFEST MANIFEST_SHA256 PRICES PRICES_SHA256 REPORT [--profiles CURVES --profiles-sha256 CURVES_SHA256]
```

Provide a UTF-8 CSV with exactly these headings, one observation per asset,
contract and effective session. Retain the source generation, contract
history, expiry order, unit and FX provenance used for the projection.

```text
assetcode,contract_id,economics_session_date,effective_session_date,expiration_date,maturity_rank,session_open,last_settle_price,front_settle,front_contract_id,lot_volume,front_lot_volume,front_min_step,front_step_price_mc,front_quote_currency,front_economics_session_date,fx_mc_ts_utc,fx_tc_ts_utc,min_step,step_price_mc,quote_currency,fx_mc,fx_tc,front_assetcode,front_maturity_rank,radius_exempt,addon_rate,addon_reference
```

- Use ISO dates and offset-aware clocks. Use the actual last trading date.
  Project rank one for the same asset, date and quote units as the contract.
  Preserve separate dated MC and TC observations. Supply the positive ruble
  STEPPRICE at MC. Never reconstruct MINSTEP from lot or FX.
- Mark radius_exempt = 1 only for independently verified pure RUB, else 0.
  Record an explicit symmetric add-on fraction and its source or scenario
  assumption. For example, [NCC decision 91098](https://www.nationalclearingcentre.ru/catalog/0701/91098)
  is rank- and time-dependent. Any assumption of continuation belongs only
  in this measurement. Do not select normalization by fitting INITIALMARGIN.
- For optional sensitivity tests, use a pinned JSON array. The first two
  objects provide independent reference curves across all assets. Each
  has source, published_on, effective_on and points (objects with integer t
  and fractional ir). Additional objects carry assetcode and scope, at
  most one launch hypothesis per asset. Exclude same-day publications with
  unknown time. Do not extrapolate or fill in a new grid from a later file.
  A launch notice need not still apply. The two stress amounts need not
  contain the true margin.

The report uses the exchange update cutoff at session open for retrospective
measurement. Capture and release can be much later. The source day must
contain the asset's own MR1. The previous observed limits day can supply a
whole missing curve or radius for a marked sensitivity only. Its age is
reported in calendar days. There is no implied permission to trade across
a stale interval. A missing USD radius may be stressed using that day's
Si MR1 as a hypothesis. Agreement in a constant regime cannot validate it.

The market component is front settlement times MR1 times ruble value per
quote unit. The ordinary two-direction scenario assumes center at settlement,
the base rate and symmetric interpolated IR. On expiration day the rate
has no monetary effect. Compare normal_rub, addon_rub and tc_mc_rub in that
order. The last changes the normalized spot by the TC to MC ratio for USD.
Partial rows may retain separate stress and notice_sensitivity amounts.
Missing session clocks and invalid terms never imply trade eligibility.

Every report row has execution_admissible set to false. The v8 compiler
and loader reject the report, including one with a correct digest. Compare
to a separate pinned ISS sample only after freezing output. Match the exact
series, session, IMTIME date, expiry, settlement, tick and lot. A later
intraday observation may reflect a changed regime. Report exclusions,
directional errors and differences in contract limits.

Rollback consists of withholding the offline candidate. Preserve all
receipts and previous results. No migration, refresh, automatic download,
storage change or deployment is part of these commands.
