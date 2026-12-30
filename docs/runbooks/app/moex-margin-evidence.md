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

## Reconcile intraday changes against ISS

Use this optional, local diagnostic after reviewing the dated
[NCC notices](https://www.nationalclearingcentre.ru/catalog/0701) and the
[applicable methodology](https://www.nationalclearingcentre.ru/catalog/0302/296).
Preserve the publication, source digest where available, receipt, scope
and any limitations of an indexed copy. A matching band establishes a
common level on a series. It cannot date an earlier trade.

Prepare one reviewed fact per announcement in UTF-8 JSONL. Include every
named outright series in bounds. Rates are fractions. Use decimal strings
for rates and prices. Preserve the exact exchange SHORTNAME, including
the delivery month. A contract can expire before its delivery month.
Exclude spread announcements, changes in the concentration schedule and
other unrelated actions. This is a reduced example from
[NCC 104287](https://www.nationalclearingcentre.ru/catalog/0701/104287)
showing one series for the fixture.

```json
{"day":"2026-12-18","asset":"WHEAT","url":"https://www.nationalclearingcentre.ru/catalog/0701/104287","side":"down","rate":"0.135","bounds":{"WHEAT-12.26":"9740"},"published_at":null,"effective_from":null,"observed_at":null}
```

Record independent clocks for publication, applicability and local
observation with UTC offsets. Use null for unknowns. A date, another
site's retrieval time or ISS IMTIME cannot fill in a missing clock.
The example has no proven notice clocks and cannot appear in an as-of join.

Prepare a separate UTF-8 CSV projection, one RFUD snapshot per contract
per Moscow day, including contracts without an official margin value.
Select by exchange, board, instruments and date only. Keep the original
source SHA-256, ISS clock and quote values. Supply the actual ISS record
receipt as observed_at. Do not copy the notice receipt into the CSV.

```text
day,asset,contract,exchange_series,source_sha256,observed_at,imtime,lowlimit,highlimit,minstep
```

The optional projection fields are isin, origin, source_id, stepprice,
lastsettleprice, lasttradedate and lotvolume. No margin labels are allowed.
From the isolated checkout, run on the two independently pinned files.

```text
python -m trading_advisor_3000.product_plane.data_plane.moex.rms_intraday NOTICES NOTICES_SHA256 BANDS BANDS_SHA256 REPORT [--as-of ZONED_TIMESTAMP]
```

The default view compares retrospective observations. With a cutoff,
filter the notice clocks and snapshot receipts before matching. The
result still cannot authorize a trade. A naive ISS IMTIME uses Moscow
time. Match the exact day, asset, series, changed side and tick-aligned
level. Inspect no_snapshot, missing_bound, invalid_clock, off_grid,
different_bound and ambiguous rows individually. A different earlier
level can reflect a prior change on the same day. Never carry it forward
or apply a closing snapshot at the open.

For isolated analysis, pass all report observations for one series and
the separately sourced normal state to `shift_sensitivity`. Supply the
v8 scenario fields, assetcode, contract_id and the observed futshift.
The calculation tests a sequence from the base state. Each announced rate
must agree with one further increment of base MR1 times FUTSHIFT divided
by two. Require a consistent side, outward movement and ordered known
effective times. When clocks are absent, this is a rate-order hypothesis.
Round each center to MINSTEP using the v8 convention. Keep spot, add-ons,
currency regime, expiry and IR fixed for the comparison. The helper uses
the existing directional arithmetic and returns no executable packet.

Freeze the amount report before joining ISS INITIALMARGIN. Report unmatched
announcements, missing times and residuals alongside sample coverage.
Use the [fixture and refusal tests](../../../tests/product-plane/unit/test_moex_rms_intraday.py).
There is no scheduled loader, production write or cache invalidation.
Withholding the report has no effect on existing v8 inputs.

## Run and verify a historical strategy campaign

Run the Dagster job from the checkout with the selected production root,
the local DuckDB 2.0.0 package directory and a new output directory outside
production. This example ranks two moving-average parameter combinations
for Brent at 15 minutes. Costs and sizing come from the campaign file.

```text
python -E -P -B deployment/duckdb-production/dagster_backtest.py --production PRODUCTION --duckdb VENDOR --campaign product-plane/campaigns/duckdb_br_15m.backtest.yaml --output NEW_DIRECTORY
python -E -P -B deployment/duckdb-production/verify_campaign.py NEW_DIRECTORY/runs/br15/run --production PRODUCTION --duckdb VENDOR
```

The job reads the published market and matching historical valuation
without rebuilding either. Check the independent reader's status, publication
identity, ledger version, trade count and rankings in `research.duckdb`.
Keep results separate from causal runs and runtime queues. Projection is disabled.

## Verify an archived margin packet

The former direct backtest launcher has been retired. For an independent
check of an existing packet, use its approved receipt and frozen session range.
This prints session evidence as JSON and creates no strategy results.

```text
python -E -P -B deployment/duckdb-production/verify_frozen_margin.py --duckdb VENDOR --root RELEASE --receipt-sha256 APPROVED_SHA --instrument FUT_BR --timeframe 15m --start 2026-12-17 --end 2026-12-18
```

RELEASE contains an independent byte copy of the selected market.duckdb
and pack/receipt.json, pack/economics.csv and supporting provenance.
Require a stable selected Research and Data parent, source manifest and
DB hash, with no pending transaction or WAL. Never point at a writable
production catalog. Use the reviewed receipt SHA in the verifier.
A receipt pins the database and amounts. The source artifact is prepared
and independently checked outside the active database. Keep origin
documents, source dates, row exclusions and checksums beside the packet.

The release covers fixed dates. A nightly publication cannot silently move
this horizon. Updating it requires a new reviewed packet, immutable reader
release and acceptance on matching inputs. No storage switch is required.

The verifier uses the native price and frozen bar eligibility.
It looks up the exact active contract and half-open economic interval at
the execution close. A Saturday regime may remain valid through Monday.
A missing or inconsistent row stops the requested slice. The recorded
calendar decision can force an exit on the old series. The successor
key confirms adjacency but cannot supply a fill or a price. The existing
continuous series and its decision timestamps remain assumptions.

Treat all outputs as look-ahead for margin. An ISS observation later in
the session can determine funds earlier that session. An early curve or
radius can be reconstructed from the first available observation of the
same underlying. Inspect the JSON sessions for the class and evidence digest.
An exchange amount does not receive a second adjustment. Reconstructed
amounts are estimates. No future quote, delayed calibration multiplier or
backward interpolation of returns is used to fill a missing risk field.

Preserve earlier reports, `sessions.csv`, isolated ledgers, statistics and
rankings together with their original scoped historical ledger IDs. The
archive verifier leaves these files, the scheduler and market selection intact.
