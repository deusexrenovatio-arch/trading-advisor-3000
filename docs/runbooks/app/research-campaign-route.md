# Research Campaign Route

## Choose the Dagster job

Use `research_backtest_job` for a historical strategy campaign with
`target_stage=backtest`. The job reads the selected DuckDB publication, builds
its own strategy registry, runs the backtest and publishes the rankings and
evaluation profiles. It never schedules preparation, a database rebuild or
signal projection.

Use `research_data_prep_job` only for separately authorized preparation with
`target_stage=data_prep`. Its `campaign_config_path`, `repo_root`, reusable
gold layer, materialization locks and preparation receipts belong to the
producer. See [Research Plane Operations](research-plane-operations.md#data-preparation-storage)
for its storage, scheduled freshness and recovery procedures.

## Launch a historical campaign

Run from the checkout root with the project's `strategy` dependencies and
DuckDB 2.0.0. The launcher executes the Dagster job in one process. The
historical route requires no Spark, Delta, Docker or application overlay.

Set `$production` to the release root containing `market/storage-selection.json`,
the accepted market manifests, valuation metadata and `money-store`.
Choose a new `$output` directory outside that root. Let the job create it.
The example uses the committed `pair` campaign to test EMA periods 10/20 and
10/50 on FUT_BR and FUT_NG at 15 minutes. It caps positions at one contract
and sets fees and slippage to zero.

```powershell
python -E -P -B deployment/duckdb-production/dagster_backtest.py --production $production --campaign product-plane/campaigns/duckdb_br_ng_15m.backtest.yaml --output $output
python -E -P -B deployment/duckdb-production/verify_campaign.py "$output/runs/pair/run" --production $production
```

For a separate Windows DuckDB package, add `--duckdb $duckdb` to both commands.
The package directory must contain `duckdb/` and `_duckdb.pyd`. For another
campaign, substitute its YAML file and replace `pair` with its `campaign_name`
in the verification path.

In Dagster, supply the following top-level run config. Use absolute paths
visible to the job process. Replace the illustrative paths before launch.

```yaml
production: D:/TA3000-data/<release>
output: D:/TA3000-data/<new-result-directory>
campaign_config_path: D:/<checkout>/product-plane/campaigns/duckdb_br_ng_15m.backtest.yaml
```

Supply exactly one of `campaign_config_path` and inline `campaign_config`.
The [campaign v1 schema](../../../src/trading_advisor_3000/product_plane/contracts/schemas/research_campaign.v1.json)
defines the input. The locked backtest configuration omits preparation
paths and Spark options.

## Input checks and execution

Keep `execution.force_rematerialize=false`. Match the published
`continuous_front` dataset, full split, complete timeframe set and indicator
profiles. The job checks the `pit_active_front` bars and indicators for the
requested instruments. Custom windows, a `validation` block, volume profiles,
contract lists and custom roll schedules are unsupported on this route.

The market and historical money catalogs open read-only. Their receipts
must agree with the selected publication. Missing inputs, inconsistent
profiles or a changed selection block publication. Preserve the failed
attempt and use a fresh output directory after correcting the cause.

The launcher checks the Dagster run ID and these six materializations in order.

1. `research_campaign_context` checks the selection and writes the campaign lock.
2. `research_strategy_registry` compiles the strategy families and templates.
3. `research_backtest_batches` loads the requested DuckDB columns and runs the
   vectorbt search and futures ledger with a separate execution clock per instrument.
4. `research_strategy_rankings` ranks the batch within each instrument and
   records findings and evaluation profiles. The Dagster session holds the
   required batch rows in memory.
5. `research_strategy_evaluation_profiles` checks the ledger, ranks, evaluations
   and trading restrictions.
6. `research_campaign_backtest_summary` writes the indices and success record,
   rechecks the input selection and commits the single output transaction.

## Verify the result

A successful run produces these files under `$output`.

- `research.duckdb` contains the registry, searches, runs, statistics, trades,
  rankings, evaluations, indices and `research_campaign_runs` record.
- `dagster.json` records the Dagster run ID, ordered events and input selection.
- `runs/<campaign_name>/run/` contains `campaign.lock.json`, `status.json` and
  `run-summary.json`. The summary uses `research_duckdb_campaign.v1`.

Expect `status=pass` from the independent verifier. It opens the output
read-only and checks the run identity, counts, ledger, per-instrument ranks,
profiles, indices and Dagster receipt. With `--production` it also checks
the current publication, including `historical_money_version`. If the selection
has advanced, omit that flag on the verifier for a historical check of the
saved run alone. Receipts by themselves cannot establish a committed result.

Open `research.duckdb` read-only and inspect the ranking and rejection reasons.

```sql
SELECT instrument_id, rank, family_key, score_total, trade_count_total,
       policy_pass, policy_failure_reasons_json
FROM research_rankings_index
ORDER BY instrument_id, rank
```

A successful run can rank strategies that fail policy. Inspect
`research_strategy_evaluation_profiles` for each verdict and its blockers.
Historical margin can include information from later dates. The verifier
reports `projection_allowed=false`. No ranking authorizes paper or live trading.

Keep earlier outputs immutable. Benchmark scripts produce separate performance
evidence and cannot publish an official campaign.
