from contextvars import Context

import pytest

from trading_advisor_3000.product_plane.research.backtests import (
    batch_runner,
    engine,
    money,
    projection,
    ranking,
    results,
)
from trading_advisor_3000.product_plane.research.market import Market
from trading_advisor_3000.product_plane.research.strategies import build_strategy_registry

HIST = "historical-go-v1-" + "a" * 64
OTHER = "historical-go-v1-" + "b" * 64
STRICT = "moex_contract_economics_v8"


def _read(model):
    row = dict(
        economics_model_version=model,
        execution_step_price_rub=8,
        execution_lot_volume=10,
        execution_tick_value_currency=0.1,
        execution_margin_required_estimate=15000,
        execution_min_step=0.01,
        execution_fx_rate_to_rub=80,
    )
    return money.execution_economics_from_row(
        row, entry_price=100, commission_per_contract=1, slippage_ticks=1
    )


def _request(version):
    space = batch_runner.build_ephemeral_strategy_space(
        strategy_registry=build_strategy_registry(),
        strategy_version_labels=("ma-cross-v1",),
        instances_per_strategy=1,
    )
    return batch_runner.BacktestBatchRequest(
        campaign_run_id="same",
        strategy_space_id="space",
        dataset_version=version,
        indicator_set_version="i",
        search_specs=space.search_specs,
        combination_count=1,
    )


def test_offline_dataset_is_reserved_before_any_io_or_cache(monkeypatch, tmp_path):
    monkeypatch.setattr(batch_runner, "_load_dataset_manifest", lambda **kw: pytest.fail("read"))
    market = Market(tmp_path)

    def reject(version):
        with pytest.raises(ValueError, match="dataset_version"):
            batch_runner.run_backtest_batch(market=market, request=_request(version))

    reject(HIST)
    with money.historical_margin_run(HIST):
        reject("ordinary")
        reject(OTHER)


@pytest.mark.parametrize(
    "version", [None, "ordinary", HIST[:-1], HIST + "a", HIST.upper(), HIST + "\n"]
)
def test_only_canonical_pins_can_enable_history(version):
    with pytest.raises(ValueError, match="dataset_version"), money.historical_margin_run(version):
        pytest.fail("unverified historical dataset")


def test_ledger_separation_context_restoration_and_foreign_receipts():
    strict = _read(STRICT)
    assert strict.money_model_version == "futures_trade_ledger.v4"
    with pytest.raises(money.MoneyModelError, match="MONEY_MODEL_MISMATCH"):
        _read(HIST)
    with money.historical_margin_run(HIST):
        assert Context().run(_read, STRICT) == strict
        receipt = _read(HIST)
        assert receipt.source_model_version == HIST
        assert HIST in receipt.money_source and receipt.money_source != strict.money_source
        model = receipt.money_model_version
        assert model != strict.money_model_version and HIST in model
        assert model == money.money_aggregate_metrics([], initial_cash=1000)["money_model_version"]
        row = dict(dataset_version=HIST, money_model_version=model)
        results.require_current_money([row])
        for invalid in (STRICT, OTHER):
            with pytest.raises(money.MoneyModelError, match="MONEY_MODEL_MISMATCH"):
                _read(invalid)
        with pytest.raises(ValueError, match="money_model_version"):
            results.require_current_money([dict(money_model_version=strict.money_model_version)])
        with pytest.raises(RuntimeError), money.historical_margin_run(OTHER):
            with pytest.raises(ValueError):
                results.require_current_money([row])
            raise RuntimeError("interrupted run")
        assert _read(HIST) == receipt
    assert _read(STRICT) == strict
    with pytest.raises(ValueError):
        results.require_current_money([row])


def test_identity_and_projection_even_when_policy_passes(tmp_path):
    def ids_and_gate(request):
        run = engine._run_id(
            search_run_id="same",
            column=(),
            window_id="w",
            contract_id="BRF7",
            instrument_id="FUT_BR",
            timeframe="15m",
        )
        row = dict(objective_score=1, rank_reason_json={})
        policy = ranking.RankingPolicy(
            "test",
            ("total_return",),
            require_out_of_sample_pass=False,
            min_parameter_stability=0,
            min_slippage_score=0,
        )
        ranking._apply_policy_scores([row], policy=policy)
        assert row["policy_pass"] == 1
        return request.batch_id(), run, row["qualifies_for_projection"]

    request = _request(HIST)
    ordinary_id = request.batch_id()
    strict = ids_and_gate(_request("normal"))
    assert strict[2] is True
    with money.historical_margin_run(HIST):
        historical = ids_and_gate(request)
        assert historical[0] != ordinary_id
        assert historical[2] is False and historical[1] != strict[1]
        with pytest.raises(ValueError, match="historical"):
            projection.project_runtime_candidates(
                market=Market(tmp_path),
                request=projection.CandidateProjectionRequest(),
                ranking_rows=[],
            )
    with money.historical_margin_run(OTHER):
        assert ids_and_gate(_request(OTHER))[1] != historical[1]
    with pytest.raises(ValueError, match="dataset_version"):
        results.require_current_money(
            [dict(dataset_version=HIST, money_model_version=money.MONEY_MODEL_VERSION)]
        )


def test_published_historical_market_cannot_project_outside_money_context(tmp_path):
    market = Market(tmp_path)
    market.pin = HIST
    with pytest.raises(ValueError, match="historical"):
        projection.project_runtime_candidates(
            market=market, request=projection.CandidateProjectionRequest(), ranking_rows=[]
        )
