-- Replacement between the release's linked and proposal tables. MC only.
-- Daily margin evidence never rolls across a source or effective session.
CREATE TEMP TABLE base AS
WITH observations AS (
 SELECT fx_pair,trade_date,rate,trade_time,fetched_at_utc,source_document_hash,
        min(fetched_at_utc) OVER (PARTITION BY fx_pair,trade_date) AS first_seen
 FROM rates.raw_moex_indicative_fx_rates WHERE clearing_type='mc'
), first_fix AS (
 -- A later fetch of a different document cannot revise a past fixing.
 -- Tied or undated conflicting observations leave the fixing ambiguous.
 SELECT * FROM observations
 WHERE fetched_at_utc=first_seen OR fetched_at_utc IS NULL
 QUALIFY row_number() OVER (
    PARTITION BY fx_pair,trade_date,rate,trade_time ORDER BY fetched_at_utc,source_document_hash
 )=1
), observed AS (
 SELECT l.* REPLACE (
    CASE WHEN fx.fx_pair IS NULL THEN l.fx_rate_to_rub ELSE fx.rate END AS fx_rate_to_rub,
    CASE WHEN fx.fx_pair IS NULL THEN l.fx_hash ELSE fx.source_document_hash END AS fx_hash
 ), fx.fetched_at_utc AS fx_observed,
    timezone('Europe/Moscow',fx.trade_date + try_cast(fx.trade_time AS TIME)) AS fx_clock
 FROM linked l LEFT JOIN first_fix fx ON l.fx_pair=fx.fx_pair AND l.trade_date=fx.trade_date
 WHERE l.quote_currency='RUB' OR EXISTS (
    SELECT 1 FROM observations src WHERE src.fx_pair=l.fx_pair AND src.trade_date=l.trade_date
      AND src.source_document_hash=l.fx_hash AND src.rate=l.fx_rate_to_rub
 )
), verified AS (
 SELECT l.*,
   least(c.close_ts + INTERVAL 1 MICROSECOND,c.next_open) AS session_end
 FROM observed l LEFT JOIN (
   SELECT *,lead(open_ts) OVER (PARTITION BY instrument_id ORDER BY session_date) next_open
   FROM calendar
 ) c ON c.instrument_id=l.instrument_id
   AND c.session_date=l.effective_session_date AND c.open_ts=l.effective_from_ts
   AND c.close_ts>c.open_ts
), timed AS (
 SELECT l.*,
   contract_observed<=effective_from_ts AND contract_admitted AND last_trade_verified
    AND expiration_date>=effective_session_date AND l.trade_date<=effective_session_date
    AND (raw_currency IS NULL OR raw_currency=quote_currency)
    AND validation_method='dated_official_tc' AND effective_session_date<=rule_valid_to
    AND regexp_matches(rule_doc,'sha256:[0-9a-f]{64}$')
    AND effective_session_source IN ('canonical_session_calendar','canonical_session_intervals')
     AS spec_known,
   -- A late fixing still describes the bar. It cannot admit money or change maturity rank.
   quote_currency='RUB' OR fx_observed<=effective_from_ts AS captured_fx,
   quote_currency='RUB' OR (fx_clock<=fx_observed AND fx_clock<=effective_from_ts) AS fx_known,
   round(tick_value_quote::DECIMAL(18,9)*fx_rate_to_rub::DECIMAL(18,9),5)::DOUBLE AS regime_step,
   isfinite(official_step_price) AND official_step_price>0 AND spec_known
    AND (quote_currency='RUB' OR validation_method<>'dated_official_tc' OR official_step_price=regime_step) AS matched_step,
   CASE WHEN matched_step THEN official_step_price
        ELSE regime_step
        END AS step_price_rub,
   CASE WHEN quote_currency='RUB' THEN step_price_rub ELSE tick_value_quote END tick_value_currency,
   CASE WHEN matched_step THEN 'moex_stepprice' ELSE 'contract_parameter_regime' END step_source,
   last_settle_price*(step_price_rub/min_step)*mr1 AS margin_formula_base,
   margin_formula_base*(1.0+radius_pct/100.0) AS margin_radius_adjusted
 FROM verified l
)
SELECT * REPLACE(CASE WHEN spec_known THEN dense_rank() OVER (
  PARTITION BY assetcode,trade_date ORDER BY spec_known DESC NULLS LAST, expiration_date,contract_id
 )::INTEGER END AS maturity_rank),
 coalesce(spec_known AND captured_fx AND fx_known AND session_end IS NOT NULL,false) AS eligible,
 coalesce(available_ts<=effective_from_ts AND source_limits_hash IS NOT NULL
   AND ((quote_currency='RUB' AND radius_source='not_applicable_pure_rub' AND radius_pct=0)
     OR (radius_source='source' AND source_staticparams_hash IS NOT NULL))
   AND isfinite(margin_radius_adjusted) AND margin_radius_adjusted>0,false) AS risk_known
FROM timed;

SELECT CASE WHEN count(*)<>(SELECT count(*) FROM linked)
 OR count(*)<>count(DISTINCT (contract_id,trade_date))
 OR count_if(NOT coalesce(
   fx_known AND isfinite(min_step) AND min_step>0 AND isfinite(lot_volume) AND lot_volume>0
   AND isfinite(fx_rate_to_rub) AND fx_rate_to_rub>0
   AND isfinite(tick_value_currency) AND tick_value_currency>0
   AND isfinite(step_price_rub) AND step_price_rub>0
   AND isfinite(last_settle_price) AND last_settle_price>0,FALSE))
 THEN error('invalid or ambiguous tick economics') ELSE true END FROM base;

-- A file is scoped to the requested generation window. Never silently drop
-- a correction outside that window or attach it to the wrong effective session.
SELECT CASE WHEN EXISTS (
 SELECT 1 FROM margin_packets p ANTI JOIN base b
 USING (contract_id,trade_date,effective_session_date)
) THEN error('out-of-scope margin packet') ELSE true END;

CREATE TEMP TABLE valued AS
WITH priced AS MATERIALIZED (
 SELECT b.*, ta3000_margin_v8(to_json(struct_pack(
    contract_id:=contract_id, assetcode:=assetcode, clearing_type:='mc',
    economics_session_date:=trade_date, effective_session_date:=effective_session_date,
    effective_from_ts:=epoch_us(effective_from_ts),effective_to_ts:=epoch_us(session_end),
    maturity_rank:=maturity_rank,expiration_date:=expiration_date,
    min_step:=min_step,step_price_rub:=step_price_rub,quote_currency:=quote_currency,
    last_settle_price:=last_settle_price,mr1:=mr1,radius_pct:=radius_pct,
    spec_known:=eligible,risk_known:=risk_known
  ))::VARCHAR,p.packet)::JSON AS result
 FROM base b LEFT JOIN margin_packets p USING(contract_id,trade_date,effective_session_date)
)
SELECT * EXCLUDE(result) REPLACE(
 (result->>'official_initial_margin')::DOUBLE AS official_initial_margin),
 NULL::DOUBLE AS margin_calibration_factor,
 NULL::INTEGER AS margin_calibration_rank,
 NULL::DATE AS margin_calibration_as_of_date,
 NULL::VARCHAR AS margin_calibration_source,
 (result->>'margin_required_no_buffer')::DOUBLE AS margin_required_no_buffer,
 coalesce(result->>'model_quality','unavailable') AS model_quality,
 to_json(struct_pack(radius_source:=radius_source,risk_session_date:=risk_session_date::VARCHAR,
    risk_available_from_ts:=strftime(available_ts,'%Y-%m-%dT%H:%M:%S.%fZ'),
    risk_selection:=CASE WHEN risk_known THEN 'latest_prior_source_date' ELSE 'unavailable' END,
    fx_pair:=fx_pair,step_price_source:=step_source,step_price_rule_id:=rule_id,
    step_price_rule_validation_method:=validation_method,step_price_rule_source_document_id:=rule_doc,
    step_price_rule_min_step:=rule_step,step_price_rule_lot_volume:=rule_lot,
    step_price_rule_tick_value_quote:=tick_value_quote,effective_session_source:=effective_session_source,
    contract_available_ts:=contract_observed,fx_available_ts:=fx_clock,fx_capture_ts:=fx_observed,
    margin_session_end:=strftime(timezone('UTC',session_end),'%Y-%m-%dT%H:%M:%S.%fZ'),
    margin_timeline:=coalesce(result->'margin_timeline','[]'::JSON)))::VARCHAR AS flags,
 replace(to_json(struct_pack(contract:=source_document_hash,fx:=fx_hash,limits:=source_limits_hash,
    margin_states:=result->>'margin_states_hash',staticparams:=source_staticparams_hash))::VARCHAR,
    ',"margin_states":null','') AS hashes
FROM priced;
