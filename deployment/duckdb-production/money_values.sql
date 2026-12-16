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
   EXISTS (SELECT 1 FROM calendar c WHERE c.instrument_id=l.instrument_id
     AND c.session_date=l.effective_session_date AND c.open_ts=l.effective_from_ts
     AND c.close_ts>c.open_ts) AS verified_session
 FROM observed l
), timed AS (
 SELECT l.*,
   contract_observed<=effective_from_ts AND contract_admitted
    AND expiration_date>=effective_session_date AND l.trade_date<=effective_session_date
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
   CASE WHEN spec_known AND captured_fx AND verified_session AND official_initial_margin>0 AND isfinite(official_initial_margin)
        THEN official_initial_margin END AS usable_official,
   last_settle_price*(step_price_rub/min_step)*mr1 AS margin_formula_base,
   margin_formula_base*(1.0+radius_pct/100.0) AS margin_radius_adjusted
 FROM verified l
)
SELECT * REPLACE(CASE WHEN spec_known THEN dense_rank() OVER (
  PARTITION BY assetcode,trade_date ORDER BY spec_known DESC NULLS LAST, expiration_date,contract_id
 )::INTEGER END AS maturity_rank),
 spec_known AND captured_fx AND verified_session AND available_ts<=effective_from_ts
 AND fx_known
 AND isfinite(margin_radius_adjusted) AND margin_radius_adjusted>0
 AND (getvariable('calibration') IS NULL OR trade_date=getvariable('calibration'))
 AS permitted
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

CREATE TEMP TABLE calibration AS
SELECT assetcode,trade_date,effective_session_date,quote_currency,min_step,lot_volume,
 maturity_rank AS donor_rank, effective_from_ts AS donor_from, contract_id AS donor_id,
 usable_official/margin_radius_adjusted AS ratio
FROM base WHERE permitted AND usable_official IS NOT NULL AND isfinite(ratio) AND ratio>0;

CREATE TEMP TABLE valued AS
WITH pairs AS (
 SELECT b.*,c.donor_rank, c.donor_id, c.ratio,
 count(*) OVER(PARTITION BY b.contract_id,b.trade_date,c.donor_rank) AS candidates
 FROM base b LEFT JOIN calibration c
 ON b.permitted AND b.usable_official IS NULL AND b.assetcode=c.assetcode
 AND b.trade_date=c.trade_date AND b.effective_session_date=c.effective_session_date
 AND b.quote_currency=c.quote_currency AND b.min_step=c.min_step AND b.lot_volume=c.lot_volume
 AND c.donor_from=b.effective_from_ts
 QUALIFY row_number() OVER(PARTITION BY b.contract_id,b.trade_date
 ORDER BY abs(b.maturity_rank-c.donor_rank),c.donor_rank)=1
)
SELECT * REPLACE(usable_official AS official_initial_margin),
 CASE WHEN candidates=1 AND isfinite(margin_radius_adjusted*ratio) AND margin_radius_adjusted*ratio>0
      THEN ratio END AS margin_calibration_factor,
 CASE WHEN margin_calibration_factor IS NOT NULL THEN donor_rank END AS margin_calibration_rank,
 CASE WHEN margin_calibration_factor IS NOT NULL THEN trade_date END AS margin_calibration_as_of_date,
 CASE WHEN maturity_rank=margin_calibration_rank THEN 'latest_official_asset_rank'
      WHEN margin_calibration_rank IS NOT NULL THEN 'latest_official_nearest_rank' END AS margin_calibration_source,
 coalesce(usable_official,margin_radius_adjusted*margin_calibration_factor) AS margin_required_no_buffer,
 CASE WHEN margin_required_no_buffer IS NULL THEN 'unavailable'
      WHEN usable_official IS NOT NULL THEN 'official_initial_margin'
      WHEN maturity_rank=margin_calibration_rank THEN 'calibrated_asset_rank'
      ELSE 'calibrated_nearest_rank' END AS model_quality,
 to_json(struct_pack(radius_source:=radius_source,risk_session_date:=risk_session_date::VARCHAR,
    risk_available_from_ts:=strftime(available_ts,'%Y-%m-%dT%H:%M:%S.%gZ'),risk_selection:='latest_prior_source_date',
    fx_pair:=fx_pair,step_price_source:=step_source,step_price_rule_id:=rule_id,
    step_price_rule_validation_method:=validation_method,step_price_rule_source_document_id:=rule_doc,
    step_price_rule_min_step:=rule_step,step_price_rule_lot_volume:=rule_lot,
    step_price_rule_tick_value_quote:=tick_value_quote,effective_session_source:=effective_session_source,
    contract_available_ts:=contract_observed,fx_available_ts:=fx_clock,fx_capture_ts:=fx_observed,
    margin_donor:=CASE WHEN margin_calibration_factor IS NOT NULL THEN donor_id END))::VARCHAR AS flags,
 to_json(struct_pack(contract:=source_document_hash,fx:=fx_hash,limits:=source_limits_hash,
    staticparams:=source_staticparams_hash))::VARCHAR AS hashes
FROM pairs;
