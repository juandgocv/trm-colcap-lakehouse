-- Queries for a Databricks AI/BI (Lakeview) dashboard. Replace workspace.trm_colcap_* if you
-- changed the catalog or the schema prefix.

-- name: levels
SELECT trade_date, colcap_close, trm
FROM workspace.trm_colcap_gold.market_features
ORDER BY trade_date;

-- name: daily_log_returns
SELECT trade_date, colcap_log_ret, trm_log_ret
FROM workspace.trm_colcap_gold.market_features
WHERE colcap_log_ret IS NOT NULL
ORDER BY trade_date;

-- name: rolling_volatility
SELECT trade_date, colcap_vol_5, colcap_vol_21, colcap_vol_63, trm_vol_21
FROM workspace.trm_colcap_gold.market_features
ORDER BY trade_date;

-- name: rolling_correlation
SELECT trade_date, ret_corr_63
FROM workspace.trm_colcap_gold.market_features
WHERE ret_corr_63 IS NOT NULL
ORDER BY trade_date;

-- name: monthly_summary
SELECT month_start, trading_days, colcap_month_return, trm_month_return,
       colcap_realized_vol, trm_realized_vol, is_complete_month
FROM workspace.trm_colcap_gold.market_monthly
ORDER BY month_start;

-- name: latest_snapshot (counter tiles)
SELECT trade_date, colcap_close, trm, colcap_vol_21, ret_corr_63, trm_is_filled
FROM workspace.trm_colcap_gold.market_features
ORDER BY trade_date DESC
LIMIT 1;

-- name: latest_dq_results
SELECT table_name, rule, severity, passed, failed_count, checked_at
FROM workspace.trm_colcap_ops.dq_results
WHERE run_id = (
  SELECT run_id FROM workspace.trm_colcap_ops.dq_results ORDER BY checked_at DESC LIMIT 1
)
ORDER BY passed, severity, table_name;

-- name: run_log
SELECT run_id, task, status, rows_in, rows_out, started_at, finished_at, message
FROM workspace.trm_colcap_ops.pipeline_runs
ORDER BY started_at DESC
LIMIT 50;
