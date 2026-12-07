# Consuming the gold layer

The gold tables live in `workspace.trm_colcap_gold` (or `<catalog>.<prefix>_gold`):
`market_features`, `market_monthly` and the view `v_thesis_dataset`.

## Notebook

Import `notebooks/gold_dashboard.py` into the workspace (Workspace > Import, or sync it with the
bundle), attach serverless compute and set the `catalog` and `schema_prefix` widgets. It plots
levels, returns, rolling volatility and rolling correlation, and shows the latest data quality
results and the pipeline run log.

## Databricks AI/BI (Lakeview) dashboard

1. Open **Dashboards** in the left sidebar and click **Create dashboard**.
2. Go to the **Data** tab, click **Create from SQL** and paste each query from
   `sql/dashboard_queries.sql` as its own dataset (the `-- name:` comment gives a suggested name).
3. Go to the **Canvas** tab and click **Add a visualization**. Suggested layout:
   - Line chart: `levels` (x = `trade_date`, y = `colcap_close`; second chart for `trm`).
   - Line chart: `rolling_volatility` with `colcap_vol_21` and `colcap_vol_63`.
   - Line chart: `rolling_correlation`.
   - Bar chart: `monthly_summary` with `colcap_month_return` by `month_start`.
   - Counter tiles from `latest_snapshot`, and tables for `latest_dq_results` and `run_log`.
4. Click **Publish**. Choose whether viewers use your credentials (embedded) or their own.

Free Edition provides a serverless SQL warehouse, which is what the dashboard uses.

## Power BI

Power BI Desktop runs on Windows.

1. In Databricks open **SQL Warehouses**, select the serverless warehouse and open the
   **Connection details** tab. Copy the **Server hostname** and **HTTP path**.
2. Create a personal access token under **Settings > Developer > Access tokens**.
3. In Power BI Desktop choose **Get Data > Azure Databricks** (the connector is also listed as
   Databricks) and click **Connect**.
4. Paste the Server hostname and HTTP path. Choose **Import** for a snapshot or **DirectQuery**
   for live queries, then click **OK**.
5. For authentication choose **Personal Access Token** (user name is `token`) and paste the token.
6. In the Navigator expand catalog `workspace`, schema `trm_colcap_gold`, and select
   `market_features`, `market_monthly` and `v_thesis_dataset`. Click **Load**.

The data comes from CC BY-SA 4.0 (TRM) and Banco de la Republica (COLCAP) sources. Keep the
attribution described in `DATA_SOURCES.md` on any report you publish, and do not redistribute the
COLCAP series.
