# Databricks notebook source
# MAGIC %md
# MAGIC # TRM and COLCAP: gold layer dashboard
# MAGIC Reads `gold.market_features`, the latest data quality results and the pipeline run log.
# MAGIC Set the widgets below to match the bundle variables (`catalog`, `schema_prefix`).

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")  # noqa: F821
dbutils.widgets.text("schema_prefix", "trm_colcap")  # noqa: F821
CATALOG = dbutils.widgets.get("catalog")  # noqa: F821
PREFIX = dbutils.widgets.get("schema_prefix")  # noqa: F821
GOLD = f"{CATALOG}.{PREFIX}_gold"
OPS = f"{CATALOG}.{PREFIX}_ops"

# COMMAND ----------

import matplotlib.pyplot as plt  # noqa: E402

features = (
    spark.table(f"{GOLD}.market_features")  # noqa: F821
    .orderBy("trade_date")
    .toPandas()
    .set_index("trade_date")
)
print(f"{len(features)} trading days, {features.index.min()} to {features.index.max()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Levels

# COMMAND ----------

fig, ax = plt.subplots(2, 1, figsize=(11, 6), sharex=True)
features["colcap_close"].plot(ax=ax[0], color="black", title="COLCAP (points)")
features["trm"].plot(ax=ax[1], color="dimgray", title="TRM (COP per USD, filled where flagged)")
plt.tight_layout()
display(fig)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Daily log returns

# COMMAND ----------

fig, ax = plt.subplots(2, 1, figsize=(11, 6), sharex=True)
features["colcap_log_ret"].plot(ax=ax[0], color="black", lw=0.6, title="COLCAP log return")
features["trm_log_ret"].plot(ax=ax[1], color="dimgray", lw=0.6, title="TRM log return")
plt.tight_layout()
display(fig)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rolling realised volatility (annualised, sqrt(252))

# COMMAND ----------

fig, ax = plt.subplots(figsize=(11, 4))
features["colcap_vol_21"].plot(ax=ax, color="black", label="21 days")
features["colcap_vol_63"].plot(ax=ax, color="gray", label="63 days")
ax.set_title("COLCAP realised volatility")
ax.legend()
plt.tight_layout()
display(fig)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rolling 63-day correlation of COLCAP and TRM log returns

# COMMAND ----------

fig, ax = plt.subplots(figsize=(11, 3.5))
features["ret_corr_63"].plot(ax=ax, color="black")
ax.axhline(0, color="gray", lw=0.8)
ax.set_title("Correlation of daily log returns, 63 trading days")
plt.tight_layout()
display(fig)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Latest data quality results

# COMMAND ----------

display(  # noqa: F821
    spark.sql(  # noqa: F821
        f"""
        SELECT table_name, rule, severity, passed, failed_count, sample_bad_keys, checked_at
        FROM {OPS}.dq_results
        WHERE run_id = (SELECT run_id FROM {OPS}.dq_results ORDER BY checked_at DESC LIMIT 1)
        ORDER BY passed, severity, table_name, rule
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recent pipeline runs

# COMMAND ----------

display(  # noqa: F821
    spark.sql(  # noqa: F821
        f"SELECT * FROM {OPS}.pipeline_runs ORDER BY started_at DESC LIMIT 30"
    )
)
