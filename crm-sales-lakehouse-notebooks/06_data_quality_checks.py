# Databricks notebook source
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # Data quality gate
# MAGIC
# MAGIC This notebook is the safety net for the whole project. It checks that the row counts still reconcile, the dimensions stay unique, the fact table still points at valid keys, and the core amounts still make sense.
# MAGIC
# MAGIC Every result is appended to `demo_databricks.ops.dq_results` for auditability. If any **error** check fails, the notebook raises and the production job stops. **Warnings** are logged but allowed through.

# COMMAND ----------

# DBTITLE 1,Parameters and audit table
dbutils.widgets.text("catalog", "demo_databricks")
dbutils.widgets.text("job_run_id", "interactive")
CAT = dbutils.widgets.get("catalog")
RUN_ID = dbutils.widgets.get("job_run_id")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.ops COMMENT 'Operational metadata: data quality results and pipeline audit.'")
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {CAT}.ops.dq_results (
    run_id STRING COMMENT 'Job run id, or interactive',
    checked_at TIMESTAMP COMMENT 'When the check ran',
    layer STRING COMMENT 'bronze, silver or gold',
    check_name STRING COMMENT 'Description of the check',
    severity STRING COMMENT 'error blocks the pipeline; warning is informational',
    issues BIGINT COMMENT 'Number of offending rows (0 = pass)',
    passed BOOLEAN COMMENT 'True when issues = 0'
  ) COMMENT 'Audit log of data quality checks for the CRM sales lakehouse'
""")

# COMMAND ----------

# DBTITLE 1,Define checks
# Each SQL snippet returns one number: how many rows break the rule.
# Zero means pass.
b, s, g = f"{CAT}.bronze", f"{CAT}.silver", f"{CAT}.gold"
CHECKS = [
    # Reconciliation bronze -> silver
    ("silver", "crm_customers row count = bronze", "error", f"SELECT abs((SELECT count(*) FROM {b}.crm_cust_info) - (SELECT count(*) FROM {s}.crm_customers))"),
    ("silver", "crm_products row count = bronze",  "error", f"SELECT abs((SELECT count(*) FROM {b}.crm_prd_info) - (SELECT count(*) FROM {s}.crm_products))"),
    ("silver", "crm_sales row count = bronze",     "error", f"SELECT abs((SELECT count(*) FROM {b}.crm_sales_details) - (SELECT count(*) FROM {s}.crm_sales))"),
    ("silver", "erp_customers row count = bronze", "error", f"SELECT abs((SELECT count(*) FROM {b}.erp_cust_az12) - (SELECT count(*) FROM {s}.erp_customers))"),
    ("silver", "erp_locations row count = bronze", "error", f"SELECT abs((SELECT count(*) FROM {b}.erp_loc_a101) - (SELECT count(*) FROM {s}.erp_locations))"),
    ("silver", "crm_customers untrimmed names",    "warning", f"SELECT count_if(first_name <> trim(first_name) OR last_name <> trim(last_name)) FROM {s}.crm_customers"),

    # Gold uniqueness
    ("gold", "dim_customers unique customer_key",   "error", f"SELECT count(*) - count(DISTINCT customer_key) FROM {g}.dim_customers"),
    ("gold", "dim_customers unique customer_id",    "error", f"SELECT count(*) - count(DISTINCT customer_id) FROM {g}.dim_customers"),
    ("gold", "dim_products unique product_number",  "error", f"SELECT count(*) - count(DISTINCT product_number) FROM {g}.dim_products"),
    ("gold", "dim_date unique date",                "error", f"SELECT count(*) - count(DISTINCT date) FROM {g}.dim_date"),
    ("gold", "fact_sales unique order line",        "error", f"SELECT count(*) FROM (SELECT order_number, product_key FROM {g}.fact_sales GROUP BY ALL HAVING count(*) > 1)"),

    # Reconciliation silver -> gold
    ("gold", "fact_sales row count = silver",       "error", f"SELECT abs((SELECT count(*) FROM {s}.crm_sales) - (SELECT count(*) FROM {g}.fact_sales))"),

    # Referential integrity
    ("gold", "fact_sales orphan customer_key",      "error", f"SELECT count(*) FROM {g}.fact_sales f LEFT ANTI JOIN {g}.dim_customers c ON f.customer_key = c.customer_key"),
    ("gold", "fact_sales orphan product_key",       "error", f"SELECT count(*) FROM {g}.fact_sales f LEFT ANTI JOIN {g}.dim_products p ON f.product_key = p.product_key"),
    ("gold", "fact_sales order_date not in dim_date", "error", f"SELECT count(*) FROM {g}.fact_sales f LEFT ANTI JOIN {g}.dim_date d ON f.order_date = d.date WHERE f.order_date IS NOT NULL"),

    # Validity
    ("gold", "fact_sales invalid amounts",          "error", f"SELECT count_if(sales_amount IS NULL OR sales_amount <= 0 OR price <= 0 OR quantity <= 0 OR sales_amount <> quantity * price) FROM {g}.fact_sales"),
    ("gold", "fact_sales ship before order",        "warning", f"SELECT count_if(ship_date < order_date OR due_date < order_date) FROM {g}.fact_sales"),
    ("gold", "fact_sales missing order_date",       "warning", f"SELECT count_if(order_date IS NULL) FROM {g}.fact_sales"),
    ("gold", "dim_customers unknown country",       "warning", f"SELECT count_if(country = 'n/a') FROM {g}.dim_customers"),
    ("gold", "dim_products unknown category",       "warning", f"SELECT count_if(category = 'n/a') FROM {g}.dim_products"),
    ("gold", "dim_customers future birthdate",      "error", f"SELECT count_if(birthdate > current_date()) FROM {g}.dim_customers"),
]

# COMMAND ----------

# DBTITLE 1,Run checks and enforce gate
from datetime import datetime, timezone

now = datetime.now(timezone.utc)
rows = []
for layer, name, severity, sql in CHECKS:
    issues = int(spark.sql(sql).first()[0] or 0)
    rows.append((RUN_ID, now, layer, name, severity, issues, issues == 0))

results = spark.createDataFrame(
    rows,
    "run_id STRING, checked_at TIMESTAMP, layer STRING, check_name STRING, severity STRING, issues BIGINT, passed BOOLEAN",
)
results.write.mode("append").saveAsTable(f"{CAT}.ops.dq_results")
display(results.orderBy("passed", "severity", "layer"))

failed = [r for r in rows if r[4] == "error" and not r[6]]
if failed:
    raise Exception("Data quality gate FAILED: " + "; ".join(f"{r[3]} ({r[5]} rows)" for r in failed))

print(
    f"Data quality gate passed: {sum(r[6] for r in rows)}/{len(rows)} checks clean, "
    f"{sum(1 for r in rows if r[4] == 'warning' and not r[6])} warnings logged"
)