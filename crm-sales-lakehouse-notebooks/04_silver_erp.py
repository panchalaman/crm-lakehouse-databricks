# Databricks notebook source
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # Silver: ERP reference data
# MAGIC
# MAGIC The ERP system gives us three extra pieces of context that the CRM doesn't have: customer birthdates/gender, customer country, and the product category hierarchy. This notebook cleans all three so gold only ever reads from silver.
# MAGIC
# MAGIC The main headache is that the ERP and CRM don't agree on key formats:
# MAGIC * `erp_cust_az12` sometimes prefixes ids with `NAS` (e.g. `NASAW00011000`), CRM just has `AW00011000`
# MAGIC * `erp_loc_a101` puts a dash in the id (`AW-00011000`)
# MAGIC
# MAGIC Both get normalised to the CRM `customer_number` here.

# COMMAND ----------

# DBTITLE 1,silver.erp_customers
# MAGIC %sql
# MAGIC -- Birthdates in the future are obviously wrong, so they're nulled out.
# MAGIC -- Gender comes in a few flavours (M, Male, 'F ', blanks...) and gets squashed down to Male / Female / n/a.
# MAGIC CREATE OR REPLACE TABLE demo_databricks.silver.erp_customers
# MAGIC COMMENT 'ERP customer demographics (cleaned from bronze.erp_cust_az12). Key: customer_number.'
# MAGIC AS
# MAGIC SELECT
# MAGIC   CASE WHEN trim(CID) LIKE 'NAS%' THEN substr(trim(CID), 4) ELSE trim(CID) END AS customer_number,
# MAGIC   CASE WHEN BDATE > current_date() THEN NULL ELSE BDATE END AS birthdate,
# MAGIC   CASE WHEN upper(trim(GEN)) IN ('F', 'FEMALE') THEN 'Female'
# MAGIC        WHEN upper(trim(GEN)) IN ('M', 'MALE')   THEN 'Male'
# MAGIC        ELSE 'n/a' END AS gender,
# MAGIC   current_timestamp() AS _loaded_at
# MAGIC FROM demo_databricks.bronze.erp_cust_az12
# MAGIC WHERE CID IS NOT NULL

# COMMAND ----------

# DBTITLE 1,silver.erp_locations
# MAGIC %sql
# MAGIC -- Country is a free-text mess: DE vs Germany, US / USA / United States, plus blanks.
# MAGIC -- Map the known variants and call everything empty 'n/a'.
# MAGIC CREATE OR REPLACE TABLE demo_databricks.silver.erp_locations
# MAGIC COMMENT 'ERP customer locations (cleaned from bronze.erp_loc_a101). Key: customer_number.'
# MAGIC AS
# MAGIC SELECT
# MAGIC   replace(trim(CID), '-', '') AS customer_number,
# MAGIC   CASE WHEN trim(CNTRY) = 'DE' THEN 'Germany'
# MAGIC        WHEN trim(CNTRY) IN ('US', 'USA') THEN 'United States'
# MAGIC        WHEN CNTRY IS NULL OR trim(CNTRY) = '' THEN 'n/a'
# MAGIC        ELSE trim(CNTRY) END AS country,
# MAGIC   current_timestamp() AS _loaded_at
# MAGIC FROM demo_databricks.bronze.erp_loc_a101
# MAGIC WHERE CID IS NOT NULL

# COMMAND ----------

# DBTITLE 1,silver.erp_product_categories
# MAGIC %sql
# MAGIC -- Small lookup table (37 rows). Just trim and give the columns sensible names.
# MAGIC CREATE OR REPLACE TABLE demo_databricks.silver.erp_product_categories
# MAGIC COMMENT 'ERP product category reference (cleaned from bronze.erp_px_cat_g1v2). Key: category_id.'
# MAGIC AS
# MAGIC SELECT
# MAGIC   trim(ID)          AS category_id,
# MAGIC   trim(CAT)         AS category,
# MAGIC   trim(SUBCAT)      AS subcategory,
# MAGIC   trim(MAINTENANCE) AS maintenance_required,
# MAGIC   current_timestamp() AS _loaded_at
# MAGIC FROM demo_databricks.bronze.erp_px_cat_g1v2
# MAGIC WHERE ID IS NOT NULL

# COMMAND ----------

# DBTITLE 1,Sanity checks
# Quick guard before gold runs: no rows dropped compared to bronze, and the keys are unique.
# If either fails the notebook raises, which stops the job.
checks = {
    # silver table:          (bronze source,                           silver key,        bronze key)
    "erp_customers":          ("demo_databricks.bronze.erp_cust_az12",   "customer_number", "CID"),
    "erp_locations":          ("demo_databricks.bronze.erp_loc_a101",    "customer_number", "CID"),
    "erp_product_categories": ("demo_databricks.bronze.erp_px_cat_g1v2", "category_id",     "ID"),
}

failures = []
for tbl, (src, key, src_key) in checks.items():
    r = spark.sql(f"""
        SELECT count(*) AS n,
               count(DISTINCT {key}) AS n_keys,
               (SELECT count(*) FROM {src} WHERE {src_key} IS NOT NULL) AS n_src
        FROM demo_databricks.silver.{tbl}
    """).first()
    print(f"{tbl}: {r.n} rows, {r.n_keys} distinct keys, {r.n_src} in bronze")
    if r.n != r.n_src:
        failures.append(f"{tbl}: {r.n} rows vs {r.n_src} in bronze")
    if r.n != r.n_keys:
        failures.append(f"{tbl}: {r.n - r.n_keys} duplicate {key} values")

if failures:
    raise ValueError("Silver ERP checks failed: " + "; ".join(failures))
print("All good.")