# Databricks notebook source
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # Silver: CRM products
# MAGIC
# MAGIC Cleans the product master from `bronze.crm_prd_info` and writes `silver.crm_products`.
# MAGIC
# MAGIC The interesting bit here is the product key. In the source it packs two things together, e.g. `CO-RF-FR-R92B-58`: the first five characters are the category (`CO-RF`, which matches the ERP category id `CO_RF`) and the rest is the product number used on sales lines (`FR-R92B-58`). Splitting it is what lets us join products to both the ERP categories and the sales data later on.

# COMMAND ----------

# DBTITLE 1,Imports and read bronze
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, DateType
from pyspark.sql.functions import trim, col

df = spark.table("demo_databricks.bronze.crm_prd_info")

# COMMAND ----------

# DBTITLE 1,Trim whitespace
for field in df.schema.fields:
    if isinstance(field.dataType, StringType):
        df = df.withColumn(field.name, trim(col(field.name)))

# COMMAND ----------

# DBTITLE 1,Split the product key
# First 5 chars = category. ERP uses underscores (CO_RF) while CRM uses dashes (CO-RF),
# so swap them to make the join work.
df = df.withColumn("cat_id", F.regexp_replace(F.substring(col("prd_key"), 1, 5), "-", "_"))

# Everything after position 7 is the product number that shows up on sales lines.
df = df.withColumn("prd_key", F.substring(col("prd_key"), 7, F.length(col("prd_key"))))

# COMMAND ----------

# DBTITLE 1,Fix missing costs and decode product line
# A few products have no cost. Treating them as 0 keeps the cost/profit maths from going NULL.
df = df.withColumn("prd_cost", F.coalesce(col("prd_cost"), F.lit(0)))

# Product line is a one-letter code in the source; spell it out.
df = df.withColumn(
    "prd_line",
    F.when(F.upper(col("prd_line")) == "M", "Mountain")
     .when(F.upper(col("prd_line")) == "R", "Road")
     .when(F.upper(col("prd_line")) == "S", "Other Sales")
     .when(F.upper(col("prd_line")) == "T", "Touring")
     .otherwise("n/a"),
)

df = df.withColumn("prd_start_dt", col("prd_start_dt").cast(DateType()))

# COMMAND ----------

# DBTITLE 1,Rename columns
RENAME_MAP = {
    "prd_id": "product_id",
    "cat_id": "category_id",
    "prd_key": "product_number",
    "prd_nm": "product_name",
    "prd_cost": "product_cost",
    "prd_line": "product_line",
    "prd_start_dt": "start_date",
    "prd_end_dt": "end_date",
}
for old_name, new_name in RENAME_MAP.items():
    df = df.withColumnRenamed(old_name, new_name)

display(df.limit(10))

# COMMAND ----------

# DBTITLE 1,Write silver table
# Heads up: a product can have several historical versions here, and the end dates in the
# source aren't reliable. Gold picks the latest version per product_number, so silver keeps them all.
df.write.mode("overwrite").format("delta").saveAsTable("demo_databricks.silver.crm_products")