# Databricks notebook source
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # Silver: CRM customers
# MAGIC
# MAGIC First stop for the customer data. The raw CRM extract in `bronze.crm_cust_info` is a bit messy: names have stray spaces and gender / marital status are stored as single-letter codes. This notebook tidies that up and writes `silver.crm_customers`.
# MAGIC
# MAGIC De-duplication is left to the gold layer on purpose, so silver stays a 1:1 cleaned copy of bronze and is easy to reconcile.

# COMMAND ----------

# DBTITLE 1,Imports and read bronze
import pyspark.sql.functions as F
from pyspark.sql.types import StringType
from pyspark.sql.functions import trim, col

df = spark.table("demo_databricks.bronze.crm_cust_info")

# COMMAND ----------

# DBTITLE 1,Trim whitespace
# A handful of first/last names come in with leading or trailing spaces,
# so trim every string column rather than chasing them one by one.
for field in df.schema.fields:
    if isinstance(field.dataType, StringType):
        df = df.withColumn(field.name, trim(col(field.name)))

# COMMAND ----------

# DBTITLE 1,Decode marital status and gender
# The source uses M/S for marital status and M/F for gender.
# Spell them out so reports are readable; anything unexpected becomes 'n/a'.
df = (
    df.withColumn(
        "cst_marital_status",
        F.when(col("cst_marital_status") == "M", "Married")
         .when(col("cst_marital_status") == "S", "Single")
         .otherwise("n/a"),
    )
    .withColumn(
        "cst_gndr",
        F.when(col("cst_gndr") == "M", "Male")
         .when(col("cst_gndr") == "F", "Female")
         .otherwise("n/a"),
    )
)

# COMMAND ----------

# DBTITLE 1,Rename to business-friendly columns
# Swap the cryptic source prefixes (cst_) for names people can actually read.
RENAME_MAP = {
    "cst_id": "customer_id",
    "cst_key": "customer_number",
    "cst_firstname": "first_name",
    "cst_lastname": "last_name",
    "cst_marital_status": "marital_status",
    "cst_gndr": "gender",
    "cst_create_date": "created_date",
}
for old_name, new_name in RENAME_MAP.items():
    df = df.withColumnRenamed(old_name, new_name)

display(df.limit(10))

# COMMAND ----------

# DBTITLE 1,Write silver table
spark.sql("CREATE SCHEMA IF NOT EXISTS demo_databricks.silver")

# Full overwrite keeps the job idempotent: re-running it always gives the same result.
df.write.mode("overwrite").format("delta").saveAsTable("demo_databricks.silver.crm_customers")