# Databricks notebook source
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # Silver: CRM sales
# MAGIC
# MAGIC The sales order lines from `bronze.crm_sales_details` end up in `silver.crm_sales`. Two issues to fix:
# MAGIC
# MAGIC * Dates are stored as integers like `20101229`, and some are `0` or the wrong length. Those become proper dates, and the broken ones become NULL.
# MAGIC * Some prices are missing, zero or negative. When that happens we work the price out from `sales / quantity`.
# MAGIC
# MAGIC One row = one order line. An order number can have several lines, so it isn't unique on its own.

# COMMAND ----------

# DBTITLE 1,Imports and read bronze
import pyspark.sql.functions as F
from pyspark.sql.types import StringType
from pyspark.sql.functions import col, trim, length

df = spark.table("demo_databricks.bronze.crm_sales_details")

for field in df.schema.fields:
    if isinstance(field.dataType, StringType):
        df = df.withColumn(field.name, trim(col(field.name)))

# COMMAND ----------

# DBTITLE 1,Convert integer dates
def to_clean_date(c):
    """yyyyMMdd int -> date. 0s and values that aren't 8 digits long are junk, so they become NULL."""
    return F.when((col(c) == 0) | (length(col(c)) != 8), None).otherwise(
        F.to_date(col(c).cast("string"), "yyyyMMdd")
    )

for c in ["sls_order_dt", "sls_ship_dt", "sls_due_dt"]:
    df = df.withColumn(c, to_clean_date(c))

# COMMAND ----------

# DBTITLE 1,Repair missing or bad prices
# If the price is missing, zero or negative, derive it from sales / quantity.
# (Gold does a second pass that also re-checks sales = quantity * price.)
df = df.withColumn(
    "sls_price",
    F.when(
        col("sls_price").isNull() | (col("sls_price") <= 0),
        F.when(col("sls_quantity") != 0, col("sls_sales") / col("sls_quantity")).otherwise(None),
    ).otherwise(col("sls_price")),
)

# COMMAND ----------

# DBTITLE 1,Rename columns
RENAME_MAP = {
    "sls_ord_num": "order_number",
    "sls_prd_key": "product_number",
    "sls_cust_id": "customer_id",
    "sls_order_dt": "order_date",
    "sls_ship_dt": "ship_date",
    "sls_due_dt": "due_date",
    "sls_sales": "sales_amount",
    "sls_quantity": "quantity",
    "sls_price": "price",
}
for old_name, new_name in RENAME_MAP.items():
    df = df.withColumnRenamed(old_name, new_name)

display(df.limit(10))

# COMMAND ----------

# DBTITLE 1,Write silver table
df.write.mode("overwrite").format("delta").saveAsTable("demo_databricks.silver.crm_sales")

# COMMAND ----------

Some prices are missing, zero or negative.