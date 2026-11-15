# Databricks notebook source
# DBTITLE 1,Title and executive summary
# MAGIC %md
# MAGIC # CRM Sales Performance Report
# MAGIC
# MAGIC Stakeholder report on sales performance from Dec 2010 to Jan 2014, built on the governed metric view `demo_databricks.gold.sales_metrics`. All figures refresh automatically each time the production job runs and pass the data quality gate first.
# MAGIC
# MAGIC ## Executive summary
# MAGIC * **$29.4M revenue, $11.7M gross profit (39.8% margin)** from 27,659 orders placed by 18,484 customers across 6 countries.
# MAGIC * **2013 was a breakout year**: revenue grew 180% to $16.3M after 2012 dipped 17% vs 2011. Growth came from volume, not price: orders rose 6.5x while average order value fell from about $3.2K to $0.8K.
# MAGIC * **Accessories and clothing launched in late Dec 2012** and drove the order surge (43K units in 2013). They are only 3.5% of revenue but carry a 63% margin on accessories vs 39% on bikes.
# MAGIC * **Bikes are 96% of revenue.** Road Bikes ($14.5M) and Mountain Bikes ($10.0M) lead; Mountain-200 models hold the top 5 product slots.
# MAGIC * **The United States ($9.2M) and Australia ($9.1M) together make up 62% of revenue.** Australia earns this from half as many customers, so it has the highest revenue per customer.
# MAGIC * **Repeat customers matter most**: the 37% of customers with 2+ orders generate 77% of revenue.
# MAGIC * Fulfilment is consistent: orders ship in 7 days on average with no late shipments.
# MAGIC
# MAGIC Detailed figures follow. 2010 (3 days) and 2014 (28 days) are partial periods and are excluded from year-over-year comparisons.

# COMMAND ----------

# DBTITLE 1,Data freshness and quality status
# MAGIC %sql
# MAGIC -- Latest data quality gate result: the report is only trustworthy when error_checks_failed = 0
# MAGIC SELECT
# MAGIC   max(checked_at)                                     AS last_checked_at,
# MAGIC   max_by(run_id, checked_at)                          AS run_id,
# MAGIC   count_if(severity = 'error' AND NOT passed)         AS error_checks_failed,
# MAGIC   count_if(severity = 'warning' AND NOT passed)       AS warnings,
# MAGIC   count(*)                                            AS checks_run
# MAGIC FROM demo_databricks.ops.dq_results
# MAGIC WHERE checked_at = (SELECT max(checked_at) FROM demo_databricks.ops.dq_results)

# COMMAND ----------

# DBTITLE 1,Headline KPIs section
# MAGIC %md
# MAGIC ## 1. Headline KPIs

# COMMAND ----------

# DBTITLE 1,Headline KPIs
# MAGIC %sql
# MAGIC SELECT
# MAGIC   MEASURE(total_revenue)        AS total_revenue,
# MAGIC   MEASURE(gross_profit)         AS gross_profit,
# MAGIC   round(MEASURE(gross_margin_pct) * 100, 1) AS gross_margin_pct,
# MAGIC   MEASURE(order_count)          AS orders,
# MAGIC   MEASURE(customer_count)       AS customers,
# MAGIC   MEASURE(units_sold)           AS units_sold,
# MAGIC   round(MEASURE(avg_order_value), 2)       AS avg_order_value,
# MAGIC   round(MEASURE(revenue_per_customer), 2)  AS revenue_per_customer
# MAGIC FROM demo_databricks.gold.sales_metrics

# COMMAND ----------

# DBTITLE 1,Annual performance section
# MAGIC %md
# MAGIC ## 2. Annual performance
# MAGIC 2011 to 2013 are full years. Year-over-year growth is shown only for full years.

# COMMAND ----------

# DBTITLE 1,Annual performance with YoY growth
# MAGIC %sql
# MAGIC WITH y AS (
# MAGIC   SELECT order_year,
# MAGIC          MEASURE(total_revenue)    AS revenue,
# MAGIC          MEASURE(gross_profit)     AS gross_profit,
# MAGIC          MEASURE(gross_margin_pct) AS margin,
# MAGIC          MEASURE(order_count)      AS orders,
# MAGIC          MEASURE(customer_count)   AS customers,
# MAGIC          MEASURE(avg_order_value)  AS avg_order_value
# MAGIC   FROM demo_databricks.gold.sales_metrics
# MAGIC   WHERE order_year IS NOT NULL
# MAGIC   GROUP BY ALL
# MAGIC )
# MAGIC SELECT
# MAGIC   order_year,
# MAGIC   CASE WHEN order_year IN (2010, 2014) THEN 'Partial' ELSE 'Full' END AS period,
# MAGIC   revenue, gross_profit,
# MAGIC   round(margin * 100, 1) AS gross_margin_pct,
# MAGIC   orders, customers,
# MAGIC   round(avg_order_value, 0) AS avg_order_value,
# MAGIC   CASE WHEN order_year BETWEEN 2012 AND 2013
# MAGIC        THEN round((revenue / lag(revenue) OVER (ORDER BY order_year) - 1) * 100, 1) END AS revenue_yoy_pct
# MAGIC FROM y
# MAGIC ORDER BY order_year

# COMMAND ----------

# DBTITLE 1,Monthly revenue trend chart
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick

monthly = spark.sql("""
  SELECT date_trunc('MONTH', order_date) AS month, category, MEASURE(total_revenue) AS revenue
  FROM demo_databricks.gold.sales_metrics
  WHERE order_date >= '2011-01-01' AND order_date < '2014-01-01'
  GROUP BY ALL
""").toPandas()
pivot = monthly.pivot_table(index="month", columns="category", values="revenue", aggfunc="sum").fillna(0).astype(float)
pivot = pivot[[c for c in ["Bikes", "Accessories", "Clothing"] if c in pivot.columns]]

fig, ax = plt.subplots(figsize=(12, 4.5))
pivot.plot.area(ax=ax, color=["#1f4e79", "#f39c12", "#27ae60"], alpha=0.85, linewidth=0)
ax.set_title("Monthly revenue by category, 2011-2013", fontsize=14, loc="left")
ax.yaxis.set_major_formatter(mtick.FuncFormatter(lambda v, _: f"${v/1e6:.1f}M"))
ax.set_xlabel(""); ax.set_ylabel("Revenue")
ax.grid(axis="y", alpha=0.3); ax.spines[["top", "right"]].set_visible(False)
ax.legend(title="", loc="upper left", frameon=False)
plt.tight_layout(); plt.show()

# COMMAND ----------

# DBTITLE 1,Markets section
# MAGIC %md
# MAGIC ## 3. Markets
# MAGIC Customers with no known country (`n/a`) are shown separately; they make up under 1% of revenue.

# COMMAND ----------

# DBTITLE 1,Revenue by country
# MAGIC %sql
# MAGIC SELECT
# MAGIC   country,
# MAGIC   MEASURE(total_revenue) AS revenue,
# MAGIC   round(MEASURE(total_revenue) * 100 / sum(MEASURE(total_revenue)) OVER (), 1) AS revenue_share_pct,
# MAGIC   round(MEASURE(gross_margin_pct) * 100, 1) AS gross_margin_pct,
# MAGIC   MEASURE(customer_count) AS customers,
# MAGIC   round(MEASURE(revenue_per_customer), 0) AS revenue_per_customer
# MAGIC FROM demo_databricks.gold.sales_metrics
# MAGIC GROUP BY ALL
# MAGIC ORDER BY country = 'n/a', revenue DESC

# COMMAND ----------

# DBTITLE 1,Products section
# MAGIC %md
# MAGIC ## 4. Products
# MAGIC Bikes drive revenue; accessories and clothing drive order volume and the highest margins.

# COMMAND ----------

# DBTITLE 1,Category and subcategory performance
# MAGIC %sql
# MAGIC SELECT
# MAGIC   category, subcategory,
# MAGIC   MEASURE(total_revenue) AS revenue,
# MAGIC   MEASURE(gross_profit)  AS gross_profit,
# MAGIC   round(MEASURE(gross_margin_pct) * 100, 1) AS gross_margin_pct,
# MAGIC   MEASURE(units_sold)    AS units_sold
# MAGIC FROM demo_databricks.gold.sales_metrics
# MAGIC GROUP BY ALL
# MAGIC ORDER BY revenue DESC

# COMMAND ----------

# DBTITLE 1,Top 10 products by revenue
# MAGIC %sql
# MAGIC SELECT
# MAGIC   product_name, category, subcategory,
# MAGIC   MEASURE(total_revenue) AS revenue,
# MAGIC   MEASURE(units_sold)    AS units_sold,
# MAGIC   round(MEASURE(gross_margin_pct) * 100, 1) AS gross_margin_pct
# MAGIC FROM demo_databricks.gold.sales_metrics
# MAGIC GROUP BY ALL
# MAGIC ORDER BY revenue DESC
# MAGIC LIMIT 10

# COMMAND ----------

# DBTITLE 1,Customers section
# MAGIC %md
# MAGIC ## 5. Customers
# MAGIC Customers are grouped by how many distinct orders they placed over the whole period.

# COMMAND ----------

# DBTITLE 1,Customer segments by order frequency
# MAGIC %sql
# MAGIC WITH per_customer AS (
# MAGIC   SELECT customer_key, count(DISTINCT order_number) AS orders, sum(sales_amount) AS revenue
# MAGIC   FROM demo_databricks.gold.fact_sales
# MAGIC   GROUP BY customer_key
# MAGIC )
# MAGIC SELECT
# MAGIC   CASE WHEN orders = 1 THEN '1 order' WHEN orders <= 3 THEN '2-3 orders' ELSE '4+ orders' END AS segment,
# MAGIC   count(*) AS customers,
# MAGIC   round(count(*) * 100 / sum(count(*)) OVER (), 1) AS customer_share_pct,
# MAGIC   sum(revenue) AS revenue,
# MAGIC   round(sum(revenue) * 100 / sum(sum(revenue)) OVER (), 1) AS revenue_share_pct,
# MAGIC   round(avg(revenue), 0) AS avg_revenue_per_customer
# MAGIC FROM per_customer
# MAGIC GROUP BY ALL
# MAGIC ORDER BY segment

# COMMAND ----------

# DBTITLE 1,Customer demographics
# MAGIC %sql
# MAGIC SELECT
# MAGIC   gender, marital_status,
# MAGIC   MEASURE(customer_count) AS customers,
# MAGIC   MEASURE(total_revenue)  AS revenue,
# MAGIC   round(MEASURE(revenue_per_customer), 0) AS revenue_per_customer
# MAGIC FROM demo_databricks.gold.sales_metrics
# MAGIC GROUP BY ALL
# MAGIC ORDER BY revenue DESC

# COMMAND ----------

# DBTITLE 1,Methodology and data notes
# MAGIC %md
# MAGIC ## 6. Methodology and data notes
# MAGIC * **Pipeline**: bronze (raw CRM and ERP extracts) -> silver (cleaned, typed, standardised) -> gold star schema (`dim_customers`, `dim_products`, `dim_date`, `fact_sales`) -> metric view `sales_metrics`. Orchestrated by the Lakeflow Job *CRM Sales Lakehouse - Daily*.
# MAGIC * **Quality gate**: 21 automated checks (row reconciliation, unique keys, referential integrity, valid amounts) run before this report; failures stop the job. Results are logged in `demo_databricks.ops.dq_results`.
# MAGIC * **Revenue** = quantity x unit price per order line; invalid source amounts are recalculated. **Cost** uses the latest standard product cost, so historical margins are approximate.
# MAGIC * **Known data gaps (logged as warnings)**: 19 order lines have no order date (shown as a blank year), 337 customers have no country (`n/a`), 7 products have no ERP category.
# MAGIC * Currency is assumed to be USD.