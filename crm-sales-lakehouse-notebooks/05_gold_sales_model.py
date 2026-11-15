# Databricks notebook source
# DBTITLE 1,Overview
# MAGIC %md
# MAGIC # Gold: CRM sales star schema
# MAGIC
# MAGIC This is where the cleaned silver data becomes something analysts can actually use. It builds a classic star schema in `demo_databricks.gold`:
# MAGIC
# MAGIC | Table | Grain |
# MAGIC | --- | --- |
# MAGIC | `dim_customers` | one row per customer, enriched with ERP demographics and country |
# MAGIC | `dim_products` | one row per product (latest version), with ERP category |
# MAGIC | `dim_date` | one row per calendar day |
# MAGIC | `fact_sales` | one row per order line |
# MAGIC
# MAGIC On top of that sits a Unity Catalog metric view, `sales_metrics`, so revenue, margin, AOV etc. are defined once and reused by the report, the dashboard and Genie.
# MAGIC
# MAGIC The tables get column comments and PK/FK constraints too. They're informational (not enforced), but they help Genie and the dashboard figure out the joins.

# COMMAND ----------

# DBTITLE 1,Create gold schema
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS demo_databricks.gold
# MAGIC COMMENT 'Business-ready star schema (CRM sales) for reporting, metric views, Genie and dashboards.'

# COMMAND ----------

# DBTITLE 1,Drop FKs before rebuilding
# Lesson learned: CREATE OR REPLACE on a dimension fails if fact_sales still has a foreign key
# pointing at it. So drop the FKs first; they get added back at the end of the notebook.
# On a brand-new workspace the fact table doesn't exist yet and this just does nothing.
if spark.catalog.tableExists("demo_databricks.gold.fact_sales"):
    for fk in ["fk_sales_customer", "fk_sales_product", "fk_sales_order_date"]:
        spark.sql(f"ALTER TABLE demo_databricks.gold.fact_sales DROP CONSTRAINT IF EXISTS {fk}")

# COMMAND ----------

# DBTITLE 1,dim_customers notes
# MAGIC %md
# MAGIC ## dim_customers
# MAGIC * A few rows have no `customer_id`, and some customers appear more than once. I keep the most recent record per customer (latest `created_date`).
# MAGIC * Gender: CRM wins. If CRM says `n/a`, fall back to whatever ERP has.
# MAGIC * Birthdate and country come from the ERP tables.

# COMMAND ----------

# DBTITLE 1,Build dim_customers
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE demo_databricks.gold.dim_customers
# MAGIC COMMENT 'Customer dimension: one row per customer, enriched with ERP demographics and location.'
# MAGIC AS
# MAGIC WITH crm AS (
# MAGIC   -- latest record per customer, and skip rows with no id
# MAGIC   SELECT *
# MAGIC   FROM demo_databricks.silver.crm_customers
# MAGIC   WHERE customer_id IS NOT NULL
# MAGIC   QUALIFY row_number() OVER (PARTITION BY customer_id ORDER BY created_date DESC) = 1
# MAGIC ),
# MAGIC erp_cust AS (
# MAGIC   SELECT customer_number AS cid, birthdate, gender FROM demo_databricks.silver.erp_customers
# MAGIC ),
# MAGIC erp_loc AS (
# MAGIC   SELECT customer_number AS cid, country FROM demo_databricks.silver.erp_locations
# MAGIC )
# MAGIC SELECT
# MAGIC   CAST(row_number() OVER (ORDER BY c.customer_id) AS BIGINT) AS customer_key,  -- surrogate key
# MAGIC   c.customer_id,
# MAGIC   c.customer_number,
# MAGIC   trim(c.first_name) AS first_name,
# MAGIC   trim(c.last_name)  AS last_name,
# MAGIC   concat_ws(' ', trim(c.first_name), trim(c.last_name)) AS full_name,
# MAGIC   coalesce(l.country, 'n/a') AS country,
# MAGIC   coalesce(c.marital_status, 'n/a') AS marital_status,
# MAGIC   CASE WHEN c.gender IS NOT NULL AND c.gender <> 'n/a' THEN c.gender
# MAGIC        ELSE coalesce(e.gender, 'n/a') END AS gender,
# MAGIC   e.birthdate,
# MAGIC   c.created_date
# MAGIC FROM crm c
# MAGIC LEFT JOIN erp_cust e ON c.customer_number = e.cid
# MAGIC LEFT JOIN erp_loc  l ON c.customer_number = l.cid

# COMMAND ----------

# DBTITLE 1,dim_products notes
# MAGIC %md
# MAGIC ## dim_products
# MAGIC Silver keeps every historical version of a product, and honestly the `end_date` column can't be trusted (lots of versions end before they start). Rather than build a shaky SCD2, I keep just the **latest version per `product_number`**. That also guarantees every sales line finds its product.
# MAGIC
# MAGIC Category, subcategory and the maintenance flag come from the ERP category lookup; anything without a match is `n/a`.

# COMMAND ----------

# DBTITLE 1,Build dim_products
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE demo_databricks.gold.dim_products
# MAGIC COMMENT 'Product dimension: one row per product (latest version), enriched with ERP category data.'
# MAGIC AS
# MAGIC WITH latest AS (
# MAGIC   SELECT *
# MAGIC   FROM demo_databricks.silver.crm_products
# MAGIC   QUALIFY row_number() OVER (PARTITION BY product_number ORDER BY start_date DESC, product_id DESC) = 1
# MAGIC )
# MAGIC SELECT
# MAGIC   CAST(row_number() OVER (ORDER BY p.product_number) AS BIGINT) AS product_key,
# MAGIC   p.product_id,
# MAGIC   p.product_number,
# MAGIC   p.product_name,
# MAGIC   p.category_id,
# MAGIC   coalesce(c.category, 'n/a')             AS category,
# MAGIC   coalesce(c.subcategory, 'n/a')          AS subcategory,
# MAGIC   coalesce(c.maintenance_required, 'n/a') AS maintenance_required,
# MAGIC   coalesce(p.product_line, 'n/a')         AS product_line,
# MAGIC   CAST(p.product_cost AS DECIMAL(18,2))   AS product_cost,
# MAGIC   p.start_date
# MAGIC FROM latest p
# MAGIC LEFT JOIN demo_databricks.silver.erp_product_categories c ON p.category_id = c.category_id

# COMMAND ----------

# DBTITLE 1,dim_date notes
# MAGIC %md
# MAGIC ## dim_date
# MAGIC A plain calendar table covering every year that shows up in the order, ship or due dates. It makes year/quarter/month/weekday slicing trivial downstream.

# COMMAND ----------

# DBTITLE 1,Build dim_date
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE demo_databricks.gold.dim_date
# MAGIC COMMENT 'Calendar date dimension covering the sales date range.'
# MAGIC AS
# MAGIC WITH bounds AS (
# MAGIC   -- pad out to whole years so partial years still get every day
# MAGIC   SELECT
# MAGIC     make_date(year(least(min(order_date), min(ship_date), min(due_date))), 1, 1)    AS start_dt,
# MAGIC     make_date(year(greatest(max(order_date), max(ship_date), max(due_date))), 12, 31) AS end_dt
# MAGIC   FROM demo_databricks.silver.crm_sales
# MAGIC ),
# MAGIC days AS (
# MAGIC   SELECT explode(sequence(start_dt, end_dt, INTERVAL 1 DAY)) AS d FROM bounds
# MAGIC )
# MAGIC SELECT
# MAGIC   d AS date,
# MAGIC   CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC   year(d) AS year,
# MAGIC   quarter(d) AS quarter,
# MAGIC   concat(year(d), '-Q', quarter(d)) AS quarter_name,
# MAGIC   month(d) AS month,
# MAGIC   date_format(d, 'MMMM') AS month_name,
# MAGIC   date_format(d, 'yyyy-MM') AS year_month,
# MAGIC   weekofyear(d) AS week_of_year,
# MAGIC   weekday(d) + 1 AS day_of_week,   -- 1 = Monday
# MAGIC   date_format(d, 'EEEE') AS day_name,
# MAGIC   weekday(d) >= 5 AS is_weekend
# MAGIC FROM days

# COMMAND ----------

# DBTITLE 1,fact_sales notes
# MAGIC %md
# MAGIC ## fact_sales
# MAGIC This is the one table where I do a bit of repair work before loading:
# MAGIC * If `price` is null / non-positive, derive it from `sales_amount / quantity`
# MAGIC * If `sales_amount` is null, non-positive or doesn't equal `quantity * price`, recalculate it
# MAGIC * `cost_amount` = quantity x latest product cost
# MAGIC * `gross_profit` = sales - cost
# MAGIC
# MAGIC Rows with no `order_date` are kept. They matter to the revenue totals even though they show up as a blank year later.

# COMMAND ----------

# DBTITLE 1,Build fact_sales
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE demo_databricks.gold.fact_sales
# MAGIC COMMENT 'Sales fact: one row per order line, linked to customer, product and date dimensions.'
# MAGIC AS
# MAGIC WITH s AS (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     CASE WHEN price IS NULL OR price <= 0
# MAGIC          THEN abs(sales_amount) / nullif(quantity, 0)
# MAGIC          ELSE price END AS clean_price
# MAGIC   FROM demo_databricks.silver.crm_sales
# MAGIC ),
# MAGIC s2 AS (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     CASE WHEN sales_amount IS NULL OR sales_amount <= 0 OR sales_amount <> quantity * clean_price
# MAGIC          THEN quantity * clean_price
# MAGIC          ELSE sales_amount END AS clean_sales
# MAGIC   FROM s
# MAGIC )
# MAGIC SELECT
# MAGIC   s2.order_number,
# MAGIC   p.product_key,
# MAGIC   c.customer_key,
# MAGIC   s2.order_date,
# MAGIC   s2.ship_date,
# MAGIC   s2.due_date,
# MAGIC   s2.quantity,
# MAGIC   CAST(s2.clean_price AS DECIMAL(18,2)) AS price,
# MAGIC   CAST(s2.clean_sales AS DECIMAL(18,2)) AS sales_amount,
# MAGIC   CAST(s2.quantity * p.product_cost AS DECIMAL(18,2)) AS cost_amount,
# MAGIC   CAST(s2.clean_sales - s2.quantity * p.product_cost AS DECIMAL(18,2)) AS gross_profit
# MAGIC FROM s2
# MAGIC LEFT JOIN demo_databricks.gold.dim_products  p ON s2.product_number = p.product_number
# MAGIC LEFT JOIN demo_databricks.gold.dim_customers c ON s2.customer_id = c.customer_id

# COMMAND ----------

# DBTITLE 1,Apply column comments
# This is a bit verbose, but the payoff is worth it: Catalog Explorer, Genie and AI/BI all
# become much easier to use when every column explains itself.
COLUMN_COMMENTS = {
    "dim_customers": {
        "customer_key": "Surrogate key of the customer dimension (join key to fact_sales)",
        "customer_id": "CRM customer identifier",
        "customer_number": "CRM business customer number, e.g. AW00011000",
        "first_name": "Customer first name",
        "last_name": "Customer last name",
        "full_name": "Customer first and last name",
        "country": "Customer country of residence (n/a when unknown)",
        "marital_status": "Married, Single or n/a",
        "gender": "Male, Female or n/a",
        "birthdate": "Customer date of birth (NULL when unknown or invalid)",
        "created_date": "Date the customer record was created in CRM",
    },
    "dim_products": {
        "product_key": "Surrogate key of the product dimension (join key to fact_sales)",
        "product_id": "CRM product identifier of the latest product version",
        "product_number": "Business product number, e.g. BK-M18B-40",
        "product_name": "Product name",
        "category_id": "Category code, e.g. BI_MB",
        "category": "Product category (n/a when unknown)",
        "subcategory": "Product subcategory (n/a when unknown)",
        "maintenance_required": "Yes/No: whether the product needs maintenance (n/a when unknown)",
        "product_line": "Mountain, Road, Touring, Other Sales or n/a",
        "product_cost": "Standard unit cost of the latest product version",
        "start_date": "Date the latest product version became effective",
    },
    "dim_date": {
        "date": "Calendar date (join key to fact_sales.order_date)",
        "date_key": "Date as integer yyyyMMdd",
        "year": "Calendar year",
        "quarter": "Calendar quarter number 1-4",
        "quarter_name": "Quarter label, e.g. 2013-Q3",
        "month": "Month number 1-12",
        "month_name": "Month name, e.g. July",
        "year_month": "Year and month, e.g. 2013-07",
        "week_of_year": "ISO week of year",
        "day_of_week": "Day of week number (1 = Monday, 7 = Sunday)",
        "day_name": "Day name, e.g. Monday",
        "is_weekend": "True for Saturday and Sunday",
    },
    "fact_sales": {
        "order_number": "Sales order number; an order has one or more lines",
        "product_key": "FK to dim_products.product_key",
        "customer_key": "FK to dim_customers.customer_key",
        "order_date": "Date the order was placed (FK to dim_date.date)",
        "ship_date": "Date the order was shipped",
        "due_date": "Date the order was due",
        "quantity": "Units sold on the order line",
        "price": "Unit selling price",
        "sales_amount": "Revenue of the order line (quantity * price)",
        "cost_amount": "Cost of the order line (quantity * standard product cost)",
        "gross_profit": "sales_amount - cost_amount",
    },
}

for table, cols in COLUMN_COMMENTS.items():
    for column, comment in cols.items():
        safe = comment.replace("'", "\\'")
        spark.sql(f"ALTER TABLE demo_databricks.gold.{table} ALTER COLUMN `{column}` COMMENT '{safe}'")

# COMMAND ----------

# DBTITLE 1,Constraints notes
# MAGIC %md
# MAGIC ## Primary and foreign keys
# MAGIC Unity Catalog treats these as informational constraints, not hard enforcement. That's fine for this use case: the goal is to document the star schema so downstream tools understand the relationships.

# COMMAND ----------

# DBTITLE 1,Add PK and FK constraints
# MAGIC %sql
# MAGIC ALTER TABLE demo_databricks.gold.dim_customers ALTER COLUMN customer_key SET NOT NULL;
# MAGIC ALTER TABLE demo_databricks.gold.dim_customers ADD CONSTRAINT pk_dim_customers PRIMARY KEY (customer_key);
# MAGIC
# MAGIC ALTER TABLE demo_databricks.gold.dim_products ALTER COLUMN product_key SET NOT NULL;
# MAGIC ALTER TABLE demo_databricks.gold.dim_products ADD CONSTRAINT pk_dim_products PRIMARY KEY (product_key);
# MAGIC
# MAGIC ALTER TABLE demo_databricks.gold.dim_date ALTER COLUMN date SET NOT NULL;
# MAGIC ALTER TABLE demo_databricks.gold.dim_date ADD CONSTRAINT pk_dim_date PRIMARY KEY (date);
# MAGIC
# MAGIC ALTER TABLE demo_databricks.gold.fact_sales ADD CONSTRAINT fk_sales_customer   FOREIGN KEY (customer_key) REFERENCES demo_databricks.gold.dim_customers;
# MAGIC ALTER TABLE demo_databricks.gold.fact_sales ADD CONSTRAINT fk_sales_product    FOREIGN KEY (product_key)  REFERENCES demo_databricks.gold.dim_products;
# MAGIC ALTER TABLE demo_databricks.gold.fact_sales ADD CONSTRAINT fk_sales_order_date FOREIGN KEY (order_date)   REFERENCES demo_databricks.gold.dim_date;

# COMMAND ----------

# DBTITLE 1,Data quality checks notes
# MAGIC %md
# MAGIC ## Built-in checks
# MAGIC If any of these return a non-zero `issues` count, something is off and I stop trusting the model until I understand why.

# COMMAND ----------

# DBTITLE 1,Validate gold tables
# MAGIC %sql
# MAGIC SELECT 'dim_customers duplicate keys' AS check, count(*) - count(DISTINCT customer_key) AS issues FROM demo_databricks.gold.dim_customers
# MAGIC UNION ALL SELECT 'dim_customers duplicate customer_id', count(*) - count(DISTINCT customer_id) FROM demo_databricks.gold.dim_customers
# MAGIC UNION ALL SELECT 'dim_products duplicate product_number', count(*) - count(DISTINCT product_number) FROM demo_databricks.gold.dim_products
# MAGIC UNION ALL SELECT 'fact_sales rows lost vs silver', (SELECT count(*) FROM demo_databricks.silver.crm_sales) - count(*) FROM demo_databricks.gold.fact_sales
# MAGIC UNION ALL SELECT 'fact_sales missing customer_key', count_if(customer_key IS NULL) FROM demo_databricks.gold.fact_sales
# MAGIC UNION ALL SELECT 'fact_sales missing product_key', count_if(product_key IS NULL) FROM demo_databricks.gold.fact_sales
# MAGIC UNION ALL SELECT 'fact_sales order_date not in dim_date', count(*) FROM demo_databricks.gold.fact_sales f LEFT ANTI JOIN demo_databricks.gold.dim_date d ON f.order_date = d.date WHERE f.order_date IS NOT NULL
# MAGIC UNION ALL SELECT 'fact_sales invalid amounts', count_if(sales_amount IS NULL OR sales_amount <= 0 OR price <= 0 OR quantity <= 0 OR sales_amount <> quantity * price) FROM demo_databricks.gold.fact_sales
# MAGIC UNION ALL SELECT 'fact_sales duplicate order lines', count(*) FROM (SELECT order_number, product_key FROM demo_databricks.gold.fact_sales GROUP BY ALL HAVING count(*) > 1)

# COMMAND ----------

# DBTITLE 1,Preview business output
# MAGIC %sql
# MAGIC -- Quick preview: if the model is sensible, this should look like a normal business summary.
# MAGIC SELECT d.year, c.country, p.category,
# MAGIC        count(DISTINCT f.order_number) AS orders,
# MAGIC        sum(f.sales_amount) AS revenue,
# MAGIC        sum(f.gross_profit) AS gross_profit
# MAGIC FROM demo_databricks.gold.fact_sales f
# MAGIC JOIN demo_databricks.gold.dim_customers c ON f.customer_key = c.customer_key
# MAGIC JOIN demo_databricks.gold.dim_products  p ON f.product_key  = p.product_key
# MAGIC JOIN demo_databricks.gold.dim_date      d ON f.order_date   = d.date
# MAGIC GROUP BY ALL
# MAGIC ORDER BY d.year, revenue DESC

# COMMAND ----------

# DBTITLE 1,Metric view notes
# MAGIC %md
# MAGIC ## Metric view: sales_metrics
# MAGIC This is the semantic layer for the whole project. The star schema is great for analysts, but the metric view is even better for BI and GenAI because it centralises the KPI definitions:
# MAGIC * revenue
# MAGIC * cost
# MAGIC * gross profit
# MAGIC * gross margin %
# MAGIC * units sold
# MAGIC * order count
# MAGIC * customer count
# MAGIC * average order value
# MAGIC * revenue per customer
# MAGIC
# MAGIC All of them are defined once, with many-to-one joins back to the dimensions so they don't double count.

# COMMAND ----------

# DBTITLE 1,Create sales_metrics metric view
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW demo_databricks.gold.sales_metrics
# MAGIC WITH METRICS
# MAGIC LANGUAGE YAML
# MAGIC AS $$
# MAGIC   version: 1.1
# MAGIC   comment: Sales KPIs (revenue, cost, profit, orders, customers) by customer, product and calendar attributes. One row in the source = one order line.
# MAGIC   source: demo_databricks.gold.fact_sales
# MAGIC   joins:
# MAGIC     - name: customers
# MAGIC       source: demo_databricks.gold.dim_customers
# MAGIC       on: source.customer_key = customers.customer_key
# MAGIC       cardinality: many_to_one
# MAGIC       rely:
# MAGIC         at_most_one_match: true
# MAGIC     - name: products
# MAGIC       source: demo_databricks.gold.dim_products
# MAGIC       on: source.product_key = products.product_key
# MAGIC       cardinality: many_to_one
# MAGIC       rely:
# MAGIC         at_most_one_match: true
# MAGIC     - name: dates
# MAGIC       source: demo_databricks.gold.dim_date
# MAGIC       on: source.order_date = dates.`date`
# MAGIC       cardinality: many_to_one
# MAGIC       rely:
# MAGIC         at_most_one_match: true
# MAGIC   dimensions:
# MAGIC     - name: order_date
# MAGIC       expr: source.order_date
# MAGIC     - name: order_month
# MAGIC       expr: DATE_TRUNC('MONTH', source.order_date)
# MAGIC       format:
# MAGIC         type: date
# MAGIC         date_format: locale_short_month
# MAGIC       synonyms:
# MAGIC         - month
# MAGIC     - name: order_year
# MAGIC       expr: dates.year
# MAGIC       synonyms:
# MAGIC         - year
# MAGIC     - name: order_quarter
# MAGIC       expr: dates.quarter_name
# MAGIC       comment: Calendar quarter label, e.g. 2013-Q3
# MAGIC       synonyms:
# MAGIC         - quarter
# MAGIC     - name: order_day_name
# MAGIC       expr: dates.day_name
# MAGIC       synonyms:
# MAGIC         - weekday
# MAGIC     - name: is_weekend
# MAGIC       expr: dates.is_weekend
# MAGIC     - name: customer_name
# MAGIC       expr: customers.full_name
# MAGIC     - name: country
# MAGIC       expr: customers.country
# MAGIC       synonyms:
# MAGIC         - market
# MAGIC         - region
# MAGIC     - name: gender
# MAGIC       expr: customers.gender
# MAGIC     - name: marital_status
# MAGIC       expr: customers.marital_status
# MAGIC     - name: product_name
# MAGIC       expr: products.product_name
# MAGIC     - name: category
# MAGIC       expr: products.category
# MAGIC       synonyms:
# MAGIC         - product category
# MAGIC     - name: subcategory
# MAGIC       expr: products.subcategory
# MAGIC     - name: product_line
# MAGIC       expr: products.product_line
# MAGIC   measures:
# MAGIC     - name: total_revenue
# MAGIC       expr: SUM(source.sales_amount)
# MAGIC       format:
# MAGIC         type: currency
# MAGIC         currency_code: USD
# MAGIC         abbreviation: compact
# MAGIC       synonyms:
# MAGIC         - revenue
# MAGIC         - sales
# MAGIC         - turnover
# MAGIC     - name: total_cost
# MAGIC       expr: SUM(source.cost_amount)
# MAGIC       comment: Quantity times the latest standard product cost
# MAGIC       format:
# MAGIC         type: currency
# MAGIC         currency_code: USD
# MAGIC         abbreviation: compact
# MAGIC     - name: gross_profit
# MAGIC       expr: SUM(source.gross_profit)
# MAGIC       comment: Revenue minus cost, based on the latest standard product cost
# MAGIC       format:
# MAGIC         type: currency
# MAGIC         currency_code: USD
# MAGIC         abbreviation: compact
# MAGIC       synonyms:
# MAGIC         - profit
# MAGIC         - margin amount
# MAGIC     - name: gross_margin_pct
# MAGIC       display_name: Gross Margin %
# MAGIC       expr: MEASURE(gross_profit) / MEASURE(total_revenue)
# MAGIC       format:
# MAGIC         type: percentage
# MAGIC         decimal_places:
# MAGIC           type: exact
# MAGIC           places: 1
# MAGIC       synonyms:
# MAGIC         - margin
# MAGIC         - profit margin
# MAGIC     - name: units_sold
# MAGIC       expr: SUM(source.quantity)
# MAGIC       synonyms:
# MAGIC         - quantity
# MAGIC     - name: order_count
# MAGIC       expr: COUNT(DISTINCT source.order_number)
# MAGIC       comment: Distinct sales orders (an order can have several lines)
# MAGIC       synonyms:
# MAGIC         - orders
# MAGIC         - number of orders
# MAGIC     - name: order_line_count
# MAGIC       expr: COUNT(1)
# MAGIC     - name: customer_count
# MAGIC       expr: COUNT(DISTINCT source.customer_key)
# MAGIC       comment: Distinct customers who placed at least one order
# MAGIC       synonyms:
# MAGIC         - customers
# MAGIC         - buyers
# MAGIC     - name: avg_order_value
# MAGIC       display_name: Average Order Value
# MAGIC       expr: MEASURE(total_revenue) / MEASURE(order_count)
# MAGIC       format:
# MAGIC         type: currency
# MAGIC         currency_code: USD
# MAGIC         decimal_places:
# MAGIC           type: exact
# MAGIC           places: 2
# MAGIC       synonyms:
# MAGIC         - AOV
# MAGIC     - name: revenue_per_customer
# MAGIC       expr: MEASURE(total_revenue) / MEASURE(customer_count)
# MAGIC       format:
# MAGIC         type: currency
# MAGIC         currency_code: USD
# MAGIC         decimal_places:
# MAGIC           type: exact
# MAGIC           places: 2
# MAGIC $$

# COMMAND ----------

# DBTITLE 1,Query sales_metrics
# MAGIC %sql
# MAGIC -- A simple smoke test so anyone reading the notebook can see how to query the metric view.
# MAGIC SELECT
# MAGIC   order_year,
# MAGIC   category,
# MAGIC   MEASURE(total_revenue)    AS total_revenue,
# MAGIC   MEASURE(gross_profit)     AS gross_profit,
# MAGIC   MEASURE(gross_margin_pct) AS gross_margin_pct,
# MAGIC   MEASURE(order_count)      AS order_count,
# MAGIC   MEASURE(customer_count)   AS customer_count,
# MAGIC   MEASURE(avg_order_value)  AS avg_order_value
# MAGIC FROM demo_databricks.gold.sales_metrics
# MAGIC GROUP BY ALL
# MAGIC ORDER BY order_year, total_revenue DESC