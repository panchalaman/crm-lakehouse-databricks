![Profile Views](https://komarev.com/ghpvc/?username=panchalaman&color=6c63ff&style=flat-square&label=Profile+Views)
# 🏗️ CRM Sales Lakehouse in Azure Databricks

Welcome to the **CRM Sales Lakehouse**! I built this project over 15 days to step away from basic tutorials and experience what it actually takes to engineer a production-ready data product from scratch. 

The goal was to take messy, real-world-style CRM and ERP extracts (covering $29.4M in sales and 27.6K orders) and build a fully automated, governed, and AI-ready BI system on top of it. Oh, and I tracked the cloud footprint carefully—the entire build cost exactly €30.74 in Azure Databricks.

## 🚀 The TL;DR
* **Tech Stack:** Azure Databricks, PySpark, Databricks SQL, Unity Catalog, Lakeflow Jobs, AI/BI Genie, Lakeflow Designer.
* **Architecture:** Medallion (Bronze -> Silver -> Gold) + Unity Catalog Semantic Layer.
* **Orchestration:** A Serverless Lakeflow Job that processes 1.9M+ rows in about 3 minutes.
* **Data Quality:** A strict DQ gate with 21 automated checks. If critical checks fail, the pipeline halts before bad data hits the dashboards.

## 🧠 What I Learned & Implemented

Instead of just moving data from A to B, I focused on the engineering patterns that make a data platform reliable:

1. **Robust Silver Transformations:** Real data is messy. I wrote PySpark jobs to handle missing prices (deriving them from sales/quantity), fix malformed integer dates (e.g., `20101229`), decode single-letter CRM statuses, and resolve mismatched primary keys between the CRM and ERP systems.
2. **Kimball Star Schema (Gold):** Modeled a clean star schema (`fact_sales`, `dim_customers`, `dim_products`, `dim_date`) with informational primary and foreign keys stored in Unity Catalog to help downstream AI agents understand the joins.
3. **Hard Data Quality Gates:** Built a custom testing framework. Every run executes 21 checks (row reconciliation, referential integrity, null checks). Errors block the pipeline; warnings are logged to an audit table (`ops.dq_results`).
4. **Governed Semantic Layer:** Created `gold.sales_metrics` using Unity Catalog Metric Views. I defined KPIs (Revenue, Gross Profit, Margins) in one place so that a dashboard, an analyst writing SQL, and an AI Genie Agent all return the exact same numbers.
5. **AI/BI & Lakeflow Designer:** Connected a Genie Agent directly to the Gold layer and benchmarked it against 10 ground-truth SQL questions to verify LLM accuracy. Finally, I visualized the data using a 4-page production dashboard.

## 📂 Repository Structure

The code is organized to mirror the execution order of the Lakeflow DAG:

```text
├── 01_silver_crm_customers.py     # Cleans CRM customer info (trims whitespace, decodes status)
├── 02_silver_crm_products.py      # Cleans product master, splits packed product keys
├── 03_silver_crm_sales.py         # Ingests sales lines, repairs bad dates and missing prices
├── 04_silver_erp.py               # Normalizes ERP demographics & locations to match CRM keys
├── 05_gold_sales_model.py         # Builds the Star Schema & UC Metric Views (The Semantic Layer)
├── 06_data_quality_checks.py      # The DQ Gate: runs 21 checks, logs to ops.dq_results
└── 07_sales_performance_report.py # Final stakeholder report querying the metric view
```

## 🛠️ Deep Dive into the Code

### The Data Quality Gate (`06_data_quality_checks.py`)
This is the safety net for the project. Before the final reports refresh, this notebook verifies that rows haven't been lost between Bronze and Silver, that surrogate keys in the Gold dimensions are unique, and that profit margins aren't calculating against negative quantities. 

### The Semantic Layer (`05_gold_sales_model.py`)
I highly recommend checking out the YAML definition of the Metric View in this notebook. By attaching metadata, synonyms (e.g., mapping "turnover" to "revenue"), and display formatting directly into Unity Catalog, the data is instantly ready for natural language querying via Databricks Genie.

## 🎯 Next Steps

Building this solo pushed my limits, but it also made me realize how much faster I will grow when surrounded by a collaborative engineering team. My immediate next goal is to pass the **Databricks Certified Data Engineer Professional** exam. Beyond that, I want to dive deeper into advanced structured streaming patterns and enterprise-scale CI/CD.

I am actively looking for a junior Data Engineering role where I can bring this hands-on builder mindset. If your team is hiring, let's connect on [LinkedIn](https://www.linkedin.com/in/amanpanchal83/)!
