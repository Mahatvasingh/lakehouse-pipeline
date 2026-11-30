# E-commerce Lakehouse Pipeline

A batch data pipeline built with **PySpark** and **Delta Lake** on **Databricks**, following the **medallion architecture** (bronze, silver, gold). It ingests messy e-commerce order data, cleans and validates it, deduplicates it, and produces analytics-ready tables.

![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)

---

## Overview

Real source data is rarely clean. This project simulates that: it generates 50,000 raw order records containing duplicate order IDs, invalid or non-numeric prices, missing quantities, missing cities, and inconsistent city spellings. The pipeline then turns that raw data into trusted tables with a clear separation between raw, cleaned, and business-level data.

## Architecture

```mermaid
flowchart LR
    A[Synthetic raw orders<br/>50,000 records] --> B[(Bronze<br/>bronze_orders)]
    B --> C{Validate &<br/>Deduplicate}
    C -->|valid| D[(Silver<br/>silver_orders)]
    C -->|invalid| E[(Rejected<br/>silver_orders_rejected)]
    D --> F[(Gold<br/>gold_daily_revenue)]
    D --> G[(Gold<br/>gold_top_customers_by_city)]
    F --> H[(Gold<br/>gold_rolling_revenue)]
```

| Layer | Table(s) | Purpose |
|-------|----------|---------|
| Bronze | `bronze_orders` | Raw data stored as received, plus ingestion metadata |
| Silver | `silver_orders`, `silver_orders_rejected` | Cleaned, typed, validated, deduplicated data, and an audit table of rejected rows |
| Gold | `gold_daily_revenue`, `gold_top_customers_by_city`, `gold_rolling_revenue` | Aggregates ready for reporting and analysis |

## Pipeline details

### 1. Raw data generation
Orders contain `order_id`, `customer_id`, `category`, `price`, `quantity`, `order_date` and `city`. Data problems are included on purpose:
- Duplicate `order_id` values
- Missing, negative, and non-numeric prices (for example `"abc"` or `"-50"`)
- Missing quantities and cities
- City names with inconsistent casing and whitespace (`"delhi "`, `"MUMBAI"`)

### 2. Bronze layer
- Writes the raw data to a Delta table without changing the values
- Adds `_ingested_at` (timestamp) and `_source` (origin of the data) for lineage

### 3. Silver layer
- **Type casting:** `price` to double, `order_date` to date
- **Standardization:** trims and title-cases `city`
- **Validation rules:** a row is valid only if `price > 0`, `quantity` is not null, `city` is not null, and `order_date` is not null
- **Rejected rows** are written to `silver_orders_rejected` instead of being dropped, so data loss can be audited
- **Deduplication:** keeps one row per `order_id` using `row_number()` over a window ordered by `_ingested_at` descending
- **Derived column:** `revenue = price * quantity`
- Prints a data-quality summary: bronze, silver and rejected row counts

### 4. Gold layer
- **`gold_daily_revenue`:** revenue and distinct order count by date and category
- **`gold_top_customers_by_city`:** the top 5 customers by revenue in each city, using `rank()` over a window partitioned by city
- **`gold_rolling_revenue`:** a rolling revenue sum per category over a window of the current and previous 6 daily rows (`rowsBetween(-6, 0)`)

## Concepts demonstrated
- Medallion architecture (bronze, silver, gold)
- Delta Lake tables (ACID transactions, schema enforcement)
- PySpark DataFrame transformations and lazy evaluation
- Window functions: `row_number`, `rank`, rolling aggregates
- Data validation and data-quality auditing
- Deduplication strategies
- Spark SQL on top of Delta tables

## Tech stack
Python, PySpark, Spark SQL, Delta Lake, Databricks

## How to run
1. Sign up for the free Databricks edition and open your workspace.
2. Go to **Workspace > Import** and upload `lakehouse_pipeline.py`. The `# COMMAND ----------` markers split it into notebook cells automatically.
3. Attach the notebook to compute and click **Run all**.
4. Check **Catalog** for the output tables.

## Example queries

```sql
-- Revenue by category
SELECT category, ROUND(SUM(revenue), 2) AS revenue
FROM gold_daily_revenue
GROUP BY category
ORDER BY revenue DESC;

-- Top customers in a city
SELECT * FROM gold_top_customers_by_city
WHERE city = 'Delhi'
ORDER BY rank_in_city;

-- Why were rows rejected?
SELECT COUNT(*) AS rejected_rows FROM silver_orders_rejected;
```

## Results
Add screenshots of the row counts and the final revenue query in a `screenshots/` folder, then link them here:

`![Pipeline output](screenshots/output.png)`

## Design decisions
- **Rejected rows are kept**, not discarded, so data quality can be audited and the rules improved over time.
- **Bronze stays untouched**, so the silver and gold layers can always be rebuilt from the raw data.
- **Delta over plain Parquet** for transactional writes and schema enforcement.
- **Window-based deduplication** keeps the most recently ingested record for each order.

## Known limitations and possible extensions
- Currently a full-refresh batch run (tables are overwritten). An incremental load using Delta `MERGE INTO` is a natural next step.
- The rolling revenue uses the previous 6 rows per category, which equals 7 calendar days only when every day has data.
- Possible extensions: scheduling as a Databricks Job, partitioning gold tables by date, exposing gold tables through an API, and adding a natural-language query layer on top.

## Author
**Mahatva Singh**: [GitHub](https://github.com/Mahatvasingh) | [LinkedIn](https://linkedin.com/in/mahatva-singh-223a7827b)
