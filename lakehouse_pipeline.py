# Databricks notebook source
# MAGIC %md
# MAGIC # E-commerce Lakehouse Pipeline (Bronze -> Silver -> Gold)
# MAGIC PySpark + Delta Lake on Databricks. Self-contained: generates its own raw data, so no downloads needed.

# COMMAND ----------
from pyspark.sql import functions as F, Window
from pyspark.sql.types import *
import random, datetime

# COMMAND ----------
# MAGIC %md ## 1. Generate messy raw data (simulates a source system)

# COMMAND ----------
random.seed(42)
cities = ["Delhi", "Mumbai", "Bengaluru", "Noida", "delhi ", "MUMBAI", None]
cats = ["Electronics", "Fashion", "Home", "Books", "Grocery"]
base = datetime.date(2026, 1, 1)
rows = []
for i in range(50000):
    rows.append((
        f"ORD{random.randint(1, 48000)}",                      # duplicates on purpose
        f"CUST{random.randint(1, 3000)}",
        random.choice(cats),
        random.choice([None, "199", "499.5", "1299", "-50", "abc", "2499"]),  # dirty price
        random.choice([1, 2, 3, None]),
        str(base + datetime.timedelta(days=random.randint(0, 150))),
        random.choice(cities),
    ))
raw_schema = StructType([StructField(c, StringType() if c not in ("quantity",) else IntegerType(), True)
    for c in ["order_id", "customer_id", "category", "price", "quantity", "order_date", "city"]])
raw_df = spark.createDataFrame(rows, raw_schema)

# COMMAND ----------
# MAGIC %md ## 2. Bronze: land raw data as-is, add ingestion metadata

# COMMAND ----------
bronze = (raw_df
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source", F.lit("synthetic_orders_api")))
bronze.write.format("delta").mode("overwrite").saveAsTable("bronze_orders")
print("bronze rows:", spark.table("bronze_orders").count())

# COMMAND ----------
# MAGIC %md ## 3. Silver: clean, type, validate, deduplicate

# COMMAND ----------
b = spark.table("bronze_orders")
typed = (b
    .withColumn("price", F.col("price").cast("double"))
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("city", F.initcap(F.trim("city"))))

valid_cond = (F.col("price") > 0) & F.col("quantity").isNotNull() & F.col("city").isNotNull() & F.col("order_date").isNotNull()
valid = typed.filter(valid_cond)
rejected = typed.filter(~valid_cond)            # keep bad rows for auditing, don't silently drop

w = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").desc())
silver = (valid.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
    .withColumn("revenue", F.round(F.col("price") * F.col("quantity"), 2)))

silver.write.format("delta").mode("overwrite").saveAsTable("silver_orders")
rejected.write.format("delta").mode("overwrite").saveAsTable("silver_orders_rejected")

# data quality report
print("bronze:", b.count(), "| silver:", silver.count(), "| rejected:", rejected.count())

# COMMAND ----------
# MAGIC %md ## 4. Gold: business-level aggregates

# COMMAND ----------
s = spark.table("silver_orders")

daily_rev = (s.groupBy("order_date", "category")
    .agg(F.sum("revenue").alias("revenue"), F.countDistinct("order_id").alias("orders")))
daily_rev.write.format("delta").mode("overwrite").saveAsTable("gold_daily_revenue")

w2 = Window.partitionBy("city").orderBy(F.col("total_revenue").desc())
top_customers = (s.groupBy("city", "customer_id").agg(F.sum("revenue").alias("total_revenue"))
    .withColumn("rank_in_city", F.rank().over(w2)).filter("rank_in_city <= 5"))
top_customers.write.format("delta").mode("overwrite").saveAsTable("gold_top_customers_by_city")

# 7-day rolling revenue per category (window function)
w3 = Window.partitionBy("category").orderBy("order_date").rowsBetween(-6, 0)
rolling = daily_rev.withColumn("rolling_7d_revenue", F.sum("revenue").over(w3))
rolling.write.format("delta").mode("overwrite").saveAsTable("gold_rolling_revenue")

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT category, ROUND(SUM(revenue),2) AS revenue FROM gold_daily_revenue GROUP BY category ORDER BY revenue DESC
