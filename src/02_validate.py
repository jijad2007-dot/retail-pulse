# Databricks notebook source
# MAGIC %md
# MAGIC # RetailPulse - 02 Validation
# MAGIC Business checks that run after every pipeline update. The notebook fails if a check fails.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "retail_pulse"


def T(name):
    return f"{CATALOG}.{SCHEMA}.{name}"


MAX_REJECTION_RATE_PCT = 20.0   # more rejected rows than this means something is wrong upstream
MAX_AGE_MINUTES = 24 * 60       # newest order must be less than one day old

results = []


def check(name, passed, detail):
    results.append((name, bool(passed), str(detail)))
    print(("PASS" if passed else "FAIL"), "-", name, "-", detail)


# COMMAND ----------

bronze = spark.table(T("bronze_orders"))
silver = spark.table(T("silver_orders"))
quarantine = spark.table(T("silver_orders_quarantine"))

silver_rows = silver.count()
quarantine_rows = quarantine.count()
bronze_unique_orders = bronze.select("order_id").distinct().count()

# 1. Data arrived
check("silver_has_rows", silver_rows > 0, f"{silver_rows} rows")

# 2. No rule violations reached Silver
bad_rows = silver.where(
    "order_id IS NULL OR customer_id IS NULL OR quantity <= 0 OR unit_price <= 0"
).count()
check("silver_has_no_bad_rows", bad_rows == 0, f"{bad_rows} bad rows")

# 3. No duplicate orders in Silver
duplicates = silver_rows - silver.select("order_id").distinct().count()
check("silver_has_no_duplicates", duplicates == 0, f"{duplicates} duplicate order ids")

# 4. Nothing was lost: every unique Bronze order is either in Silver or in quarantine
check(
    "bronze_equals_silver_plus_quarantine",
    bronze_unique_orders == silver_rows + quarantine_rows,
    f"bronze={bronze_unique_orders}, silver={silver_rows}, quarantine={quarantine_rows}",
)

# 5. Rejection rate is under the limit
rejection_rate = round(quarantine_rows * 100.0 / max(silver_rows + quarantine_rows, 1), 2)
check(
    "rejection_rate_under_limit",
    rejection_rate <= MAX_REJECTION_RATE_PCT,
    f"{rejection_rate}% (limit {MAX_REJECTION_RATE_PCT}%)",
)

# 6. Freshness: the newest order is recent
age_minutes = silver.agg(
    ((F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.max("order_ts"))) / 60).alias("m")
).first()["m"]
check("data_is_fresh", age_minutes is not None and age_minutes <= MAX_AGE_MINUTES,
      f"newest order is {round(age_minutes or 0, 1)} minutes old")

# 7. Gold agrees with Silver
silver_revenue = silver.agg(F.sum("order_amount")).first()[0]
gold_revenue = spark.table(T("gold_sales_by_category")).agg(F.sum("revenue")).first()[0]
check("gold_revenue_matches_silver", abs(silver_revenue - gold_revenue) <= 0.05,
      f"silver={round(silver_revenue, 2)}, gold={round(gold_revenue, 2)}")

gold_orders = spark.table(T("gold_sales_by_city")).agg(F.sum("orders")).first()[0]
check("gold_orders_match_silver", gold_orders == silver_rows,
      f"silver={silver_rows}, gold={gold_orders}")

# Save the results, so the history of checks can be queried and charted
run_time = datetime.now(timezone.utc)
(spark.createDataFrame(
    [(run_time, name, passed, detail) for name, passed, detail in results],
    "checked_at timestamp, check_name string, passed boolean, detail string")
    .write.mode("append").saveAsTable(T("dq_check_results")))

display(spark.table(T("dq_check_results")).orderBy(F.col("checked_at").desc()).limit(20))

failed = [name for name, passed, _ in results if not passed]
if failed:
    raise Exception(f"Data validation failed: {failed}")
print("All checks passed.")