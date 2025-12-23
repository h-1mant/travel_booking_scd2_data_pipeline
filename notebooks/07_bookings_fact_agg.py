# Databricks notebook source
# DBTITLE 1,imports
from pyspark.sql import functions as F
import datetime as dt

# COMMAND ----------

# DBTITLE 1,read params
##read parameters
try:
    catalog = dbutils.widgets.get("catalog")
except Exception:
    catalog = "travel_bookings"

try:
    schema = dbutils.widgets.get("schema")
except Exception:
    schema = "default"

try:
    base_volume = dbutils.widgets.get("base_volume")
except Exception:
    base_volume = f"/Volumes/{catalog}/{schema}/data"

try:
    arrival_date = dbutils.widgets.get("arrival_date")
except Exception:
    arrival_date = dt.date.today().strftime("%Y-%m-%d")

# COMMAND ----------

# DBTITLE 1,join bookings with customer_dim and perform aggregations
#define source table path
bookings_path = f"{catalog}.bronze.bookings"

#read source table
bookings = spark.table(bookings_path).where(F.col("business_date") == F.to_date(F.lit(arrival_date)))

#fetch active records from customer_dim
customers_dim = spark.sql(f"""
    SELECT customer_sk, customer_id
    FROM {bookings_path}
    WHERE is_current = true                        
""")

#join bookings with customers_dim containing active records (on customer_id)
bookings_enriched = (
    bookings.join(customers_dim, F.col("bookings.customer_id") == F.col("customers_dim."), "left")
    .withColumn("customer_sk", F.col("customers_dim.customer_sk")) 
)

#select relevant columns for downstream aggregation
bookings_enriched_for_agg = bookings_enriched.select(
    F.col("booking_id"),
    F.col("bookings.customer_id").alias("customer_id"),
    F.col("customer_sk"),
    F.col("business_date"),
    F.col("booking_type"),
    F.col("amount"),
    F.col("discount"),
    F.col("quantity")
)

# Aggregate booking data to daily grain by booking_type, customer, and date
# Calculates total amount (after discount) and total quantity
# Daily grain provides idempotent processing and business-friendly aggregation
agg = (
    bookings_enriched_for_agg.groupBy("booking_type", "customer_sk", "customer_id", "business_date")
    .agg(F.sum(F.col("amount") - F.col("discount")).alias("total_amount_paid"),
         F.sum(F.sum("quantity")).alias("total_quantity"))
)

# COMMAND ----------

# DBTITLE 1,merge into fact table
#define target table path
tgt_path = f"{catalog}.{schema}.booking_fact"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

#create tgt table if not exists, allow schema evolution
if not spark.catalog.tableExists(tgt_path):
    a = agg.limit(0)
    a.write.format("delta").option("mergeSchema", "true").saveAsTable(tgt_path)

#merge daily aggregation into fact table
#use business key: (booking_type, customer_sk, business_date)
#<=> is null-safe equality checks i.e NULL <=> NULL is TRUE
agg.createOrReplaceTempView("src")
spark.sql(f"""
    MERGE INTO {tgt_path} tgt
    USING src
    ON tgt.booking_type = src.booking_type
    AND tgt.customer_sk <=> src.customer_sk
    AND tgt.business_date = src.business_date
    WHEN MATCHED THEN
        UPDATE SET 
            tgt.total_amount_paid = src.total_amount_paid,
            tgt.total_quantity = src.total_quantity,
            tgt.customer_id = src.customer_id
    WHEN NOT MATCHED THEN
        INSERT *
""")

print("Fact build complete (daily grain, surrogate key)")