# Databricks notebook source
# DBTITLE 1,imports
import datetime as dt
import pyspark.sql.functions as F
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,read parameters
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

# DBTITLE 1,read customers_raw
#define customers raw file path
customers_path = f"{base_volume}/customers_data/customers_{arrival_date}.csv"

#read customers raw data
customers_df = (
    spark.read
    .format('csv')
    .option('header',True)
    .option('inferSchema',True)
    .option('quote',"\"")
    .option("multiLine",True)
    .load(customers_path)
)

#add processing metadata
customers_df = customers_df.withColumn("ingestion_timestamp",F.current_timestamp()) \
                         .withColumn("business_date",F.lit(arrival_date))

# COMMAND ----------

# DBTITLE 1,define strcuture for SCD2 merge
out = (
    customers_df
        .withColumn(
            "valid_from", 
            F.to_date(F.lit(arrival_date))
        )
        .withColumn(
            "valid_to", 
            F.to_date(F.lit("9999-12-31"))
        )
        .withColumn(
            "is_current",
            F.lit(True)
        )
)

# COMMAND ----------

# DBTITLE 1,load into bookings_bronze
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze")

out.write.format("delta").mode("append").saveAsTable(f"{catalog}.bronze.customers")

# COMMAND ----------

# DBTITLE 1,run logs
ingested_rows = out.count()
dbutils.notebook.run(path="./utils", timeout_seconds= 60, arguments={
    "catalog": catalog, 
    "arrival_date": arrival_date,
    "stage_name": "ingest_customers_raw_to_bronze",
    "comments": f"ingested rows: {ingested_rows}"
})