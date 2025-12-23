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

# DBTITLE 1,read bookings_raw
#define bookings raw file path
bookings_path = f"{base_volume}/booking_data/bookings_{arrival_date}.csv"

#read bookings raw data
bookings_df = (
    spark.read
    .format('csv')
    .option('header',True)
    .option('inferSchema',True)
    .option('quote',"\"")
    .option("multiLine",True)
    .load(bookings_path)
)

#add processing metadata
bookings_df = bookings_df.withColumn("ingestion_timestamp",F.current_timestamp()) \
                         .withColumn("business_date",F.lit(arrival_date))

# COMMAND ----------

# DBTITLE 1,load into bookings_bronze
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze")

bookings_df.write.format("delta").mode("append").saveAsTable(f"{catalog}.bronze.bookings")

# COMMAND ----------

# DBTITLE 1,init logs
ingested_rows = bookings_df.count()
dbutils.notebook.run(path="./utils", timeout_seconds= 60, arguments={
    "catalog": catalog, 
    "arrival_date": arrival_date,
    "stage_name": "ingest_bookings_raw_to_bronze",
    "comments": f"ingested rows: {ingested_rows}"
})