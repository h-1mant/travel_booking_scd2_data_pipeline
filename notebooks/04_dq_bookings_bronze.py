# Databricks notebook source
# DBTITLE 1,imports
import os
os.environ["SPARK_VERSION"] = "3.5"

from pydeequ.checks import Check, CheckLevel
from pydeequ.verification import VerificationSuite, VerificationResult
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

# DBTITLE 1,pydeequ checks
#create ops schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops")

#create dq_results table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalog}.ops.dq_results (
        business_date DATE,
        dataset STRING,
        check_name STRING,
        status STRING,
        constraint STRING,
        message STRING,
        recorded_at TIMESTAMP
    )          
    USING DELTA
""")

#filter bronze table for only current arrival date
src = spark.table(f"{catalog}.bronze.bookings")

#instantiate a Check Class -- define checks
check = (
    Check(spark_session=spark,level=CheckLevel.Error, description="Bookings Data Quality Checks")
    .hasSize(lambda rows: rows > 0)         #check if df has any rows
    .isComplete("customer_id")              #check for nulls in customer_id
    .isComplete("booking_id")               #check for nulls in booking_id
    .isNonNegative("amount")                #check if amount is valid
    .isNonNegative("quantity")              #check if quantity is valid 
    .isNonNegative("discount")              #check if discount is valid
)

#create a Verification Suite
result = VerificationSuite(spark).onData(src).addCheck(check).run()
df = VerificationResult.checkResultsAsDataFrame(spark, result)

display(df)

#add custom columns for dq_results table
out = (
    df
    .withColumn("business_date". F.to_date(F.lit(arrival_date)))
    .withColumn("dataset", F.lit("bookings"))
    .withColumn("recorded_at", F.current_timestamp())
)

#filter columns and merge selected columns with dq_results table schema
out.select("business_date","dataset","check","check_status","constraint","constraint_status","constraint_message","recorded_at") \
    .write.mode('append').option("mergeSchema","true").saveAsTable(f"{catalog}.ops.dq_results")

if result.status != 'Success':
    raise ValueError("DQ failed for bookings")

print("Booking DQ Passed")