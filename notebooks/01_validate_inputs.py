# Databricks notebook source
# DBTITLE 1,imports
import datetime as dt
import pyspark.sql.functions as F

# COMMAND ----------

# DBTITLE 1,Input Parameter Validation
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

#define file paths from parameters
bookings_path = f"{base_volume}/booking_data/bookings_{arrival_date}.csv"
customers_path = f"{base_volume}/customers_data/customers_{arrival_date}.csv"

#record missing files, if any
missing = []
try:
    dbutils.fs.ls(bookings_path)
except Exception:
    missing.append(bookings_path)

try:
    dbutils.fs.ls(customers_path)
except Exception:
    missing.append(customers_path)

if missing:
    raise FileNotFoundError(f"Missing input files: {missing}")

# COMMAND ----------

# DBTITLE 1,init logs
dbutils.notebook.run(path="./utils", timeout_seconds= 60, arguments={
    "catalog": catalog, 
    "arrival_date": arrival_date,
    "stage_name": "input_validation",
    "comments": "parameter validation success"
})