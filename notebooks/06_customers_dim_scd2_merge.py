# Databricks notebook source
# DBTITLE 1,imports
from delta.tables import DeltaTable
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

# DBTITLE 1,define source and target tables
#define source table path
src_path = f"{catalog}.bronze.customers"

#define target table path
tgt_path = f"{catalog}.{schema}.customer_dim"

#read source table
src = spark.read.table(src_path).where(F.col("arrival_date") == F.to_date(F.lit(arrival_date)))

#create target table 
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

#natural key to identify entity, surrogate key to identify version of entity
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {tgt_path} (
        customer_sk BIGINT GENERATED ALWAYS AS IDENTITY,
        customer_id INT,
        customer_name STRING,
        customer_address STRING,
        email STRING,
        valid_from DATE,
        valid_to DATE,
        is_current BOOLEAN
    )
    USING DELTA
""")

# COMMAND ----------

# DBTITLE 1,SCD2 merge pattern
#if target table exists, perform SCD2 Merge
if spark.catalog.tableExists(tgt_path):
    tgt = DeltaTable.forName(spark, tgt_path)
    (
        tgt.merge(
        src,
        "tgt.customer_id = src.customer_id AND tgt.is_current = true"
        )
        #when matched records exist in tgt, expire them
        .whenMatchedUpdate(  
            #consider only below columns for UPDATE when matched
            condition="src.customer_name != tgt.customer_name OR src.customer_address != tgt.customer_address OR src.email != tgt.email",                          
            set={
                "valid_to": "src.valid_from",
                "is_current": "false"
            }
        )
        #insert new records
        .whenNotMatchedInsert(
            values={
                "customer_id": "src.customer_id",
                "customer_name": "src.customer_name",
                "customer_address": "src.customer_address",
                "email": "src.email",
                "valid_from": "src.valid_from",
                "valid_to": "src.valid_to",
                "is_current": "true"
            }
        ).execute()
    )

    ##for expired records, insert new values into tgt    
    #identify records in src containing new values for expired records in tgt
    #build idempotent pattern
    changed = spark.sql(f"""
        SELECT 
            src.customer_id,
            src.customer_name,
            src.customer_address,
            src.email,
            src.valid_from,
            src.valid_to,
            true AS is_current
        FROM {src_path} src
        LEFT JOIN {tgt_path} tgt 
        ON 
            src.customer_id = tgt.customer_id AND
            src.valid_from = tgt.valid_from
        WHERE src.business_date = DATE('{arrival_date}') AND tgt.customer_id IS NULL
    """)

    #if changed records exist, append to tgt
    if changed.count() > 0:
        changed.write.mode("append").format("delta").saveAsTable(tgt_path)

#if target table does not exist, perform initial load
else:
    init = src.select("customer_id","customer_name","customer_address","email","valid_from","valid_to","is_current")
    init.write.mode("append").format("delta").saveAsTable(tgt_path)

print("SCD2 (dimension) merge complete")