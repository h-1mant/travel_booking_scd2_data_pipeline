# Databricks notebook source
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

# COMMAND ----------

# DBTITLE 1,optimize z-order and vacuum
#overcome small-file problem (frequent update/inserts of small files leads to large metadata in deltalogs)
#ZORDER clusters small files by provided key to form larger files

spark.sql(f"OPTIMIZE {catalog}.{schema}.booking_fact ZORDER BY (booking_type, customer_id)")
spark.sql(f"OPTIMIZE {catalog}.{schema}.customer_dim ZORDER BY (customer_id)")

#apply VACUUM for parquet file storage optimization by setting retention period
spark.sql(f"VACUUM {catalog}.{schema}.booking_fact RETAIN 168 HOURS")
spark.sql(f"VACUUM {catalog}.{schema}.customer_dim RETAIN 168 HOURS")

#collects table and column statistics so that Spark's query optimizer can generate better
#execution plans
spark.sql(f"ANALYZE TABLE {catalog}.{schema}.booking_fact COMPUTE STATISTICS FOR ALL COLUMNS")
spark.sql(f"ANALYZE TABLE {catalog}.{schema}.customer_dim COMPUTE STATISTICS FOR ALL COLUMNS")