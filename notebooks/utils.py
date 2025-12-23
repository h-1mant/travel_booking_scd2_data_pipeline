# Databricks notebook source
import datetime as dt
import pyspark.sql.functions as F

# COMMAND ----------

"""
Registers Run Logs into Ops Schema for Monitoring

Args:
    catalog: STRING project catalog under which Ops Schema is created
    arrival_date: STRING file arrival date
    stage_name: STRING pipeline stage name
    comments: STRING user-comments on stage run
Returns:
    None
"""

#create ops schema to store run logs
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops")

#create run log table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalog}.ops.workflow1_run_log (
        run_id STRING,
        arrival_date DATE,
        stage STRING,
        comments STRING,
        recorded_at TIMESTAMP
    )          
    USING DELTA
""")

### populate run log table 

run_id = f"nb-validate-{arrival_date}-{dt.datetime.now().strftime('%H%M%S')}"

log_df = spark.createDataFrame(
    columns = ["run_id", "arrival_date", "stage", "comments", "recorded_at"],
    data=(
        run_id,
        F.to_date(arrival_date),
        stage_name,
        comments,
        F.current_timestamp()
    )
)

log_df.write.mode('append').format('delta').saveAsTable(f'{catalog}.ops.workflow1_run_log')