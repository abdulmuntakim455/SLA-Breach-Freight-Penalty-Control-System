# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "cec33dab-62ee-42b3-8b38-9abf625cd7dd",
# META       "default_lakehouse_name": "LH_SLA_BREACH_BRONZE",
# META       "default_lakehouse_workspace_id": "b939140a-3875-44b5-a529-33ec8c54aec1",
# META       "known_lakehouses": [
# META         {
# META           "id": "cec33dab-62ee-42b3-8b38-9abf625cd7dd"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.types import *
from pyspark.sql import Row
from datetime import datetime

# ============================================================
# 1. INGESTION CONFIGURATION
# ============================================================

config_schema = StructType([
    StructField("source_system", StringType(), False),
    StructField("source_type", StringType(), False),
    StructField("source_schema", StringType(), True),
    StructField("source_table", StringType(), False),
    StructField("source_path", StringType(), True),
    StructField("target_table", StringType(), False),
    StructField("load_strategy", StringType(), False),
    StructField("watermark_column", StringType(), True),
    StructField("primary_key_column", StringType(), True),
    StructField("timestamp_column", StringType(), True),
    StructField("timestamp_precision", StringType(), True),
    StructField("overlap_minutes", IntegerType(), True),
    StructField("is_active", BooleanType(), False)
])

config_data = [
    ("ERP", "AZURE_SQL", "erp", "customers", None,
     "erp_customers", "WATERMARK", "modified_at", "customer_id",
     None, "MICROSECOND", 5, True),

    ("ERP", "AZURE_SQL", "erp", "carriers", None,
     "erp_carriers", "WATERMARK", "modified_at", "carrier_id",
     None, "MICROSECOND", 5, True),

    ("ERP", "AZURE_SQL", "erp", "carrier_contracts", None,
     "erp_carrier_contracts", "WATERMARK", "modified_at", "contract_id",
     None, "MICROSECOND", 5, True),

    ("ERP", "AZURE_SQL", "erp", "shipments", None,
     "erp_shipments", "WATERMARK", "modified_at", "shipment_id",
     None, "MICROSECOND", 5, True),

    ("WMS", "POSTGRESQL", "wms", "hubs", None,
     "wms_hubs", "WATERMARK", "modified_at", "hub_id",
     None, "MICROSECOND", 5, True),

    ("WMS", "POSTGRESQL", "wms", "hub_scans", None,
     "wms_hub_scans", "WATERMARK", "modified_at", "scan_id",
     None, "MICROSECOND", 5, True),

    ("3PL", "ADLS_GEN2", None, "shipment_identifier_mapping",
     "shipment_identifier_mapping.csv",
     "tpl_shipment_identifier_mapping", "FILE_INCREMENTAL",
     None, None, None, None, None, True),

    ("3PL", "ADLS_GEN2", None, "milestone_events",
     "milestone_events.csv",
     "tpl_milestone_events", "FILE_INCREMENTAL",
     None, None, "event_timestamp", None, None, True)
]

config_df = spark.createDataFrame(config_data, config_schema)

(config_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ctl_ingestion_config"))


# ============================================================
# 2. DATABASE WATERMARKS
# ============================================================

watermark_schema = StructType([
    StructField("source_system", StringType(), False),
    StructField("source_schema", StringType(), True),
    StructField("source_table", StringType(), False),
    StructField("last_successful_watermark", TimestampType(), True),
    StructField("last_successful_pk", StringType(), True),
    StructField("last_successful_run_id", StringType(), True),
    StructField("updated_at_utc", TimestampType(), True)
])

initial_watermark = datetime(1900, 1, 1)

watermark_data = [
    ("ERP", "erp", "customers", initial_watermark, "", None, initial_watermark),
    ("ERP", "erp", "carriers", initial_watermark, "", None, initial_watermark),
    ("ERP", "erp", "carrier_contracts", initial_watermark, "", None, initial_watermark),
    ("ERP", "erp", "shipments", initial_watermark, "", None, initial_watermark),
    ("WMS", "wms", "hubs", initial_watermark, "", None, initial_watermark),
    ("WMS", "wms", "hub_scans", initial_watermark, "", None, initial_watermark)
]

watermark_df = spark.createDataFrame(watermark_data, watermark_schema)

(watermark_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ctl_watermark"))


# ============================================================
# 3. PROCESSED FILE TRACKING
# ============================================================

processed_files_schema = StructType([
    StructField("source_system", StringType(), False),
    StructField("source_path", StringType(), False),
    StructField("file_name", StringType(), False),
    StructField("file_size_bytes", LongType(), True),
    StructField("file_checksum", StringType(), True),
    StructField("status", StringType(), False),
    StructField("first_seen_utc", TimestampType(), True),
    StructField("processed_at_utc", TimestampType(), True),
    StructField("run_id", StringType(), True),
    StructField("rows_read", LongType(), True),
    StructField("rows_written", LongType(), True),
    StructField("error_message", StringType(), True)
])

empty_files_df = spark.createDataFrame([], processed_files_schema)

(empty_files_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("ctl_processed_files"))


# ============================================================
# 4. PIPELINE EXECUTION LOG
# ============================================================

execution_log_schema = StructType([
    StructField("run_id", StringType(), False),
    StructField("pipeline_name", StringType(), False),
    StructField("source_system", StringType(), True),
    StructField("source_schema", StringType(), True),
    StructField("source_table", StringType(), True),
    StructField("start_time_utc", TimestampType(), True),
    StructField("end_time_utc", TimestampType(), True),
    StructField("status", StringType(), False),
    StructField("rows_read", LongType(), True),
    StructField("rows_written", LongType(), True),
    StructField("error_message", StringType(), True)
])

empty_log_df = spark.createDataFrame([], execution_log_schema)

(empty_log_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("log_pipeline_execution"))


print("All four control tables have been created.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
