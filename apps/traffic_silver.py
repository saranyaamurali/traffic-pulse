import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Spark Session Config

spark = (
    SparkSession.builder
    .appName("TrafficSilverLayer")
    .master("spark://spark-master:7077")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BRONZE_PATH = "/opt/spark/warehouse/traffic_bronze"
SILVER_PATH = "/opt/spark/warehouse/traffic_silver"

# How often to re-run the batch (seconds). Set RUN_ONCE=1 to process a
# single batch and exit (useful for cron/Airflow instead of an infinite loop).
import os
POLL_INTERVAL_SECONDS = 30
RUN_ONCE = os.environ.get("RUN_ONCE", "False").lower() in ("1", "true")


def process_batch():
    """
    Reads Bronze as a static (batch) DataFrame, cleans/validates/dedupes it,
    and appends the result to Silver.

    This replaces the old Structured Streaming version, which paired a
    watermark + dropDuplicates with Bronze's own streaming job exiting after
    120s (see traffic_bronze.py's awaitAnyTermination(120)) — the state
    store never had a stable upstream, so the query kept terminating early
    and Silver never produced a usable _delta_log. Batch read/write avoids
    streaming state management entirely.
    """

    bronze_df = spark.read.format("delta").load(BRONZE_PATH)

    if bronze_df.rdd.isEmpty():
        print("Bronze is empty — nothing to process this cycle.")
        return 0

    # Data Quality Flag
    # NOTE: order matters here — check the most specific condition first.
    # A corrupt-JSON event also has a null vehicle_id, so if MISSING_VEHICLE
    # were checked first every corrupt event would be mislabeled.
    dq_df = bronze_df.withColumn(
        "dq_flag",
        when(col("raw_json").contains("CORRUPTED"), "CORRUPT_JSON")
        .when(col("vehicle_id").isNull(), "MISSING_VEHICLE")
        .when(col("event_time").isNull(), "MISSING_TIME")
        .otherwise("OK")
    )

    # Safe Type Casting
    typed = dq_df.withColumn(
        "speed_int",
        when(col("speed").isNull(), -1)
        .when(col("speed").cast("int").isNull(), -1)
        .otherwise(col("speed").cast("int"))
    ).withColumn(
        "event_ts",
        when(col("event_time").isNull(), current_timestamp())
        .otherwise(to_timestamp(col("event_time")))
    )

    # Business Validation Rules
    validated = typed.withColumn(
        "speed_valid",
        when((col("speed_int") >= 0) & (col("speed_int") <= 160), 1).otherwise(0)
    ).withColumn(
        "time_valid",
        when(col("event_ts") <= current_timestamp() + expr("INTERVAL 10 MINUTES"), 1).otherwise(0)
    )

    # Filter Good Records
    clean_df = validated.filter(
        (col("dq_flag") == "OK") &
        (col("speed_valid") == 1) &
        (col("time_valid") == 1)
    )

    # Deduplication (batch equivalent of the old streaming dropDuplicates —
    # no watermark needed since we're operating on a static snapshot)
    deduped = clean_df.dropDuplicates(["vehicle_id", "event_ts"])

    # Bronze is append-only and we read it in full each cycle, so without
    # this step every cycle would re-append the entire history to Silver.
    # Anti-join against what's already in Silver so only genuinely new
    # (vehicle_id, event_ts) pairs get written.
    try:
        existing_silver = spark.read.format("delta").load(SILVER_PATH).select("vehicle_id", "event_ts")
        deduped = deduped.join(existing_silver, on=["vehicle_id", "event_ts"], how="left_anti")
    except Exception:
        pass  # Silver table doesn't exist yet on the very first run — nothing to anti-join against

    # Feature Engineering
    silver_final = (
        deduped
        .withColumn("hour", hour("event_ts"))
        .withColumn("peak_flag",
            when((col("hour").between(8, 11)) |
                 (col("hour").between(17, 20)), 1).otherwise(0))
        .withColumn("speed_band",
            when(col("speed_int") < 30, "LOW")
            .when(col("speed_int") < 70, "MEDIUM")
            .otherwise("HIGH"))
    )

    row_count = silver_final.count()
    if row_count == 0:
        print("No clean rows survived validation this cycle.")
        return 0

    (
        silver_final.write
        .format("delta")
        .mode("append")
        .save(SILVER_PATH)
    )

    print(f"Wrote {row_count} rows to Silver.")
    return row_count


if __name__ == "__main__":
    if RUN_ONCE:
        process_batch()
    else:
        print(f"Running Silver batch every {POLL_INTERVAL_SECONDS}s. Ctrl+C to stop.")
        while True:
            try:
                process_batch()
            except Exception as e:
                # A transient read error (e.g. Bronze mid-write) shouldn't kill the loop
                print(f"Batch failed, will retry next cycle: {e}")
            time.sleep(POLL_INTERVAL_SECONDS)
