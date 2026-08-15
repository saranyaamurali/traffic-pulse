import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import *

sys.path.insert(0, os.path.dirname(__file__))
from reference_data import ROADS, ZONES  # noqa: E402

# Spark Session Config

spark = (
    SparkSession.builder
    .appName("TrafficGoldLayer")
    .master("spark://spark-master:7077")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =========================
# READ SILVER TABLE (BATCH)
# =========================

silver_df = (
    spark.read
    .format("delta")
    .load("/opt/spark/warehouse/traffic_silver")
)

# =========================
# DIMENSION ZONE
# =========================
# Built from the real Chennai zone reference data (name/type/lat/lon) rather
# than inferring type from hardcoded zone-code string matches — this also
# means a new zone just needs an entry in reference_data.py, not a new
# `.when()` branch here.

zone_ref_df = spark.createDataFrame(
    [(z["id"], z["name"], z["zone_type"], z["lat"], z["lon"]) for z in ZONES],
    ["city_zone", "zone_name", "zone_type", "zone_lat", "zone_lon"]
)

dim_zone = (
    zone_ref_df
    .withColumn(
        "traffic_risk",
        when(col("zone_type").isin("COMMERCIAL", "IT_CORRIDOR"), "HIGH")
        .when(col("zone_type") == "INDUSTRIAL", "MEDIUM")
        .otherwise("LOW")
    )
)

dim_zone.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/opt/spark/warehouse/dim_zone")

# =========================
# DIMENSION ROAD
# =========================

road_ref_df = spark.createDataFrame(
    [(r["id"], r["name"], r["road_type"], r["speed_limit"]) for r in ROADS],
    ["road_id", "road_name", "road_type", "speed_limit"]
)

road_ref_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/opt/spark/warehouse/dim_road")

# =========================
# FACT TABLE
# =========================

fact_traffic = (
    silver_df.select(
        "vehicle_id",
        "vehicle_type",
        "road_id",
        "city_zone",
        "direction",
        "speed_int",
        "congestion_level",
        "weather",
        "incident_flag",
        "lat",
        "lon",
        "event_ts",
        "peak_flag",
        "speed_band",
        "hour",
    )
    .withColumn("date", to_date("event_ts"))
    .withColumn("has_incident", when(col("incident_flag") != "NONE", 1).otherwise(0))
)

fact_traffic.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/opt/spark/warehouse/fact_traffic")

print("Gold Layer Created Successfully")
