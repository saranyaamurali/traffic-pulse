from pyspark.sql import SparkSession
from pyspark.sql.functions import *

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

dim_zone = (
    silver_df.select("city_zone")
    .dropDuplicates()
    .withColumn(
        "zone_type",
        when(col("city_zone") == "CBD", "Commercial")
        .when(col("city_zone") == "TECHPARK", "IT HUB")
        .when(
            col("city_zone").isin("AIRPORT", "TRAINSTATION"),
            "Transit Hub"
        )
        .otherwise("Residential")
    )
    .withColumn(
        "traffic_risk",
        when(
            col("city_zone").isin(
                "CBD",
                "AIRPORT",
                "TRAINSTATION"
            ),
            "HIGH"
        )
        .when(col("city_zone") == "TECHPARK", "MEDIUM")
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

dim_road = (
    silver_df.select("road_id")
    .dropDuplicates()
    .withColumn(
        "road_type",
        when(
            col("road_id").isin("R100", "R200"),
            "Highway"
        ).otherwise("City Road")
    )
    .withColumn(
        "speed_limit",
        when(
            col("road_id").isin("R100", "R200"),
            100
        ).otherwise(60)
    )
)

dim_road.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/opt/spark/warehouse/dim_road")

# =========================
# FACT TABLE
# =========================

fact_traffic = (
    silver_df.select(
        "vehicle_id",
        "road_id",
        "city_zone",
        "speed_int",
        "congestion_level",
        "event_ts",
        "peak_flag",
        "speed_band",
        "hour",
        "weather"
    )
    .withColumn("date", to_date("event_ts"))
)

fact_traffic.write \
    .format("delta") \
    .mode("overwrite") \
    .save("/opt/spark/warehouse/fact_traffic")

print("Gold Layer Created Successfully")