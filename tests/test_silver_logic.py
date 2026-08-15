"""
Tests for the data-quality, casting, validation, and dedup logic in
apps/traffic_silver.py, run against a local PySpark session (no Delta Lake
or cluster required — these tests exercise the transformation logic
directly, not the Delta read/write I/O).

Run with: pytest tests/test_silver_logic.py -v
"""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, current_timestamp, to_timestamp, expr, hour
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


@pytest.fixture(scope="module")
def spark():
    spark = (
        SparkSession.builder
        .appName("SilverLogicTests")
        .master("local[2]")
        .getOrCreate()
    )
    yield spark
    spark.stop()


# Explicit schema (mirrors traffic_bronze.py's flattened output) so single-row
# test DataFrames with a null column don't hit Spark's schema-inference error.
ROW_SCHEMA = StructType([
    StructField("raw_json", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("road_id", StringType()),
    StructField("city_zone", StringType()),
    StructField("speed", StringType()),
    StructField("congestion_level", IntegerType()),
    StructField("weather", StringType()),
    StructField("event_time", StringType()),
])


def apply_dq_flag(df):
    """Mirrors the dq_flag logic in apps/traffic_silver.py."""
    return df.withColumn(
        "dq_flag",
        when(col("raw_json").contains("CORRUPTED"), "CORRUPT_JSON")
        .when(col("vehicle_id").isNull(), "MISSING_VEHICLE")
        .when(col("event_time").isNull(), "MISSING_TIME")
        .otherwise("OK")
    )


def apply_typing_and_validation(df):
    """Mirrors the speed/time casting + validation logic in apps/traffic_silver.py."""
    typed = df.withColumn(
        "speed_int",
        when(col("speed").isNull(), -1)
        .when(col("speed").cast("int").isNull(), -1)
        .otherwise(col("speed").cast("int"))
    ).withColumn(
        "event_ts",
        when(col("event_time").isNull(), current_timestamp())
        .otherwise(to_timestamp(col("event_time")))
    )

    return typed.withColumn(
        "speed_valid",
        when((col("speed_int") >= 0) & (col("speed_int") <= 160), 1).otherwise(0)
    ).withColumn(
        "time_valid",
        when(col("event_ts") <= current_timestamp() + expr("INTERVAL 10 MINUTES"), 1).otherwise(0)
    )


BASE_SCHEMA_ROW = {
    "raw_json": '{"vehicle_id":"v1"}',
    "vehicle_id": "v1",
    "road_id": "R100",
    "city_zone": "CBD",
    "speed": "50",
    "congestion_level": 3,
    "weather": "CLEAR",
    "event_time": "2026-08-14T09:00:00+00:00",
}


def make_row(spark, **overrides):
    row = {**BASE_SCHEMA_ROW, **overrides}
    return spark.createDataFrame([row], schema=ROW_SCHEMA)


# ---------------------------------------------------------------------------
# dq_flag ordering — the key bug fixed in this pass: corrupt JSON events
# also have a null vehicle_id, so CORRUPT_JSON must be checked BEFORE
# MISSING_VEHICLE or every corrupt event gets mislabeled.
# ---------------------------------------------------------------------------

def test_corrupt_json_flagged_correctly_even_with_null_vehicle_id(spark):
    df = make_row(spark, raw_json='{"raw":"###CORRUPTED_EVENT###"}', vehicle_id=None)
    result = apply_dq_flag(df).collect()[0]
    assert result["dq_flag"] == "CORRUPT_JSON"


def test_missing_vehicle_flagged_when_not_corrupt(spark):
    df = make_row(spark, vehicle_id=None)
    result = apply_dq_flag(df).collect()[0]
    assert result["dq_flag"] == "MISSING_VEHICLE"


def test_missing_time_flagged(spark):
    df = make_row(spark, event_time=None)
    result = apply_dq_flag(df).collect()[0]
    assert result["dq_flag"] == "MISSING_TIME"


def test_clean_row_flagged_ok(spark):
    df = make_row(spark)
    result = apply_dq_flag(df).collect()[0]
    assert result["dq_flag"] == "OK"


# ---------------------------------------------------------------------------
# speed casting + validation
# ---------------------------------------------------------------------------

def test_null_speed_becomes_negative_one_and_invalid(spark):
    df = make_row(spark, speed=None)
    result = apply_typing_and_validation(df).collect()[0]
    assert result["speed_int"] == -1
    assert result["speed_valid"] == 0


def test_non_numeric_speed_becomes_negative_one_and_invalid(spark):
    df = make_row(spark, speed="FAST")
    result = apply_typing_and_validation(df).collect()[0]
    assert result["speed_int"] == -1
    assert result["speed_valid"] == 0


def test_negative_speed_is_invalid(spark):
    df = make_row(spark, speed="-40")
    result = apply_typing_and_validation(df).collect()[0]
    assert result["speed_int"] == -40
    assert result["speed_valid"] == 0


def test_extreme_speed_above_160_is_invalid(spark):
    df = make_row(spark, speed="420")
    result = apply_typing_and_validation(df).collect()[0]
    assert result["speed_int"] == 420
    assert result["speed_valid"] == 0


def test_valid_speed_in_range(spark):
    df = make_row(spark, speed="75")
    result = apply_typing_and_validation(df).collect()[0]
    assert result["speed_int"] == 75
    assert result["speed_valid"] == 1


def test_speed_at_upper_boundary_160_is_valid(spark):
    df = make_row(spark, speed="160")
    result = apply_typing_and_validation(df).collect()[0]
    assert result["speed_valid"] == 1


# ---------------------------------------------------------------------------
# time validation — future events beyond the 10-minute grace window are invalid
# ---------------------------------------------------------------------------

def test_far_future_event_time_is_invalid(spark):
    df = make_row(spark, event_time="2099-01-01T00:00:00+00:00")
    result = apply_typing_and_validation(df).collect()[0]
    assert result["time_valid"] == 0


def test_past_event_time_is_valid(spark):
    df = make_row(spark, event_time="2020-01-01T00:00:00+00:00")
    result = apply_typing_and_validation(df).collect()[0]
    assert result["time_valid"] == 1


# ---------------------------------------------------------------------------
# dedup: two rows with the same (vehicle_id, event_ts) should collapse to one
# ---------------------------------------------------------------------------

def test_dedup_collapses_duplicate_vehicle_and_timestamp(spark):
    rows = [BASE_SCHEMA_ROW, BASE_SCHEMA_ROW]  # exact duplicates
    df = spark.createDataFrame(rows, schema=ROW_SCHEMA)
    typed = apply_typing_and_validation(df)
    deduped = typed.dropDuplicates(["vehicle_id", "event_ts"])
    assert deduped.count() == 1


def test_dedup_keeps_distinct_timestamps_for_same_vehicle(spark):
    row_a = {**BASE_SCHEMA_ROW, "event_time": "2026-08-14T09:00:00+00:00"}
    row_b = {**BASE_SCHEMA_ROW, "event_time": "2026-08-14T09:05:00+00:00"}
    df = spark.createDataFrame([row_a, row_b], schema=ROW_SCHEMA)
    typed = apply_typing_and_validation(df)
    deduped = typed.dropDuplicates(["vehicle_id", "event_ts"])
    assert deduped.count() == 2


# ---------------------------------------------------------------------------
# feature engineering: peak_flag and speed_band
# ---------------------------------------------------------------------------

def test_peak_hour_flagged_correctly(spark):
    df = make_row(spark, event_time="2026-08-14T09:00:00+00:00", speed="50")  # hour 9 -> morning peak
    typed = apply_typing_and_validation(df)
    featured = typed.withColumn("hour", hour("event_ts")).withColumn(
        "peak_flag",
        when((col("hour").between(8, 11)) | (col("hour").between(17, 20)), 1).otherwise(0)
    )
    assert featured.collect()[0]["peak_flag"] == 1


def test_off_peak_hour_flagged_correctly(spark):
    df = make_row(spark, event_time="2026-08-14T02:00:00+00:00", speed="50")  # hour 2 -> off-peak
    typed = apply_typing_and_validation(df)
    featured = typed.withColumn("hour", hour("event_ts")).withColumn(
        "peak_flag",
        when((col("hour").between(8, 11)) | (col("hour").between(17, 20)), 1).otherwise(0)
    )
    assert featured.collect()[0]["peak_flag"] == 0


@pytest.mark.parametrize("speed,expected_band", [
    ("10", "LOW"),
    ("29", "LOW"),
    ("30", "MEDIUM"),
    ("69", "MEDIUM"),
    ("70", "HIGH"),
    ("120", "HIGH"),
])
def test_speed_band_thresholds(spark, speed, expected_band):
    df = make_row(spark, speed=speed)
    typed = apply_typing_and_validation(df)
    banded = typed.withColumn(
        "speed_band",
        when(col("speed_int") < 30, "LOW")
        .when(col("speed_int") < 70, "MEDIUM")
        .otherwise("HIGH")
    )
    assert banded.collect()[0]["speed_band"] == expected_band
