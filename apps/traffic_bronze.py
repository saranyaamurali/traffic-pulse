"""One checkpoint, one writer, bounded micro-batches and replay-safe Delta commits."""

import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from apps.reference_data import ROAD_ZONES, ROADS, ZONES
from apps.traffic_gold import aggregate, check_recovery, publish
from apps.traffic_silver import classify

ROOT = Path("/data")
META = "topic string, partition int, offset long, kafka_timestamp timestamp, ingestion_ts timestamp, batch_id long"
SILVER = (
    META
    + """, event_id string, vehicle_id string, vehicle_type string, road_id string,
city_zone string, direction string, speed int, congestion_level int, weather string,
incident_flag string, lat double, lon double, event_ts timestamp, hour int, hour_start long,
peak_flag int, speed_band string, late boolean"""
)
ROLLUP = """batch_id long, hour_start long, road_id string, city_zone string, weather string,
count long, speed_sum long, congestion_sum long, violations long, inbound long,
vehicles map<string,long>, incidents map<string,long>, incident_congestion map<string,long>"""


def session():
    threads = os.getenv("SPARK_THREADS", "2")
    spark = (
        SparkSession.builder.master("local[" + threads + "]")
        .appName("TrafficPulse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        .config("spark.sql.shuffle.partitions", threads)
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def append(df, table, batch):
    (
        df.coalesce(1)
        .write.format("delta")
        .mode("append")
        .option("txnAppId", "pulse-" + table)
        .option("txnVersion", batch)
        .save(str(ROOT / table))
    )


def dimensions(spark):
    roads = [dict(r, city_zone=ROAD_ZONES[r["id"]]) for r in ROADS]
    for table, rows in (("dim_road", roads), ("dim_zone", ZONES)):
        if not any((ROOT / table / "_delta_log").glob("*.json")):
            append(spark.createDataFrame(rows), table, 0)


def process(df, batch):
    spark = df.sparkSession
    started = time.time()
    raw = df.withColumn("batch_id", F.lit(batch).cast("long")).persist()
    try:
        if raw.isEmpty():
            return
        append(raw, "bronze", batch)
        rows = [
            r.asDict()
            for r in raw.select(
                "*", F.col("ingestion_ts").cast("double").alias("ingested")
            )
            .orderBy("partition", "offset")
            .collect()
        ]
    finally:
        raw.unpersist()

    def lookup(ids):
        if not ids or not any((ROOT / "silver" / "_delta_log").glob("*.json")):
            return set()
        # Exclude this batch so replay after a partial commit yields identical rejects.
        prior = spark.read.format("delta").load(str(ROOT / "silver"))
        return {
            r.event_id
            for r in prior.filter(
                (F.col("batch_id") < batch) & F.col("event_id").isin(list(ids))
            )
            .select("event_id")
            .collect()
        }

    valid, rejected = classify(rows, lookup)
    if rejected:
        append(
            spark.createDataFrame(
                rejected, META + ", raw_json string, reason string, late boolean"
            ),
            "quarantine",
            batch,
        )
    groups = aggregate(valid)
    if valid:
        facts = spark.createDataFrame(valid, SILVER)
        append(facts, "silver", batch)
        append(
            facts.withColumn("date", F.to_date("event_ts")).withColumn(
                "has_incident", (F.col("incident_flag") != "NONE").cast("int")
            ),
            "fact_traffic",
            batch,
        )
        append(
            spark.createDataFrame([dict(g, batch_id=batch) for g in groups], ROLLUP),
            "hourly",
            batch,
        )
    finished = time.time()
    publish(
        ROOT / "snapshot.json",
        batch,
        groups,
        valid,
        rejected,
        max(r["ingested"] for r in rows),
        started,
        finished,
    )
    print(
        json.dumps(
            dict(
                batch=batch,
                valid=len(valid),
                rejected=len(rejected),
                seconds=finished - started,
            )
        )
    )


if __name__ == "__main__":
    topic = os.getenv("TRAFFIC_TOPIC", "traffic-topic")
    check_recovery(ROOT, topic)
    spark = session()
    dimensions(spark)
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", int(os.getenv("MAX_OFFSETS", "1000")))
        .load()
        .selectExpr(
            "topic",
            "partition",
            "offset",
            "timestamp as kafka_timestamp",
            "value as raw_bytes",
            "cast(value as string) as raw_json",
            "current_timestamp() as ingestion_ts",
        )
    )
    query = (
        stream.writeStream.foreachBatch(process)
        .option("checkpointLocation", str(ROOT / "checkpoint"))
        .trigger(processingTime=os.getenv("BATCH_SECONDS", "45") + " seconds")
        .start()
    )
    query.awaitTermination()
