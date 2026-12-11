import os
from datetime import datetime, timezone
from pymongo import MongoClient, UpdateOne
from pyspark.sql import SparkSession, functions as F

MONGO_URI = os.getenv("MONGO_URI", "mongodb://host.docker.internal:27017/music")
EVENT_SCHEMA = "event_id STRING, user_id STRING, track_id STRING, created_at_ms LONG"

def write_partition(rows):
    with MongoClient(MONGO_URI) as client:
        histories = client.get_default_database().histories
        operations = []
        for row in rows:
            operations.append(UpdateOne(
                {"_id": row.event_id},
                {"$setOnInsert": {
                    "user_id": row.user_id,
                    "track_id": row.track_id,
                    "created_at": datetime.fromtimestamp(row.created_at_ms / 1000, timezone.utc),
                    "kafka_offset": row.offset,
                    "playcount": 1,
                    "is_extracted": False,
                }},
                upsert=True,
            ))
            if len(operations) == 1000:
                histories.bulk_write(operations, ordered=False)
                operations.clear()

        if operations:
            histories.bulk_write(operations, ordered=False)


def write_batch(batch, _batch_id):
    batch.foreachPartition(write_partition)


def main():
    hdfs_root = os.environ["HDFS_ROOT"].rstrip("/")
    with MongoClient(MONGO_URI) as client:
        client.get_default_database().histories.create_index([
            ("user_id", 1), ("track_id", 1), ("created_at", -1),
        ])

    spark = SparkSession.builder.appName("LISTENING_SPEED_LAYER").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        events = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
            .option("subscribe", os.getenv("KAFKA_TOPIC", "music.listening.raw"))
            .option("startingOffsets", "earliest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"), "offset")
            .select("event.*", "offset")
            .dropna(subset=["event_id", "user_id", "track_id", "created_at_ms"])
        )
        query = (
            events.writeStream
            .option("checkpointLocation", f"{hdfs_root}/checkpoints/listening-plays")
            .foreachBatch(write_batch)
            .start()
        )
        query.awaitTermination()
    finally:
        spark.stop()

main()
