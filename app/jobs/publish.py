
import os
from datetime import datetime, timezone
from uuid import uuid4
from pymongo import MongoClient, UpdateOne
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("PUBLISH_PROCESS").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

HDFS_ROOT = os.environ["HDFS_ROOT"].rstrip("/")
GOLD_PATH = f"{HDFS_ROOT}/gold"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://host.docker.internal:27017/music")

def read_recommendations():
    path = f"{GOLD_PATH}/recommendations"
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    if not filesystem.exists(hadoop_path):
        print(f"No recommendations data available at {path}. Please run the prediction process first.")
        return None

    return spark.read.parquet(path)

def publish_recommendations(batch_size=1000):
    df = read_recommendations()

    if df is None:
        print("No recommendations to publish.")
        return

    model_version = str(uuid4())
    updated_at = datetime.now(timezone.utc)

    def write_partition(rows):
        operations = []
        with MongoClient(MONGO_URI) as client:
            collection = client.get_default_database()["recommendations"]

            for row in rows:
                recommendations = [{
                    "rank": int(item["rank"]),
                    "track_id": item["track_id"],
                    "score": float(item["score"])
                } for item in row["recommendations"]]
                operations.append(UpdateOne(
                    {"_id": row["user_id"]},
                    {"$set": {
                        "recommendations": recommendations,
                        "model_version": model_version,
                        "updated_at": updated_at
                    }},
                    upsert=True
                ))

                if len(operations) >= batch_size:
                    collection.bulk_write(operations, ordered=False)
                    operations.clear()

            if operations:
                collection.bulk_write(operations, ordered=False)

    df.foreachPartition(write_partition)
    print("Recommendation partitions published to MongoDB.")


def main():
    try:
        print("=" * 50)
        print("Starting recommendation publishing...")

        publish_recommendations()

        print("=" * 50)
        print("Publishing completed successfully.")

    except Exception as e:
        print(f"Publishing failed: {e}")
        raise

    spark.stop()

main()
