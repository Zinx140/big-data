import argparse
import os
from datetime import datetime, timezone
from uuid import uuid4
from pymongo import MongoClient, ReplaceOne, UpdateOne
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("PUBLISH_PROCESS").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

HDFS_ROOT = os.environ["HDFS_ROOT"].rstrip("/")
GOLD_PATH = f"{HDFS_ROOT}/gold"
MUSIC_INFO_PATH = f"{HDFS_ROOT}/silver/music_info"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://host.docker.internal:27017/music")


def publish_musics(batch_size=1000):
    path = spark._jvm.org.apache.hadoop.fs.Path(f"{MUSIC_INFO_PATH}/_SUCCESS")
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not filesystem.exists(path):
        raise FileNotFoundError(f"Cleaned music catalog is unavailable at {MUSIC_INFO_PATH}")

    def write_partition(rows):
        operations = []
        with MongoClient(MONGO_URI) as client:
            collection = client.get_default_database().musics
            for row in rows:
                track = row.asDict()
                track_id = track["track_id"]
                track["tags"] = [tag.strip() for tag in (track.get("tags") or "").split(",") if tag.strip()]
                operations.append(ReplaceOne({"_id": track_id}, {**track, "_id": track_id}, upsert=True))
                if len(operations) >= batch_size:
                    collection.bulk_write(operations, ordered=False)
                    operations.clear()

            if operations:
                collection.bulk_write(operations, ordered=False)

    spark.read.parquet(MUSIC_INFO_PATH).foreachPartition(write_partition)
    print("Music catalog published to MongoDB.")

def read_recommendations():
    path = f"{GOLD_PATH}/recommendations"
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(f"{path}/_SUCCESS")
    filesystem = hadoop_path.getFileSystem(
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    if not filesystem.exists(hadoop_path):
        raise FileNotFoundError(f"Completed recommendations are unavailable at {path}")

    return spark.read.parquet(path)

def publish_recommendations(df, batch_size=1000):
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
    print(
        "Recommendation partitions published to MongoDB. "
        f"model_version={model_version} updated_at={updated_at.isoformat()}",
        flush=True,
    )


def main(music_only=False):
    try:
        print("=" * 50)
        print("Starting recommendation publishing...")

        if music_only:
            publish_musics()
        else:
            recommendations = read_recommendations()
            publish_musics()
            publish_recommendations(recommendations)

        print("=" * 50)
        print("Publishing completed successfully.")

    except Exception as e:
        print(f"Publishing failed: {e}")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--music-only", action="store_true", help="Publish the music catalog only")
    main(music_only=parser.parse_args().music_only)
