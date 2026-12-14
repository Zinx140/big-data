import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import StringIndexer
from pyspark import StorageLevel

spark = SparkSession.builder.appName("LOAD_PROCESS").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

HDFS_ROOT = os.environ["HDFS_ROOT"].rstrip("/")
SILVER_PATH = f"{HDFS_ROOT}/silver"
GOLD_PATH = f"{HDFS_ROOT}/gold"

fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
Path = spark._jvm.org.apache.hadoop.fs.Path

COLUMNS = ["user_id", "track_id", "playcount"]

def save_parquet(df, filepath):
    df.write.mode("overwrite").parquet(filepath)
    print(f"Aggregated data saved to {filepath}")

def read_listening_history():
    source = f"{SILVER_PATH}/listening_history"
    if not fs.exists(Path(f"{source}/_SUCCESS")):
        raise FileNotFoundError(f"Cleaned listening history is unavailable at {source}")

    return spark.read.parquet(source).select(*COLUMNS)

def read_mongo_histories():
    source = f"{SILVER_PATH}/histories"
    if not fs.exists(Path(source)):
        print("No MongoDB histories available.")
        return None

    completed_batches = []
    for date_dir in fs.listStatus(Path(source)):
        if not date_dir.isDirectory():
            continue

        if not date_dir.getPath().getName().startswith("date="):
            continue

        for batch_dir in fs.listStatus(date_dir.getPath()):
            if not batch_dir.isDirectory():
                continue

            if not batch_dir.getPath().getName().startswith("batch_id="):
                continue

            batch_path = batch_dir.getPath().toString()

            if fs.exists(Path(f"{batch_path}/_SUCCESS")):
                completed_batches.append(batch_path)

    if not completed_batches:
        print("No completed MongoDB history batches.")
        return None

    return (
        spark.read
        .parquet(*completed_batches)
        .dropDuplicates(["_id"])
        .select(*COLUMNS)
    )

def combine_histories():
    static_history = read_listening_history()
    mongo_history = read_mongo_histories()

    if mongo_history is None:
        return static_history

    return static_history.unionByName(mongo_history)

def aggregate_playcount(df):
    return (
        df.groupBy("user_id", "track_id")
        .agg(F.sum("playcount").alias("playcount"))
    )

def encode_ids(df):
    indexer = StringIndexer(
        inputCols=["user_id", "track_id"],
        outputCols=["user_index", "track_index"],
        stringOrderType="alphabetAsc"
    )

    return (
        indexer.fit(df).transform(df).withColumn(
            "user_index",
            F.col("user_index").cast("int")
        )
        .withColumn(
            "track_index",
            F.col("track_index").cast("int")
        )
    )

def save_id_mapping(df):
    user_mapping = (df.select("user_id", "user_index").distinct())
    track_mapping = (df.select("track_id", "track_index").distinct())

    save_parquet(user_mapping, f"{GOLD_PATH}/user_mapping")
    save_parquet(track_mapping, f"{GOLD_PATH}/track_mapping")

def aggregate_data():
    if not fs.exists(Path(SILVER_PATH)):
        raise FileNotFoundError(SILVER_PATH)

    if not fs.exists(Path(GOLD_PATH)):
        fs.mkdirs(Path(GOLD_PATH))

    print("=" * 50)
    print("Combining listening histories...")
    df = combine_histories()

    print("=" * 50)
    print("Aggregating playcount and fitting the ID indexer...", flush=True)
    aggregated = aggregate_playcount(df).persist(StorageLevel.MEMORY_AND_DISK)
    encoded = None
    try:
        encoded = encode_ids(aggregated).persist(StorageLevel.MEMORY_AND_DISK)
        print("Encoding IDs and saving mappings...", flush=True)
        save_id_mapping(encoded)
        aggregated.unpersist()

        print("Saving ALS training dataset...", flush=True)
        save_parquet(encoded, f"{GOLD_PATH}/als_training")
    finally:
        if encoded is not None:
            encoded.unpersist()
        aggregated.unpersist()


def main():
    try:
        print("=" * 50)
        print("Starting aggregation process...")

        aggregate_data()

        print("=" * 50)
        print("Aggregation process completed.")

    except Exception as e:
        print(f"Aggregation process failed: {e}")
        raise
    finally:
        spark.stop()

main()
