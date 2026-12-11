import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("TRANSFORM_PROCESS").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

HDFS_ROOT = os.environ["HDFS_ROOT"].rstrip("/")
BRONZE_PATH = f"{HDFS_ROOT}/bronze"
SILVER_PATH = f"{HDFS_ROOT}/silver"

fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
Path = spark._jvm.org.apache.hadoop.fs.Path

def read_csv(filepath):
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .option("escape", '"')
        .load(filepath)
    )

def save_parquet(df, filepath):
    df.write.mode("overwrite").parquet(filepath)
    print(f"Cleaned data saved to {filepath}")

def is_processed(filepath):
    return fs.exists(Path(f"{filepath}/_SUCCESS"))

def clean_music_info(df):
    return (
        df.withColumn(
            "track_id",
            F.trim(F.col("track_id").cast("string"))
        )
        .dropna(subset=["track_id"])
        .filter(F.col("track_id") != "")
        .dropDuplicates(["track_id"])
    )

def clean_listening_history(df):
    return (
        df.withColumn(
            "user_id",
            F.trim(F.col("user_id").cast("string"))
        )
        .withColumn(
            "track_id",
            F.trim(F.col("track_id").cast("string"))
        )
        .withColumn(
            "playcount",
            F.col("playcount").cast("long")
        )
        .dropna(subset=[
            "user_id",
            "track_id",
            "playcount"
        ])
        .filter(
            (F.col("user_id") != "") &
            (F.col("track_id") != "") &
            (F.col("playcount") > 0)
        )
    )

def clean_mongo_histories(df):
    return (
        clean_listening_history(df)
        .dropna(subset=["_id", "created_at"])
        .dropDuplicates(["_id"])
        .select(
            "_id",
            "user_id",
            "track_id",
            "playcount",
            "created_at"
        )
    )


def transform_music_info():
    filename = os.getenv("MUSIC_INFO_FILENAME", "Music Info.csv")
    source = f"{BRONZE_PATH}/{filename}"
    destination = f"{SILVER_PATH}/music_info"

    if not fs.exists(Path(source)):
        raise FileNotFoundError(source)

    df = read_csv(source)
    df_cleaned = clean_music_info(df)
    save_parquet(df_cleaned, destination)


def transform_listening_history():
    filename = os.getenv("DATASET_FILENAME", "User Listening History.csv")
    source = f"{BRONZE_PATH}/{filename}"
    destination = f"{SILVER_PATH}/listening_history"

    if not fs.exists(Path(source)):
        raise FileNotFoundError(source)

    if is_processed(destination):
        print("Listening history already processed. Skipping.")
        return

    df = read_csv(source)
    df_cleaned = clean_listening_history(df)
    save_parquet(df_cleaned, destination)


def transform_mongo_histories():
    source = f"{BRONZE_PATH}/histories"
    destination = f"{SILVER_PATH}/histories"

    if not fs.exists(Path(source)):
        print("No MongoDB histories available. Skipping.")
        return

    total_processed = 0
    total_skipped = 0

    for date_dir in fs.listStatus(Path(source)):
        if not date_dir.isDirectory():
            continue

        date_name = date_dir.getPath().getName()
        if not date_name.startswith("date="):
            continue

        for batch_dir in fs.listStatus(date_dir.getPath()):
            if not batch_dir.isDirectory():
                continue

            batch_name = batch_dir.getPath().getName()
            if not batch_name.startswith("batch_id="):
                continue

            batch_source = batch_dir.getPath().toString()
            batch_destination = (f"{destination}/{date_name}/{batch_name}")

            # Pastikan extraction berhasil
            if not is_processed(batch_source):
                print(f"Incomplete extraction: {batch_source}")
                continue

            # Lewati batch yang sudah ditransformasi
            if is_processed(batch_destination):
                print(f"Batch {batch_name} already processed.")
                total_skipped += 1
                continue
            
            df = spark.read.parquet(batch_source)
            df_cleaned = clean_mongo_histories(df)
            save_parquet(df_cleaned, batch_destination)
            total_processed += 1
            print(f"Transformed batch: {batch_name}")

    print(f"Total batches processed: {total_processed}")
    print(f"Total batches skipped: {total_skipped}")


def transform_data():
    if not fs.exists(Path(BRONZE_PATH)):
        print(f"Bronze path {BRONZE_PATH} does not exist. Please run the extraction process first.")
        return

    if not fs.exists(Path(SILVER_PATH)):
        fs.mkdirs(Path(SILVER_PATH))

    print("=" * 50)
    print("Transforming Music Info...")
    transform_music_info()

    print("=" * 50)
    print("Transforming User Listening History...")
    transform_listening_history()

    print("=" * 50)
    print("Transforming MongoDB Histories...")
    transform_mongo_histories()

def main():
    try:
        print("=" * 50)
        print("Starting the data transformation process...")

        transform_data()

        print("=" * 50)
        print("Data transformation completed.")
    except Exception as e:
        print(f"Transformation process failed: {e}")
        raise
    finally:
        spark.stop()

main()
