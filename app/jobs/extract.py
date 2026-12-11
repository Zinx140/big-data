import os
from pathlib import Path
from pymongo.errors import PyMongoError
from pyspark.sql import SparkSession
from pymongo import MongoClient
from pyspark.sql import functions as F
from uuid import uuid4
from datetime import datetime, timezone
from schema_config import HISTORY_SCHEMA

spark = SparkSession.builder.appName("EXTRACT_PROCESS").getOrCreate()
spark.sparkContext.setLogLevel("OFF")

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

def check_mongodb_connection():
    uri = os.getenv("MONGO_URI", "mongodb://host.docker.internal:27017/music")
    try:
        with MongoClient(uri, serverSelectionTimeoutMS=2000) as client:
            client.admin.command("ping")
    except PyMongoError as error:
        print(f"Error checking MongoDB connection: {error}")
        return {"mongodb": "unavailable"}
    return {"mongodb": "connected"}

def extract_csv(file_path, overwrite=False):
    try:
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
        Path = spark._jvm.org.apache.hadoop.fs.Path

        local_path = Path(file_path)
        bronze_path = Path(os.environ["HDFS_ROOT"].rstrip("/") + "/bronze")

        if not fs.exists(bronze_path):
            fs.mkdirs(bronze_path)

        hdfs_path = Path(bronze_path, local_path.getName())
        if fs.exists(hdfs_path) and not overwrite:
            print(f"File {hdfs_path} already exists in HDFS. Skipping extraction.")
            return

        fs.copyFromLocalFile(False, overwrite, local_path, hdfs_path)
        print(f"Extracted CSV file {file_path} to HDFS at {hdfs_path}.")
    except Exception as e:
        print(f"Error extracting CSV file {file_path}: {e}")
        raise

def extract_mongo(batch_size=10000):
    uri = os.getenv("MONGO_URI", "mongodb://host.docker.internal:27017/music")
    hdfs_root = os.environ["HDFS_ROOT"].rstrip("/")
    total_extracted = 0

    # Membatasi extraction pada event yang sudah ada
    # ketika proses batch dimulai
    batch_cutoff = datetime.now(timezone.utc)
    try:
        with MongoClient(uri, tz_aware=True) as client:
            db = client.get_default_database()
            collection = db["histories"]

            while True:
                documents = list(
                    collection.find({
                        "is_extracted": False,
                        "created_at": {
                            "$lte": batch_cutoff
                        }
                    })
                    .sort([
                        ("created_at", 1),
                        ("_id", 1)
                    ])
                    .limit(batch_size)
                )

                if not documents:
                    break

                document_ids = [doc["_id"] for doc in documents]
                for doc in documents:
                    doc["_id"] = str(doc["_id"])

                df = spark.createDataFrame(documents, schema=HISTORY_SCHEMA)
                now = datetime.now(timezone.utc)
                batch_id = str(uuid4())

                hdfs_path = (
                    f"{hdfs_root}/bronze/histories/"
                    f"date={now:%Y-%m-%d}/"
                    f"batch_id={batch_id}"
                )

                df.write.mode("errorifexists").parquet(hdfs_path)
                collection.update_many(
                    {"_id": {"$in": document_ids}},
                    {
                        "$set": {
                            "is_extracted": True,
                            "extracted_at": now
                        }
                    }
                )

                total_extracted += len(documents)
                print(f"Extracted {len(documents)} histories to {hdfs_path}")
            print(f"Total extracted: {total_extracted}")
    except Exception as e:
        print(f"Error extracting MongoDB histories: {e}")
        raise

def dataset_info(file_path):
    try:
        print(f"Getting dataset info for {file_path}...")
        df = (
            spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .load(file_path)
        )
        print(f"Dataset info for {file_path}:")
        df.printSchema()
        print(f"Number of records: {df.count()}")

        # Hitung jumlah null (dan NaN untuk tipe float/double) di setiap kolom
        null_counts = df.select([
            F.count(
                F.when(
                    F.col(c).isNull() |
                    (
                        F.isnan(F.col(c))
                        if dtype in ("double", "float")
                        else F.lit(False)
                    ),
                    1
                )
            ).alias(c)
            for c, dtype in df.dtypes
        ])

        print("Null counts per column:")
        null_counts.show()
    except Exception as e:
        print(f"Error getting dataset info for {file_path}: {e}")

def main():
    print("="*50)
    print("Starting ETL process...")
    
    print("="*50)
    print("Checking MongoDB connection...")
    print(f"MongoDB connection status: {check_mongodb_connection()['mongodb']}")

    if check_mongodb_connection()['mongodb'] == "connected":
        print("="*50)
        print("Extracting history data from MongoDB...")
        extract_mongo()

    # print("="*50)
    # print("Getting dataset info...")
    # dataset_info("file:///data/Music Info.csv")
    # dataset_info("file:///data/User Listening History.csv")

    print("="*50)
    print("Extracting data...")
    music_info = os.getenv("MUSIC_INFO_FILENAME", "Music Info.csv")
    listening_history = os.getenv("DATASET_FILENAME", "User Listening History.csv")
    extract_csv(f"file:///data/{music_info}", overwrite=True)
    extract_csv(f"file:///data/{listening_history}")
    
    spark.stop()

main()
