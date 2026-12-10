import os
from pathlib import Path
from pymongo.errors import PyMongoError
from pyspark.sql import SparkSession
from pymongo import MongoClient
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ETL_PROCESS").getOrCreate()
spark.sparkContext.setLogLevel("OFF")

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

MUSIC_INFO_PATH = "Music Info.csv"
HISTORY_INFO_PATH = "User Listening History.csv"

def check_mongodb_connection():
    uri = os.getenv("MONGO_URI", "mongodb://host.docker.internal:27017/music")
    try:
        with MongoClient(uri, serverSelectionTimeoutMS=2000) as client:
            client.admin.command("ping")
    except PyMongoError as error:
        print(f"Error checking MongoDB connection: {error}")
        return {"mongodb": "unavailable"}
    return {"mongodb": "connected"}

def extract_csv(file_path):
    try:
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
        Path = spark._jvm.org.apache.hadoop.fs.Path

        local_path = Path(file_path)
        hdfs_path = Path(os.getenv("HDFS_ROOT") + "/bronze/" + local_path.getName())

        if fs.exists(hdfs_path):
            print(f"File {hdfs_path} already exists in HDFS. Skipping extraction.")
            return

        fs.moveFromLocalFile(local_path, hdfs_path)
        fs.copyFromLocalFile(True, True, local_path, hdfs_path)
        print(f"Extracted CSV file {file_path} to HDFS at {hdfs_path}.")
    except Exception as e:
        print(f"Error extracting CSV file {file_path}: {e}")

def extract_mongo():

    return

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
                F.when(F.col(c).isNull() | (F.isnan(c) if dtype in ("double", "float") else F.lit(False)), c)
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

    # print("="*50)
    # print("Getting dataset info...")
    # dataset_info("file:///data/Music Info.csv")
    # dataset_info("file:///data/User Listening History.csv")

    # print("="*50)
    # print("Extracting data...")
    # extract_csv("file:///data/Music Info.csv")
    # extract_csv("file:///data/User Listening History.csv")
    
    spark.stop()

main()
