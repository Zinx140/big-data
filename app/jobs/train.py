import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.recommendation import ALS
from pyspark import StorageLevel

spark = (SparkSession.builder.appName("TRAIN_PROCESS").getOrCreate())

spark.sparkContext.setLogLevel("WARN")
hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

HDFS_ROOT = os.environ["HDFS_ROOT"].rstrip("/")
GOLD_PATH = f"{HDFS_ROOT}/gold"
MODEL_PATH = f"{HDFS_ROOT}/models/als"

fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
Path = spark._jvm.org.apache.hadoop.fs.Path

def read_training_data():
    source = f"{GOLD_PATH}/als_training"
    if not fs.exists(Path(f"{source}/_SUCCESS")):
        raise FileNotFoundError(f"ALS training data is unavailable at {source}")

    return (
        spark.read.parquet(source)
        .select(
            "user_index",
            "track_index",
            "playcount"
        )
        .withColumn(
            "playcount",
            F.col("playcount").cast("float")
        )
    )


def train_als(df):
    als = ALS(
        userCol="user_index",
        itemCol="track_index",
        ratingCol="playcount",
        implicitPrefs=True,
        rank=10,
        maxIter=10,
        regParam=0.1,
        alpha=1.0,
        numUserBlocks=10,
        numItemBlocks=10,
        nonnegative=True,
        coldStartStrategy="drop",
        intermediateStorageLevel="MEMORY_AND_DISK",
        finalStorageLevel="DISK_ONLY",
        seed=42
    )

    print("Starting ALS model training...")
    model = als.fit(df)
    print("ALS model training completed.")

    return model

def save_model(model):
    model.write().overwrite().save(MODEL_PATH)
    print(f"ALS model saved to {MODEL_PATH}")

def train_data():
    print("=" * 50)
    print("Reading training data from Gold Layer...")

    df = read_training_data()
    df = df.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        print("=" * 50)
        print("Training ALS model...")

        model = train_als(df)
        print("=" * 50)
        print("Saving ALS model...")

        save_model(model)

        print("=" * 50)
        print("Training process completed successfully.")

    except Exception as e:
        print(f"Error during training process: {e}")
        raise
    finally:
        df.unpersist()

def main():
    try:
        print("=" * 50)
        print("Starting training process...")
        train_data()

    except Exception as e:
        print(f"Training process failed: {e}")
        raise
    finally:
        spark.stop()

main()
