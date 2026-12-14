import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.recommendation import ALSModel

spark = SparkSession.builder.appName("PREDICT_PROCESS").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

HDFS_ROOT = os.environ["HDFS_ROOT"].rstrip("/")
GOLD_PATH = f"{HDFS_ROOT}/gold"
MODEL_PATH = f"{HDFS_ROOT}/models/als"

RECOMMENDATION_LIMIT = int(os.getenv("BATCH_CANDIDATES", "100"))

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
Path = spark._jvm.org.apache.hadoop.fs.Path

def load_model():
    print("Loading ALS model...")

    if not fs.exists(Path(MODEL_PATH)):
        print(f"ALS model not found at {MODEL_PATH}. Please run the training process first.")
        return None

    model = ALSModel.load(MODEL_PATH)
    print("ALS model loaded successfully.")
    return model

def load_id_mapping():
    user_mapping = spark.read.parquet(f"{GOLD_PATH}/user_mapping")
    track_mapping = spark.read.parquet(f"{GOLD_PATH}/track_mapping")
    return user_mapping, track_mapping


def decode_recommendations(df):
    user_mapping, track_mapping = load_id_mapping()

    # Mengubah array rekomendasi menjadi baris
    df = df.select(
        "user_index",
        F.posexplode("recommendations").alias(
            "position",
            "recommendation"
        )
    )

    df = df.select(
        "user_index",
        (F.col("position") + 1).alias("rank"),
        F.col("recommendation.track_index").alias("track_index"),
        F.col("recommendation.rating").alias("score")
    )

    # Mengembalikan ID asli lagu
    df = df.join(
        track_mapping,
        on="track_index",
        how="inner"
    )

    # Padatkan kandidat sebelum join agar ID teks pengguna tidak ikut per kandidat.
    return (
        df.groupBy("user_index")
        .agg(
            F.sort_array(
                F.collect_list(
                    F.struct(
                        "rank",
                        "track_id",
                        "score"
                    )
                )
            ).alias("recommendations")
        )
        .join(user_mapping, on="user_index", how="inner")
        .select("user_id", "recommendations")
    )


def save_recommendations(df):
    destination = f"{GOLD_PATH}/recommendations"

    df.write.mode("overwrite").parquet(destination)
    print(f"Recommendations saved to {destination}")


def predict_data():
    model = load_model()

    if model is None:
        raise FileNotFoundError(f"ALS model not found at {MODEL_PATH}")

    if RECOMMENDATION_LIMIT <= 0:
        raise ValueError("BATCH_CANDIDATES must be positive")
    df = model.recommendForAllUsers(RECOMMENDATION_LIMIT)

    df = decode_recommendations(df)

    print(
        f"Computing top {RECOMMENDATION_LIMIT} candidates for all users, "
        "decoding IDs, and writing Parquet...",
        flush=True,
    )
    save_recommendations(df)


def main():
    try:
        print("=" * 50)
        print("Starting prediction process...")

        predict_data()

        print("=" * 50)
        print("Prediction process completed.")

    except Exception as e:
        print(f"Prediction process failed: {e}")
        raise
    finally:
        spark.stop()

main()
