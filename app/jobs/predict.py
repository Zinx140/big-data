import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.recommendation import ALSModel

spark = SparkSession.builder.appName("PREDICT_PROCESS").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

HDFS_ROOT = os.environ["HDFS_ROOT"].rstrip("/")
GOLD_PATH = f"{HDFS_ROOT}/gold"
MODEL_PATH = f"{HDFS_ROOT}/models/als"

RECOMMENDATION_LIMIT = 100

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


def generate_recommendations(model):
    print("Generating recommendations...")
    # Keep the model's block size. Small item blocks increase the number of
    # intermediate top-k candidates Spark has to merge per user.
    return model.recommendForAllUsers(RECOMMENDATION_LIMIT)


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

    # Mengembalikan ID asli pengguna
    df = df.join(
        user_mapping,
        on="user_index",
        how="inner"
    )

    # Mengembalikan ID asli lagu
    df = df.join(
        track_mapping,
        on="track_index",
        how="inner"
    )

    # Mengelompokkan kembali rekomendasi per pengguna
    return (
        df.groupBy("user_id")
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
    )


def save_recommendations(df):
    destination = f"{GOLD_PATH}/recommendations"

    df.write.mode("overwrite").parquet(destination)
    print(f"Recommendations saved to {destination}")


def predict_data():
    model = load_model()

    if model is None:
        print("ALS model not found. Please run the training process first.")
        return
    
    df = generate_recommendations(model)

    print("Decoding recommendation IDs...")
    df = decode_recommendations(df)

    print("Saving recommendations...")
    save_recommendations(df)

    # Membaca hasil yang telah tersimpan
    # agar tidak mengulang inference
    spark.read.parquet(f"{GOLD_PATH}/recommendations").show(5, truncate=False)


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
