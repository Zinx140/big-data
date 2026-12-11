import os
import subprocess
import time

def main():
    jobs = ("extract", "transform", "load", "train", "predict", "publish")
    interval = int(os.getenv("BATCH_INTERVAL_SECONDS", "21600"))
    if interval <= 0:
        raise ValueError("BATCH_INTERVAL_SECONDS must be positive")

    spark_submit = [
        "/opt/spark/bin/spark-submit",
        "--master", f"local[{os.getenv('BATCH_CORES', '4')}]",
        "--driver-memory", os.getenv("BATCH_DRIVER_MEMORY", "4g"),
        "--conf", f"spark.default.parallelism={os.getenv('BATCH_PARTITIONS', '16')}",
        "--conf", f"spark.sql.shuffle.partitions={os.getenv('BATCH_SHUFFLE_PARTITIONS', '64')}",
    ]
    while True:
        try:
            for job in jobs:
                print(f"Running batch job {job}", flush=True)
                subprocess.run([*spark_submit, f"/app/jobs/{job}.py"], check=True)
        except subprocess.CalledProcessError as error:
            print(f"Batch stopped at job {job} with exit code {error.returncode}", flush=True)
            time.sleep(min(interval, 60))
            continue
        time.sleep(interval)

main()
