FROM apache/spark:3.5.6-python3 AS kafka-deps
USER root
RUN mkdir /opt/kafka-jars && touch /tmp/resolve.py && \
    /opt/spark/bin/spark-submit --master 'local[1]' \
      --conf spark.jars.ivy=/tmp/music-ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 \
      /tmp/resolve.py && \
    cp /tmp/music-ivy/jars/*.jar /opt/kafka-jars/

FROM apache/spark:3.5.6-python3
USER root
# Keep dependencies compatible with the Spark 3.5.6 image's Python 3.8.
RUN python3 -m pip install --no-cache-dir numpy==1.24.4 pymongo==4.10.1
COPY --from=kafka-deps /opt/kafka-jars /opt/kafka-jars
COPY app/ /app/
WORKDIR /app
USER 185
RUN printf '%s\n' 'from pyspark.ml.feature import StringIndexer' \
      'from pyspark.ml.recommendation import ALS' > /tmp/check-mllib.py && \
    /opt/spark/bin/spark-submit --master 'local[1]' /tmp/check-mllib.py && \
    rm /tmp/check-mllib.py
