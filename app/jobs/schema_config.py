from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
    BooleanType
)

HISTORY_SCHEMA = StructType([
    StructField("_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("track_id", StringType(), True),
    StructField("playcount", LongType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("is_extracted", BooleanType(), True)
])