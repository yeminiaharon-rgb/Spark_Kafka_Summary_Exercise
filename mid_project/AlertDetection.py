from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pyspark.sql.types as T

spark = (
    SparkSession.builder.appName("AlertDetection")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0",
    )
    .getOrCreate()
)

# schema of the enriched data coming from the Kafka topic "samples-enriched"
enriched_schema = T.StructType([
    T.StructField("event_id", T.StringType(), True),
    T.StructField("event_time", T.TimestampType(), True),
    T.StructField("car_id", T.IntegerType(), True),
    T.StructField("driver_id", T.IntegerType(), True),
    T.StructField("brand_name", T.StringType(), True),
    T.StructField("model_name", T.StringType(), True),
    T.StructField("color_name", T.StringType(), True),
    T.StructField("speed", T.IntegerType(), True),
    T.StructField("rpm", T.IntegerType(), True),
    T.StructField("gear", T.IntegerType(), True),
    T.StructField("expected_gear", T.IntegerType(), True),
])

# read the stream of enriched events from Kafka topic "samples-enriched"
raw_stream_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "course-kafka:9092")
    .option("subscribe", "samples-enriched")
    .option("startingOffsets", "earliest")
    .load()
)

parsed_df = (
    raw_stream_df.select(
        F.from_json(F.col("value").cast("string"), enriched_schema).alias("data")
    )
    .select("data.*")
)

# filter the events that meet the alert conditions
alerts_df = parsed_df.filter(
      (F.col("speed") > 120)
    | (F.col("expected_gear") != F.col("gear"))
    | (F.col("rpm") > 6000)
)

# send back the alerts to Kafka topic "alert-data" in JSON format
output_df = alerts_df.select(
    F.to_json(F.struct(*alerts_df.columns)).alias("value")
)

try:
    (
        output_df.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", "course-kafka:9092")
        .option("topic", "alert-data")
        .option("checkpointLocation", "/tmp/checkpoints/alert_detection")
        .outputMode("append")
        .start()
        .awaitTermination()
    )
finally:
    spark.stop()