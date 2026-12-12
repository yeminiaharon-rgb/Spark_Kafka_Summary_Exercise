from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pyspark.sql.types as T

spark = (
    SparkSession.builder.appName("AlertCounter")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0",
    )
    .getOrCreate()
)

# schema of the enriched data coming from the Kafka topic "alert-data"
alert_schema = T.StructType([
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

# read the stream of enriched events from Kafka topic "alert-data"
raw_stream_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "course-kafka:9092")
    .option("subscribe", "alert-data")
    .option("startingOffsets", "earliest")
    .load()
)

parsed_df = (
    raw_stream_df.select(
        F.from_json(F.col("value").cast("string"), alert_schema).alias("data")
    )
    .select("data.*")
    .filter(F.col("event_time").isNotNull())
)

# aggregate the alerts by 15-minute windows 
agg_df = (
    parsed_df.withWatermark("event_time", "15 minutes")
    .groupBy(F.window(F.col("event_time"), "15 minutes").alias("window"))
    .agg(
        F.count("*").alias("num_of_rows"),
        F.sum(F.when(F.lower(F.col("color_name")) == "black", 1).otherwise(0)).alias("num_of_black"),
        F.sum(F.when(F.lower(F.col("color_name")) == "white", 1).otherwise(0)).alias("num_of_white"),
        F.sum(F.when(F.lower(F.col("color_name")) == "silver", 1).otherwise(0)).alias("num_of_silver"),
        F.max("speed").alias("maximum_speed"),
        F.max("gear").alias("maximum_gear"),
        F.max("rpm").alias("maximum_rpm"),
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "num_of_rows",
        "num_of_black",
        "num_of_white",
        "num_of_silver",
        "maximum_speed",
        "maximum_gear",
        "maximum_rpm",
    )
)

# write the aggregated results to the console in update mode
try:
    (
        agg_df.writeStream.format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "/tmp/checkpoints/alert_counter")
        .outputMode("update")
        .start()
        .awaitTermination()
    )
finally:
    spark.stop()