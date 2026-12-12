from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pyspark.sql.types as T

spark = (
    SparkSession.builder.appName("DataEnrichment")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0",
    )
    .getOrCreate()
)

## all tables are read from parquet files created in ModelCreation.py and CarsGenerator.py
cars_df = spark.read.parquet("/home/developer/data_mid_project/dims/cars").select(
    "car_id", "driver_id", "model_id", "color_id"
)
models_df = spark.read.parquet("/home/developer/data_mid_project/dims/car_models").select(
    "model_id",
    F.col("car_brand").alias("brand_name"),
    F.col("car_model").alias("model_name"),
)
colors_df = spark.read.parquet("/home/developer/data_mid_project/dims/car_colors").select(
    "color_id",
    F.col("color_name").alias("color_name"),
)

## join the dimensions to create a single dataframe for enrichment
dims_df = (
    cars_df.join(models_df, on="model_id", how="left")
    .join(colors_df, on="color_id", how="left")
    .select("car_id", "driver_id", "brand_name", "model_name", "color_name")
)

# format of the events coming from Kafka
event_schema = T.StructType([
    T.StructField("event_id", T.StringType(), True),
    T.StructField("event_time", T.TimestampType(), True),
    T.StructField("car_id", T.IntegerType(), True),
    T.StructField("speed", T.IntegerType(), True),
    T.StructField("rpm", T.IntegerType(), True),
    T.StructField("gear", T.IntegerType(), True),
])

#read the stream of events from Kafka topic "sensors-sample"
raw_stream_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "course-kafka:9092")
    .option("subscribe", "sensors-sample")
    .option("startingOffsets", "earliest")
    .load()
)

parsed_df = (
    raw_stream_df.select(
        F.from_json(F.col("value").cast("string"), event_schema).alias("data")
    )
    .select("data.*")
)

# join the parsed events with the dimensions dataframe to enrich the events 
enriched_df = (
    parsed_df.join(F.broadcast(dims_df), on="car_id", how="left")
    .withColumn("expected_gear", F.round(F.col("speed") / 30).cast("int"))
    .select(
        "event_id",
        "event_time",
        "car_id",
        "driver_id",
        "brand_name",
        "model_name",
        "color_name",
        "speed",
        "rpm",
        "gear",
        "expected_gear",
    )
)

# send back the enriched events to Kafka topic "samples-enriched" in JSON format
output_df = enriched_df.select(
    F.to_json(F.struct(*enriched_df.columns)).alias("value")
)

try:
    (
        output_df.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", "course-kafka:9092")
        .option("topic", "samples-enriched")
        .option("checkpointLocation", "/tmp/checkpoints/data_enrichment")
        .outputMode("append")
        .start()
        .awaitTermination()
    )
finally:
    spark.stop()