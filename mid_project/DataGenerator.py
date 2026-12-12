import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("DataGenerator")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0",
    )
    .getOrCreate()
)


cars_df = spark.read.parquet("/home/developer/data_mid_project/dims/cars").select("car_id").cache()
cars_df.count() 

try:
    while True:
        events_df = (
            cars_df.withColumn("event_id", F.expr("uuid()"))
            .withColumn("event_time", F.current_timestamp())
            .withColumn("speed", F.floor(F.rand() * 201).cast("int"))
            .withColumn("rpm", F.floor(F.rand() * 8001).cast("int"))
            .withColumn("gear", (F.floor(F.rand() * 7) + 1).cast("int"))
        )

        kafka_df = events_df.select(
            F.to_json(
                F.struct("event_id", "event_time", "car_id", "speed", "rpm", "gear")
            ).alias("value")
        )

        (
            kafka_df.write.format("kafka")
            .option("kafka.bootstrap.servers", "course-kafka:9092")
            .option("topic", "sensors-sample")
            .save()
        )

        time.sleep(1)

except KeyboardInterrupt:
    pass
finally:
    spark.stop()