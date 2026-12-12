import random
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pyspark.sql.types as T

spark = SparkSession.builder.appName("CarsGenerator").getOrCreate()

unique_car_ids = random.sample(range(1_000_000, 10_000_000), 20)
rows = [(cid,) for cid in unique_car_ids]

schema = T.StructType([
    T.StructField("car_id", T.IntegerType(), False),
])

cars_df = (
    spark.createDataFrame(rows, schema=schema)
    .withColumn("driver_id", (F.floor(F.rand() * 900_000_000) + 100_000_000).cast("int"))
    .withColumn("model_id", (F.floor(F.rand() * 7) + 1).cast("int"))
    .withColumn("color_id", (F.floor(F.rand() * 7) + 1).cast("int"))
)

cars_path = "/home/developer/data_mid_project/dims/cars"
cars_df.write.mode("overwrite").parquet(cars_path)

print("--- cars preview (2 rows) ---")
spark.read.parquet(cars_path).show(2, truncate=False)

spark.stop()