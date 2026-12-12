from pyspark.sql import SparkSession
import pyspark.sql.types as T

spark = SparkSession.builder.appName("CreateDimensionsParquet").getOrCreate()

models_schema = T.StructType([
    T.StructField("model_id", T.IntegerType(), False),
    T.StructField("car_brand", T.StringType(), True),
    T.StructField("car_model", T.StringType(), True),
])

models_data = [
    (1, "Mazda", "3"),
    (2, "Mazda", "6"),
    (3, "Toyota", "Corolla"),
    (4, "Hyundai", "i20"),
    (5, "Kia", "Sportage"),
    (6, "Kia", "Rio"),
    (7, "Kia", "Picanto"),
]

models_path = "/home/developer/data_mid_project/dims/car_models"
models_df = spark.createDataFrame(models_data, schema=models_schema)
models_df.write.mode("overwrite").parquet(models_path)

print("--- car_models preview (2 rows) ---")
spark.read.parquet(models_path).show(2, truncate=False)


colors_schema = T.StructType([
    T.StructField("color_id", T.IntegerType(), False),
    T.StructField("color_name", T.StringType(), True),
])

colors_data = [
    (1, "Black"),
    (2, "Red"),
    (3, "Gray"),
    (4, "White"),
    (5, "Green"),
    (6, "Blue"),
    (7, "Pink"),
]

colors_path = "/home/developer/data_mid_project/dims/car_colors"
colors_df = spark.createDataFrame(colors_data, schema=colors_schema)
colors_df.write.mode("overwrite").parquet(colors_path)

print("--- car_colors preview (2 rows) ---")
spark.read.parquet(colors_path).show(2, truncate=False)

spark.stop()