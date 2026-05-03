from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder \
    .appName("Task4-DiscountedPrice") \
    .config("spark.driver.extraJavaOptions", "-Dlog4j.configuration=file:/media/tony/hard/college/stream/team-task/log4j2.xml") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("customer", StringType(), True),
    StructField("product", StringType(), True),
    StructField("price", IntegerType(), True)
])

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders") \
    .option("startingOffsets", "earliest") \
    .load()

json_df = raw_df.selectExpr("CAST(value AS STRING) as json_value")
orders_df = json_df.select(from_json(col("json_value"), schema).alias("data")) \
    .select("data.*")

# Task 4 - Add Discounted Price (10% discount)
discount_df = orders_df.withColumn("discounted_price", col("price") * 0.9)

print("=== Task 4: Showing Orders with 10% Discount ===")
print("Example: Laptop price 1200 -> discounted_price 1080")
print("Output below:\n")

query = discount_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()
