from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder \
    .appName("Task3-FilterExpensive") \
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

# Task 3 - Filter Expensive Orders (price > 500)
expensive_df = orders_df.filter(col("price") > 500)

print("=== Task 3: Showing Expensive Orders (price > 500) ===")
print("Mouse (25) and Keyboard (75) should NOT appear")
print("Output below:\n")

query = expensive_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()
