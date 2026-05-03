#!/usr/bin/env python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import time

spark = SparkSession.builder \
    .appName("Task1-ShowOrders") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("customer", StringType(), True),
    StructField("product", StringType(), True),
    StructField("price", IntegerType(), True)
])

# Read from earliest to get all data
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders") \
    .option("startingOffsets", "earliest") \
    .load()

json_df = raw_df.selectExpr("CAST(value AS STRING) as json_value")
orders_df = json_df.select(from_json(col("json_value"), schema).alias("data")) \
    .select("data.*")

print("=== Task 1: Showing Incoming Orders ===")
print("Expected columns: customer, product, price\n")

query = orders_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

# Let it run for 30 seconds to process all data
time.sleep(30)
query.stop()
print("\nTask 1 completed.")
spark.stop()
