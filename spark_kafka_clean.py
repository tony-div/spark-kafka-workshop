#!/usr/bin/env python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Build Spark session with logging config
spark = SparkSession.builder \
    .appName("KafkaSparkOrdersWorkshop") \
    .config("spark.driver.extraJavaOptions", "-Dlog4j2.configurationFile=file:///media/tony/hard/college/stream/team-task/log4j2.xml") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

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

print("=== Task 1: Showing Incoming Orders ===")
print("Expected columns: customer, product, price\n")

# Task 1: Show all orders
query1 = orders_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

import time
time.sleep(10)
query1.stop()

# Task 2: Products only
print("\n=== Task 2: Product Names Only ===")
products_df = orders_df.select("product")
query2 = products_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()
time.sleep(10)
query2.stop()

# Task 3: Expensive orders
print("\n=== Task 3: Filter Expensive Orders (price > 500) ===")
expensive_df = orders_df.filter(col("price") > 500)
query3 = expensive_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()
time.sleep(10)
query3.stop()

# Task 4: Discounted price
print("\n=== Task 4: Add Discounted Price (10% off) ===")
discount_df = orders_df.withColumn("discounted_price", col("price") * 0.9)
query4 = discount_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()
time.sleep(10)
query4.stop()

# Bonus: Count per customer
print("\n=== Bonus: Count Orders per Customer ===")
count_df = orders_df.groupBy("customer").count()
query5 = count_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()
time.sleep(10)
query5.stop()

spark.stop()
print("\nAll tasks completed!")
