from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, from_unixtime
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder \
    .appName("KafkaSparkOrdersWorkshop") \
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

# Task 1 - Show Incoming Orders (already done above with orders_df)

# Task 2 - Select Product Names Only
products_df = orders_df.select("product")

# Task 3 - Filter Expensive Orders (price > 500)
expensive_df = orders_df.filter(col("price") > 500)

# Task 4 - Add Discounted Price (10% discount)
discount_df = orders_df.withColumn("discounted_price", col("price") * 0.9)

# Bonus Task - Count Orders per Customer
count_df = orders_df.groupBy("customer").count()

# Run Task 1: Show all incoming orders
print("=== Task 1: Showing Incoming Orders ===")
query1 = orders_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

# Run Task 2: Show only product names
print("=== Task 2: Showing Product Names Only ===")
query2 = products_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

# Run Task 3: Show expensive orders only
print("=== Task 3: Showing Expensive Orders (price > 500) ===")
query3 = expensive_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

# Run Task 4: Show orders with discounted price
print("=== Task 4: Showing Orders with 10% Discount ===")
query4 = discount_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

# Run Bonus Task: Count orders per customer (complete mode for aggregation)
print("=== Bonus Task: Counting Orders per Customer ===")
query5 = count_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()

query1.awaitTermination()
