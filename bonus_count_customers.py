from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder \
    .appName("Bonus-CountCustomers") \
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

# Bonus Task - Count Orders per Customer
count_df = orders_df.groupBy("customer").count()

print("=== Bonus Task: Counting Orders per Customer ===")
print("Using 'complete' output mode for aggregation")
print("Output below:\n")

query = count_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()
