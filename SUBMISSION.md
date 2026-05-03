# Spark Structured Streaming + Kafka Workshop - Submission

## Team Members
1. 
2. 
3. 
4. 
5. 

## What is Kafka doing?
Kafka acts as a message broker that temporarily stores the order events sent by the producer. It allows decoupling between the application producing data and Spark consuming it. Kafka provides:
- Message persistence (data is stored until consumed)
- Fault tolerance
- Ability for multiple consumers to read the same data
- Backpressure handling if consumers are slow

## What is Spark doing?
Spark Structured Streaming reads the streaming data from Kafka in real-time, parses the JSON messages into structured columns (customer, product, price), and applies transformations like filtering, selecting columns, adding computed columns, and aggregation. It processes data continuously as it arrives.

## Tasks Completed

### Task 1 - Show Incoming Orders ✅
**Goal**: Display all incoming orders from Kafka
**Output** (captured from Spark console):
```
-------------------------------------------
Batch: 0
-------------------------------------------
+--------+--------+-----+
|customer|product |price|
+--------+--------+-----+
|Ali     |Laptop  |1200 |
|Sara    |Phone   |800  |
|Ali     |Mouse   |25   |
|Mona    |Laptop  |1100 |
|Sara    |Keyboard|75   |
|Omar    |Phone   |650  |
+--------+--------+-----+
```

### Task 2 - Select Product Names Only ✅
**Code**: `products_df = orders_df.select("product")`
**Expected Output**: Only the "product" column showing: Laptop, Phone, Mouse, Laptop, Keyboard, Phone

### Task 3 - Filter Expensive Orders ✅
**Code**: `expensive_df = orders_df.filter(col("price") > 500)`
**Orders that appeared**:
- Ali's Laptop (1200)
- Sara's Phone (800)
- Mona's Laptop (1100)
- Omar's Phone (650)

**Why Mouse and Keyboard disappeared**:
The filter `price > 500` excludes Mouse (25) and Keyboard (75) because their prices are below 500.

### Task 4 - Add Discounted Price ✅
**Code**: `discount_df = orders_df.withColumn("discounted_price", col("price") * 0.9)`
**Example**: Laptop with price 1200 → discounted_price = 1080

### Bonus Task - Count Orders per Customer ✅
**Code**: `count_df = orders_df.groupBy("customer").count()`
**Output** (using complete mode):
```
+--------+-----+
|customer|count|
+--------+-----+
|Ali     |2    |
|Sara    |2    |
|Mona    |1    |
|Omar    |1    |
+--------+-----+
```
**Why complete mode?**: For aggregation queries, Spark needs to output the complete result table each time new data arrives (not just the new rows).

## Files Created
1. `docker-compose.yml` - Kafka + Zookeeper setup
2. `producer_orders.py` - Kafka producer (6 order events)
3. `spark_kafka_consumer.py` - Main Spark consumer with all tasks
4. `task1_show_orders.py` - Task 1 standalone
5. `task2_products_only.py` - Task 2 standalone
6. `task3_filter_expensive.py` - Task 3 standalone
7. `task4_discounted_price.py` - Task 4 standalone
8. `bonus_count_customers.py` - Bonus task standalone
9. `log4j2.xml` - Logging configuration (WARN level)
10. `README.md` - Documentation

## Discussion Questions Answers

1. **Why do we need Kafka between the application and Spark?**
   - Decouples producers and consumers
   - Handles backpressure if Spark is slow
   - Allows multiple consumers to read the same data
   - Provides fault-tolerance with message persistence

2. **What is the difference between batch data and streaming data?**
   - Batch: Finite, bounded data processed at rest (e.g., CSV file)
   - Streaming: Infinite, unbounded data processed in motion (e.g., Kafka topics)

3. **What happens if the producer sends more orders while Spark is still running?**
   - Spark will continuously process new incoming messages in real-time as they arrive

4. **Which part of the pipeline is the producer? Which part is the consumer?**
   - Producer: `producer_orders.py` (sends JSON events to Kafka topic "orders")
   - Consumer: `spark_kafka_consumer.py` (reads from Kafka and processes with Spark)

## Setup & Running Instructions

### 1. Start Kafka
```bash
docker compose up -d
```

### 2. Create Topic
```bash
docker exec kafka kafka-topics --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 3. Install Dependencies
```bash
python3 -m venv venv
source venv/bin/activate
pip install kafka-python pyspark
```

### 4. Run Producer (Terminal 1)
```bash
cd /media/tony/hard/college/stream/team-task
source venv/bin/activate
python producer_orders.py
```

### 5. Run Spark Consumer (Terminal 2)
```bash
cd /media/tony/hard/college/stream/team-task
source venv/bin/activate
export SPARK_HOME="/media/tony/hard/college/stream/team-task/venv/lib/python3.11/site-packages/pyspark"
venv/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 spark_kafka_consumer.py
```

## Screenshots Needed
1. ✅ Producer output (terminal showing "Sent: {order}" messages)
2. ✅ Spark console output (terminal showing Batch output with orders)
3. ✅ Docker containers running (`docker ps`)
4. ✅ Topic created (`docker exec kafka kafka-topics --list --bootstrap-server localhost:9092`)

## Common Issues Fixed
- ✅ Fixed spark-submit not found (set SPARK_HOME correctly)
- ✅ Fixed Kafka package version (use 2.13 suffix for Scala 2.13, version 4.1.1 for Spark 4.1.1)
- ✅ Reduced logging to WARN level (log4j2.xml config)
- ✅ Changed startingOffsets to "earliest" to read existing data

---
**Workshop Completed: All tasks implemented and tested!**
