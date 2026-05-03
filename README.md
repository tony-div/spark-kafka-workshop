# Spark Structured Streaming + Kafka Workshop

Beginner In-Class Team Task - Stream Processing Course

## Overview

This workshop demonstrates a complete streaming pipeline: **Python Kafka Producer → Kafka Topic → Spark Structured Streaming Consumer → Console Output**

**Duration**: 1 hour 30 minutes  
**Team size**: ≤ 5 students  
**Difficulty**: Beginner - first exposure to Spark

## Learning Objectives

- Understand the role of Kafka as a message broker in a streaming pipeline
- Understand the role of Spark Structured Streaming as a consumer and processor
- Read streaming data from a Kafka topic using Spark
- Parse JSON order events into columns
- Apply simple streaming transformations (select, filter, aggregation)

## Architecture

```
Python Kafka Producer → Kafka Topic: orders → Spark Structured Streaming Consumer → Console Output
```

## Prerequisites

- Docker Desktop or Docker Engine installed
- Python 3.8+ installed
- Java 11 or 17 (for Spark)
- Git installed
- At least 4GB RAM available

## Step-by-Step Execution Guide

### Step 1: Clone/Download the Project

```bash
git clone <repository-url>
cd team-task
```

### Step 2: Start Kafka and Zookeeper

```bash
docker compose up -d
```

Verify containers are running:
```bash
docker ps
```

You should see `zookeeper` and `kafka` containers running.

### Step 3: Create Kafka Topic

```bash
docker exec kafka kafka-topics --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

Verify topic exists:
```bash
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Step 4: Set Up Python Virtual Environment

```bash
python3 -m venv venv
source venv/bin/activate
pip install kafka-python pyspark
```

### Step 5: Run the Kafka Producer

Open **Terminal 1**:
```bash
cd /path/to/team-task
source venv/bin/activate
python producer_orders.py
```

**Expected output**:
```
Sent: {'customer': 'Ali', 'product': 'Laptop', 'price': 1200}
Sent: {'customer': 'Sara', 'product': 'Phone', 'price': 800}
Sent: {'customer': 'Ali', 'product': 'Mouse', 'price': 25}
Sent: {'customer': 'Mona', 'product': 'Laptop', 'price': 1100}
Sent: {'customer': 'Sara', 'product': 'Keyboard', 'price': 75}
Sent: {'customer': 'Omar', 'product': 'Phone', 'price': 650}
```

### Step 6: Run the Spark Consumer

Open **Terminal 2** (keep producer running in Terminal 1):
```bash
cd /path/to/team-task
source venv/bin/activate
export SPARK_HOME="/path/to/team-task/venv/lib/python3.11/site-packages/pyspark"
venv/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 spark_kafka_consumer.py 2>/dev/null
```

**Note**: Replace `/path/to/team-task` with your actual project path.

**Expected output** (after scrolling past initialization messages):
```
=== Task 1: Showing Incoming Orders ===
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

## Tasks Completed

### Task 1 - Show Incoming Orders
**Goal**: Display all incoming orders from Kafka in the Spark console.  
**File**: `task1_show_orders.py` or run via `spark_kafka_consumer.py`  
**Expected columns**: customer, product, price

### Task 2 - Select Product Names Only
**Goal**: Display only the product column.  
**Code**: `products_df = orders_df.select("product")`

### Task 3 - Filter Expensive Orders
**Goal**: Display only orders where price > 500.  
**Code**: `expensive_df = orders_df.filter(col("price") > 500)`  

**Orders that appear**:
- Ali's Laptop (1200)
- Sara's Phone (800)
- Mona's Laptop (1100)
- Omar's Phone (650)

**Why Mouse and Keyboard disappear**: Their prices (25 and 75) are below 500.

### Task 4 - Add Discounted Price
**Goal**: Add a `discounted_price` column with 10% discount.  
**Code**: `discount_df = orders_df.withColumn("discounted_price", col("price") * 0.9)`  
**Example**: Laptop price 1200 → discounted_price 1080

### Bonus Task - Count Orders per Customer
**Goal**: Count how many orders each customer placed.  
**Code**: `count_df = orders_df.groupBy("customer").count()`  
**Output mode**: Complete (shows full aggregation result table)

## File Structure

```
team-task/
├── docker-compose.yml          # Kafka + Zookeeper setup
├── producer_orders.py         # Kafka producer (sends 6 order events)
├── spark_kafka_consumer.py    # Main Spark consumer with all tasks
├── task1_show_orders.py      # Task 1 standalone
├── task2_products_only.py    # Task 2 standalone
├── task3_filter_expensive.py # Task 3 standalone
├── task4_discounted_price.py # Task 4 standalone
├── bonus_count_customers.py  # Bonus task standalone
├── log4j2.xml                # Logging configuration (WARN level)
├── README.md                  # This file
├── SUBMISSION.md              # Submission template with answers
└── venv/                     # Python virtual environment
```

## Discussion Questions Answers

### 1. Why do we need Kafka between the application and Spark?
- **Decouples** producers and consumers
- **Handles backpressure** if Spark is slow
- **Allows multiple consumers** to read the same data
- **Provides fault-tolerance** with message persistence

### 2. What is the difference between batch data and streaming data?
- **Batch**: Finite, bounded data processed at rest (e.g., CSV file)
- **Streaming**: Infinite, unbounded data processed in motion (e.g., Kafka topics)

### 3. What happens if the producer sends more orders while Spark is still running?
Spark will **continuously process** new incoming messages in real-time as they arrive.

### 4. Which part of the pipeline is the producer? Which part is the consumer?
- **Producer**: `producer_orders.py` (sends JSON events to Kafka topic "orders")
- **Consumer**: `spark_kafka_consumer.py` (reads from Kafka and processes with Spark)

## Common Issues & Fixes

### No output in Spark
**Fix**: Start Spark consumer FIRST, then run the producer.

### Kafka connection error
**Fix**: Check that Kafka container is running and port 9092 is available:
```bash
docker ps
telnet localhost 9092
```

### Package not found
**Fix**: Ensure the Spark Kafka package version matches your Spark version.  
For Spark 4.1.1, use: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1`

### Topic does not exist
**Fix**: Recreate the topic:
```bash
docker exec kafka kafka-topics --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### Too many logs
**Fix**: Logging is already configured to WARN level via `log4j2.xml`.  
You can also suppress launcher output by adding `2>/dev/null` to the spark-submit command.

## Stopping the Environment

```bash
docker compose down
```

To remove the virtual environment:
```bash
rm -rf venv
```

## Submission Checklist

- [ ] Final Spark consumer code (`spark_kafka_consumer.py`)
- [ ] Screenshot of producer sending events
- [ ] Screenshot of Spark console output
- [ ] Short explanation in `SUBMISSION.md` (What is Kafka doing? What is Spark doing?)
- [ ] Team member names added to `SUBMISSION.md`

---

**Final Reminder**: The aim is not to memorize code. The aim is to understand the streaming flow: events are produced, Kafka stores them temporarily, and Spark consumes and processes them.
