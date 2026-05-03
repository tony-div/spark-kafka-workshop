#!/bin/bash
# Wrapper script to run PySpark tasks with Kafka
export SPARK_HOME="/media/tony/hard/college/stream/team-task/venv/lib/python3.11/site-packages/pyspark"
source /media/tony/hard/college/stream/team-task/venv/bin/activate

exec /media/tony/hard/college/stream/team-task/venv/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 "$@"
