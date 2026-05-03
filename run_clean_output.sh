#!/bin/bash
# Run Spark with COMPLETELY clean output - only show application print statements and batch output

export SPARK_HOME="/media/tony/hard/college/stream/team-task/venv/lib/python3.11/site-packages/pyspark"
source /media/tony/hard/college/stream/team-task/venv/bin/activate 2>/dev/null

# Redirect ALL stderr to /dev/null, only show stdout (application output)
exec 2>/dev/null

/media/tony/hard/college/stream/team-task/venv/bin/spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
    --conf "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:///media/tony/hard/college/stream/team-task/log4j2.xml -Dlog4j.rootLogger=ERROR,console" \
    "$@"
