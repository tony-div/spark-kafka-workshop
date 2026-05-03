#!/bin/bash
# Wrapper to run PySpark with clean output (WARN logs only)
export SPARK_HOME="/media/tony/hard/college/stream/team-task/venv/lib/python3.11/site-packages/pyspark"
source /media/tony/hard/college/stream/team-task/venv/bin/activate 2>/dev/null

# Redirect all launcher output to /dev/null, only show Spark app output
exec 3>&1  # Save stdout
exec 1>/dev/null 2>/dev/null  # Suppress launcher output
/media/tony/hard/college/stream/team-task/venv/bin/spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
    --conf "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:/media/tony/hard/college/stream/team-task/log4j2.xml" \
    "$@" 2>&1 | tee >(cat >&3)  # Show only app output
