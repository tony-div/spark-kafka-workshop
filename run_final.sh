#!/bin/bash
export SPARK_HOME="/media/tony/hard/college/stream/team-task/venv/lib/python3.11/site-packages/pyspark"
source /media/tony/hard/college/stream/team-task/venv/bin/activate 2>/dev/null

# Run spark-submit and filter out all INFO/WARN messages, only show application output
exec 3>&1
/media/tony/hard/college/stream/team-task/venv/bin/spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
    --conf "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:///media/tony/hard/college/stream/team-task/log4j2.xml" \
    "$@" 2>&1 | grep -v "^[0-9][0-9]/[0-9][0-9]/[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9] INFO" | grep -v "^::" | grep -v "^$|found|confs:|modules"
