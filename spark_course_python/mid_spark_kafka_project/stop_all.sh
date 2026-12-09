#!/bin/bash
LOGS=/home/developer/projects/spark-course-python/spark_course_python/mid_spark_kafka_project/logs
for f in $LOGS/*.pid; do
  pid=$(cat $f)
  kill $pid 2>/dev/null && echo "stopped $pid"
  rm $f
done
pkill -f pyspark-shell