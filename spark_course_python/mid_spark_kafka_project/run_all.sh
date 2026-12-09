#!/bin/bash
DIR=/home/developer/projects/spark-course-python/spark_course_python/mid_spark_kafka_project
LOGS=$DIR/logs
mkdir -p $LOGS

start() {
  name=$1
  nohup python3 $DIR/$name.py > $LOGS/$name.log 2>&1 &
  echo $! > $LOGS/$name.pid
  echo "started $name (PID $!)"
}
start ex1_car_models_creation
sleep 20
start ex2_car_colors_creation          # שנה לשם הקובץ של ה-generator
sleep 20
start ex3_car_generate_creation         # שנה לשם הקובץ של ההעשרה
sleep 20
start ex4_data_generate_to_kafka
sleep 20
start ex5_data_enrichment
sleep 20
start ex6_data_alerting_detection
sleep 20
start ex7_data_alerting_Counting