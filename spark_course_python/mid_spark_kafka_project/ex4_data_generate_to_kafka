from pyspark.sql import SparkSession
from kafka import KafkaProducer

import data_dimensions_creation
import random
from datetime import datetime, time
import json ,time

topic = 'sensors-sample'
brokers = 'course-kafka:9092'
event_interval = 10000
sleep_seconds = 1

producer = KafkaProducer(bootstrap_servers=brokers, 
                                     value_serializer=lambda v: json.dumps(v).encode('utf-8'))


#clinet
spark = SparkSession \
    .builder \
    .master("local[*]") \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .appName('project_date_generate_to_kafka') \
    .getOrCreate()

df_cars = spark.read.parquet('spark_course_python/data/dims/cars')
# df_cars.show()

car_rows = df_cars.collect()

try:
    while True:
        for row in car_rows:
            event_id = event_interval
            event_time = datetime.now().strftime("%d-%m-%Y %H:%M:%S")
            car_id = row['car_id']
            speed = random.randint(0, 200)
            rpm = random.randint(0, 8000)
            gear = random.randint(1, 7)
            
            event_interval += 1
            car_event = {
                'event_id': event_id,
                'event_time': event_time,
                'car_id': car_id,
                'speed': speed,
                'rpm': rpm,
                'gear': gear
            }
            
            # print(data)
            producer.send(topic=topic,  value=car_event)
                            
        time.sleep(sleep_seconds)               # בלי זה הלולאה תרוץ במהירות מקסימלית
finally:    
    producer.flush()
    producer.close()
    
    spark.stop()