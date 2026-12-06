# Producing Data From Kafka To Kafka

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from kafka import KafkaProducer
import json


topic = 'gps-user-review-source'
brokers = 'course-kafka:9092'


#clinet
spark = SparkSession \
    .builder \
    .master("local[*]") \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .appName('ex6_spark_kafka') \
    .getOrCreate()

#readStream.load()
streaming_df = spark.readStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', brokers) \
    .option('subscribe', topic) \
    .option('startingOffsets', 'earliest') \
    .load()\
    .select(F.col('value').cast(T.StringType()))   

# streaming_df.printSchema()


#structure build of df
json_schema = T.StructType([
    T.StructField("application_name", T.StringType(), True),
    T.StructField("translated_review", T.StringType(), True),
    T.StructField("sentiment_rank", T.IntegerType(), True),
    T.StructField("sentiment_polarity", T.FloatType(), True),
    T.StructField("sentiment_subjectivity", T.FloatType(), True)
    ])



parsed_df = streaming_df\
        .withColumn('parsed_json', F.from_json(F.col('value'), json_schema))\
        .select(F.col('parsed_json.*'))    

static_data_df = spark.read.parquet('spark_course_python/data/source/google_apps/')
static_data_df.cache()

aggregated_df = parsed_df\
    .groupBy(F.col('application_name'))\
    .agg(F.sum(F.when(F.col('sentiment_rank') ==1,1).otherwise(0)).alias("count_positive_reviews"),
         F.sum(F.when(F.col('sentiment_rank') ==0,1).otherwise(0)).alias("count_neutral_reviews"),
         F.sum(F.when(F.col('sentiment_rank') ==-1,1).otherwise(0)).alias("count_negative_reviews"),
         F.avg("sentiment_polarity").alias("avg_polarity"),
         F.avg("sentiment_subjectivity").alias("avg_subjectivity"))\
    .join(static_data_df, ['application_name'])

#joined_df = aggregated_df.join(F.broadcast(static_data_df), ['application_name'])

#parsed_df.printSchema()
# aggregated_df.printSchema()

# Catch all the column names in a list to use in the select statement to convert the DataFrame to JSON format.
fields_list=aggregated_df.schema.fieldNames()
# select all the columns in the DataFrame as a list of Column objects to use in the select statement to convert the DataFrame to JSON format.
fields_as_cols=list(map(lambda col_name: F.col(col_name), fields_list))


json_df = aggregated_df\
    .withColumn('to_json_struct',F.struct(fields_as_cols))\
    .select(F.to_json(F.col('to_json_struct')).alias('value'))


query = (
    json_df
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "course-kafka:9092")
    .option("topic", "gps-with-reviews")
    .option("checkpointLocation", "/tmp/checkpoint/ex6/review_calculation") #"hdfs://course-hdfs:8020/checkpoint/ex6/review_calculation")
    .outputMode("update")
    .start()
)

query.awaitTermination()

static_data_df.unpersist()

spark.stop()