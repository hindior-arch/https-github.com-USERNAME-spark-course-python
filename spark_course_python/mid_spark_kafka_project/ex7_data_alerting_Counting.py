from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import functions as T
import data_dimensions_creation ,time


topic_in = 'alert-data'
VAR_INTERVAL_TIME = int((time.time() - 15 * 60) * 1000)



spark = SparkSession \
    .builder \
    .master("local[*]") \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0') \
    .appName('project_data_counting') \
    .getOrCreate()
    

streaming_df = spark.readStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'course-kafka:9092') \
    .option('subscribe', topic_in) \
    .option('startingTimestamp',str(VAR_INTERVAL_TIME)) \
    .load()\
    .select(F.col('value').cast('string'))


parsed_df= streaming_df\
        .withColumn('parsed_json', F.from_json(F.col('value'),data_dimensions_creation.json_schema_data_alerts_counting))\
        .select(F.col('parsed_json.*'))


# convert_df = parsed_df \
#     .select(
#             F.to_timestamp('event_time', "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias('event_time'),
#             F.col('color_name'),
#             F.col('speed'),
#             F.col('gear'),
#             F.col('rpm')
#             )



def alert_counter(batch_df, batch_id):
    result = batch_df.agg(
        F.count(F.lit(1)).alias('num_of_rows'),
        F.sum(F.when(F.col('color_name') == 'Black', 1).otherwise(0)).alias('num_of_black'),
        F.sum(F.when(F.col('color_name') == 'White', 1).otherwise(0)).alias('num_of_white'),
        F.sum(F.when(F.col('color_name') == 'Silver', 1).otherwise(0)).alias('num_of_silver'),
        F.max('speed').alias('maximum_speed'),
        F.max('gear').alias('maximum_gear'),
        F.max('rpm').alias('maximum_rpm'))
     
    result.show(truncate=False)
    result.write.mode('append').parquet('spark_course_python/data/dims/console')


#Write the final DataFrame to a Parquet file .
query = (parsed_df
    .writeStream
    .foreachBatch(alert_counter)
    .trigger(processingTime ='15 minutes')
    .option('checkpointLocation', '/tmp/checkpoint/mid_project/alerts_counting_parquet')
    .start())

query.awaitTermination()


spark.stop()