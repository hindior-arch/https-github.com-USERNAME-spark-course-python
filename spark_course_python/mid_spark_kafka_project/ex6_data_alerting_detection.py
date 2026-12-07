from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import data_dimensions_creation 


topic_in = 'samples-enriched'
topic_out = 'alert-data'

SPEED_LIMIT = 120
RPM_LIMIT = 6000


spark = SparkSession \
    .builder \
    .master("local[*]") \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .appName('project_data_alerting') \
    .getOrCreate()


streaming_df = spark.readStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'course-kafka:9092') \
    .option('subscribe', topic_in) \
    .option('startingOffsets', 'earliest') \
    .load()\
    .select(F.col('value').cast('string'))


parsed_df = streaming_df\
        .withColumn('parsed_json', F.from_json(F.col('value'), data_dimensions_creation.json_schema_data_alerts))\
        .select(F.col('parsed_json.*'))


# parsed_df.printSchema()



alert_df = parsed_df\
    .withColumn('speed_alert', F.col('speed') > SPEED_LIMIT)\
    .withColumn('gear_alert',  F.col('gear') != F.col('expected_gear'))\
    .withColumn('rpm_alert',   F.col('rpm') > RPM_LIMIT)\
    .filter(F.col('speed_alert') | F.col('gear_alert') | F.col('rpm_alert'))\
    .select(
        F.col('event_id').alias('event_id_alert'),
        F.col('event_time'),
        F.col('car_id'),
        F.col('speed'),
        F.col('gear'),
        F.col('expected_gear'),
        F.col('rpm'),
        F.col('speed_alert'),
        F.col('gear_alert'),
        F.col('rpm_alert'),
        F.col('driver_id'),
        F.col('brand_name'),
        F.col('color_name')
    )
    
# fields_list = alert_df.schema.fieldNames()
# fields_as_cols = list(map(lambda col_name: F.col(col_name), fields_list))

# df_json = alert_df \
#     .withColumn('to_json_struct', F.struct(fields_as_cols)) \
#     .select(F.to_json(F.col('to_json_struct')).alias('value'))


df_json = alert_df.select(
    F.to_json(F.struct(*alert_df.columns)).alias('value')
)


query = df_json.writeStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'course-kafka:9092') \
    .option('topic', topic_out) \
    .option('checkpointLocation', "/tmp/checkpoint/mid_project/cars_data_alerts") \
    .outputMode('append') \
    .start()    



query.awaitTermination()

spark.stop()