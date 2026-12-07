from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.functions import broadcast
import data_dimensions_creation

topic_in = 'sensors-sample'
topic_out = 'samples-enriched'
VAR_SPEED=30

#Client
spark = SparkSession \
    .builder \
    .master("local[*]") \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .appName('project_model_data_enrichment') \
    .getOrCreate()

#readStream.load()
streaming_df = spark.readStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', 'course-kafka:9092') \
    .option('subscribe', topic_in) \
    .option('startingOffsets', 'earliest') \
    .load()\
    .select(F.col('value').cast(T.StringType()))

parsed_df = streaming_df\
        .withColumn('parsed_json', F.from_json(F.col('value'), data_dimensions_creation.json_schema_data_enriched))\
        .select(F.col('parsed_json.*')) \
        .withColumn('event_time', F.to_timestamp('event_time', 'dd-MM-yyyy HH:mm:ss'))


df_car_models = spark.read.parquet('spark_course_python/data/dims/car_models/')
df_car_colors = spark.read.parquet('spark_course_python/data/dims/car_colors/')

df_cars = spark.read.parquet('spark_course_python/data/dims/cars/')

df_cars = df_cars \
    .select(
        F.col("car_id"),
        F.col("driver_id"),
        # F.col("brand_name"),
        # F.col("color_name"),
        F.col("model_id"),
        F.col("color_id")
        )\
    .join(df_car_models, on=["model_id"], how="left")\
    .join(df_car_colors, on=["color_id"], how="left")

# df_cars.cache()

# df_cars.show(10)

df_enriched = parsed_df\
    .withColumn("expected_gear", F.round(F.col("speed")/VAR_SPEED, 0).cast("int"))\
    .select(
        F.col("event_id"),
        F.col("event_time"),
        F.col("car_id"),    
        F.col("speed"), 
        F.col("rpm"),
        F.col("gear"),
        F.col("expected_gear")
    )\
    .join(broadcast(df_cars), on=["car_id"], how="left")

df_enriched = df_enriched\
    .select(
        F.col("event_id"),
        F.col("event_time"),
        F.col("car_id"),    
        F.col("speed"), 
        F.col("rpm"),
        F.col("gear"),
        F.col("expected_gear"),
        F.col("driver_id"),
        F.col("car_brand").alias("brand_name"),
        F.col("color_name")
    )

df_enriched.printSchema()

fields_list = df_enriched.schema.fieldNames()
fields_as_cols = list(map(lambda col_name: F.col(col_name), fields_list))

df_json = df_enriched \
    .withColumn('to_json_struct', F.struct(fields_as_cols)) \
    .select(F.to_json(F.col('to_json_struct')).alias('value'))

query = (df_json
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "course-kafka:9092")
    .option("topic", topic_out)\
    .option("checkpointLocation", "/tmp/checkpoint/mid_project/cars_data_enrichment")
    .outputMode("append") \
    .start()    
)


query.awaitTermination()
# df_cars.unpersist()

spark.stop()
