# Producing Data From Kafka To S3

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


topic = 'gps-with-reviews'
brokers = 'course-kafka:9092'

#clinet
spark = SparkSession \
    .builder \
    .master("local[*]") \
    .config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2') \
    .appName('ex6_spark_kafka_store_results') \
    .getOrCreate()

#readStream.load()
streaming_df = spark.readStream \
    .format('kafka') \
    .option('kafka.bootstrap.servers', brokers) \
    .option('subscribe', topic) \
    .option('startingOffsets', 'earliest') \
    .load()\
    .select(F.col('value').cast(T.StringType()))   

streaming_df.printSchema()


# streaming_df.printSchema()

#structure build of df
json_schema = T.StructType([
    T.StructField("application_name", T.StringType(), True),
    T.StructField("count_positive_reviews", T.IntegerType(), True),
    T.StructField("count_neutral_reviews", T.IntegerType(), True),
    T.StructField("count_negative_reviews", T.IntegerType(), True),
    T.StructField("translated_review", T.StringType(), True),
    T.StructField("avg_polarity", T.FloatType(), True),
    T.StructField("avg_subjectivity", T.FloatType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("avg_subjectivity", T.StringType(), True),
    T.StructField("reviews", T.FloatType(), True),
    T.StructField("size", T.StringType(), True),
    T.StructField("num_of_installs", T.FloatType(), True),
    T.StructField("price", T.FloatType(), True),
    T.StructField("age_limit", T.IntegerType(), True),
    T.StructField("genres", T.StringType(), True),
    T.StructField("version", T.StringType(), True)
    ])


parsed_df = streaming_df\
        .withColumn('parsed_json', F.from_json(F.col('value'), json_schema))\
        .select(F.col('parsed_json.*'))

#transformed_df = parsed_df.withColumn("avg_polarity", F.round(F.col("avg_polarity"), 2))\
#    .withColumn("avg_subjectivity", F.round(F.col("avg_subjectivity"), 2))


query = (
    parsed_df
    .trigger(processingTime='1 minute')
    .writeStream
    .format("parquet")
    .option("path", "spark_course_python/data/target/google_reviews_calc/")
    .option("checkpointLocation", "spark_course_python/data/checkpoint/")
    .outputMode("append")
    .start()
)

query.awaitTermination()



spark.stop()
