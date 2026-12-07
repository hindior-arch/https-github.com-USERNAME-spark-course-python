from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Row
from pyspark.sql import types as T

spark = SparkSession.builder.master("local").appName('project_data_counting_check').getOrCreate()   

check_df = spark.read.parquet('spark_course_python/data/dims/console/')

check_df.printSchema()

check_df.show(10)


spark.stop()


