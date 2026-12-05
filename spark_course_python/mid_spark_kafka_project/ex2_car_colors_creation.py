from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import data_dimensions_creation

spark = SparkSession.builder.master("local").appName('project_model_Creation').getOrCreate()   

df_car_colors = spark.createDataFrame(data_dimensions_creation.data_car_colors)


#Write the final DataFrame to a Parquet file .
df_car_colors.write.parquet('spark_course_python/data/dims/car_colors', mode='overwrite')


spark.stop()
