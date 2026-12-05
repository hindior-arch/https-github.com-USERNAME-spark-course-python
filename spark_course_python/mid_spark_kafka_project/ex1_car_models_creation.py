from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import data_dimensions_creation

spark = SparkSession.builder.master("local").appName('project_model_creation').getOrCreate()   

df_car_models = spark.createDataFrame(data_dimensions_creation.data_car_models)

#df_car_models.show()
#df_car_models.printSchema()

#Write the final DataFrame to a Parquet file .
df_car_models.write.parquet('spark_course_python/data/dims/car_models', mode='overwrite')


spark.stop()
