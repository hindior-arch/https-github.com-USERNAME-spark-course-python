from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import data_dimensions_creation
import random

spark = SparkSession.builder.master("local").appName('project_model_Creation').getOrCreate()

car_rows= []
num_cars=20
car_id_list = []


#car_ids = random.sample(range(10_000_000), num_cars)
#car_ids = [str(x).zfill(7) for x in car_ids]

while len(car_id_list) < num_cars:
  car_id = random.randint(0,9999999)
  car_id = str(car_id).zfill(7)
#   if not car_id_list or car_id not in car_id_list:
  if car_id not in car_id_list: 
    car_id_list.append(car_id)        
#print(car_id_list)
#print(car_id_list[0])





for i in range(num_cars):
    car_id = car_id_list[i]
    car_ids = random.sample(range(10_000_000), num_cars)
    car_ids = [str(i).zfill(7) for i in car_ids]
    driver_id = random.randint(0, 999999999)
    driver_id = str(driver_id).zfill(9)
    model_id =  random.randint(1, len(data_dimensions_creation.data_car_models))
    color_id =  random.randint(1, len(data_dimensions_creation.data_car_colors))
    car_rows.append((car_id, driver_id, model_id, color_id))





df_cars = spark.createDataFrame(car_rows, ['car_id', 'driver_id', 'model_id', 'color_id']) 
#df_cars.show()

df_cars.write.parquet('spark_course_python/data/dims/cars', mode='overwrite')

spark.stop()