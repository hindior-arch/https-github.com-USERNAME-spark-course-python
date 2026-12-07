from pyspark.sql import Row
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

#Define an array of car model data as Row objects.
data_car_models = [
    Row(model_id=1, car_brand='Mazda',car_model='3'),
    Row(model_id=2, car_brand='Mazda',car_model='6'),
    Row(model_id=3, car_brand='Toyota',car_model='Corolla'),
    Row(model_id=4, car_brand='Hyundai',car_model='i20'),
    Row(model_id=5, car_brand='Kia',car_model='Sportage'),
    Row(model_id=6, car_brand='Kia',car_model='Rio'),
    Row(model_id=7, car_brand='Kia',car_model='Picanto'),
    ]


data_car_colors = [
    Row(color_id=1, color_name='Black'),
    Row(color_id=2, color_name='Red'),
    Row(color_id=3, color_name='Gray'),
    Row(color_id=4, color_name='White'),
    Row(color_id=5, color_name='Green'),
    Row(color_id=6, color_name='Blue'),
    Row(color_id=7, color_name='Pink'),
    ]

#print(data_car_models)


json_schema_data_enriched = T.StructType([
    T.StructField("event_id", T.IntegerType(), True),
    T.StructField("event_time", T.StringType(), True),
    T.StructField("car_id", T.StringType(), True),
    T.StructField("speed", T.IntegerType(), True),
    T.StructField("rpm", T.IntegerType(), True),
    T.StructField("gear", T.IntegerType(), True)
    # T.StructField("driver_id", T.StringType(), True)
    # T.StructField("brand_name", T.StringType(), True),
    # T.StructField("color_name", T.StringType(), True),
    # T.StructField("expected_gear", T.IntegerType(), True)  #Round the expected gear to the nearest integer
    ])


json_schema_data_alerts = T.StructType([
    T.StructField("event_id", T.IntegerType(), True),
        T.StructField("event_time", T.StringType(), True),
        T.StructField("car_id", T.StringType(), True),
        T.StructField("speed", T.IntegerType(), True),
        T.StructField("rpm", T.IntegerType(), True),
        T.StructField("gear", T.IntegerType(), True),
        T.StructField("driver_id", T.StringType(), True),
        T.StructField("brand_name", T.StringType(), True),
        T.StructField("color_name", T.StringType(), True),
        T.StructField("expected_gear", T.IntegerType(), True)  #Round the expected gear to the nearest integer
        ])


json_schema_data_alerts_counting = T.StructType([
        # T.StructField("event_id_alert", T.IntegerType(), True),        
        T.StructField("speed", T.IntegerType(), True),
        T.StructField("rpm", T.IntegerType(), True),
        T.StructField("gear", T.IntegerType(), True),
        T.StructField("color_name", T.StringType(), True),     
        T.StructField("event_time", T.StringType(), True)
        # T.StructField("car_id", T.StringType(), True),
        # T.StructField("driver_id", T.StringType(), True),
        # T.StructField("brand_name", T.StringType(), True),
        # T.StructField("expected_gear", T.IntegerType(), True)  #Round the expected gear to the nearest integer
        ])

