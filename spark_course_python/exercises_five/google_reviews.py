from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Row
from pyspark.sql import types as T


spark = SparkSession.builder.master("local").appName('ex6_google_reviews').getOrCreate()   

#Define an array of Row objects that map age limits to content ratings.
sentiment_rank_arr = [
    Row(sentiment_rank=1, Sentiment='Positive'),
    Row(sentiment_rank=0, Sentiment='Neutral'),
    Row(sentiment_rank=-1, Sentiment='Negative'),
    ]

# print(sentiment_rank_arr)


semetiment_rank_df = spark.createDataFrame(sentiment_rank_arr)
# semetiment_rank_df.show()


google_reviews_df = spark.read.csv('spark_course_python/data/raw/google_reviews/', header=True)
# google_reviews_df.printSchema()


# Join the age_limit_df with the main DataFrame based on the 'Content Rating' column .
joined_df = google_reviews_df.join(F.broadcast(semetiment_rank_df), ['Sentiment'])



selected_df = joined_df \
    .select(
        F.col("App").alias("application_name"),
        F.col("Translated_review").alias("translated_review"),
        F.col("sentiment_rank").cast(T.LongType()),
        F.col("Sentiment_polarity").cast(T.FloatType()).alias("sentiment_polarity"),
        F.col("Sentiment_subjectivity").cast(T.FloatType()).alias("sentiment_subjectivity"),
        )

#Show a snippet of the transformed data .
selected_df.show(6)
selected_df.printSchema()


#Write the final DataFrame to a Parquet file .
selected_df.write.parquet('spark_course_python/data/source/google_reviews', mode='overwrite')

spark.stop()