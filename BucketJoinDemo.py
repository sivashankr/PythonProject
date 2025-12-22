from pyspark.sql.functions import broadcast
from pyspark.sql.session import SparkSession

from lib.logger import Log4J

if __name__ == "__main__":
    spark = SparkSession \
            .builder \
            .master("local[3]") \
            .appName("BucketJoinDemo") \
            .getOrCreate()
    logger = Log4J(spark)
    df1 = spark.read.json("data/d1")
    df2 = spark.read.json("data/d2")
    # df1.show()
    # df2.show()

    spark.sql("CREATE DATABASE IF NOT EXISTS MY_DB")
    spark.sql("USE MY_DB")

    df1.coalesce(1).write \
            .bucketBy(3,"id") \
            .mode("overwrite") \
            .saveAsTable("MY_DB.flight_data3")

    df2.coalesce(1).write \
            .bucketBy(3,"id") \
            .mode("overwrite") \
            .saveAsTable("MY_DB.flight_data4")

    df3 = spark.read.table("MY_DB.flight_data3")
    df4 = spark.read.table("MY_DB.flight_data4")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold",-1)


    join_expr = df3.id ==df4.id
    join_df = df3.join(df4,join_expr,"inner")

    join_df.collect()
    input("press a key to stop...")