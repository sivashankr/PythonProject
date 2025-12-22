from pyspark.sql.functions import broadcast
from pyspark.sql.session import SparkSession

from lib.logger import Log4J

if __name__ == "__main__":
    spark = SparkSession \
            .builder \
            .master("local[3]") \
            .appName("ShuffleJoinDemo") \
            .getOrCreate()
    logger = Log4J(spark)

    flight_time_df1 = spark.read.json("data/d1")
    flight_time_df2 = spark.read.json("data/d2")

    spark.conf.set("spark.sql.shuffle.partitions", 3)

    join_expr = flight_time_df1.id == flight_time_df2.id
    join_df = flight_time_df1.join(broadcast(flight_time_df2),join_expr,"inner")

    join_df.foreach(lambda f:None)
    input("press a key to stop....")