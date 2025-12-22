from pyspark.sql.functions import spark_partition_id
from pyspark.sql.session import SparkSession

from lib.logger import Log4J

if __name__=="__main__":
    spark = SparkSession \
            .builder \
            .config("spark.jars.packages", "org.apache.spark:spark-avro_2.12:3.2.1") \
            .master("local[3]") \
            .appName("DataSinkDemo") \
            .getOrCreate()

    logger = Log4J(spark)

    flightTimeParquetDF = spark.read \
                        .format("parquet") \
                        .load("data/flight-time.parquet")
    logger.info(flightTimeParquetDF.show(5))



    logger.info("Num Partitions before: " + str(flightTimeParquetDF.rdd.getNumPartitions()))
    flightTimeParquetDF.groupby(spark_partition_id()).count().show()

    partitionedDF = flightTimeParquetDF.repartition(5)
    logger.info("Num Partitions after: " + str(partitionedDF.rdd.getNumPartitions()))
    partitionedDF.groupby(spark_partition_id()).count().show()


    '''
    partitionedDF.write \
                    .format("avro") \
                    .mode("overwrite") \
                    .option("path","data/avro/") \
                    .save()
    '''
    flightTimeParquetDF.write \
                    .format("json") \
                    .mode("overwrite") \
                    .option("path","data/json") \
                    .partitionBy("OP_CARRIER","ORIGIN") \
                    .option("maxRecordsPerFile","10000") \
                    .save()
