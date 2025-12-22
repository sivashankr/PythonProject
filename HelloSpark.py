from pyspark.conf import SparkConf
from pyspark.sql import *

from lib.logger import Log4J
from lib.utils import get_spark_app_config

if __name__ == "__main__":
    # conf = SparkConf()
    # conf.set("spark.app.name","Hello Spark")
    # conf.set("spark.master","local[3]")
    conf = get_spark_app_config()
    spark = SparkSession.builder \
            .config(conf=conf) \
            .getOrCreate()
            # .appName("Hello Spark") \
            # .master("local[2]") \
    logger = Log4J(spark)

    logger.info("starting Hellospark")
    data_list = [("Ravi", 29), ("John", 37), ("Abdul", 45)]
    df = spark.createDataFrame(data_list).toDF("Name","Age")
    df.show()
    conf_out = spark.sparkContext.getConf()
    logger.info(conf_out.toDebugString())
    logger.info("Finished Hellospark")
    spark.stop()