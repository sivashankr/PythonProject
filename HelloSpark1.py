import sys
from itertools import groupby

from pyspark import SparkConf
from pyspark import *
from pyspark.sql.session import SparkSession

from lib.logger import Log4J
from lib.utils import get_spark_app_config, load_survey_df, count_by_country

if __name__ == "__main__":
    conf = get_spark_app_config()
    spark = SparkSession.builder \
        .config(conf=conf) \
        .getOrCreate()

    logger = Log4J(spark)

    if len(sys.argv) != 2:
        logger.error("Usage: HelloSpark1 <filename>")
        sys.exit(1)

    logger.info("Starting HelloSpark")
    logger.info(sys.argv[1])

    # conf_out = spark.sparkContext.getConf()
    # logger.info(conf_out.toDebugString())

    survey_df= load_survey_df(spark,sys.argv[1])
    # survey_df.show()
    partitioned_survey = survey_df.repartition(2)
    # filtered_df = survey_df.where("Age < 40")l
    # selected_df = filtered_df.select("Age","Gender", "Country", "state")
    # grouped_df = selected_df.groupby("Country")
    # count_df = grouped_df.count()
    # count_df.show()

    count_df = count_by_country(partitioned_survey)

    logger.info(count_df.collect())
    input("Press Enter")
    logger.info("Finished Hellospark1")