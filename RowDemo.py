from pyspark.sql.functions import to_date
from pyspark.sql.session import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, Row

from lib.logger import Log4J

def to_date_df(df, fmt, fd):
    return df.withColumn(fd,to_date(fd,fmt))

if __name__ =="__main__":
    spark = SparkSession \
            .builder \
            .master("local[3]") \
            .appName("RowDemo") \
            .getOrCreate()

    logger = Log4J(spark)

    my_schema = StructType([
        StructField("ID", StringType()),
        StructField("EventDate", StringType())
    ])

    my_rows = [Row("123","4/5/2020"), Row("124","4/5/2020"), Row("125","4/5/2020"), Row("126","4/5/2020")]
    my_rdd = spark.sparkContext.parallelize(my_rows,2)
    my_df = spark.createDataFrame(my_rdd,my_schema)

    my_df.printSchema()
    my_df.show()
    new_df = to_date_df(my_df,"M/d/y","EventDate")
    new_df.printSchema()
    new_df.show()


