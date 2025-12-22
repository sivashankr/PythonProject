from pyspark.sql import functions as f
from pyspark.sql import Window
from pyspark.sql.session import SparkSession

from lib.logger import Log4J

if __name__ == "__main__":
    spark = SparkSession \
            .builder \
            .master("local[3]") \
            .appName("WindowingDemo") \
            .getOrCreate()
    logger = Log4J(spark)

    summary_df = spark.read.parquet("data/output/")
    running_total_window = Window.partitionBy("Country") \
                            .orderBy("weeknumber") \
                            .rowsBetween(Window.unboundedPreceding,Window.currentRow)
    summary_df.withColumn("RunningTotal",f.sum("InvoiceValue").over(running_total_window)) \
                .show()
