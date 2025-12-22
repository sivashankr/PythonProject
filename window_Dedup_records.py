from pyspark.sql import Window
import pyspark.sql.functions as f
from pyspark.sql.functions import to_timestamp
from pyspark.sql.session import SparkSession

if __name__=='__main__':
    spark = SparkSession.builder \
                .master("local[*]") \
                .appName("window_Dedup_records") \
                .getOrCreate()

    data_list = [("Ravi", '01/12/2025 08:19:20'), ("John", '03/14/2025 20:19:20'), ("Abdul", '03/22/2025 07:13:20'),
                 ("Ravi", '02/12/2025 18:19:20'), ("John", '01/16/2025 01:19:20'), ("Abdul", '06/16/2025 05:14:20'),
                 ("Ravi", '02/22/2025 22:10:20'), ("John", '01/01/2025 19:19:20'), ("Abdul", '05/19/2025 09:17:20')]
    column = ["Name","start_time"]

    df = spark.createDataFrame(data_list,column)

    df_mod = df.withColumn('start_time',to_timestamp(f.column('start_time'),'MM/dd/yyyy HH:mm:ss'))
    df_mod.show()
    df_mod.printSchema()

    window_spec = Window.partitionBy("Name").orderBy(f.column("start_time").desc())

    df_final = df_mod.withColumn("rn",f.row_number().over(window_spec)) \
                    .filter("rn=1") \
                    .drop("rn")
    df_final.show()
